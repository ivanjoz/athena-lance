package lancego

import (
	"context"
	"fmt"
	"reflect"
)

/*
PartitionWriter saves ONE partition that the caller produces by parts, without holding its
rows: each Write encodes the rows into the upload file (the Arrow IPC stream Save would send,
zstd, strings as dictionaries) and adds them to the partition hash, so the caller can reuse or
drop them right away. Save then sends that file as one replace of the partition, one commit,
exactly like Save of the same rows in one call.

It is for partitions too big to keep as Go values: a partition of 1.8 million 800-byte rows is
~1.6 GB as a []T and ~6 MB as the compressed stream. Only the record batch being filled
(at most Config.BatchRows rows, fewer for a wide row) is uncompressed in memory.

Every row must be of the same partition: the first row decides it (and, with Buckets, the bucket
table). The hash is DefaultHash, which adds up per row, so the writer can't be used on a table
with a HashFunc. Not safe for concurrent use.
*/
type PartitionWriter[T any] struct {
	root *Table[T]
	t    *Table[T] // the table written: root, or the bucket of the partition
	enc  *ipcEncoder
	body []byte // the finished stream, once Save closed the encoder
	key  string
	vals []any
	id   int64
	rows int
	hash uint64
	err  error
	done bool
}

// NewPartitionWriter starts a PartitionWriter on t (a table with PartitionKeys, with or without
// Buckets).
func (t *Table[T]) NewPartitionWriter() (*PartitionWriter[T], error) {
	if len(t.def.PartitionKeys) == 0 {
		return nil, fmt.Errorf("lancego: table %s has no PartitionKeys", t.def.Name)
	}
	if t.HashFunc != nil {
		return nil, fmt.Errorf("lancego: table %s: PartitionWriter hashes by parts with DefaultHash and can't use Table.HashFunc", t.def.Name)
	}
	return &PartitionWriter[T]{root: t}, nil
}

// Write encodes rows into the partition. The caller may reuse rows when it returns. After an
// error the writer is unusable: Save returns that error.
func (w *PartitionWriter[T]) Write(rows []T) error {
	switch {
	case w.err != nil:
		return w.err
	case w.done || w.body != nil:
		return fmt.Errorf("lancego: Write after Save or Abort")
	}
	l, cols := w.root.layout, w.root.partCol
	for i := range rows {
		row, err := rowStruct(reflect.ValueOf(&rows[i]).Elem(), i)
		if err != nil {
			w.fail(err)
			return err
		}
		values, key := l.partitionOf(row, w.root.def.PartitionKeys, cols)
		if w.enc == nil {
			w.start(key, values, rows[i])
		} else if key != w.key {
			err := fmt.Errorf("lancego: table %s: row of partition %s in a PartitionWriter of %s", w.root.def.Name, key, w.key)
			w.fail(err)
			return err
		}
		if err := w.enc.append(row); err != nil {
			w.fail(err)
			return err
		}
	}
	w.hash += DefaultHash(rows)
	w.rows += len(rows)
	return nil
}

// start takes the partition (and its table) from its first row.
func (w *PartitionWriter[T]) start(key string, values []any, first T) {
	w.key, w.vals, w.t = key, values, w.root
	if ider, ok := any(first).(ParquetIDer); ok {
		w.id = ider.GetParquetID()
	}
	if w.root.buckets != nil {
		w.t = w.root.buckets[bucketIndex(values[w.root.bucketPos], len(w.root.buckets))]
	}
	w.enc = newIPCEncoder(w.root.layout, w.root.c.cfg.BatchRows)
}

func (w *PartitionWriter[T]) fail(err error) {
	w.err = err
	if w.enc != nil {
		w.enc.release()
		w.enc = nil
	}
}

// Rows is how many rows were written.
func (w *PartitionWriter[T]) Rows() int { return w.rows }

// Hash is the partition hash so far: DefaultHash of every row written.
func (w *PartitionWriter[T]) Hash() Hash { return Hash(w.hash) }

// Key is the partition key ("filial_id=1/semana=2612"), empty before the first row.
func (w *PartitionWriter[T]) Key() string { return w.key }

// Table is the table the partition goes to (with Buckets, its bucket table); nil before the
// first row.
func (w *PartitionWriter[T]) Table() *Table[T] { return w.t }

// Bytes is the size of the finished upload file, 0 before Save.
func (w *PartitionWriter[T]) Bytes() int { return len(w.body) }

/*
Save sends the partition: like Table.Save of all the rows written, it replaces the partition in
one commit, or skips it if its hash matches the registry (unless opts.Force). MaxRowsPerBatch
doesn't apply: the partition is one request whatever its size.

Save can be called again after an error (e.g. TABLE_BUSY): the file is kept until Abort. A
writer without rows saves nothing.
*/
func (w *PartitionWriter[T]) Save(ctx context.Context, opts SaveOptions) (*SaveResult, error) {
	switch {
	case w.err != nil:
		return nil, w.err
	case w.done:
		return nil, fmt.Errorf("lancego: Save after Abort")
	case w.rows == 0:
		return &SaveResult{}, nil
	}
	if w.body == nil {
		body, err := w.enc.close()
		w.enc = nil
		if err != nil {
			w.err = err
			return nil, err
		}
		w.body = body
	}
	res := &SaveResult{}
	if !opts.Force {
		parts, err := w.t.Partitions(ctx)
		if err != nil {
			return nil, fmt.Errorf("lancego: reading partition registry: %w", err)
		}
		for _, p := range parts {
			if p.Key == w.key && p.Hash == w.Hash() {
				res.Unchanged = 1
				return res, nil
			}
		}
	}
	write := partitionWrite{
		Key: w.key, Values: w.vals, ID: w.id, Hash: w.Hash(),
		RecordsUpdated: opts.RecordsUpdated[w.id], Rows: w.rows,
	}
	st, err := w.t.sendWrites(ctx, []partitionWrite{write}, w.body, w.rows, !opts.NoWait)
	if err != nil {
		return res, err
	}
	res.Sent = 1
	res.Batches = append(res.Batches, *st)
	return res, nil
}

// Abort drops what was written without sending anything. Call it when the partition is not
// going to be saved (or after Save, to free the file).
func (w *PartitionWriter[T]) Abort() {
	w.done = true
	if w.enc != nil {
		w.enc.release()
		w.enc = nil
	}
	w.body = nil
}
