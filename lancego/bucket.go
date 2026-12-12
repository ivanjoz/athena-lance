package lancego

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
)

// A bucketed table (TableDef.Buckets) is N independent Lance tables behind one Table: the
// partitions are spread over them by the value of one partition key. Each bucket table has its
// own files, versions, indexes and locks, so nothing a write does in one bucket is read,
// rewritten or waited for by a write in another.
//
// For writes every bucket is an ordinary table named <Name>_<bucket>, e.g. evaluaciones_00 …
// evaluaciones_99. Creating them also registers <Name> in the service, so readers (Query and
// the Trino API) see ONE table <Name>: a filter on the bucket key reads only its buckets, any
// other query reads them all.

// MaxBuckets is the most buckets a table can have.
const MaxBuckets = 1000

// DefaultBucketParallelism is how many buckets one call works on at the same time.
const DefaultBucketParallelism = 8

var batchBucketRe = regexp.MustCompile(`-b(\d+)$`)

// initBuckets validates def.Buckets / def.BucketKey and builds the handle of every bucket table.
func (t *Table[T]) initBuckets() error {
	n := t.def.Buckets
	if n < 2 || n > MaxBuckets {
		return fmt.Errorf("lancego: table %s: Buckets must be between 2 and %d", t.def.Name, MaxBuckets)
	}
	if len(t.def.PartitionKeys) == 0 {
		return fmt.Errorf("lancego: table %s: Buckets needs PartitionKeys", t.def.Name)
	}
	key := t.def.BucketKey
	if key == "" {
		key = t.def.PartitionKeys[0]
	}
	pos := slices.Index(t.def.PartitionKeys, key)
	if pos < 0 {
		return fmt.Errorf("lancego: table %s: BucketKey %q is not one of PartitionKeys", t.def.Name, key)
	}
	switch t.layout.columns[t.partCol[pos]].field.Type.ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64, arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64, arrow.STRING:
	default:
		return fmt.Errorf("lancego: table %s: BucketKey %q must be an integer or a string", t.def.Name, key)
	}
	t.def.BucketKey = key
	t.bucketPos = pos
	width := len(strconv.Itoa(n - 1))
	of := &bucketOf{Table: t.def.Name, Buckets: n, BucketKey: key}
	t.buckets = make([]*Table[T], n)
	for i := range n {
		b := *t
		b.def.Name = bucketTableName(t.def.Name, n, i)
		b.def.Buckets, b.def.BucketKey = 0, ""
		b.buckets = nil
		b.batchSuffix = fmt.Sprintf("-b%0*d", width, i)
		b.bucketOf = of
		if !columnNameRe.MatchString(b.def.Name) {
			return fmt.Errorf("lancego: bucket table name %q is too long", b.def.Name)
		}
		t.buckets[i] = &b
	}
	return nil
}

// bucketTableName is the name of bucket i of n: <name>_<i>, zero-padded to the digits of n-1.
func bucketTableName(name string, n, i int) string {
	return fmt.Sprintf("%s_%0*d", name, len(strconv.Itoa(n-1)), i)
}

// BucketName is the name of the bucket table that holds the partitions whose bucket key is
// value, in a table defined with TableDef{Name: table, Buckets: buckets}. value must have the
// type of the key: an integer of any size for an integer key, a string for a string key (the
// text "17" of an integer key is hashed as a string, which is another bucket).
//
// It is what Table.Bucket answers, for code that has the table's name but not its row type:
// e.g. Client.DeletePartitions, which works on one physical table.
func BucketName(table string, buckets int, value any) (string, error) {
	if buckets < 2 || buckets > MaxBuckets {
		return "", fmt.Errorf("lancego: table %s: Buckets must be between 2 and %d", table, MaxBuckets)
	}
	v := reflect.ValueOf(value)
	var typed any
	switch {
	case !v.IsValid():
	case v.Kind() == reflect.String:
		typed = v.String()
	case v.CanInt():
		typed = v.Int()
	case v.CanUint():
		typed = v.Uint()
	}
	if typed == nil {
		return "", fmt.Errorf("lancego: table %s: %v (%T) is not an integer or a string", table, value, value)
	}
	return bucketTableName(table, buckets, bucketIndex(typed, buckets)), nil
}

// bucketIndex is the bucket of a partition value as partitionOf returns it: an integer modulo
// n, or the FNV-1a hash of a string modulo n. It must never change: it decides in which table
// the rows already written are.
func bucketIndex(value any, n int) int {
	switch v := value.(type) {
	case int64:
		m := v % int64(n)
		if m < 0 {
			m += int64(n)
		}
		return int(m)
	case uint64:
		return int(v % uint64(n))
	case string:
		h := fnv.New32a()
		h.Write([]byte(v))
		return int(h.Sum32() % uint32(n))
	}
	panic(fmt.Sprintf("lancego: bucket key of type %T", value))
}

// Buckets returns the handle of every bucket table, in order (nil if the table has no buckets).
// Each one is an ordinary Table: Info, Describe, Compact, Query and the rest work on it.
func (t *Table[T]) Buckets() []*Table[T] { return t.buckets }

// Bucket returns the table that holds the partitions whose BucketKey is value. Queries don't
// need it (they name the bucketed table, and a filter on the key reads only its bucket); it is
// for Info, Compact or a query pinned to one bucket table. A table without buckets returns
// itself.
func (t *Table[T]) Bucket(value any) (*Table[T], error) {
	if t.buckets == nil {
		return t, nil
	}
	isString := t.layout.columns[t.partCol[t.bucketPos]].field.Type.ID() == arrow.STRING
	v := reflect.ValueOf(value)
	var typed any
	switch {
	case !v.IsValid():
	case v.Kind() == reflect.String && isString:
		typed = v.String()
	case v.CanInt() && !isString:
		typed = v.Int()
	case v.CanUint() && !isString:
		typed = v.Uint()
	}
	if typed == nil {
		return nil, fmt.Errorf("lancego: table %s: %v (%T) is not a value of bucket key %s", t.def.Name, value, value, t.def.BucketKey)
	}
	return t.buckets[bucketIndex(typed, len(t.buckets))], nil
}

// errBucketed is returned by the calls that only make sense on one table.
func (t *Table[T]) errBucketed(call string) error {
	return fmt.Errorf("lancego: table %s has %d buckets: call %s on one of Buckets() or on Bucket(value)", t.def.Name, len(t.buckets), call)
}

// eachBucket runs fn on the listed buckets (nil = all), a few at a time, and returns their
// errors joined, each with its bucket table. It runs every bucket even if one fails: what the
// callers do per bucket is safe to repeat.
func (t *Table[T]) eachBucket(ctx context.Context, which []int, fn func(i int, b *Table[T]) error) error {
	if which == nil {
		which = make([]int, len(t.buckets))
		for i := range which {
			which[i] = i
		}
	}
	errs := make([]error, len(which))
	slots := make(chan struct{}, t.c.cfg.BucketParallelism)
	var wg sync.WaitGroup
	for k, i := range which {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				errs[k] = fmt.Errorf("%s: %w", t.buckets[i].def.Name, ctx.Err())
				return
			}
			if err := fn(i, t.buckets[i]); err != nil {
				errs[k] = fmt.Errorf("%s: %w", t.buckets[i].def.Name, err)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// groupsByBucket splits partitions by bucket. Returns the buckets that got any, in order.
func (t *Table[T]) groupsByBucket(groups []*partitionGroup[T]) (map[int][]*partitionGroup[T], []int) {
	by := map[int][]*partitionGroup[T]{}
	for _, g := range groups {
		i := bucketIndex(g.values[t.bucketPos], len(t.buckets))
		by[i] = append(by[i], g)
	}
	which := make([]int, 0, len(by))
	for i := range by {
		which = append(which, i)
	}
	slices.Sort(which)
	return by, which
}

// saveBuckets is Save on a bucketed table: each bucket reads its own registry and commits its
// own partitions. The result adds them up; if some buckets fail, the others are still saved.
func (t *Table[T]) saveBuckets(ctx context.Context, groups []*partitionGroup[T], opts SaveOptions, hashFn func([]T) uint64) (*SaveResult, error) {
	by, which := t.groupsByBucket(groups)
	results := make([]*SaveResult, len(t.buckets))
	err := t.eachBucket(ctx, which, func(i int, b *Table[T]) error {
		var err error
		results[i], err = b.saveGroups(ctx, by[i], opts, hashFn)
		return err
	})
	res := &SaveResult{}
	for _, i := range which {
		if r := results[i]; r != nil {
			res.Unchanged += r.Unchanged
			res.Sent += r.Sent
			res.Batches = append(res.Batches, r.Batches...)
		}
	}
	return res, err
}

// createBuckets is Create on a bucketed table: every bucket table is created (or checked).
// Created reports whether any was; Table is the descriptor of the first bucket.
func (t *Table[T]) createBuckets(ctx context.Context, opts CreateOptions) (*CreateTableResult, error) {
	results := make([]*CreateTableResult, len(t.buckets))
	err := t.eachBucket(ctx, nil, func(i int, b *Table[T]) error {
		var err error
		results[i], err = b.Create(ctx, opts)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := &CreateTableResult{Table: results[0].Table}
	for _, r := range results {
		out.Created = out.Created || r.Created
	}
	return out, nil
}

// updateBuckets is UpdateSchema / CreateOrUpdate on a bucketed table: every bucket is brought to
// T. If some fail, calling it again finishes them (a bucket already updated has nothing to do).
// The result is the first bucket's, with Created / Changed true if they are for any bucket.
func (t *Table[T]) updateBuckets(ctx context.Context, op string, opts CreateOptions) (*UpdateSchemaResult, error) {
	results := make([]*UpdateSchemaResult, len(t.buckets))
	err := t.eachBucket(ctx, nil, func(i int, b *Table[T]) error {
		var err error
		results[i], err = b.updateSchema(ctx, op, opts)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := *results[0]
	for _, r := range results {
		out.Created = out.Created || r.Created
		out.Changed = out.Changed || r.Changed
	}
	return &out, nil
}

// compactBuckets is Compact on a bucketed table: one run per bucket, added up. More is true if
// any bucket has more to do; OperationID, Version and VersionBefore are left empty.
func (t *Table[T]) compactBuckets(ctx context.Context, opts CompactOptions) (*CompactResult, error) {
	results := make([]*CompactResult, len(t.buckets))
	err := t.eachBucket(ctx, nil, func(i int, b *Table[T]) error {
		var err error
		results[i], err = b.Compact(ctx, opts)
		return err
	})
	out := &CompactResult{IndexesBuilt: []string{}}
	for _, r := range results {
		if r == nil {
			continue
		}
		out.Limits = r.Limits
		out.FragmentsRemoved += r.FragmentsRemoved
		out.FragmentsAdded += r.FragmentsAdded
		out.FilesRemoved += r.FilesRemoved
		out.FilesAdded += r.FilesAdded
		out.More = out.More || r.More
		out.Cleanup.OldVersionsRemoved += r.Cleanup.OldVersionsRemoved
		out.Cleanup.BytesRemoved += r.Cleanup.BytesRemoved
		if r.Cleanup.Error != "" {
			out.Cleanup.Error = r.Cleanup.Error
		}
		for _, name := range r.IndexesBuilt {
			if !slices.Contains(out.IndexesBuilt, name) {
				out.IndexesBuilt = append(out.IndexesBuilt, name)
			}
		}
	}
	return out, err
}

// partitionsOfBuckets is Partitions on a bucketed table: the registries of every bucket.
func (t *Table[T]) partitionsOfBuckets(ctx context.Context) ([]PartitionInfo, error) {
	results := make([][]PartitionInfo, len(t.buckets))
	err := t.eachBucket(ctx, nil, func(i int, b *Table[T]) error {
		var err error
		results[i], err = b.Partitions(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return slices.Concat(results...), nil
}

// bucketOfBatch finds the bucket table a batch ID was sent to: bucket tables end their batch
// IDs with "-b<bucket>".
func (t *Table[T]) bucketOfBatch(batchID string) (*Table[T], error) {
	if m := batchBucketRe.FindStringSubmatch(batchID); m != nil {
		if i, err := strconv.Atoi(m[1]); err == nil && i < len(t.buckets) {
			return t.buckets[i], nil
		}
	}
	return nil, fmt.Errorf("lancego: batch %q is not of a bucket of table %s", batchID, t.def.Name)
}
