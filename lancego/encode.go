package lancego

import (
	"bytes"
	"fmt"
	"io"
	"reflect"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// ToRecord converts rows into one Arrow record batch using T's lance tags.
// T must be a struct or a pointer to a struct; nil pointers are rejected.
// The caller must Release the returned record.
func ToRecord[T any](rows []T) (arrow.RecordBatch, error) {
	l, err := layoutOf(reflect.TypeFor[T]())
	if err != nil {
		return nil, err
	}
	return l.record(memory.DefaultAllocator, reflect.ValueOf(rows))
}

// record builds a record with the table schema from a slice value of rows.
func (l *layout) record(mem memory.Allocator, rows reflect.Value) (rec arrow.RecordBatch, err error) {
	b := array.NewRecordBuilder(mem, l.schema)
	defer b.Release()
	builders := b.Fields()
	n := rows.Len()
	for _, fb := range builders {
		fb.Reserve(n)
	}
	for i := range n {
		row, err := rowStruct(rows.Index(i), i)
		if err != nil {
			return nil, err
		}
		if err := l.appendRow(builders, row, false); err != nil {
			return nil, err
		}
	}
	return b.NewRecordBatch(), nil
}

// rowStruct is the struct of a row, dereferencing a pointer row.
func rowStruct(row reflect.Value, i int) (reflect.Value, error) {
	if row.Kind() == reflect.Pointer {
		if row.IsNil() {
			return row, fmt.Errorf("lancego: row %d is a nil pointer", i)
		}
		row = row.Elem()
	}
	return row, nil
}

// appendRow appends one row to the builders of the table schema, or with wire of the upload
// schema (string columns dictionary-encoded).
func (l *layout) appendRow(builders []array.Builder, row reflect.Value, wire bool) (err error) {
	// Builders panic on a type mismatch; surface that as an error instead.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("lancego: encoding rows: %v", r)
		}
	}()
	for c, col := range l.columns {
		app := col.append
		if wire && col.wire != nil {
			app = col.wire.append
		}
		app(builders[c], row.FieldByIndex(col.index))
	}
	return nil
}

// encoderBatchBytes bounds the uncompressed size of one record batch while it is being built:
// a wide row type (hundreds of columns) gets batches of fewer rows than Config.BatchRows.
const encoderBatchBytes = 64 << 20

// ipcEncoder builds the upload file (an Arrow IPC stream, zstd, strings as dictionaries) row by
// row: only the record batch being filled is uncompressed in memory, the rest is already the
// compressed stream. Not safe for concurrent use.
type ipcEncoder struct {
	l       *layout
	b       *array.RecordBuilder
	n       int // rows in the batch being built
	maxRows int
	buf     bytes.Buffer
	w       *ipc.Writer
}

func newIPCEncoder(l *layout, batchRows int) *ipcEncoder {
	if batchRows <= 0 {
		batchRows = 65536
	}
	mem := memory.DefaultAllocator
	e := &ipcEncoder{l: l, b: array.NewRecordBuilder(mem, l.wireSchema)}
	e.maxRows = max(1024, min(batchRows, encoderBatchBytes/l.wireRowBytes()))
	e.maxRows = min(e.maxRows, batchRows)
	e.w = ipc.NewWriter(&e.buf, ipc.WithSchema(l.wireSchema), ipc.WithZstd(), ipc.WithAllocator(mem))
	return e
}

// append adds one row (a struct value), closing a record batch when it is full.
func (e *ipcEncoder) append(row reflect.Value) error {
	if err := e.l.appendRow(e.b.Fields(), row, true); err != nil {
		return err
	}
	e.n++
	if e.n >= e.maxRows {
		return e.flush()
	}
	return nil
}

func (e *ipcEncoder) flush() error {
	if e.n == 0 {
		return nil
	}
	rec := e.b.NewRecordBatch()
	defer rec.Release()
	e.n = 0
	if err := e.w.Write(rec); err != nil {
		return fmt.Errorf("lancego: writing IPC batch: %w", err)
	}
	return nil
}

// close ends the stream and returns it. The encoder can't be used after.
func (e *ipcEncoder) close() ([]byte, error) {
	defer e.b.Release()
	if err := e.flush(); err != nil {
		e.w.Close()
		return nil, err
	}
	if err := e.w.Close(); err != nil {
		return nil, fmt.Errorf("lancego: closing IPC stream: %w", err)
	}
	return e.buf.Bytes(), nil
}

// release drops the encoder without finishing the stream.
func (e *ipcEncoder) release() {
	e.w.Close()
	e.b.Release()
	e.buf = bytes.Buffer{}
}

// wireRowBytes estimates the uncompressed bytes of one row in the upload schema.
func (l *layout) wireRowBytes() int {
	n := 0
	for _, f := range l.wireSchema.Fields() {
		switch t := f.Type.(type) {
		case *arrow.DictionaryType:
			n += 4
		case arrow.FixedWidthDataType:
			n += max(1, t.BitWidth()/8)
		default: // strings, binary, lists, structs
			n += 32
		}
	}
	return max(n, 1)
}

// WriteIPC writes rows as an Arrow IPC stream (Zstd-compressed buffers) to w, in record
// batches of at most batchRows rows (0 = 65536; fewer for a very wide row type). The stream
// embeds the schema. An empty rows slice still produces a valid, schema-only stream.
//
// It is the format the service ingests: string columns go dictionary-encoded
// (dictionary<int32, utf8>, a new dictionary per batch) unless tagged nodict; the service
// decodes them to the table's utf8.
func WriteIPC[T any](w io.Writer, rows []T, batchRows int) error {
	l, err := layoutOf(reflect.TypeFor[T]())
	if err != nil {
		return err
	}
	e := newIPCEncoder(l, batchRows)
	all := reflect.ValueOf(rows)
	for i := range all.Len() {
		row, err := rowStruct(all.Index(i), i)
		if err == nil {
			err = e.append(row)
		}
		if err != nil {
			e.release()
			return err
		}
	}
	body, err := e.close()
	if err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

// SchemaIPC serializes a schema as a schema-only Arrow IPC stream (no record batches),
// the form create_table expects.
func SchemaIPC(schema *arrow.Schema) ([]byte, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("lancego: writing schema IPC: %w", err)
	}
	return buf.Bytes(), nil
}
