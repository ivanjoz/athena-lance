package lancego

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// The rows of one partition written in parts end like Save of them in one call: one request,
// one commit, the same hash in the registry; and saving them again is skipped.
func TestPartitionWriterSavesLikeSave(t *testing.T) {
	ctx := context.Background()
	var part []Venta
	for _, v := range ventas() {
		if v.FilialID == 1 && v.Fecha == "2026-10-01" {
			part = append(part, v)
		}
	}

	whole, wholeFake := testTable(t)
	if _, err := whole.Save(ctx, part, SaveOptions{}); err != nil {
		t.Fatal(err)
	}

	tbl, fake := testTable(t)
	w, err := tbl.NewPartitionWriter()
	if err != nil {
		t.Fatal(err)
	}
	for i := range part { // one row at a time: the writer keeps none of them
		if err := w.Write(part[i : i+1]); err != nil {
			t.Fatal(err)
		}
		part[i] = Venta{}
	}
	if w.Rows() != len(part) || w.Key() != "filial_id=1/fecha=2026-10-01" || w.Table() != tbl {
		t.Fatalf("rows %d, key %q, table %v", w.Rows(), w.Key(), w.Table())
	}
	res, err := w.Save(ctx, SaveOptions{RecordsUpdated: map[int64]int64{1010: 77}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Sent != 1 || len(res.Batches) != 1 || res.Batches[0].Status != BatchCommitted || len(fake.requests) != 1 || w.Bytes() == 0 {
		t.Fatalf("save = %+v, %d requests", res, len(fake.requests))
	}
	got, want := fake.registry[w.Key()], wholeFake.registry[w.Key()]
	if got.Hash != want.Hash || got.Rows != want.Rows || got.ID != want.ID || got.RecordsUpdated != 77 {
		t.Fatalf("registry = %+v, Save wrote %+v", got, want)
	}

	// The same rows again: the hash matches the registry, nothing is sent.
	again, _ := tbl.NewPartitionWriter()
	for _, v := range ventas() {
		if v.FilialID == 1 && v.Fecha == "2026-10-01" {
			again.Write([]Venta{v})
		}
	}
	if res, err := again.Save(ctx, SaveOptions{}); err != nil || res.Unchanged != 1 || len(fake.requests) != 1 {
		t.Fatalf("second save = %+v, %v (%d requests)", res, err, len(fake.requests))
	}
}

// Rows of another partition are an error, and the writer stays failed.
func TestPartitionWriterRejectsAnotherPartition(t *testing.T) {
	tbl, fake := testTable(t)
	w, _ := tbl.NewPartitionWriter()
	rows := ventas()
	if err := w.Write(rows[:1]); err != nil {
		t.Fatal(err)
	}
	err := w.Write(rows[1:2])
	if err == nil || !strings.Contains(err.Error(), "PartitionWriter of filial_id=1/fecha=2026-10-01") {
		t.Fatalf("err = %v", err)
	}
	if _, err := w.Save(context.Background(), SaveOptions{}); err == nil || len(fake.requests) != 0 {
		t.Fatalf("a failed writer saved: %v", err)
	}
}

// A failed Save can be repeated with the same file; an empty writer saves nothing.
func TestPartitionWriterRetriesAndEmpty(t *testing.T) {
	ctx := context.Background()
	tbl, fake := testTable(t)
	w, _ := tbl.NewPartitionWriter()
	if res, err := w.Save(ctx, SaveOptions{}); err != nil || res.Sent != 0 || len(fake.requests) != 0 {
		t.Fatalf("empty save = %+v, %v", res, err)
	}

	w, _ = tbl.NewPartitionWriter()
	w.Write(ventas()[:1])
	fake.failNext = true
	if _, err := w.Save(ctx, SaveOptions{Force: true}); !errors.Is(err, ErrBatchFailed) {
		t.Fatalf("first save err = %v", err)
	}
	if res, err := w.Save(ctx, SaveOptions{Force: true}); err != nil || res.Sent != 1 {
		t.Fatalf("retry = %+v, %v", res, err)
	}
	if len(fake.requests) != 2 || fake.requests[0].Source.URIs[0] == fake.requests[1].Source.URIs[0] {
		t.Fatalf("requests = %+v", fake.requests)
	}
	w.Abort()
	if err := w.Write(ventas()[:1]); err == nil {
		t.Error("Write after Abort should fail")
	}
}

// With Buckets the partition goes to its bucket table, like Save.
func TestPartitionWriterGoesToTheBucket(t *testing.T) {
	tbl, fake := bucketTable(t)
	b, _ := tbl.Bucket(int32(1234))
	if _, err := b.Create(context.Background(), CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	w, err := tbl.NewPartitionWriter()
	if err != nil {
		t.Fatal(err)
	}
	var rows []Evaluacion
	for _, r := range evaluaciones(1234) {
		if r.Semana == 2601 {
			rows = append(rows, r)
		}
	}
	if err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	res, err := w.Save(context.Background(), SaveOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if w.Table().Name() != "evaluaciones_34" || res.Batches[0].Table != "evaluaciones_34" ||
		!strings.HasSuffix(res.Batches[0].BatchID, "-b34") {
		t.Fatalf("table %s, batches %+v", w.Table().Name(), res.Batches)
	}
	if len(fake.tables) != 1 {
		t.Errorf("%d tables touched", len(fake.tables))
	}
}

func TestPartitionWriterNeedsDefaultHash(t *testing.T) {
	tbl, _ := testTable(t)
	tbl.HashFunc = func([]Venta) uint64 { return 1 }
	if _, err := tbl.NewPartitionWriter(); err == nil {
		t.Error("a table with HashFunc should be refused")
	}
}
