package lancego

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// bucketFake is a service that keeps one registry per table, to see which table each
// partition was sent to.
type bucketFake struct {
	mu       sync.Mutex
	tables   map[string]map[string]PartitionInfo // table -> partition key -> registry entry
	versions map[string]int64
	batches  map[string]string // batch id -> table
	ops      []string          // "op table"
	failOn   string            // replace_partitions on this table is rejected
}

func newBucketFake() *bucketFake {
	return &bucketFake{tables: map[string]map[string]PartitionInfo{}, versions: map[string]int64{}, batches: map[string]string{}}
}

func (f *bucketFake) putObject(context.Context, string, string, string, []byte) error { return nil }

func (f *bucketFake) invoke(_ context.Context, _ string, payload []byte, _ bool) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var req struct {
		Op         string           `json:"op"`
		Table      string           `json:"table"`
		BatchID    string           `json:"batch_id"`
		Partitions []partitionWrite `json:"partitions"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, err
	}
	f.ops = append(f.ops, req.Op+" "+req.Table)
	fail := func(code string) ([]byte, error) {
		return json.Marshal(envelope{RequestID: "r", Error: &APIError{Code: code, Message: req.Table}})
	}
	var result any
	switch req.Op {
	case "create_table":
		var cr createTableRequest
		if err := json.Unmarshal(payload, &cr); err != nil {
			return nil, err
		}
		if cr.BucketOf == nil || cr.BucketOf.Table != "evaluaciones" || cr.BucketOf.Buckets != 100 || cr.BucketOf.BucketKey != "cartilla_id" {
			return nil, fmt.Errorf("create_table of %s: bucket_of = %+v", req.Table, cr.BucketOf)
		}
		_, exists := f.tables[req.Table]
		if !exists {
			f.tables[req.Table] = map[string]PartitionInfo{}
		}
		result = CreateTableResult{Created: !exists, Table: json.RawMessage(`{}`)}
	case "update_schema":
		result = UpdateSchemaResult{Changed: req.Table == "evaluaciones_07"}
	case "compact":
		out := CompactResult{More: req.Table == "evaluaciones_03", IndexesBuilt: []string{"cartilla_id_zonemap"}}
		out.FilesRemoved = 1
		out.Cleanup.OldVersionsRemoved = 2
		result = out
	case "list_partitions":
		registry, ok := f.tables[req.Table]
		if !ok {
			return fail("TABLE_NOT_FOUND")
		}
		parts := []PartitionInfo{}
		for _, p := range registry {
			parts = append(parts, p)
		}
		result = map[string]any{"partitions": parts}
	case "replace_partitions":
		registry, ok := f.tables[req.Table]
		if !ok {
			return fail("TABLE_NOT_FOUND")
		}
		if req.Table == f.failOn {
			return fail("SCHEMA_MISMATCH")
		}
		f.versions[req.Table]++
		f.batches[req.BatchID] = req.Table
		for _, p := range req.Partitions {
			if p.Rows == 0 {
				delete(registry, p.Key)
				continue
			}
			registry[p.Key] = PartitionInfo{Key: p.Key, Values: p.Values, Hash: p.Hash, Rows: int64(p.Rows), BatchID: req.BatchID}
		}
		result = BatchStatus{BatchID: req.BatchID, Status: BatchCommitted, Version: f.versions[req.Table]}
	case "get_batch":
		if f.batches[req.BatchID] != req.Table {
			return fail("BATCH_NOT_FOUND")
		}
		result = BatchStatus{BatchID: req.BatchID, Status: BatchCommitted, Version: f.versions[req.Table]}
	default:
		return nil, fmt.Errorf("unexpected op %s", req.Op)
	}
	raw, _ := json.Marshal(result)
	return json.Marshal(envelope{RequestID: "r", OK: true, Result: raw})
}

// count is how many requests of op were sent (to any table).
func (f *bucketFake) count(op string) int {
	n := 0
	for _, o := range f.ops {
		if strings.HasPrefix(o, op+" ") {
			n++
		}
	}
	return n
}

type Evaluacion struct {
	CartillaID int32   `lance:"cartilla_id"`
	Semana     int16   `lance:"semana"`
	Valor      float64 `lance:"valor"`
}

var evaluacionesDef = TableDef{Name: "evaluaciones", PartitionKeys: []string{"cartilla_id", "semana"}, Buckets: 100}

func bucketTable(t *testing.T) (*Table[Evaluacion], *bucketFake) {
	t.Helper()
	fake := newBucketFake()
	tbl, err := NewTable[Evaluacion](testClient(t, fake), evaluacionesDef)
	if err != nil {
		t.Fatal(err)
	}
	return tbl, fake
}

// evaluaciones has 2 weeks x 3 rows for each cartilla.
func evaluaciones(cartillas ...int32) []Evaluacion {
	var rows []Evaluacion
	for _, c := range cartillas {
		for i := range 6 {
			rows = append(rows, Evaluacion{CartillaID: c, Semana: int16(2601 + i%2), Valor: float64(i)})
		}
	}
	return rows
}

func TestBucketNamesAndRouting(t *testing.T) {
	tbl, _ := bucketTable(t)
	buckets := tbl.Buckets()
	if len(buckets) != 100 || buckets[0].Name() != "evaluaciones_00" || buckets[99].Name() != "evaluaciones_99" {
		t.Fatalf("buckets = %d, %s … %s", len(buckets), buckets[0].Name(), buckets[len(buckets)-1].Name())
	}
	if buckets[7].Buckets() != nil {
		t.Fatal("a bucket table has no buckets of its own")
	}
	// The same cartilla always goes to the same table, whatever Go integer type names it.
	for value, want := range map[any]string{int32(1234): "evaluaciones_34", 7: "evaluaciones_07", uint16(300): "evaluaciones_00", int64(-1): "evaluaciones_99"} {
		b, err := tbl.Bucket(value)
		if err != nil || b.Name() != want {
			t.Errorf("Bucket(%v) = %v, %v; want %s", value, b, err, want)
		}
	}
	if _, err := tbl.Bucket("1234"); err == nil {
		t.Error("a string is not a value of an integer bucket key")
	}
	// BucketName, without the row type, agrees with Bucket.
	for _, value := range []any{int32(1234), 7, uint16(300), int64(-1), int32(17008)} {
		b, _ := tbl.Bucket(value)
		if name, err := BucketName("evaluaciones", 100, value); err != nil || name != b.Name() {
			t.Errorf("BucketName(%v) = %q, %v; want %s", value, name, err, b.Name())
		}
	}
	if name, _ := BucketName("t", 8, "PE-0042"); name != "t_"+strconv.Itoa(bucketIndex("PE-0042", 8)) {
		t.Errorf("BucketName of a string = %q", name)
	}
	for _, bad := range []struct {
		n int
		v any
	}{{100, 1.5}, {100, nil}, {1, 3}, {MaxBuckets + 1, 3}} {
		if _, err := BucketName("t", bad.n, bad.v); err == nil {
			t.Errorf("BucketName(%d, %v) should fail", bad.n, bad.v)
		}
	}

	// A table without buckets is its own bucket.
	plain, _ := testTable(t)
	if b, _ := plain.Bucket(1); b != plain || plain.Buckets() != nil {
		t.Error("a plain table should return itself")
	}
}

func TestBucketDefValidation(t *testing.T) {
	c := testClient(t, newBucketFake())
	for name, def := range map[string]TableDef{
		"no partition keys":     {Name: "e", Buckets: 10},
		"one bucket":            {Name: "e", PartitionKeys: []string{"cartilla_id"}, Buckets: 1},
		"too many":              {Name: "e", PartitionKeys: []string{"cartilla_id"}, Buckets: MaxBuckets + 1},
		"key not a partition":   {Name: "e", PartitionKeys: []string{"cartilla_id"}, Buckets: 10, BucketKey: "semana"},
		"bucket key, no count":  {Name: "e", PartitionKeys: []string{"cartilla_id"}, BucketKey: "cartilla_id"},
		"bucket name too long":  {Name: strings.Repeat("e", 62), PartitionKeys: []string{"cartilla_id"}, Buckets: 10},
		"float is not a bucket": {Name: "e", PartitionKeys: []string{"cartilla_id"}, Buckets: 10, BucketKey: "valor"},
	} {
		if _, err := NewTable[Evaluacion](c, def); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// The second partition key can pick the bucket, and 10 buckets are named _0 … _9.
	tbl, err := NewTable[Evaluacion](c, TableDef{Name: "e", PartitionKeys: []string{"cartilla_id", "semana"}, Buckets: 10, BucketKey: "semana"})
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := tbl.Bucket(2613); b.Name() != "e_3" {
		t.Errorf("bucket = %s", b.Name())
	}
}

func TestBucketedSaveWritesEachBucketOnItsOwn(t *testing.T) {
	tbl, fake := bucketTable(t)
	ctx := context.Background()

	created, err := tbl.Create(ctx, CreateOptions{IfNotExists: true})
	if err != nil || !created.Created || len(fake.tables) != 100 {
		t.Fatalf("Create = %+v, %v (%d tables)", created, err, len(fake.tables))
	}
	if again, err := tbl.Create(ctx, CreateOptions{IfNotExists: true}); err != nil || again.Created {
		t.Fatalf("second Create = %+v, %v", again, err)
	}

	// Cartillas 5 and 105 share bucket 05; 1234 is alone in 34.
	res, err := tbl.Save(ctx, evaluaciones(5, 105, 1234), SaveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Sent != 6 || res.Unchanged != 0 || len(res.Batches) != 2 {
		t.Fatalf("save = %+v", res)
	}
	if got := len(fake.tables["evaluaciones_05"]); got != 4 {
		t.Errorf("evaluaciones_05 has %d partitions, want 4", got)
	}
	if got := len(fake.tables["evaluaciones_34"]); got != 2 {
		t.Errorf("evaluaciones_34 has %d partitions, want 2", got)
	}
	// Only the two buckets with rows were touched: 2 registries read, 2 commits.
	if fake.count("list_partitions") != 2 || fake.count("replace_partitions") != 2 {
		t.Errorf("ops = %v", fake.ops[200:])
	}
	want := map[string]int64{"evaluaciones_05": 1, "evaluaciones_34": 1}
	if !reflect.DeepEqual(res.Versions(), want) {
		t.Errorf("Versions = %v, want %v", res.Versions(), want)
	}
	// A batch ID names its bucket, so the status is found through the bucketed table.
	for _, b := range res.Batches {
		st, err := tbl.Wait(ctx, b.BatchID)
		if err != nil || st.Status != BatchCommitted || st.Table != b.Table {
			t.Errorf("Wait(%s) = %+v, %v", b.BatchID, st, err)
		}
	}
	if _, err := tbl.Batch(ctx, "20261021T120000Z-1a2b3c4d5e6f"); err == nil {
		t.Error("a batch ID without a bucket was accepted")
	}

	// Saving again sends nothing; changing one cartilla sends only its bucket.
	if res, err = tbl.Save(ctx, evaluaciones(5, 105, 1234), SaveOptions{}); err != nil || res.Sent != 0 || res.Unchanged != 6 {
		t.Fatalf("unchanged save = %+v, %v", res, err)
	}
	rows := evaluaciones(5, 105, 1234)
	rows[len(rows)-1].Valor = 99 // cartilla 1234, week 2602
	before := fake.count("replace_partitions")
	if res, err = tbl.Save(ctx, rows, SaveOptions{}); err != nil || res.Sent != 1 || res.Unchanged != 5 {
		t.Fatalf("changed save = %+v, %v", res, err)
	}
	if fake.count("replace_partitions") != before+1 || res.Batches[0].Table != "evaluaciones_34" {
		t.Errorf("the change went to %+v", res.Batches)
	}

	all, err := tbl.Partitions(ctx)
	if err != nil || len(all) != 6 {
		t.Fatalf("Partitions = %d, %v", len(all), err)
	}

	// Deleting routes each partition to its bucket.
	if _, err := tbl.DeletePartitions(ctx, []any{5, 2601}, []any{1234, 2601}); err != nil {
		t.Fatal(err)
	}
	if len(fake.tables["evaluaciones_05"]) != 3 || len(fake.tables["evaluaciones_34"]) != 1 {
		t.Errorf("after delete: %d and %d partitions", len(fake.tables["evaluaciones_05"]), len(fake.tables["evaluaciones_34"]))
	}
}

func TestBucketedSaveKeepsWhatOtherBucketsSaved(t *testing.T) {
	tbl, fake := bucketTable(t)
	ctx := context.Background()
	if _, err := tbl.Create(ctx, CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	fake.failOn = "evaluaciones_34"
	res, err := tbl.Save(ctx, evaluaciones(5, 1234), SaveOptions{})
	if err == nil || !strings.Contains(err.Error(), "evaluaciones_34") || !strings.Contains(err.Error(), "SCHEMA_MISMATCH") {
		t.Fatalf("err = %v", err)
	}
	if len(fake.tables["evaluaciones_05"]) != 2 || len(fake.tables["evaluaciones_34"]) != 0 {
		t.Errorf("bucket 05 should be saved and 34 not: %d, %d", len(fake.tables["evaluaciones_05"]), len(fake.tables["evaluaciones_34"]))
	}
	// As in a plain table, the result lists what was committed; the failure is in the error.
	if res.Sent != 4 || len(res.Batches) != 1 || res.Batches[0].Table != "evaluaciones_05" || res.Batches[0].Status != BatchCommitted {
		t.Errorf("save = %+v", res)
	}
}

func TestBucketedTableOps(t *testing.T) {
	tbl, fake := bucketTable(t)
	ctx := context.Background()

	up, err := tbl.UpdateSchema(ctx)
	if err != nil || !up.Changed || fake.count("update_schema") != 100 {
		t.Fatalf("UpdateSchema = %+v, %v (%d requests)", up, err, fake.count("update_schema"))
	}
	c, err := tbl.Compact(ctx, CompactOptions{})
	if err != nil || fake.count("compact") != 100 {
		t.Fatalf("Compact = %+v, %v", c, err)
	}
	if c.FilesRemoved != 100 || c.Cleanup.OldVersionsRemoved != 200 || !c.More || !slices.Equal(c.IndexesBuilt, []string{"cartilla_id_zonemap"}) {
		t.Errorf("Compact = %+v", c)
	}
	// One table only: these point at Buckets().
	if _, err := tbl.Info(ctx, false); err == nil {
		t.Error("Info on a bucketed table")
	}
	if _, err := tbl.Describe(ctx); err == nil {
		t.Error("Describe on a bucketed table")
	}
	if _, err := tbl.Stage(ctx, evaluaciones(1), InsertOptions{}); err == nil {
		t.Error("Stage on a bucketed table")
	}
}

func TestBucketIndexIsStable(t *testing.T) {
	// These decide where the rows already written are: they must never change.
	for value, want := range map[any]int{int64(0): 0, int64(1234): 34, int64(-1): 99, int64(-100): 0, uint64(1899): 99, "PE-0042": 59, "": 61} {
		if got := bucketIndex(value, 100); got != want {
			t.Errorf("bucketIndex(%v) = %d, want %d", value, got, want)
		}
	}
}
