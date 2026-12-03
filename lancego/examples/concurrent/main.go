// Example and end-to-end check: several writers save DIFFERENT partitions of one table at the
// same time, with and without buckets.
//
//	go run ./examples/concurrent -writers 6            # one table, a partition lock per writer
//	go run ./examples/concurrent -writers 6 -buckets 4 # the same over <table>_0 … <table>_3
//	go run ./examples/concurrent -drop [-buckets 4]    # delete the test table(s)
//
// Each writer owns one cartilla (two partitions: cartilla_id + semana). It checks that every
// writer committed, that each cartilla has exactly its rows (none lost, none duplicated) and
// that no file is left without index.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/ivanjoz/athena-lance/lancego"
	"github.com/ivanjoz/athena-lance/lancego/examples/exconfig"
)

type Evaluacion struct {
	CartillaID int32   `lance:"cartilla_id,index=zonemap"`
	Semana     int16   `lance:"semana,index=zonemap"`
	Linea      int32   `lance:"linea"`
	Valor      float64 `lance:"valor"`
}

const rowsPerWeek = 500

// rowsOf is the two weeks of one cartilla; round changes the values, so every round rewrites them.
func rowsOf(cartilla int32, round int) []Evaluacion {
	rows := make([]Evaluacion, 0, 2*rowsPerWeek)
	for _, semana := range []int16{2601, 2602} {
		for i := range rowsPerWeek {
			rows = append(rows, Evaluacion{CartillaID: cartilla, Semana: semana, Linea: int32(i), Valor: float64(round*1000 + i)})
		}
	}
	return rows
}

func keys(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func main() {
	name := flag.String("table", "zz_prueba_concurrencia", "test table (created if missing)")
	writers := flag.Int("writers", 6, "concurrent writers, one cartilla each")
	buckets := flag.Int("buckets", 0, "TableDef.Buckets (0 = one table)")
	rounds := flag.Int("rounds", 2, "times every writer saves (the 2nd replaces what the 1st wrote)")
	drop := flag.Bool("drop", false, "delete the test table(s) and exit")
	flag.Parse()
	ctx := context.Background()

	cfg, err := exconfig.Load()
	if err != nil {
		log.Fatal(err)
	}
	cfg.BucketParallelism = 16
	client, err := lancego.New(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	table, err := lancego.NewTable[Evaluacion](client, lancego.TableDef{
		Name: *name, PartitionKeys: []string{"cartilla_id", "semana"}, SortKey: []string{"linea"}, Buckets: *buckets,
	})
	if err != nil {
		log.Fatal(err)
	}
	// The physical tables: the bucket tables, or the table itself.
	physical := table.Buckets()
	if physical == nil {
		physical = []*lancego.Table[Evaluacion]{table}
	}

	if *drop {
		// The registration of the bucketed table first, so readers never see it without buckets.
		if table.Buckets() != nil {
			physical = append([]*lancego.Table[Evaluacion]{table}, physical...)
		}
		for _, t := range physical {
			res, err := client.DropTable(ctx, t.Name())
			var apiErr *lancego.APIError
			switch {
			case errors.As(err, &apiErr) && apiErr.Code == "TABLE_NOT_FOUND":
			case err != nil:
				log.Fatalf("drop %s: %v", t.Name(), err)
			default:
				fmt.Printf("dropped %s (%d files)\n", t.Name(), res.FilesDeleted)
			}
		}
		return
	}

	started := time.Now()
	if _, err := table.Create(ctx, lancego.CreateOptions{IfNotExists: true}); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("create (%d tables): %s\n", len(physical), time.Since(started).Round(time.Millisecond))

	versions := map[string]int64{}
	for round := 1; round <= *rounds; round++ {
		started = time.Now()
		var wg sync.WaitGroup
		var mu sync.Mutex
		failed := 0
		for w := range *writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cartilla := int32(1000 + w)
				t0 := time.Now()
				res, err := table.Save(ctx, rowsOf(cartilla, round), lancego.SaveOptions{})
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failed++
					fmt.Printf("  cartilla %d: FAILED after %s: %v\n", cartilla, time.Since(t0).Round(time.Millisecond), err)
					return
				}
				for t, v := range res.Versions() {
					versions[t] = max(versions[t], v)
				}
				fmt.Printf("  cartilla %d: %d partitions in %s, versions %v\n", cartilla, res.Sent, time.Since(t0).Round(time.Millisecond), res.Versions())
			}()
		}
		wg.Wait()
		fmt.Printf("round %d: %d writers in %s, %d failed\n", round, *writers, time.Since(started).Round(time.Millisecond), failed)
		if failed > 0 {
			log.Fatal("some writers failed")
		}
	}

	// Every cartilla must have exactly its rows, with the values of the last round.
	type count struct {
		N     int64   `lance:"n"`
		Menor float64 `lance:"menor"`
	}
	bad := 0
	for w := range *writers {
		cartilla := int32(1000 + w)
		// The table's own name: with buckets the service reads only the bucket of this cartilla.
		b, _ := table.Bucket(cartilla)
		sql := fmt.Sprintf("SELECT count(*) AS n, min(valor) AS menor FROM %s WHERE cartilla_id = %d", table.Name(), cartilla)
		res, err := client.Query(ctx, sql, lancego.QueryOptions{CacheSeconds: lancego.CacheOff, MinVersions: versions})
		if err != nil {
			log.Fatal(err)
		}
		got, err := lancego.DecodeRows[count](res)
		if err != nil {
			log.Fatal(err)
		}
		if read := keys(res.Stats.DatasetVersions); *buckets > 0 && (len(read) != 1 || read[0] != b.Name()) {
			bad++
			fmt.Printf("  cartilla %d: read %v, want only %s  <-- WRONG\n", cartilla, read, b.Name())
		}
		if got[0].N != 2*rowsPerWeek || got[0].Menor != float64(*rounds*1000) {
			bad++
			fmt.Printf("  cartilla %d in %s: %d rows, min valor %v  <-- WRONG\n", cartilla, b.Name(), got[0].N, got[0].Menor)
		}
	}
	// The whole table, by its name, whatever the buckets.
	all, err := client.Query(ctx, "SELECT count(*) AS n, min(valor) AS menor FROM "+table.Name(), lancego.QueryOptions{CacheSeconds: lancego.CacheOff})
	if err != nil {
		log.Fatal(err)
	}
	total, err := lancego.DecodeRows[count](all)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("SELECT count(*) FROM %s: %d rows, read %d tables\n", table.Name(), total[0].N, len(all.Stats.DatasetVersions))
	if total[0].N != int64(*writers*2*rowsPerWeek) {
		bad++
	}
	for _, t := range physical {
		info, err := t.Info(ctx, false)
		if err != nil {
			log.Fatal(err)
		}
		unindexed := 0
		for _, ix := range info.Indexes.Built {
			unindexed += ix.FragmentsUnindexed
		}
		fmt.Printf("%s: version %d, %d rows, %d files, %d partitions registered, %d files unindexed, missing indexes %v\n",
			t.Name(), info.Version, info.Rows, info.Files.Fragments, info.Registry.Partitions, unindexed, info.Indexes.Missing)
		if unindexed > 0 || len(info.Indexes.Missing) > 0 && info.Rows > 0 {
			bad++
		}
	}
	if bad > 0 {
		log.Fatalf("%d checks failed", bad)
	}
	fmt.Printf("OK: %d cartillas with %d rows each, nothing lost or duplicated\n", *writers, 2*rowsPerWeek)
}
