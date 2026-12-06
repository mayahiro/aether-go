package aether

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func indexBenchDB(b testing.TB, n int) (*DB, Schema) {
	b.Helper()
	db := openNamed(b, dst.New(71), "indexbench")
	s := secondarySchema(FieldUint64)
	_, err := db.Update("main", func(tx WriteTx) error {
		if err := tx.SetSchema(s); err != nil {
			return err
		}
		c, err := tx.Table(1)
		if err != nil {
			return err
		}
		for i := range n {
			if err := c.Put(numberKey(i), RecordBuilder{Values: []any{uint64(i)}}); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(b, err)
	return db, s
}
func noIndexWrites(c WriteCollection) (current, previous func()) {
	pk := []byte("pk")
	builder := RecordBuilder{Values: []any{uint64(1)}}
	return func() {
			if err := c.Put(pk, builder); err != nil {
				panic(err)
			}
			if err := c.Delete(pk); err != nil {
				panic(err)
			}
		}, func() {
			var buf [MaxKeyBytes]byte
			raw, err := builder.Encode(c.definition())
			if err != nil {
				panic(err)
			}
			k := primary(buf[:0], 1, pk)
			if err := c.tx.rows.putOwned(k, raw); err != nil {
				panic(err)
			}
			if err := c.tx.rows.Delete(k); err != nil {
				panic(err)
			}
		}
}
func TestNoIndexWriteCost(t *testing.T) {
	db, _ := indexBenchDB(t, 32)
	_, err := db.Update("main", func(tx WriteTx) error {
		c, _ := tx.Table(1)
		actual, old := noIndexWrites(c)
		actual()
		reads := 0
		c.tx.base.OnBorrow = func(Hash32) error { reads++; return nil }
		defer func() { c.tx.base.OnBorrow = nil }()
		got := testing.AllocsPerRun(100, actual)
		want := testing.AllocsPerRun(100, old)
		if reads != 0 || got != want {
			t.Fatalf("got %g allocations, baseline %g, Borrows %d", got, want, reads)
		}
		return nil
	})
	requireOK(t, err)
}
func BenchmarkSecondaryNoIndexWrite(b *testing.B) {
	db, _ := indexBenchDB(b, 32)
	for _, mode := range []string{"baseline", "collection"} {
		b.Run(mode, func(b *testing.B) {
			_, err := db.Update("main", func(tx WriteTx) error {
				c, _ := tx.Table(1)
				actual, old := noIndexWrites(c)
				actual()
				op := actual
				if mode == "baseline" {
					op = old
				}
				reads := 0
				c.tx.base.OnBorrow = func(Hash32) error { reads++; return nil }
				defer func() { c.tx.base.OnBorrow = nil }()
				b.ReportAllocs()
				for b.Loop() {
					op()
				}
				b.ReportMetric(float64(reads)/float64(b.N), "Borrow/op")
				return nil
			})
			requireOK(b, err)
		})
	}
}
func BenchmarkSecondaryNoIndexMerge(b *testing.B) {
	db, s := indexBenchDB(b, 2)
	h, _ := db.Head("main")
	requireOK(b, db.Branch("other", "main"))
	roots := [3]Hash32{h}
	for i, branch := range []string{"main", "other"} {
		head, err := db.Update(branch, func(tx WriteTx) error { return putIndexed(tx, branch, uint64(i+2)) })
		requireOK(b, err)
		roots[i+1] = head
	}
	store := db.current.Load().store
	for i, h := range roots {
		v, err := store.Borrow(h)
		requireOK(b, err)
		roots[i] = v.TableRoot()
	}
	baseReads := 0
	for _, path := range []string{"baseline", "collection"} {
		b.Run(path, func(b *testing.B) {
			reads := 0
			store.OnBorrow = func(Hash32) error { reads++; return nil }
			defer func() { store.OnBorrow = nil }()
			for b.Loop() {
				stage := &storage.Stage{Base: store}
				var err error
				if path == "baseline" {
					_, err = mergeTrees(stage, roots[0], roots[1], roots[2], ResolveAbort)
				} else {
					_, err = mergeTableIndexes(stage, roots, [3]*Schema{&s, &s, &s}, &s, ResolveAbort)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			per := reads / b.N
			b.ReportMetric(float64(per), "Borrow/op")
			if path == "baseline" {
				baseReads = per
			} else if baseReads != 0 && per != baseReads+3 {
				b.Fatalf("expected one merge plus three definition probes, got %d vs %d", per, baseReads)
			}
		})
	}
}
func sampleHeap(b *testing.B) func() {
	runtime.GC()
	var start runtime.MemStats
	runtime.ReadMemStats(&start)
	done := make(chan struct{})
	peak := make(chan uint64)
	go func() {
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		var high uint64
		sample := func() { var m runtime.MemStats; runtime.ReadMemStats(&m); high = max(high, m.HeapAlloc) }
		for {
			select {
			case <-ticker.C:
				sample()
			case <-done:
				sample()
				peak <- high
				return
			}
		}
	}()
	return func() {
		close(done)
		high := <-peak
		b.ReportMetric(float64(max(start.HeapAlloc, high)-start.HeapAlloc), "peak-heap-B")
	}
}
func BenchmarkSecondaryHeap(b *testing.B) {
	const n = 4096
	db, s := indexBenchDB(b, n)
	d := secondaryDef(1, true, false)
	defs := []IndexDefinition{d}
	b.Run("backfill", func(b *testing.B) {
		done := sampleHeap(b)
		defer done()
		b.ReportAllocs()
		abort := errors.New("discard backfill")
		for b.Loop() {
			_, err := db.Update("main", func(tx WriteTx) error {
				if err := EnsureIndexes(tx, defs); err != nil {
					return err
				}
				return abort
			})
			if err != abort {
				b.Fatal(err)
			}
		}
		b.ReportMetric(n, "rows/op")
	})
	_, err := MigrateSchemaWithIndexes(b.Context(), db, "main", []Schema{s}, defs)
	requireOK(b, err)
	b.Run("read", func(b *testing.B) {
		requireOK(b, db.View("main", func(snapshot Snapshot) error {
			q := BindIndex[string](snapshot, &s.Tables[0], d, keyView)
			done := sampleHeap(b)
			defer done()
			b.ReportAllocs()
			for b.Loop() {
				count := 0
				for _, e := range q.Iter() {
					if e != nil {
						return e
					}
					count++
				}
				if count != n {
					b.Fatal(count)
				}
			}
			b.ReportMetric(n, "rows/op")
			return nil
		}))
	})
}
