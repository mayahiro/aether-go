package aether

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/dst"
)

func submitBatch(db *DB, ctx context.Context, fn func(WriteTx) error) <-chan batchResult {
	ch := make(chan batchResult, 1)
	go func() {
		var res batchResult
		defer func() { res.panicValue = recover(); ch <- res }()
		res.hash, res.err = db.Batch(ctx, "main", fn)
	}()
	return ch
}

func awaitQueued(t *testing.T, db *DB, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		db.batches.mu.Lock()
		b := db.batches.branches["main"]
		ok := b != nil && len(b.pending) == n
		db.batches.mu.Unlock()
		if ok {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("batch queue did not reach", n)
}

func TestBatchPublication(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		const count = 16
		fs := dst.New(1)
		db, err := Open("main", &Options{FS: fs, MaxBatchSize: count, MaxBatchDelay: time.Hour})
		requireOK(t, err)
		var syncs, calls atomic.Int32
		fs.Hook = func(p string) error {
			if p == "before-sync" {
				syncs.Add(1)
			}
			if p == "mid-super" && unknown {
				return errors.New("interrupted")
			}
			return nil
		}
		var pending []<-chan batchResult
		for i := range count {
			pending = append(pending, submitBatch(db, t.Context(), func(tx WriteTx) error { calls.Add(1); return tx.Put(numberKey(i), nil) }))
		}
		var h Hash32
		for i, ch := range pending {
			r := await(t, ch)
			if i == 0 {
				h = r.hash
			}
			if r.hash != h || h == (Hash32{}) || errors.Is(r.err, ErrCommitUnknown) != unknown || !unknown && r.err != nil || r.panicValue != nil {
				t.Fatal(r)
			}
		}
		if calls.Load() != count {
			t.Fatal("replayed", calls.Load())
		}
		if !unknown {
			if syncs.Load() != 2 {
				t.Fatal("syncs", syncs.Load())
			}
			requireOK(t, db.View("main", func(s Snapshot) error {
				n, err := s.Count()
				if n != count {
					t.Fatal(n)
				}
				return err
			}))
		} else {
			_, err = db.Head("main")
			wantErr(t, err, ErrNeedsRecovery)
		}
		requireOK(t, db.Close())
	}
}

func TestBatchIsolationAndClose(t *testing.T) {
	for _, panics := range []bool{false, true} {
		db, err := Open("batch", &Options{FS: dst.New(1), MaxBatchSize: 2, MaxBatchDelay: time.Hour})
		requireOK(t, err)
		reached, resume := make(chan struct{}), make(chan struct{})
		var visits int
		good := submitBatch(db, t.Context(), func(tx WriteTx) error {
			visits++
			if visits == 2 {
				close(reached)
				<-resume
			}
			return tx.Put([]byte("ok"), nil)
		})
		awaitQueued(t, db, 1)
		failure := errors.New("callback failed")
		bad := submitBatch(db, t.Context(), func(tx WriteTx) error {
			if panics {
				panic(failure)
			}
			return failure
		})
		await(t, reached)
		closed := make(chan error, 1)
		go func() { closed <- db.Close() }()
		<-db.life.Done()
		select {
		case <-closed:
			t.Fatal("Close returned before retry")
		default:
		}
		close(resume)
		if r := await(t, good); r.err != nil || r.hash == (Hash32{}) || visits != 2 {
			t.Fatal(r, visits)
		}
		r := await(t, bad)
		if panics && r.panicValue != failure || !panics && r.err != failure || r.hash != (Hash32{}) {
			t.Fatal(r)
		}
		requireOK(t, await(t, closed))
	}
}

func TestBatchCancellation(t *testing.T) {
	db, err := Open("batch", &Options{FS: dst.New(3), MaxBatchSize: 1, MaxBatchDelay: time.Hour})
	requireOK(t, err)
	db.writer.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	var called atomic.Bool
	fn := func(WriteTx) error { called.Store(true); return nil }
	r := submitBatch(db, ctx, fn)
	awaitQueued(t, db, 1)
	cancel()
	wantErr(t, await(t, r).err, context.Canceled)
	r = submitBatch(db, t.Context(), fn)
	awaitQueued(t, db, 1)
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	wantErr(t, await(t, r).err, ErrClosed)
	db.writer.Unlock()
	requireOK(t, await(t, closed))
	if called.Load() {
		t.Fatal("ran withdrawn callback")
	}
}

func TestBatchSchemaIsolation(t *testing.T) {
	db, err := Open("db", &Options{FS: dst.New(1), FormatVersion: 2, MaxBatchSize: 2, MaxBatchDelay: time.Hour})
	requireOK(t, err)
	defer db.Close()
	schema := typedSchema()
	first := submitBatch(db, t.Context(), func(tx WriteTx) error { return tx.SetSchema(schema) })
	awaitQueued(t, db, 1)
	next := schema.Clone()
	next.Version++
	second := submitBatch(db, t.Context(), func(tx WriteTx) error { return tx.SetSchema(next) })
	a, b := await(t, first), await(t, second)
	if a.err != nil || b.err != nil || a.hash == b.hash {
		t.Fatal(a, b)
	}
	for i, h := range []Hash32{a.hash, b.hash} {
		s, err := db.SnapshotAt(h)
		requireOK(t, err)
		sc, err := s.Schema()
		requireOK(t, err)
		if sc.Version != schema.Version+uint32(i) {
			t.Fatal(sc.Version)
		}
		requireOK(t, s.Close())
	}
}

func BenchmarkWriteDurability(b *testing.B) {
	for _, tc := range []struct {
		name            string
		mode            Durability
		parallel, batch bool
	}{
		{"UpdateFull", DurabilityFull, false, false}, {"UpdateNormal", DurabilityNormal, false, false},
		{"ParallelUpdate", DurabilityFull, true, false}, {"ParallelBatch", DurabilityFull, true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, err := Open(filepath.Join(b.TempDir(), "db"), &Options{Durability: tc.mode, MaxBatchSize: 16})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			fn := func(tx WriteTx) error { return tx.Put([]byte("k"), []byte("v")) }
			op := func() {
				var err error
				if tc.batch {
					_, err = db.Batch(b.Context(), "main", fn)
				} else {
					_, err = db.Update("main", fn)
				}
				if err != nil {
					b.Error(err)
				}
			}
			if tc.parallel {
				b.SetParallelism(2)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						op()
					}
				})
				b.StopTimer()
			} else {
				for b.Loop() {
					op()
				}
			}
			g := db.current.Load().store.Generation
			if tc.mode == DurabilityFull {
				b.ReportMetric(float64(g-1)/float64(b.N), "commits/op")
			}
		})
	}
}
