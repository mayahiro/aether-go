package aether

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	db, err := Open("db", &Options{FS: dst.New(1), MaxBatchSize: 2, MaxBatchDelay: time.Hour})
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

func TestBatchRetriesUseOnlyIndividualResults(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		fs := dst.New(2)
		db, err := Open("db", &Options{FS: fs, MaxBatchSize: 2, MaxBatchDelay: time.Hour})
		requireOK(t, err)
		if unknown {
			fs.Hook = func(point string) error {
				if point == "mid-super" {
					return errors.New("interrupted publication")
				}
				return nil
			}
		}
		var firstCalls, secondCalls int
		first := submitBatch(db, t.Context(), func(tx WriteTx) error {
			firstCalls++
			if firstCalls == 1 {
				return tx.Put([]byte("transient"), nil)
			}
			return tx.Put([]byte("first"), nil)
		})
		awaitQueued(t, db, 1)
		second := submitBatch(db, t.Context(), func(tx WriteTx) error {
			secondCalls++
			_, present, err := tx.Get([]byte("transient"))
			if err != nil {
				return err
			}
			if present {
				panic("uncommitted value")
			}
			return tx.Put([]byte("second"), nil)
		})
		a, b := await(t, first), await(t, second)
		if firstCalls != 2 || a.hash == (Hash32{}) || b.panicValue != nil {
			t.Fatal(a, b, firstCalls)
		}
		if unknown {
			wantErr(t, a.err, ErrCommitUnknown)
			wantErr(t, b.err, ErrNeedsRecovery)
			if secondCalls != 1 {
				t.Fatal("replayed after unknown", secondCalls)
			}
		} else {
			requireOK(t, a.err)
			requireOK(t, b.err)
			if secondCalls != 2 || b.hash == (Hash32{}) || b.hash == a.hash {
				t.Fatal(a, b, secondCalls)
			}
		}
		requireOK(t, db.Close())
	}
}

func TestSingleBatchRunsOnce(t *testing.T) {
	db, err := Open("db", &Options{FS: dst.New(2), MaxBatchSize: 1})
	requireOK(t, err)
	defer db.Close()
	failure := errors.New("callback")
	for _, panics := range []bool{false, true} {
		n := 0
		r := await(t, submitBatch(db, t.Context(), func(tx WriteTx) error {
			n++
			if e := tx.Put(nil, nil); e != nil {
				return e
			}
			if panics {
				panic(failure)
			}
			return failure
		}))
		if n != 1 || r.hash != (Hash32{}) || panics && r.panicValue != failure || !panics && r.err != failure {
			t.Fatal(n, r)
		}
	}
	if h, err := db.Head("main"); err != nil || h != (Hash32{}) {
		t.Fatal(h, err)
	}
}

func TestBatchPanicNil(t *testing.T) {
	if os.Getenv("AETHER_BATCH_PANICNIL") != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBatchPanicNil$")
		cmd.Env = append(os.Environ(), "AETHER_BATCH_PANICNIL=1", "GODEBUG=panicnil=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
		return
	}
	db, err := Open("db", &Options{FS: dst.New(1), MaxBatchSize: 1})
	requireOK(t, err)
	defer db.Close()
	calls := 0
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Errorf("unexpected panic: %v", p)
			}
		}()
		_, _ = db.Batch(t.Context(), "main", func(tx WriteTx) error {
			calls++
			if err := tx.Put(nil, nil); err != nil {
				return err
			}
			panic(nil)
		})
		t.Error("Batch returned from panic(nil)")
	}()
	if h, err := db.Head("main"); h != (Hash32{}) || err != nil || calls != 1 {
		t.Fatal(h, err, calls)
	}
}

func TestBatchGoexitWithClose(t *testing.T) {
	for _, phase := range []string{"combined", "individual"} {
		t.Run(phase, func(t *testing.T) {
			fs := dst.New(3)
			db, err := Open("db", &Options{FS: fs, MaxBatchSize: 3, MaxBatchDelay: time.Hour})
			requireOK(t, err)
			started, resume, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
			increment := func(key string) func(WriteTx) error {
				return func(tx WriteTx) error {
					v, ok, err := tx.Get([]byte(key))
					if err != nil {
						return err
					}
					n := byte(1)
					if ok {
						n += v[0]
					}
					return tx.Put([]byte(key), []byte{n})
				}
			}
			first := submitBatch(db, t.Context(), increment("A"))
			awaitQueued(t, db, 1)
			go func() {
				defer close(exited)
				count := 0
				_, _ = db.Batch(t.Context(), "main", func(tx WriteTx) error {
					count++
					if err := increment("B")(tx); err != nil {
						return err
					}
					if phase == "individual" && count == 1 {
						return errors.New("retry")
					}
					close(started)
					<-resume
					runtime.Goexit()
					return nil
				})
				t.Error("caller returned after Goexit")
			}()
			awaitQueued(t, db, 2)
			last := submitBatch(db, t.Context(), increment("C"))
			await(t, started)
			closed := make(chan error, 1)
			go func() { closed <- db.Close() }()
			await(t, db.life.Done())
			close(resume)
			await(t, exited)
			a, c := await(t, first), await(t, last)
			if a.err != nil || c.err != nil || a.hash == (Hash32{}) || c.hash == (Hash32{}) || a.hash == c.hash {
				t.Fatal(a, c)
			}
			requireOK(t, await(t, closed))
			db, err = Open("db", &Options{FS: fs})
			requireOK(t, err)
			defer db.Close()
			if db.current.Load().store.Generation != 3 {
				t.Fatal("duplicate publication")
			}
			requireOK(t, db.View("main", func(s Snapshot) error {
				for _, key := range []string{"A", "B", "C"} {
					v, ok, err := s.Get([]byte(key))
					if err != nil || ok != (key != "B") || ok && (len(v) != 1 || v[0] != 1) {
						t.Fatal(key, v, ok, err)
					}
				}
				return nil
			}))
		})
	}
}

func TestBatchWithdrawAroundWriterWait(t *testing.T) {
	for _, phase := range []string{"before", "after"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db, err := Open("db", &Options{FS: dst.New(1)})
				requireOK(t, err)
				c := &batchCall{ctx: t.Context(), done: make(chan struct{}), fn: func(WriteTx) error { t.Error("withdrawn callback ran"); return nil }}
				b := &branchBatch{pending: []*batchCall{c}, ready: make(chan struct{}, 1)}
				db.batches.branches = map[string]*branchBatch{"main": b}
				db.writer.Lock()
				if phase == "before" && !db.batches.withdraw(b, c) {
					t.Fatal("withdraw")
				}
				done := make(chan struct{})
				db.batches.workers.Add(1)
				go func() { db.drainBatch("main", b, nil); close(done) }()
				synctest.Wait()
				if phase == "after" {
					if !db.batches.withdraw(b, c) {
						t.Fatal("withdraw during writer wait")
					}
					select {
					case <-done:
						t.Fatal("worker finished before unlock")
					default:
					}
				} else {
					select {
					case <-done:
					default:
						t.Fatal("empty worker waited for writer")
					}
				}
				db.writer.Unlock()
				<-done
				if db.current.Load().store.Generation != 1 {
					t.Fatal("empty publication")
				}
				requireOK(t, db.Close())
			})
		})
	}
}
