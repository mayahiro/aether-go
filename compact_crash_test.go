package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/dst"
)

func await[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for scheduled operation")
		var zero T
		return zero
	}
}
func mustPut(t testing.TB, db *DB, branch, key string, v []byte) Hash32 {
	t.Helper()
	h, err := db.Update(branch, func(tx WriteTx) error { return tx.Put([]byte(key), v) })
	requireOK(t, err)
	return h
}

func TestCompactNamespaceCrashes(t *testing.T) {
	points := []string{
		"compact-mark-read", "compact-mark", "compact-file-mid-log", "compact-file-before-truncate", "compact-file-mid-super-1", "compact-file-mid-super-2",
		"compact-file-before-sync", "compact-file-after-sync", "compact-verified", "compact-catchup", "compact-file-mid-super-3", "compact-file-mid-super-4", "replace-before-rename",
		"replace-after-rename", "replace-before-target-sync", "replace-after-target-sync", "replace-before-work-sync", "replace-after-work-sync",
		"compact-before-publish", "compact-after-publish",
		"work-before-cleanup", "work-after-unlink", "work-after-rmdir", "work-after-parent-sync", "work-after-record-remove", "success"}
	for seed := range 1024 {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			fs := dst.New(int64(seed))
			opts := &Options{FS: fs, Clock: &dst.Clock{Time: 1}}
			neighbor, err := Open("data.compact", opts)
			requireOK(t, err)
			mustPut(t, neighbor, "main", "foreign", []byte("retained"))
			requireOK(t, neighbor.Close())
			foreign := fs.Image("data.compact")
			db, err := Open("data", opts)
			requireOK(t, err)
			graph := historyModel{}
			rows := map[string][]byte{"stable": {1}}
			base := graph.record(rows, 1)
			if got := mustPut(t, db, "main", "stable", []byte{1}); got != base {
				t.Fatal("base")
			}
			requireOK(t, db.Branch("gone", "main"))
			oldRows := map[string][]byte{"stable": {1}, "blob": blobValue}
			deleted := graph.record(oldRows, 1, base)
			if got := mustPut(t, db, "gone", "blob", blobValue); got != deleted {
				t.Fatal("deleted hash")
			}
			requireOK(t, db.DeleteBranch("gone"))
			start, release := make(chan struct{}), make(chan struct{})
			point := points[seed%len(points)]
			mode := dst.Mode(seed / len(points) % 4)
			var trace []string
			var mu sync.Mutex
			var barriers, supers int
			barrier := "compact-mark"
			source := db.current.Load().store
			if point == "compact-mark-read" {
				barrier = "work-after-record-sync"
			}
			fs.Hook = func(p string) error {
				if p == barrier {
					barriers++
					if barriers == 1 {
						close(start)
						<-release
					}
				}
				if p == "compact-file-mid-super" {
					supers++
					p = fmt.Sprintf("%s-%d", p, supers)
				}
				if strings.Contains(p, "sync") || strings.Contains(p, "compact") || strings.Contains(p, "replace") {
					mu.Lock()
					trace = append(trace, p)
					mu.Unlock()
				}
				if p == point {
					fs.Crash(mode)
					return dst.ErrInjectedCrash
				}
				return nil
			}
			result := make(chan bool, 1)
			var compactErr error
			go func() {
				result <- stopped(func() { _, compactErr = db.Compact(context.Background(), RetentionPolicy{}) })
			}()
			await(t, start)
			makeBranch := func() { requireOK(t, db.BranchAt("restored", deleted)) }
			var head Hash32
			update := func() { head = mustPut(t, db, "main", "reused", blobValue) }
			if seed%2 == 0 {
				makeBranch()
				update()
			} else {
				update()
				makeBranch()
			}
			mainRows := map[string][]byte{"stable": {1}, "reused": blobValue}
			if want := graph.record(mainRows, 1, base); head != want {
				t.Fatal("acknowledged hash")
			}
			g := db.current.Load().store
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("seed=%d checkpoint=%s mode=%d last acknowledged head=%x gen=%d sync and operation trace=%v persisted=%v", seed, point, mode, head, g.Generation, trace, fs.Trace)
				}
			})
			if point == "compact-mark-read" {
				source.OnBorrow = func(h Hash32) error {
					if h == base {
						if err := fs.Hook(point); err != nil {
							panic(err)
						}
					}
					return nil
				}
			}
			close(release)
			crashed := await(t, result)
			if point == "success" {
				requireOK(t, compactErr)
				if crashed {
					t.Fatal("crash after success")
				}
				fs.Crash(mode)
			} else if !crashed {
				t.Fatalf("missed %s: %v", point, compactErr)
			}
			fs.Hook = nil
			reopened, err := Open("data", opts)
			requireOK(t, err)
			defer reopened.Close()
			gen := reopened.current.Load().store.Generation
			switch point {
			case "replace-after-rename", "replace-before-target-sync":
				if gen != g.Generation && gen != g.Generation+1 {
					t.Fatal("ambiguous", gen)
				}
			case "replace-after-target-sync", "replace-before-work-sync", "replace-after-work-sync", "compact-before-publish", "compact-after-publish", "work-before-cleanup", "work-after-unlink", "work-after-rmdir", "work-after-parent-sync", "work-after-record-remove", "success":
				if gen != g.Generation+1 {
					t.Fatal("durable name", gen)
				}
			default:
				if gen != g.Generation {
					t.Fatal("original name", gen)
				}
			}
			if reopened.current.Load().store.Refs != g.Refs {
				t.Fatal("refs after crash")
			}
			names, err := reopened.Branches()
			requireOK(t, err)
			if !slices.Equal(names, []string{"main", "restored"}) {
				t.Fatal(names)
			}
			for name, id := range map[string]Hash32{"main": head, "restored": deleted} {
				got, err := reopened.Head(name)
				requireOK(t, err)
				if got != id {
					t.Fatal(name, got, id)
				}
			}
			for h, v := range graph {
				s, err := reopened.SnapshotAt(h)
				requireOK(t, err)
				c, err := reopened.current.Load().store.Borrow(h)
				requireOK(t, err)
				if c.Len() != len(v.parents) {
					t.Fatal("parent count")
				}
				for i, p := range v.parents {
					if c.Parent(i) != p {
						t.Fatal("parent order")
					}
				}
				rows := orderedRows(v.rows)
				i := 0
				err = s.Scan(nil, nil, func(e Entry) bool {
					if i >= len(rows) || !sameRow(e, rows[i]) {
						t.Fatal("historic row", i)
					}
					i++
					return true
				})
				requireOK(t, err)
				requireOK(t, s.Close())
				if i != len(rows) {
					t.Fatal(i)
				}
			}
			if !slices.Equal(fs.Names(), []string{"data", "data.compact"}) || !bytes.Equal(foreign, fs.Image("data.compact")) {
				t.Fatal("namespace", fs.Names())
			}
		})
	}
}

func TestCompactUnknownAndConcurrentUnknownWrite(t *testing.T) {
	for _, duringWrite := range []bool{false, true} {
		fs := dst.New(3)
		opts := &Options{FS: fs}
		db, err := Open("data", opts)
		requireOK(t, err)
		h := mustPut(t, db, "main", "v", []byte{1})
		snap, err := db.SnapshotAt(h)
		requireOK(t, err)
		fail := errors.New("lost acknowledgement")
		wait, resume := make(chan struct{}), make(chan struct{})
		syncs := 0
		fs.Hook = func(p string) error {
			if duringWrite && p == "compact-verified" {
				close(wait)
				<-resume
			}
			if duringWrite && p == "after-sync" {
				syncs++
				if syncs == 2 {
					return fail
				}
			}
			if !duringWrite && p == "replace-after-rename" {
				return fail
			}
			return nil
		}
		done := make(chan error, 1)
		go func() { _, err := db.Compact(context.Background(), RetentionPolicy{}); done <- err }()
		want := h
		if duringWrite {
			await(t, wait)
			want, err = db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("new"), []byte{2}) })
			wantErr(t, err, ErrCommitUnknown)
			close(resume)
		}
		err = await(t, done)
		if duringWrite {
			wantErr(t, err, ErrNeedsRecovery)
		} else {
			wantErr(t, err, ErrCompactUnknown)
			wantErr(t, err, fail)
		}
		_, err = db.Head("main")
		wantErr(t, err, ErrNeedsRecovery)
		v, ok, err := snap.Get([]byte("v"))
		if !ok || err != nil || !bytes.Equal(v, []byte{1}) {
			t.Fatal(v, err)
		}
		requireOK(t, snap.Close())
		requireOK(t, db.Close())
		fs.Hook = nil
		db, err = Open("data", opts)
		requireOK(t, err)
		got, err := db.Head("main")
		if err != nil || got != want {
			t.Fatal(got, want, err)
		}
		if names := fs.Names(); !slices.Equal(names, []string{"data"}) {
			t.Fatal(names)
		}
		requireOK(t, db.Close())
	}
}
