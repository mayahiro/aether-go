package aether

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestRetainedHistory(t *testing.T) {
	for _, tc := range []struct {
		count int
		age   time.Duration
		now   int64
		kept  int
	}{
		{1, 0, 100, 1}, {2, 0, 100, 2}, {5, 0, 100, 5}, {0, 10, 100, 3}, {2, 10, 100, 3}, {5, 10, 100, 5}, {0, 10, math.MinInt64, 6},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			clock := &dst.Clock{}
			db, err := Open("db", &Options{FS: dst.New(1), Clock: clock})
			requireOK(t, err)
			defer db.Close()
			var commits []Hash32
			for i, ts := range []int64{99, 94, 2, 90, 95, 97} {
				clock.Time = ts
				commits = append(commits, mustPut(t, db, "main", "key", []byte{byte(i)}))
			}
			snap, err := db.SnapshotAt(commits[0])
			requireOK(t, err)
			defer snap.Close()
			clock.Time = tc.now
			_, err = db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: tc.count, KeepDuration: tc.age})
			requireOK(t, err)
			for i, h := range commits {
				s, err := db.SnapshotAt(h)
				if len(commits)-i > tc.kept {
					wantErr(t, err, ErrCommitNotFound)
				} else {
					requireOK(t, err)
					requireOK(t, s.Close())
				}
			}
			v, ok, err := snap.Get([]byte("key"))
			if !ok || err != nil || !bytes.Equal(v, []byte{0}) {
				t.Fatal(v, ok, err)
			}
		})
	}
}

func TestRetentionMissingParent(t *testing.T) {
	r := dst.NewRemote()
	src := openNamed(t, dst.New(1), "source")
	old := mustPut(t, src, "main", "old", nil)
	head := mustPut(t, src, "main", "new", nil)
	_, err := src.Push(t.Context(), r, "main", SyncOptions{})
	requireOK(t, err)
	for _, p := range []RetentionPolicy{{KeepLastCommits: 1}, {KeepLastCommits: 2}, {KeepDuration: 1}, {KeepLastCommits: 1, KeepDuration: 1}} {
		db := openNamed(t, dst.New(2), "target")
		_, err := db.Pull(t.Context(), r, "main", SyncOptions{Mode: SyncPartial})
		requireOK(t, err)
		_, err = db.Compact(t.Context(), p)
		requireOK(t, err)
		meta := db.current.Load().store.Meta
		edge := chunk.Edge{Owner: head, Role: chunk.ParentRole}
		cut := p.KeepLastCommits == 1 && p.KeepDuration == 0
		if meta.Cut(edge, old) != cut || meta.Missing(edge, old) == cut {
			t.Fatal(p, meta.Flags())
		}
	}
}

func TestAutoRetentionUnsupportedFSDoesNotCreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	_, err := Open(path, &Options{FS: basicFS{storage.OSFS{}}, AutoCompact: AutoCompactOptions{Enabled: true, Policy: RetentionPolicy{KeepLastCommits: 1}}})
	wantErr(t, err, ErrCompactUnsupported)
	_, err = os.Stat(path)
	wantErr(t, err, os.ErrNotExist)
}

func TestRetentionPendingCandidate(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	r := dst.NewRemote()
	mustPut(t, db, "main", "base", nil)
	requireOK(t, db.Branch("work", "main"))
	h := mustPut(t, db, "work", "candidate", nil)
	r.AfterCAS = func() error {
		r.Before = func(string) error { return ErrRemoteUnavailable }
		return ErrRemoteUnavailable
	}
	_, err := db.Push(t.Context(), r, "work", SyncOptions{MaxRetries: 1})
	var unknown *SyncOutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	mustPut(t, db, "work", "later", nil)
	err = db.DeleteBranch("work")
	wantErr(t, err, ErrSyncOutcomeUnknown)
	var pending *SyncOutcomeUnknownError
	if !errors.As(err, &pending) || pending.Version != unknown.Version {
		t.Fatal(err)
	}
	_, err = db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	s, err := db.SnapshotAt(h)
	requireOK(t, err)
	requireOK(t, s.Close())
}

func TestAutoRetention(t *testing.T) {
	fs := dst.New(2)
	db := openNamed(t, fs, "db")
	old := mustPut(t, db, "main", "small", nil)
	requireOK(t, db.Close())
	done := make(chan error, 1)
	opts := &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: true, Policy: RetentionPolicy{KeepLastCommits: 1}, GrowthFactor: 1.01, MinFileSize: 1, OnComplete: func(_ CompactStats, e error) { done <- e }}}
	db, err := Open("db", opts)
	requireOK(t, err)
	defer db.Close()
	mustPut(t, db, "main", "big", bytes.Repeat([]byte("x"), 9000))
	requireOK(t, await(t, done))
	_, err = db.SnapshotAt(old)
	wantErr(t, err, ErrCommitNotFound)
}

func TestRetentionCatchupKeepsCutoff(t *testing.T) {
	fs := dst.New(1)
	clock := &dst.Clock{Time: 89}
	db, err := Open("db", &Options{FS: fs, Clock: clock})
	requireOK(t, err)
	defer db.Close()
	before := mustPut(t, db, "main", "before", nil)
	clock.Time = 95
	during := mustPut(t, db, "main", "during", nil)
	clock.Time = 99
	mustPut(t, db, "main", "head", nil)
	clock.Time = 100
	copied, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fs.Hook = func(point string) error {
		if point == "compact-verified" {
			once.Do(func() { close(copied); <-resume })
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { _, err := db.Compact(t.Context(), RetentionPolicy{KeepDuration: 10}); done <- err }()
	await(t, copied)
	clock.Time = 1000
	mustPut(t, db, "main", "concurrent", nil)
	close(resume)
	requireOK(t, await(t, done))
	_, err = db.SnapshotAt(before)
	wantErr(t, err, ErrCommitNotFound)
	s, err := db.SnapshotAt(during)
	requireOK(t, err)
	requireOK(t, s.Close())
}

func TestRetentionAcrossMergeParents(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	old := mustPut(t, db, "main", "base", nil)
	requireOK(t, db.Branch("side", "main"))
	left := mustPut(t, db, "main", "left", nil)
	right := mustPut(t, db, "side", "right", nil)
	h, err := db.Merge("main", "side")
	requireOK(t, err)
	requireOK(t, db.DeleteBranch("side"))
	_, err = db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 2})
	requireOK(t, err)
	for _, hash := range []Hash32{h, left, right} {
		sn, err := db.SnapshotAt(hash)
		requireOK(t, err)
		requireOK(t, sn.Close())
	}
	_, err = db.SnapshotAt(old)
	wantErr(t, err, ErrCommitNotFound)
}
