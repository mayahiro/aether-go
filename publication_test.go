package aether

import (
	"context"
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

type countedCandidate struct {
	File
	closes int
}

func (f *countedCandidate) Close() error { f.closes++; return f.File.Close() }

type countedWork struct {
	CompactWork
	candidate *countedCandidate
}

func (w countedWork) Candidate() File { return w.candidate }

type countCompact struct {
	CompactFS
	candidate *countedCandidate
}

func (f *countCompact) BeginCompact(file File) (CompactWork, error) {
	w, e := f.CompactFS.BeginCompact(file)
	if e != nil {
		return nil, e
	}
	f.candidate = &countedCandidate{File: w.Candidate()}
	return countedWork{w, f.candidate}, nil
}
func TestPublicationPanicOwnership(t *testing.T) {
	for _, point := range []string{"before-publish", "after-second-sync", "compact-before-publish", "replace-after-rename", "replace-before-rename"} {
		t.Run(point, func(t *testing.T) {
			fs := dst.New(8)
			db := openNamed(t, fs, "db")
			h := mustPut(t, db, "main", "k", blobValue)
			snap, e := db.SnapshotAt(h)
			requireOK(t, e)
			owner := &countCompact{CompactFS: db.compactFS}
			db.compactFS = owner
			syncs := 0
			fs.Hook = func(name string) error {
				if name == "after-sync" {
					syncs++
					if syncs == 2 {
						name = "after-second-sync"
					}
				}
				if name == point {
					return dst.ErrInjectedCrash
				}
				return nil
			}
			if !stopped(func() {
				if point == "before-publish" || point == "after-second-sync" {
					_, _ = db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("v"), blobValue) })
				} else {
					_, _ = db.Compact(t.Context(), RetentionPolicy{})
				}
			}) {
				t.Fatal("checkpoint")
			}
			fs.Hook = nil
			_, e = db.Update("main", func(WriteTx) error { return nil })
			wantErr(t, e, ErrNeedsRecovery)
			if _, ok, e := snap.Get([]byte("k")); !ok || e != nil {
				t.Fatal(ok, e)
			}
			if owner.candidate != nil && (owner.candidate.closes != 0 || db.uncertain != owner.candidate) {
				t.Fatal("candidate ownership")
			}
			requireOK(t, db.Close())
			requireOK(t, snap.Close())
			if owner.candidate != nil && owner.candidate.closes != 1 || fs.Maps != fs.Unmaps {
				t.Fatal(owner.candidate, fs.Maps, fs.Unmaps)
			}
		})
	}
}
func TestStageFinalizationOnce(t *testing.T) {
	f := newCacheFixture(t)
	s := &storage.Stage{Base: f.db.current.Load().store}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := s.FinalizeMetadataContext(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if s.FinalizeMetadata() == nil {
		t.Fatal("finalized twice after interruption")
	}
}
