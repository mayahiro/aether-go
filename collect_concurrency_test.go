package aether

import (
	"github.com/mayahiro/aether-go/internal/derived"
	"github.com/mayahiro/aether-go/internal/dst"
	"testing"
	"time"
)

func TestCompactCollectAllowsConcurrentUpdate(t *testing.T) {
	fs := dst.New(88)
	db := openNamed(t, fs, "db")
	old := mustPut(t, db, "main", "old", nil)
	h := mustPut(t, db, "main", "first", nil)
	disk := db.analytics.sidecar()
	disk.Put(derived.Key{1}, derived.Key(h), []byte("live"))
	disk.Put(derived.Key{2}, derived.Key(old), []byte("orphan"))
	pause, resume := make(chan struct{}), make(chan struct{})
	fs.Hook = func(p string) error {
		if p == "derived-work-before-record-sync" {
			close(pause)
			<-resume
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { _, e := db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 1}); done <- e }()
	select {
	case <-pause:
	case e := <-done:
		t.Fatal("collect skipped", e)
	case <-time.After(5 * time.Second):
		t.Fatal("collect timed out")
	}
	progress := make(chan error, 1)
	go func() {
		_, e := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("next"), nil) })
		if e == nil {
			e = db.RegisterSearchDefinition(SearchDefinition{TableID: 1})
		}
		progress <- e
	}()
	select {
	case e := <-progress:
		close(resume)
		if e != nil {
			t.Error(e)
		}
	case <-time.After(5 * time.Second):
		close(resume)
		t.Error("writer or analytics blocked")
	}
	requireOK(t, <-done)
	fs.Hook = nil
	if disk.Has(derived.Key{2}) || !disk.Has(derived.Key{1}) {
		t.Fatal("wrong live entries")
	}
}
