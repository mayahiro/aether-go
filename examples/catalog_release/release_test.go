package catalogrelease

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/dst"
)

type route func(*http.Request) (*http.Response, error)

func (f route) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func store(t *testing.T, bucket *dst.GCSBucket, intercept func(*http.Request) error) *GCS {
	t.Helper()
	client := &http.Client{Transport: route(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "storage.googleapis.com" || r.URL.Scheme != "https" || r.Header.Get("Authorization") != "Bearer release" {
			return nil, errors.New("release routing")
		}
		if intercept != nil {
			if err := intercept(r); err != nil {
				return nil, err
			}
		}
		w := httptest.NewRecorder()
		bucket.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	s, err := NewGCS("bucket", func(context.Context) (string, error) { return "release", nil }, client)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func writer(t *testing.T) *a.DB {
	t.Helper()
	db, err := a.Open(filepath.Join(t.TempDir(), "writer"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func publish(t *testing.T, s *GCS, db *a.DB, remote a.Remote, data string) Manifest {
	t.Helper()
	m, err := s.Publish(t.Context(), db, remote, t.TempDir(), []Item{{"a", "one", []byte(data)}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestAtomicReleaseAndWriterRace(t *testing.T) {
	b := dst.NewGCSBucket("bucket", "")
	remote := dst.NewRemote()
	db := writer(t)
	ctx := t.Context()
	s := store(t, b, nil)
	first := publish(t, s, db, remote, "first")
	for _, suffix := range []string{".aether", ".cidx"} {
		broken := store(t, b, func(r *http.Request) error {
			if r.Method == "POST" && strings.HasSuffix(r.URL.Query().Get("name"), suffix) {
				return io.ErrUnexpectedEOF
			}
			return nil
		})
		_, err := broken.Publish(ctx, db, remote, t.TempDir(), []Item{{"a", "one", []byte("bad")}})
		if err == nil {
			t.Fatal("accepted partial upload")
		}
		m, err := s.manifest(ctx)
		if err != nil || m != first {
			t.Fatal(m, err)
		}
		var reader MemoryCatalog
		if err = reader.Reload(ctx, s, t.TempDir()); err != nil {
			t.Fatal(err)
		}
		if item, ok := reader.Lookup("a"); !ok || string(item.Data) != "first" {
			t.Fatal(item, ok)
		}
	}
	ready, resume := make(chan struct{}), make(chan struct{})
	stale := store(t, b, func(r *http.Request) error {
		if r.Method == "POST" && r.URL.Query().Get("name") == manifestName {
			close(ready)
			select {
			case <-resume:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		return nil
	})
	work := t.TempDir()
	cancelCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := stale.Publish(cancelCtx, db, remote, work, []Item{{"a", "one", []byte("stale")}})
		done <- err
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatal(err)
	case <-cancelCtx.Done():
		t.Fatal(cancelCtx.Err())
	}
	newer := publish(t, s, writer(t), remote, "new")
	close(resume)
	if err := <-done; !errors.Is(err, status(412)) {
		t.Fatal(err)
	}
	m, err := s.manifest(ctx)
	if err != nil || m != newer {
		t.Fatal(m, err)
	}
}

func TestImmutableRetryAndManifestNames(t *testing.T) {
	s := store(t, dst.NewGCSBucket("bucket", ""), nil)
	ctx := t.Context()
	create := func(p string) (string, error) { return s.immutable(ctx, "releases/test.aether", strings.NewReader(p)) }
	g, err := create("contents")
	if err != nil {
		t.Fatal(err)
	}
	if gen, err := create("contents"); err != nil || gen != g {
		t.Fatal(gen, err)
	}
	if _, err = create("different"); err == nil {
		t.Fatal("reused different bytes")
	}
	h := a.Hash32{1}
	name := "releases/" + h.String() + ".aether"
	for _, m := range []Manifest{{Commit: h.String(), DBObject: "../../other", DBGeneration: "1"}, {Commit: h.String(), DBObject: name, DBGeneration: "0"}, {Commit: h.String(), DBObject: name, DBGeneration: "1", IndexGeneration: "1"}} {
		if m.validate() == nil {
			t.Fatal(m)
		}
	}
}

func TestUniqueSwapAndCatalogLifetimes(t *testing.T) {
	ctx := t.Context()
	remote := dst.NewRemote()
	db := writer(t)
	s := store(t, dst.NewGCSBucket("bucket", ""), nil)
	work := t.TempDir()
	root := t.TempDir()
	rows := []Item{{"a", "one", bytes.Repeat([]byte("a"), 3000)}, {"b", "two", []byte("b")}}
	if _, err := s.Publish(ctx, db, remote, work, rows); err != nil {
		t.Fatal(err)
	}
	var memory MemoryCatalog
	if err := memory.Reload(ctx, s, root); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(root)
	if err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
	rows[0].SKU = "two"
	rows[1].SKU = "one"
	_, err = s.Publish(ctx, db, remote, work, rows[:1])
	var violation *a.UniqueViolationError
	if !errors.As(err, &violation) || string(violation.ExistingKey) != "b" {
		t.Fatal(err)
	}
	var disk DiskCatalog
	defer disk.Close()
	if err = disk.Reload(ctx, s, root); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"download", "pull"} {
		old := disk.current.Load().dir
		pinned, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- disk.View(func(snap a.Snapshot) error {
				table, err := snap.Table(1)
				if err != nil {
					return err
				}
				row, ok, err := table.Get([]byte("a"))
				if err != nil || !ok {
					return errors.New("old row absent")
				}
				borrowed, _, err := row.Bytes(1)
				if err != nil {
					return err
				}
				want := bytes.Clone(borrowed)
				close(pinned)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if !bytes.Equal(borrowed, want) {
					return errors.New("borrowed row changed")
				}
				again, ok, err := table.Get([]byte("a"))
				if err != nil || !ok {
					return errors.New("old view expired")
				}
				v, _, err := again.Bytes(1)
				if !bytes.Equal(v, want) {
					return errors.New("old view advanced")
				}
				return err
			})
		}()
		select {
		case <-pinned:
		case err := <-done:
			t.Fatal(err)
		}
		rows[0].Data = []byte(method)
		if _, err = s.Publish(ctx, db, remote, work, rows); err != nil {
			close(release)
			t.Fatal(err)
		}
		if method == "download" {
			err = disk.Reload(ctx, s, root)
		} else {
			err = disk.Pull(ctx, s, remote, root)
		}
		if err != nil {
			close(release)
			t.Fatal(err)
		}
		if _, err = os.Stat(filepath.Join(old, dbFile)); err != nil {
			close(release)
			t.Fatal(err)
		}
		close(release)
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(old); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("retired directory", err)
		}
		err = disk.View(func(snap a.Snapshot) error {
			table, e := snap.Table(1)
			if e != nil {
				return e
			}
			row, ok, e := table.Get([]byte("a"))
			if e != nil || !ok {
				return errors.New("new row absent")
			}
			got, e := owned([]byte("a"), row)
			if got.SKU != "two" || string(got.Data) != method {
				return errors.New("wrong new value")
			}
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	first, _ := memory.Lookup("a")
	if first.SKU != "one" || len(first.Data) != 3000 {
		t.Fatal("stale owned copy lost")
	}
	first.Data[0] = 'x'
	second, _ := memory.Lookup("a")
	if second.Data[0] != 'a' {
		t.Fatal("mutable shared memory index")
	}
	if err = memory.Reload(ctx, s, root); err != nil {
		t.Fatal(err)
	}
	item, _ := memory.Lookup("a")
	if item.SKU != "two" || string(item.Data) != "pull" {
		t.Fatal(item)
	}
}

type afterPublish struct {
	a.Remote
	after func()
}

func (r afterPublish) CompareAndSwapRef(ctx context.Context, b string, u a.RefUpdate) (a.RefState, error) {
	res, err := r.Remote.CompareAndSwapRef(ctx, b, u)
	if err == nil {
		r.after()
	}
	return res, err
}

func TestConcurrentLocalUpdateBeforeExport(t *testing.T) {
	db := writer(t)
	remote := dst.NewRemote()
	var uploads atomic.Int32
	s := store(t, dst.NewGCSBucket("bucket", ""), func(r *http.Request) error {
		if r.Method == "POST" {
			uploads.Add(1)
		}
		return nil
	})
	r := afterPublish{remote, func() {
		_, err := db.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("unpublished"), nil) })
		if err != nil {
			t.Error(err)
		}
	}}
	_, err := s.Publish(t.Context(), db, r, t.TempDir(), []Item{{"a", "one", []byte("v")}})
	if err == nil || uploads.Load() != 0 {
		t.Fatal("published a different export", err, uploads.Load())
	}
}

func TestDeltaOnlyInstallsPublishedRelease(t *testing.T) {
	ctx := t.Context()
	db := writer(t)
	remote := dst.NewRemote()
	bucket := dst.NewGCSBucket("bucket", "")
	s := store(t, bucket, nil)
	first := publish(t, s, db, remote, "first")
	root := t.TempDir()
	var disk DiskCatalog
	defer disk.Close()
	if err := disk.Reload(ctx, s, root); err != nil {
		t.Fatal(err)
	}
	broken := store(t, bucket, func(r *http.Request) error {
		if r.Method == "POST" && r.URL.Query().Get("name") == manifestName {
			return io.ErrUnexpectedEOF
		}
		return nil
	})
	failed := func() {
		t.Helper()
		if _, err := broken.Publish(ctx, db, remote, root, []Item{{"a", "one", []byte("unpublished")}}); err == nil {
			t.Fatal("manifest unexpectedly published")
		}
	}
	failed()
	if err := disk.Pull(ctx, s, remote, root); err != nil {
		t.Fatal(err)
	}
	publish(t, s, db, remote, "second")
	failed()
	if err := disk.Pull(ctx, s, remote, root); err == nil {
		t.Fatal("delta installed an unpublished descendant")
	}
	if err := disk.View(func(snap a.Snapshot) error {
		if snap.CommitHash().String() != first.Commit {
			return errors.New("unpublished snapshot served")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
