package derived

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/dst"
)

func TestCollectBoundedSync(t *testing.T) {
	for _, n := range []int{0, 1, 64} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			fs := dst.New(99)
			main, _ := fs.OpenOwned("db")
			defer main.Close()
			s := Open(fs, "db", main)
			defer s.Close()
			for i := range n {
				s.Put(Key{byte(i)}, Key{1}, []byte{byte(i)})
			}
			s.Put(Key{255}, Key{2}, []byte("dead"))
			syncs := 0
			fs.Hook = func(p string) error {
				if p == "compact-file-before-sync" || p == "derived-before-sync" {
					syncs++
				}
				return nil
			}
			s.Collect(func(k Key) bool { return k == (Key{1}) })
			fs.Hook = nil
			if syncs != 1 || s.Has(Key{255}) || len(s.entries) != n {
				t.Fatalf("live=%d syncs=%d entries=%d", n, syncs, len(s.entries))
			}
			for i := range n {
				if v := s.Get(Key{byte(i)}); len(v) != 1 || v[0] != byte(i) {
					t.Fatal(i, v)
				}
			}
		})
	}
}
func TestCollectRacingPublication(t *testing.T) {
	for _, op := range []string{"put", "close", "rebind"} {
		t.Run(op, func(t *testing.T) {
			fs := dst.New(8)
			main, _ := fs.OpenOwned("db")
			defer main.Close()
			s := Open(fs, "db", main)
			defer s.Close()
			s.Put(Key{1}, Key{1}, []byte("original"))
			started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			fs.Hook = func(p string) error {
				if p == "compact-file-before-sync" {
					close(started)
					<-release
				}
				return nil
			}
			go func() { defer close(done); s.Collect(func(Key) bool { return false }) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("collect never reached candidate sync")
			}
			switch op {
			case "put":
				s.Put(Key{2}, Key{2}, []byte("new"))
			case "close":
				s.Close()
			case "rebind":
				s.Rebind(main)
			}
			close(release)
			<-done
			fs.Hook = nil
			if op != "close" && !s.Has(Key{1}) {
				t.Fatal("published stale directory")
			}
			if op == "put" && !s.Has(Key{2}) {
				t.Fatal("lost concurrent write")
			}
		})
	}
}
func TestCollectInterruption(t *testing.T) {
	for _, point := range []string{"compact-file-mid-log", "compact-file-before-sync", "derived-replace-before-rename", "derived-replace-after-rename"} {
		fs := dst.New(101)
		f, _ := fs.OpenOwned("data")
		f.Sync()
		s := Open(fs, "data", f)
		s.Put(Key{1}, Key{1}, []byte("live"))
		s.Put(Key{2}, Key{2}, []byte("dead"))
		hit := false
		fs.Hook = func(p string) error {
			if p == point {
				hit = true
				return errors.New("interrupt")
			}
			return nil
		}
		s.Collect(func(k Key) bool { return k == (Key{1}) })
		fs.Hook = nil
		s.Close()
		f.Close()
		fs.Crash(dst.Full)
		f, e := fs.OpenOwned("data")
		if e != nil {
			t.Fatal(e)
		}
		s = Open(fs, "data", f)
		if !hit || s == nil || string(s.Get(Key{1})) != "live" {
			t.Fatal(point, hit, s)
		}
		s.Close()
		f.Close()
	}
}
