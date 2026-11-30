package aether

import (
	"bytes"
	"errors"
	"github.com/mayahiro/aether-go/internal/dst"
	"testing"
)

func TestOverlayScanAndRetainedGeneration(t *testing.T) {
	db := openTest(t, dst.New(3))
	head, err := db.Update("main", func(tx WriteTx) error {
		for _, k := range []string{"b", "d", "f"} {
			if err := tx.Put([]byte(k), []byte(k)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	held, err := db.SnapshotAt(head)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	old := db.current.Load()
	root, err := old.root(head)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.SnapshotAt(root)
	wantErr(t, err, ErrCommitNotFound)
	wantErr(t, db.BranchAt("invalid", root), ErrCommitNotFound)
	_, err = db.Update("main", func(tx WriteTx) error {
		for _, k := range []string{"a", "c", "d", "e", "g"} {
			if err := tx.Put([]byte(k), []byte("new")); err != nil {
				return err
			}
		}
		for _, k := range []string{"b", "e", "missing"} {
			if err := tx.Delete([]byte(k)); err != nil {
				return err
			}
		}
		n, err := tx.Count()
		if err != nil || n != 5 {
			t.Fatal(n, err)
		}
		var got []byte
		err = tx.Scan([]byte("b"), []byte("g"), func(e Entry) bool {
			if e.Key[0] != 'f' && !bytes.Equal(e.Value, []byte("new")) {
				t.Fatal(e)
			}
			got = append(got, e.Key...)
			return true
		})
		if err != nil || string(got) != "cdf" {
			t.Fatal(got, err)
		}
		count := 0
		for _, err := range ScanSeq(tx, nil, nil) {
			if err != nil {
				t.Fatal(err)
			}
			count++
			if count == 2 {
				break
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if db.retain(old) || old.refs.Load() != 1 {
		t.Fatal("stale retained generation accepted")
	}
	if n, err := held.Count(); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	failure := errors.New("read failure")
	g := db.current.Load()
	g.store.OnBorrow = func(Hash32) error { return failure }
	_, err = db.SnapshotAt(head)
	wantErr(t, err, failure)
}
