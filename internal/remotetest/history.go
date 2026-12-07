// Package remotetest exercises the same history and closure invariants across object stores.
package remotetest

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/storage"
)

// Requests counts the operations on one content address.
type Requests struct{ Probe, Read, Write int }

// Fixture supplies a remote, an isolated metered client, and a corruption hook.
type Fixture struct {
	Remote  a.Remote
	Meter   func() (a.Remote, func(a.Hash32) Requests)
	Corrupt func(a.Hash32)
}

// Writer opens a real database and closes it after the test.
func Writer(t *testing.T) (*a.DB, string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "db")
	db, err := a.Open(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db, p
}

// Update commits a fixture transaction.
func Update(t *testing.T, db *a.DB, branch string, fn func(a.WriteTx) error) a.Hash32 {
	t.Helper()
	h, err := db.Update(branch, fn)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func leafAt(t *testing.T, o *storage.Observation, root a.Hash32, key []byte) (a.Hash32, chunk.View, int) {
	t.Helper()
	for {
		v, err := o.Lookup(root)
		if err != nil {
			t.Fatal(err)
		}
		i := v.LowerBound(key)
		if i == v.Len() {
			t.Fatal("missing key", string(key))
		}
		if v.Kind() == chunk.Leaf {
			if !bytes.Equal(v.Key(i), key) {
				t.Fatal("wrong key", string(v.Key(i)))
			}
			return root, v, i
		}
		root = v.Item(i).Hash
	}
}

// DelayedMerge checks transfer pruning, proof reuse and detection of a damaged orphan.
func DelayedMerge(t *testing.T, setup func(*testing.T) Fixture) {
	for _, op := range []string{"push", "sync", "corrupt-orphan"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			fixture := setup(t)
			r := fixture.Remote
			peer, peerPath := Writer(t)
			local, localPath := Writer(t)
			key := func(i int) []byte { return []byte(fmt.Sprintf("row/%04d", i)) }
			parent := Update(t, peer, "main", func(tx a.WriteTx) error { return tx.Put([]byte("prior"), nil) })
			value := bytes.Repeat([]byte("old blob"), 400)
			c0 := Update(t, peer, "main", func(tx a.WriteTx) error {
				for i := range 800 {
					v := bytes.Repeat([]byte{byte(i)}, 100)
					if i == 25 {
						v = value
					}
					if err := tx.Put(key(i), v); err != nil {
						return err
					}
				}
				return nil
			})
			if _, err := peer.Push(ctx, r, "main", a.SyncOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := local.Pull(ctx, r, "main", a.SyncOptions{}); err != nil {
				t.Fatal(err)
			}
			type sample struct{ leaf, blobLeaf, blob a.Hash32 }
			sampleAt := func(p string, head a.Hash32) (sample, []byte) {
				t.Helper()
				o, err := storage.Observe(ctx, p)
				if err != nil {
					t.Fatal(err)
				}
				defer o.Close()
				v, err := o.Lookup(head)
				if err != nil {
					t.Fatal(err)
				}
				leaf, _, _ := leafAt(t, o, v.Root(), key(650))
				bh, raw, i := leafAt(t, o, v.Root(), key(25))
				if raw.Len() < 2 || leaf == bh || leaf == v.Root() {
					t.Fatal("expected separate leaves and a neighbor")
				}
				return sample{leaf, bh, raw.Item(i).Hash}, bytes.Clone(raw.Key((i + 1) % raw.Len()))
			}
			old, neighbor := sampleAt(peerPath, c0)
			l1 := Update(t, local, "main", func(tx a.WriteTx) error { return tx.Put(neighbor, []byte("local neighbor")) })
			ours, _ := sampleAt(localPath, l1)
			var ck a.Hash32
			for i := range 14 {
				ck = Update(t, peer, "main", func(tx a.WriteTx) error {
					if i == 0 {
						if err := tx.Put(key(25), []byte("new inline")); err != nil {
							return err
						}
						if err := tx.Put(key(650), []byte("changed leaf")); err != nil {
							return err
						}
					}
					return tx.Put([]byte("tick"), []byte{byte(i)})
				})
			}
			theirs, _ := sampleAt(peerPath, ck)
			if ours.leaf != old.leaf || ours.blob != old.blob || ours.blobLeaf == old.blobLeaf ||
				theirs.leaf == old.leaf || theirs.blob == old.blob || old.blob != a.Hash32(blake3.Sum256(chunk.EncodeBlob(value))) {
				t.Fatal("history does not exercise both subtree and blob pruning", old, ours, theirs)
			}
			if _, err := peer.Push(ctx, r, "main", a.SyncOptions{}); err != nil {
				t.Fatal(err)
			}
			if op == "corrupt-orphan" {
				o, err := storage.Observe(ctx, localPath)
				if err != nil {
					t.Fatal(err)
				}
				view, err := o.Lookup(l1)
				if err == nil {
					err = r.PutChunk(ctx, l1, view)
				}
				o.Close()
				if err != nil {
					t.Fatal(err)
				}
				fixture.Corrupt(l1)
			}
			meter, counts := fixture.Meter()
			send := local.Push
			if op == "sync" {
				send = local.Sync
			}
			result, err := send(ctx, meter, "main", a.SyncOptions{})
			if op == "corrupt-orphan" {
				state, readErr := r.GetRef(ctx, "main")
				if !errors.Is(err, a.ErrCorruptChunk) || readErr != nil || state.Commit == nil || *state.Commit != ck ||
					counts(l1).Probe == 0 || counts(l1).Read == 0 || counts(l1).Write != 0 {
					t.Fatal(err, readErr, state, counts(l1))
				}
				return
			}
			if err != nil || result.Remote.Commit == nil || *result.Remote.Commit != result.LocalHead || result.LocalHead == ck || result.LocalHead == l1 {
				t.Fatal(result, err)
			}
			for name, h := range map[string]a.Hash32{"leaf": old.leaf, "blob": old.blob, "base": c0, "parent": parent} {
				if counts(h) != (Requests{}) {
					t.Fatal(name, h, counts(h))
				}
				t.Logf("%s %s probe=0 write=0 read=0", name, h)
			}
			if counts(l1).Probe == 0 || counts(l1).Write == 0 {
				t.Fatal("missing new commit requests", counts(l1))
			}
		})
	}
}
