package s3remote

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/storage"
)

type chunkRequests map[a.Hash32]map[string]int

func meteredBucketClient(t *testing.T, cfg Config) (*Client, chunkRequests) {
	t.Helper()
	base := cfg.HTTPClient.Transport
	counts := make(chunkRequests)
	var mu sync.Mutex
	cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/chunks/") {
			h, err := a.ParseHash32(path.Base(r.URL.Path))
			if err != nil {
				return nil, err
			}
			mu.Lock()
			if counts[h] == nil {
				counts[h] = make(map[string]int)
			}
			counts[h][r.Method]++
			mu.Unlock()
		}
		return base.RoundTrip(r)
	})}
	return bucketClient(t, cfg), counts
}

func historyWriter(t *testing.T) (*a.DB, string) {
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

func updateWriter(t *testing.T, db *a.DB, branch string, fn func(a.WriteTx) error) a.Hash32 {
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

func TestDelayedMergeChunkRequests(t *testing.T) {
	for _, op := range []string{"push", "sync", "corrupt-orphan"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			bucket := newTestBucket(t)
			r := bucketClient(t, bucket.config)
			peer, peerPath := historyWriter(t)
			local, localPath := historyWriter(t)
			key := func(i int) []byte { return []byte(fmt.Sprintf("row/%04d", i)) }
			parent := updateWriter(t, peer, "main", func(tx a.WriteTx) error { return tx.Put([]byte("prior"), nil) })
			value := bytes.Repeat([]byte("old blob"), 400)
			c0 := updateWriter(t, peer, "main", func(tx a.WriteTx) error {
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
			l1 := updateWriter(t, local, "main", func(tx a.WriteTx) error { return tx.Put(neighbor, []byte("local neighbor")) })
			ours, _ := sampleAt(localPath, l1)
			var ck a.Hash32
			for i := range 14 {
				ck = updateWriter(t, peer, "main", func(tx a.WriteTx) error {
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
				bucket.objects[bucket.chunkPath(t, l1)].p[0] ^= 1
			}
			meter, counts := meteredBucketClient(t, bucket.config)
			send := local.Push
			if op == "sync" {
				send = local.Sync
			}
			result, err := send(ctx, meter, "main", a.SyncOptions{})
			if op == "corrupt-orphan" {
				state, readErr := r.GetRef(ctx, "main")
				if !errors.Is(err, a.ErrCorruptChunk) || readErr != nil || state.Commit == nil || *state.Commit != ck ||
					counts[l1]["HEAD"] == 0 || counts[l1]["GET"] == 0 || counts[l1]["PUT"] != 0 {
					t.Fatal(err, readErr, state, counts[l1])
				}
				return
			}
			if err != nil || result.Remote.Commit == nil || *result.Remote.Commit != result.LocalHead || result.LocalHead == ck || result.LocalHead == l1 {
				t.Fatal(result, err)
			}
			for name, h := range map[string]a.Hash32{"leaf": old.leaf, "blob": old.blob, "base": c0, "parent": parent} {
				if len(counts[h]) != 0 {
					t.Fatal(name, h, counts[h])
				}
				t.Logf("%s %s HEAD=0 PUT=0 GET=0", name, h)
			}
			if counts[l1]["HEAD"] == 0 || counts[l1]["PUT"] == 0 {
				t.Fatal("missing new commit requests", counts[l1])
			}
		})
	}
}

func TestUploadBoundaryLimit(t *testing.T) {
	ctx := t.Context()
	b := newTestBucket(t)
	remote := bucketClient(t, b.config)
	db, _ := historyWriter(t)
	var bases, blobs []a.Hash32
	for i := range 18 {
		value := bytes.Repeat([]byte{byte(i)}, 3000)
		h := updateWriter(t, db, "main", func(tx a.WriteTx) error { return tx.Put([]byte("blob"), value) })
		bases = append(bases, h)
		blobs = append(blobs, a.Hash32(blake3.Sum256(chunk.EncodeBlob(value))))
	}
	if _, err := db.Push(ctx, remote, "main", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	for i, base := range bases[:17] {
		name := fmt.Sprintf("side-%02d", i)
		if err := db.BranchAt(name, base); err != nil {
			t.Fatal(err)
		}
		updateWriter(t, db, name, func(tx a.WriteTx) error { return tx.Put([]byte(name), nil) })
		if _, err := db.Merge("main", name, a.WithResolver(a.ResolveOurs)); err != nil {
			t.Fatal(err)
		}
	}
	meter, counts := meteredBucketClient(t, b.config)
	result, err := db.Push(ctx, meter, "main", a.SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fallback := 0
	for _, h := range blobs[:17] {
		c := counts[h]
		if len(c) == 0 {
			continue
		}
		if c["HEAD"] != 1 || c["GET"] != 1 || c["PUT"] != 0 {
			t.Fatal(h, c)
		}
		fallback++
	}
	if fallback != 1 {
		t.Fatalf("expected one boundary beyond the limit, got %d", fallback)
	}
	reader, _ := historyWriter(t)
	pulled, err := reader.Pull(ctx, remote, "main", a.SyncOptions{})
	if err != nil || pulled.LocalHead != result.LocalHead {
		t.Fatal(pulled, err)
	}
	if err := reader.Verify(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("17 boundary commits, %d verified by HEAD and GET, full closure verified", fallback)
}
