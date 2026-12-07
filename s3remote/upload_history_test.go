package s3remote

import (
	"bytes"

	"fmt"
	"net/http"
	"path"

	"strings"
	"sync"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/remotetest"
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

func TestDelayedMergeChunkRequests(t *testing.T) {
	remotetest.DelayedMerge(t, func(t *testing.T) remotetest.Fixture {
		bucket := newTestBucket(t)
		return remotetest.Fixture{Remote: bucketClient(t, bucket.config), Corrupt: func(h a.Hash32) { bucket.objects[bucket.chunkPath(t, h)].p[0] ^= 1 }, Meter: func() (a.Remote, func(a.Hash32) remotetest.Requests) {
			meter, counts := meteredBucketClient(t, bucket.config)
			return meter, func(h a.Hash32) remotetest.Requests {
				ops := counts[h]
				return remotetest.Requests{Probe: ops["HEAD"], Read: ops["GET"], Write: ops["PUT"]}
			}
		}}
	})
}

func TestUploadBoundaryLimit(t *testing.T) {
	ctx := t.Context()
	b := newTestBucket(t)
	remote := bucketClient(t, b.config)
	db, _ := remotetest.Writer(t)
	var bases, blobs []a.Hash32
	for i := range 18 {
		value := bytes.Repeat([]byte{byte(i)}, 3000)
		h := remotetest.Update(t, db, "main", func(tx a.WriteTx) error { return tx.Put([]byte("blob"), value) })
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
		remotetest.Update(t, db, name, func(tx a.WriteTx) error { return tx.Put([]byte(name), nil) })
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
	reader, _ := remotetest.Writer(t)
	pulled, err := reader.Pull(ctx, remote, "main", a.SyncOptions{})
	if err != nil || pulled.LocalHead != result.LocalHead {
		t.Fatal(pulled, err)
	}
	if err := reader.Verify(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("17 boundary commits, %d verified by HEAD and GET, full closure verified", fallback)
}
