package gcsremote

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/remotetest"
)

func TestDelayedMergeChunkRequests(t *testing.T) {
	remotetest.DelayedMerge(t, func(t *testing.T) remotetest.Fixture {
		bucket := dst.NewGCSBucket("test", "tenant")
		var corrupt a.Hash32
		newClient := func(measure func(a.Hash32, string)) *Client {
			tr := transport(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				bucket.ServeHTTP(w, r)
				obj := r.URL.Path
				op := "probe"
				if r.Method == "POST" {
					obj = r.URL.Query().Get("name")
					op = "write"
				} else if r.URL.Query().Get("alt") == "media" {
					op = "read"
				}
				if strings.Contains(obj, "/chunks/") {
					h, err := a.ParseHash32(path.Base(obj))
					if err != nil {
						return nil, err
					}
					if measure != nil {
						measure(h, op)
					}
					if h == corrupt && op == "read" && w.Code == 200 {
						w.Body.Bytes()[0] ^= 1
					}
				}
				return w.Result(), nil
			})
			return testClient(t, Config{Bucket: "test", Prefix: "tenant", Endpoint: "http://gcs.test", Anonymous: true, HTTPClient: &http.Client{Transport: tr}})
		}
		return remotetest.Fixture{Remote: newClient(nil), Corrupt: func(h a.Hash32) { corrupt = h }, Meter: func() (a.Remote, func(a.Hash32) remotetest.Requests) {
			counts := map[a.Hash32]remotetest.Requests{}
			var mu sync.Mutex
			client := newClient(func(h a.Hash32, op string) {
				mu.Lock()
				defer mu.Unlock()
				c := counts[h]
				switch op {
				case "probe":
					c.Probe++
				case "read":
					c.Read++
				case "write":
					c.Write++
				}
				counts[h] = c
			})
			return client, func(h a.Hash32) remotetest.Requests { return counts[h] }
		}}
	})
}

func TestHistoryPermissionsFallback(t *testing.T) {
	bucket := dst.NewGCSBucket("test", "t")
	var reads, writes atomic.Int32
	tr := dst.PipeTransport(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/hints/") {
			reads.Add(1)
			w.WriteHeader(403)
			return
		}
		if strings.Contains(r.URL.Query().Get("name"), "/hints/") {
			writes.Add(1)
			w.WriteHeader(403)
			return
		}
		bucket.ServeHTTP(w, r)
	}))
	c := testClient(t, Config{Bucket: "test", Prefix: "t", Endpoint: "http://mock", Anonymous: true, HTTPClient: &http.Client{Transport: tr}})
	db := database(t)
	var head a.Hash32
	for i := range 10 {
		head = put(t, db, "k", []byte{byte(i)})
	}
	if _, err := db.Push(t.Context(), c, "main", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	reader := database(t)
	res, err := reader.Pull(t.Context(), c, "main", a.SyncOptions{})
	if err != nil || res.LocalHead != head || reads.Load() != 1 || writes.Load() != 1 {
		t.Fatal(res, err, reads.Load(), writes.Load())
	}
}

func TestBadPutDoesNotWarmVerification(t *testing.T) {
	requests := 0
	tr := transport(func(r *http.Request) (*http.Response, error) {
		requests++
		if r.URL.Query().Has("maxResults") {
			return response(200, "{}"), nil
		}
		if r.Method != "GET" {
			return nil, errors.New("unexpected upload")
		}
		return response(404, ""), nil
	})
	c := testClient(t, Config{Bucket: "b", Endpoint: "http://custom", Anonymous: true, HTTPClient: &http.Client{Transport: tr}})
	h := a.Hash32{42}
	if err := c.PutChunk(t.Context(), h, bytes.Repeat([]byte{0}, 256)); !errors.Is(err, a.ErrCorruptChunk) || requests != 0 {
		t.Fatal(err, requests)
	}
	_, err := c.CompareAndSwapRef(t.Context(), "main", a.RefUpdate{Version: "00000000000000000000000000000001", NextCommit: &h})
	if !errors.Is(err, a.ErrRemoteChunkMissing) || requests != 4 {
		t.Fatal(err, requests)
	}
}
