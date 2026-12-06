package httpcas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDefaultConnectionPool(t *testing.T) {
	original := http.DefaultTransport
	base := &http.Transport{MaxIdleConnsPerHost: 1, MaxIdleConns: 10}
	http.DefaultTransport = base
	defer func() { http.DefaultTransport = original }()
	c, err := NewClient("https://cas.example")
	if err != nil {
		t.Fatal(err)
	}
	tr, ok := c.http.Transport.(*http.Transport)
	if !ok || tr == base || tr.MaxIdleConnsPerHost < 64 || tr.MaxIdleConns < 128 || base.MaxIdleConnsPerHost != 1 {
		t.Fatal("HTTP CAS pool configuration")
	}
}

func TestCASProtocolVector(t *testing.T) {
	p, e := os.ReadFile("../spec/vectors/cas_protocol_v1.json")
	if e != nil {
		t.Fatal(e)
	}
	var v map[string]json.RawMessage
	if json.Unmarshal(p, &v) != nil {
		t.Fatal("fixture")
	}
	get := func(k string) string {
		var s string
		if e := json.Unmarshal(v[k], &s); e != nil {
			t.Fatal(e)
		}
		return s
	}
	h, e := protocol.ParseHash(get("hash"))
	if e != nil {
		t.Fatal(e)
	}
	name, e := protocol.Name(get("branch"))
	if e != nil || name != get("name") {
		t.Fatal(name, e)
	}
	for _, k := range []string{"hashes", "missing"} {
		key := "missing_request"
		if k == "missing" {
			key = "missing_response"
		}
		if p := protocol.ListBody([]aether.Hash32{h}, k); string(p) != get(key) {
			t.Fatal(k)
		}
	}
	up, e := protocol.ReadUpdate([]byte(get("create")))
	if e != nil {
		t.Fatal(e)
	}
	p, e = protocol.UpdateBody(up)
	if e != nil || string(p) != get("create") {
		t.Fatal(e)
	}
	if string(p) != get("replay_request") || get("ref") != get("replay_ref") {
		t.Fatal("changed retry")
	}
	tomb, e := protocol.ReadRef([]byte(get("tombstone")), "\"2\"")
	if e != nil || tomb.Commit != nil {
		t.Fatal("tombstone", e)
	}
	recreate, e := protocol.ReadUpdate([]byte(get("recreate")))
	if e != nil || recreate.ExpectedETag != tomb.ETag || *recreate.NextCommit != h {
		t.Fatal("recreation", e)
	}
	state, e := protocol.ReadRef([]byte(get("ref")), get("etag"))
	if e != nil || state.Version != get("version") || *state.Commit != h {
		t.Fatal(state, e)
	}
	if string(conflictBody(state)) != get("conflict") || string(conflictBody(aether.RefState{})) != get("absent_conflict") {
		t.Fatal("conflict")
	}
}
func TestHandlerPublication(t *testing.T) {
	r := dst.NewRemote()
	h := NewHandler(dst.Sink{Remote: r})
	round := func(req *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Result(), nil
	}
	c, e := NewClient("https://CAS.test:443/", Config{HTTPClient: &http.Client{Transport: roundTrip(round)}})
	if e != nil {
		t.Fatal(e)
	}
	c2, _ := NewClient("https://cas.test")
	if c.ID() != c2.ID() {
		t.Fatal("normalized ID")
	}
	ctx := context.Background()
	put := func(p []byte) aether.Hash32 {
		hash := aether.Hash32(blake3.Sum256(p))
		if e := c.PutChunk(ctx, hash, p); e != nil {
			t.Fatal(e)
		}
		return hash
	}
	base := put(chunk.EncodeCommit(aether.Hash32{}, 0, nil))
	up := aether.RefUpdate{NextCommit: &base, Version: fmt.Sprintf("%032x", 1)}
	branch := "a/%/日本"
	cur, e := c.CompareAndSwapRef(ctx, branch, up)
	if e != nil {
		t.Fatal(e)
	}
	replay, e := c.CompareAndSwapRef(ctx, branch, up)
	if e != nil || cur.ETag != replay.ETag {
		t.Fatal(replay, e)
	}
	leaf := put(chunk.EncodeTree(0, []chunk.Item{{Key: []byte("k"), Val: []byte("v")}}))
	bad := put(chunk.EncodeTree(1, []chunk.Item{{Key: []byte("k"), Hash: leaf, Count: 2}}))
	for i, root := range []aether.Hash32{bad, {1}, base} {
		id := put(chunk.EncodeCommit(root, int64(i+1), []aether.Hash32{base}))
		_, e := c.CompareAndSwapRef(ctx, branch, aether.RefUpdate{ExpectedETag: cur.ETag, NextCommit: &id, Version: fmt.Sprintf("%032x", i+2)})
		if !errors.Is(e, aether.ErrCorruptChunk) {
			t.Fatal("incomplete graph", e)
		}
	}
	// Two conditional updates from one observation have exactly one winner.
	done := make(chan error, 2)
	for i := range 2 {
		id := put(chunk.EncodeCommit(leaf, int64(i+1), []aether.Hash32{base}))
		go func() {
			_, e := c.CompareAndSwapRef(ctx, branch, aether.RefUpdate{ExpectedETag: cur.ETag, NextCommit: &id, Version: fmt.Sprintf("%032x", i+5)})
			done <- e
		}()
	}
	a, b := <-done, <-done
	if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), aether.ErrRefConflict) {
		t.Fatal(a, b)
	}
	cur, e = c.GetRef(ctx, branch)
	if e != nil {
		t.Fatal(e)
	}
	tomb, e := c.CompareAndSwapRef(ctx, branch, aether.RefUpdate{ExpectedETag: cur.ETag, Version: fmt.Sprintf("%032x", 8)})
	if e != nil || tomb.Commit != nil {
		t.Fatal(tomb, e)
	}
	up.Version = fmt.Sprintf("%032x", 9)
	_, e = c.CompareAndSwapRef(ctx, branch, up)
	if !errors.Is(e, aether.ErrRefConflict) {
		t.Fatal(e)
	}
	up.ExpectedETag = tomb.ETag
	if _, e = c.CompareAndSwapRef(ctx, branch, up); e != nil {
		t.Fatal(e)
	}
	r.Chunks[base][0] ^= 1
	if _, e = c.GetChunk(ctx, base); !errors.Is(e, aether.ErrCorruptChunk) {
		t.Fatal("corruption", e)
	}
	for _, body := range []string{`{"hashes":[],"hashes":[]}`, `{"hashes":[]}{}`, `{"hashes":null}`} {
		req := httptest.NewRequest("POST", "/v1/chunks:missing", strings.NewReader(body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
	ids := make([]aether.Hash32, 1001)
	for i := range ids {
		ids[i][0] = byte(i)
		ids[i][1] = byte(i >> 8)
		ids[i][2] = 1
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chunks:missing", bytes.NewReader(protocol.ListBody(ids, "hashes"))))
	if w.Code != 413 {
		t.Fatal(w.Code)
	}
	missing, e := c.MissingChunks(ctx, append(ids, ids...))
	if e != nil || len(missing) != 1001 {
		t.Fatal(len(missing), e)
	}
	oversized := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(io.LimitReader(zeroReader{}, 17+aether.MaxBlobBytes))}, nil
	})}
	client, _ := NewClient("https://cas.test", Config{HTTPClient: oversized})
	_, e = client.GetChunk(ctx, base)
	if !errors.Is(e, aether.ErrCorruptChunk) {
		t.Fatal("oversized", e)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }
