package gcsremote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type transport func(*http.Request) (*http.Response, error)

func (tr transport) RoundTrip(r *http.Request) (*http.Response, error) { return tr(r) }
func response(code int, p string) *http.Response {
	w := httptest.NewRecorder()
	w.WriteHeader(code)
	io.WriteString(w, p)
	return w.Result()
}
func testClient(t *testing.T, c Config) *Client {
	t.Helper()
	r, err := NewClient(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func dbAt(t *testing.T, path string) *a.DB {
	t.Helper()
	d, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
func database(t *testing.T) *a.DB {
	t.Helper()
	db := dbAt(t, filepath.Join(t.TempDir(), "db"))
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}
func put(t *testing.T, db *a.DB, k string, v []byte) a.Hash32 {
	t.Helper()
	head, err := db.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte(k), v) })
	if err != nil {
		t.Fatal(err)
	}
	return head
}

func TestPrefixIAMAndMediaPaths(t *testing.T) {
	ctx := t.Context()
	prefix := "tenants/a %/東京"
	bucket := dst.NewGCSBucket("test", prefix)
	var media, lists, redirects atomic.Int32
	tr := dst.PipeTransport(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "identity" || r.Header.Get("Authorization") != "" {
			t.Error("headers", r.Header)
		}
		if r.URL.Query().Get("alt") == "media" {
			media.Add(1)
			if !strings.HasPrefix(r.URL.EscapedPath(), "/download/") {
				redirects.Add(1)
			}
			if strings.Contains(r.URL.Path, prefix+"/") && !strings.Contains(r.URL.EscapedPath(), url.PathEscape(prefix+"/")) {
				t.Error("object path", r.URL.EscapedPath())
			}
		}
		if r.URL.Query().Has("maxResults") {
			lists.Add(1)
		}
		bucket.ServeHTTP(w, r)
	}))
	cfg := Config{Endpoint: "http://gcs.test", Bucket: "test", Prefix: prefix, Anonymous: true, HTTPClient: &http.Client{Transport: tr}}
	c := testClient(t, cfg)
	db := database(t)
	var first a.Hash32
	for i := range 2 {
		h := put(t, db, "k", []byte{byte(i)})
		if i == 0 {
			first = h
		}
		published, err := db.Push(ctx, c, "main", a.SyncOptions{})
		if err != nil || published.Remote.Commit == nil || *published.Remote.Commit != h {
			t.Fatal(published, err)
		}
	}
	if _, err := c.GetChunk(ctx, first); err != nil {
		t.Fatal(err)
	}
	ancestors := []a.Hash32{{1}, {2}, {3}}
	c.putHint(ctx, first, ancestors)
	got, ok := c.getHint(ctx, first)
	if !ok || len(got) != len(ancestors) || got[2] != ancestors[2] {
		t.Fatal(got, ok)
	}
	if media.Load() == 0 || redirects.Load() != 0 || lists.Load() == 0 {
		t.Fatal(media.Load(), redirects.Load(), lists.Load())
	}
	p := chunk.EncodeBlob(bytes.Repeat([]byte("immutable"), a.MaxInlineValueBytes))
	h := a.Hash32(blake3.Sum256(p))
	for range 2 {
		if err := c.PutChunk(ctx, h, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, method := range []string{"DELETE", "POST"} {
		u := cfg.Endpoint + "/storage/v1/b/test/o/" + url.PathEscape(c.object(protocol.ChunkKey(h)))
		if method == "POST" {
			u = cfg.Endpoint + "/upload/storage/v1/b/test/o?" + url.Values{"name": {c.object(protocol.ChunkKey(h))}, "uploadType": {"media"}}.Encode()
		}
		req, _ := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(p))
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := cfg.HTTPClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		protocol.DrainClose(resp.Body)
		if resp.StatusCode != 403 {
			t.Fatal(method, resp.StatusCode)
		}
	}
	for _, p := range []string{"tenants/other", ""} {
		cfg.Prefix = p
		if _, err := testClient(t, cfg).GetRef(ctx, "absent"); !errors.Is(err, protocol.StatusError(403)) {
			t.Fatal(p, err)
		}
	}
	for _, path := range []string{"/storage/v1/b/test", "/storage/v1/b/test/o?maxResults=1&fields=kind"} {
		w := httptest.NewRecorder()
		bucket.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 403 {
			t.Fatal(path, w.Code)
		}
	}
}

func TestConfigurationAndInvalidChunk(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	source := func(context.Context) (string, error) { return "access", nil }
	for _, cfg := range []Config{{Bucket: "b", Anonymous: true}, {Bucket: "b", Endpoint: "http://emulator"}, {Bucket: "b", Endpoint: "http://emulator", TokenSource: source}, {Bucket: "b", Endpoint: "https://custom", Anonymous: true, TokenSource: source}, {Bucket: "b", HeadConcurrency: -1}, {Bucket: "b", Endpoint: "https://user@host"}, {Bucket: "b", Endpoint: "https://host?"}} {
		if _, err := NewClient(cfg); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(cfg.Endpoint, err)
		}
	}
	for _, b := range []string{"", "a..b", "a/b", "a%", "a?", "a#", "a@", "a:", "a\t", "a\x7f"} {
		if _, err := NewClient(Config{Bucket: b}); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(b, err)
		}
	}
	t.Setenv("STORAGE_EMULATOR_HOST", "test:4443")
	c := testClient(t, Config{Bucket: "test", Prefix: "/p/", HTTPClient: &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) { t.Error("unexpected request"); return nil, io.EOF })}})
	if !c.cfg.Anonymous || c.endpoint.String() != "http://test:4443" || c.ID() != testClient(t, Config{Endpoint: "http://test:4443/", Bucket: "test", Prefix: "p", Anonymous: true}).ID() {
		t.Fatal("identity or emulator")
	}
	for _, p := range [][]byte{chunk.EncodeBlob(make([]byte, a.MaxInlineValueBytes+1)), []byte("malformed")} {
		h := a.Hash32(blake3.Sum256(p))
		if len(p) != len("malformed") {
			h[0] ^= 1
		}
		var receipt protocol.PutReceipt
		if err := c.PutChunk(receipt.Context(t.Context(), h), h, p); !errors.Is(err, a.ErrCorruptChunk) || new(protocol.VerifiedCAS).Accept(&receipt) {
			t.Fatal(err)
		}
	}
	for _, tag := range []string{`"0"`, `"01"`, `"+1"`, `"9223372036854775808"`, "1"} {
		if _, err := c.CompareAndSwapRef(t.Context(), "main", a.RefUpdate{ExpectedETag: tag}); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(tag, err)
		}
	}
}

func TestSubStoreIsolation(t *testing.T) {
	root := testClient(t, Config{Endpoint: "https://storage.test", Bucket: "b", Prefix: "/base/", RemoteID: a.Hash32{42}})
	first, second := root.Sub("/tenants/a/"), root.Sub("tenants/b")
	canonical := testClient(t, Config{Endpoint: "https://storage.test", Bucket: "b", Prefix: "base/tenants/a"})
	if first.ID() != canonical.ID() || first.ID() == second.ID() || first.ID() == root.ID() || first.cfg.Prefix != "base/tenants/a" {
		t.Fatal("child store identity or prefix")
	}
	if root.Sub("/") != root || root.Sub("tenants").Sub("a").ID() != first.ID() {
		t.Fatal("relative prefix")
	}
	if first.cfg.HTTPClient != root.cfg.HTTPClient || second.cfg.HTTPClient != first.cfg.HTTPClient || first.verify == second.verify || first.verify == root.verify || &first.store == &second.store {
		t.Fatal("transport or verification scope")
	}
}

func TestRefGenerationAndPreconditions(t *testing.T) {
	v1, v2 := fmt.Sprintf("%032x", 1), fmt.Sprintf("%032x", 2)
	state := func(v string) string { return fmt.Sprintf(`{"commit":null,"version":%q}`, v) }
	for _, tc := range []struct {
		name  string
		steps []string
		want  error
		calls int
	}{
		{"fast", []string{"body:1"}, nil, 1},
		{"pinned", []string{"body:", "meta:1", "changed", "meta:2", "body:"}, nil, 5},
		{"invalid", []string{"body:01"}, protocol.ErrProtocol, 1},
		{"contradiction", []string{"body:", "meta:1", "body:2"}, protocol.ErrProtocol, 3},
		{"churn", []string{"body:", "meta:1", "changed", "meta:2", "changed", "meta:3", "changed"}, protocol.ErrProtocol, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := 0
			c := testClient(t, Config{Bucket: "test", TokenSource: func(context.Context) (string, error) { return "access", nil }, HTTPClient: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
				if i >= len(tc.steps) {
					t.Fatal("extra request")
				}
				step := tc.steps[i]
				i++
				op, gen, _ := strings.Cut(step, ":")
				if op == "meta" {
					if r.URL.Query().Get("fields") != "generation" {
						t.Fatal(r.URL)
					}
					return response(200, `{"generation":"`+gen+`"}`), nil
				}
				if !strings.HasPrefix(r.URL.Path, "/download/") || i > 1 && r.URL.Query().Get("ifGenerationMatch") != strings.TrimPrefix(tc.steps[i-2], "meta:") {
					t.Fatal(r.URL)
				}
				if op == "changed" {
					return response(412, ""), nil
				}
				v := v1
				if i > 1 {
					v = v2
				}
				resp := response(200, state(v))
				resp.Header.Set("X-Goog-Generation", gen)
				return resp, nil
			})}})
			s, err := c.GetRef(t.Context(), "main")
			if !errors.Is(err, tc.want) || i != tc.calls || tc.name == "pinned" && (s.ETag != `"2"` || s.Version != v2) {
				t.Fatal(s, err, i)
			}
		})
	}
	for _, tc := range []struct {
		name, reason, observed, version string
		want                            error
		gets                            int
	}{
		{"advanced", "conditionNotMet", "2", v1, a.ErrRefConflict, 2}, {"policy", "retentionPolicyNotMet", "2", v1, protocol.StatusError(412), 1}, {"unchanged", "conditionNotMet", "1", v1, protocol.StatusError(412), 2}, {"idempotent", "", "2", v2, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gets := 0
			c := testClient(t, Config{Endpoint: "http://mock", Anonymous: true, Bucket: "b", HTTPClient: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
				if r.Method == "POST" {
					if r.URL.Query().Get("ifGenerationMatch") != "1" {
						t.Fatal(r.URL)
					}
					return response(412, fmt.Sprintf(`{"error":{"errors":[{"reason":%q}]}}`, tc.reason)), nil
				}
				gets++
				gen, v := "1", v1
				if gets == 2 {
					gen, v = tc.observed, tc.version
				}
				resp := response(200, state(v))
				resp.Header.Set("X-Goog-Generation", gen)
				return resp, nil
			})}})
			_, err := c.CompareAndSwapRef(t.Context(), "main", a.RefUpdate{ExpectedETag: `"1"`, Version: v2})
			if !errors.Is(err, tc.want) || gets != tc.gets {
				t.Fatal(gets, err)
			}
		})
	}
}

func TestLostCASResponseReopen(t *testing.T) {
	ctx := t.Context()
	bucket := dst.NewGCSBucket("test", "")
	var offline atomic.Bool
	var posts atomic.Int32
	drop := true
	tr := transport(func(r *http.Request) (*http.Response, error) {
		if offline.Load() {
			return nil, io.ErrUnexpectedEOF
		}
		w := httptest.NewRecorder()
		bucket.ServeHTTP(w, r)
		if r.Method == "POST" && strings.HasPrefix(r.URL.Query().Get("name"), "refs/") {
			posts.Add(1)
			if drop && w.Code == 200 {
				offline.Store(true)
				return nil, io.ErrUnexpectedEOF
			}
		}
		return w.Result(), nil
	})
	cfg := Config{Bucket: "test", Endpoint: "http://mock", Anonymous: true, HTTPClient: &http.Client{Transport: tr}}
	path := filepath.Join(t.TempDir(), "writer")
	db := dbAt(t, path)
	h := put(t, db, "a", nil)
	_, err := db.Push(ctx, testClient(t, cfg), "main", a.SyncOptions{MaxRetries: 1})
	var unknown *a.SyncOutcomeUnknownError
	if !errors.As(err, &unknown) || unknown.Version == "" {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = dbAt(t, path)
	defer db.Close()
	drop = false
	offline.Store(false)
	res, err := db.Sync(ctx, testClient(t, cfg), "main", a.SyncOptions{})
	if err != nil || res.Remote.Version != unknown.Version || res.LocalHead != h || posts.Load() != 1 {
		t.Fatal(res, posts.Load(), err)
	}
}

func TestStorageRedirect(t *testing.T) {
	calls := 0
	c := testClient(t, Config{Bucket: "b", TokenSource: func(context.Context) (string, error) { return "access", nil }, HTTPClient: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host != "storage.googleapis.com" || r.Header.Get("Authorization") != "Bearer access" {
			t.Fatal(r.URL)
		}
		resp := response(302, "")
		resp.Header.Set("Location", "https://other.example/path")
		return resp, nil
	})}})
	if _, err := c.GetRef(t.Context(), "main"); !errors.Is(err, protocol.StatusError(302)) || calls != 1 {
		t.Fatal(calls, err)
	}
}
