package s3remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestSignedHTTPRequiresOptIn(t *testing.T) {
	calls := 0
	config := Config{
		Endpoint: "http://127.0.0.1", Bucket: "test", Region: "test", PathStyle: true,
		Credentials: Credentials{AccessKeyID: "example", SecretAccessKey: "testing"},
		HTTPClient: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Scheme != "http" || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
				t.Error("expected signed HTTP request")
			}
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})},
	}
	if _, err := NewClient(config); !errors.Is(err, protocol.ErrProtocol) || calls != 0 {
		t.Fatal(err, calls)
	}
	config.AllowInsecureHTTP = true
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.bucket(t.Context()); err != nil || calls != 1 {
		t.Fatal(err, calls)
	}
}

func TestAWSSigningVector(t *testing.T) {
	p, err := os.ReadFile("../spec/vectors/cas_protocol_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ AWS map[string]string }
	if err = json.Unmarshal(p, &fixture); err != nil {
		t.Fatal(err)
	}
	v := fixture.AWS
	req, err := http.NewRequest("GET", v["url"], nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", v["range"])
	date, err := time.Parse("20060102T150405Z", v["date"])
	if err != nil {
		t.Fatal(err)
	}
	can, sts := sign(req, v["region"], Credentials{AccessKeyID: v["access_key"], SecretAccessKey: v["example_secret"]}, date, nil)
	if can != v["canonical"] || sts != v["string_to_sign"] || req.Header.Get("Authorization") != v["authorization"] {
		t.Fatal("AWS GET Object signing mismatch", can, sts)
	}
}

func TestDefaultHEADConcurrency(t *testing.T) {
	var active, peak atomic.Int64
	gate := make(chan struct{})
	var once sync.Once
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, e := NewClient(Config{Endpoint: "https://s3.test", Bucket: "test", Region: "test", Credentials: Credentials{AccessKeyID: "example", SecretAccessKey: "testing"}, HTTPClient: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "HEAD" {
			return nil, errors.New("unexpected request")
		}
		n := active.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		defer active.Add(-1)
		if n == 16 {
			once.Do(func() { close(gate) })
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
	})}})
	if e != nil {
		t.Fatal(e)
	}
	ids := make([]aether.Hash32, 80)
	for i := range ids {
		ids[i][0] = byte(i + 1)
	}
	_, e = client.MissingChunks(ctx, ids)
	if e != nil || peak.Load() != 16 {
		t.Fatal("concurrent HEAD", peak.Load(), e)
	}
}

func TestDefaultConnectionPool(t *testing.T) {
	original := http.DefaultTransport
	base := &http.Transport{MaxIdleConnsPerHost: 1, MaxIdleConns: 10}
	http.DefaultTransport = base
	defer func() { http.DefaultTransport = original }()
	cfg := newTestBucket(t).config
	cfg.HTTPClient = nil
	cfg.HeadConcurrency = 48
	c := bucketClient(t, cfg)
	tr, ok := c.cfg.HTTPClient.Transport.(*http.Transport)
	if !ok || tr == base || tr.MaxIdleConnsPerHost < 96 || tr.MaxIdleConns < 192 || base.MaxIdleConnsPerHost != 1 {
		t.Fatal("S3 pool configuration")
	}
}

type testObject struct {
	p    []byte
	etag string
}

type testBucket struct {
	config               Config
	objects              map[string]testObject
	forced, bucketStatus int
	credentials          atomic.Int64
}

func newTestBucket(t *testing.T) *testBucket {
	t.Helper()
	b := &testBucket{objects: make(map[string]testObject), bucketStatus: 200}
	var mu sync.Mutex
	serial := 0
	config := Config{Endpoint: "https://r2.example", Region: "auto", Bucket: "test", Prefix: "a %//東京", PathStyle: true, CredentialsProvider: func(context.Context) (Credentials, error) {
		b.credentials.Add(1)
		return Credentials{"example", "testing", "temporary"}, nil
	}}
	response := func(code int, p []byte, tag string) *http.Response {
		return &http.Response{StatusCode: code, ContentLength: int64(len(p)), Header: http.Header{"Etag": {tag}}, Body: io.NopCloser(bytes.NewReader(p))}
	}
	config.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		auth := r.Header.Get("Authorization")
		if !strings.Contains(auth, "/auto/s3/aws4_request") || !strings.Contains(auth, "x-amz-security-token") || r.Header.Get("X-Amz-Security-Token") != "temporary" {
			t.Fatal("unsigned token")
		}
		path := r.URL.EscapedPath()
		if r.Method == "GET" || r.Method == "PUT" && strings.Contains(path, "/refs/") {
			if r.Header.Get("Accept-Encoding") != "identity" || !strings.Contains(auth, "accept-encoding") {
				t.Errorf("unsigned identity on %s %s", r.Method, path)
			}
		}
		if path == "/test" {
			return response(b.bucketStatus, nil, ""), nil
		}
		if !strings.HasPrefix(path, "/test/a%20%25//%E6%9D%B1%E4%BA%AC/") {
			t.Fatalf("wrong object path %s", path)
		}
		if b.forced != 0 && r.Method != "GET" {
			code := b.forced
			b.forced = 0
			return response(code, nil, ""), nil
		}
		o, ok := b.objects[path]
		if r.Method != "PUT" {
			if !ok {
				return response(404, nil, ""), nil
			}
			if r.Method == "HEAD" {
				return response(200, nil, o.etag), nil
			}
			return response(200, o.p, o.etag), nil
		}
		if val := r.Header.Get("If-Match"); val != "" {
			if !strings.Contains(auth, "if-match") {
				t.Fatal("unsigned update")
			}
			if !ok {
				return response(404, nil, ""), nil
			}
			if val != o.etag {
				return response(412, nil, ""), nil
			}
		} else if r.Header.Get("If-None-Match") != "*" || !strings.Contains(auth, "if-none-match") {
			t.Fatal("unconditional write")
		} else if ok {
			return response(412, nil, ""), nil
		}
		p, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		if digest(p) != r.Header.Get("X-Amz-Content-Sha256") {
			t.Fatal("wrong payload digest")
		}
		serial++
		o = testObject{p, fmt.Sprintf("\"%d\"", serial)}
		b.objects[path] = o
		return response(200, nil, o.etag), nil
	})}
	b.config = config
	return b
}

func TestConditionalObjectsAndRetries(t *testing.T) {
	ctx := t.Context()
	bucket := newTestBucket(t)
	config := bucket.config
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	raw := chunk.EncodeCommit(aether.Hash32{}, 1, nil)
	h := aether.Hash32(blake3.Sum256(raw))
	for _, status := range []int{403, 404, 429, 503} {
		bucket.forced = status
		missing, err := c.MissingChunks(ctx, []aether.Hash32{h, h})
		if status == 403 {
			if err == nil {
				t.Fatal("403 treated as absent")
			}
		} else if err != nil || len(missing) != 1 {
			t.Fatal(status, missing, err)
		}
	}
	bucket.bucketStatus = 404
	if _, err = c.MissingChunks(ctx, []aether.Hash32{h}); err == nil {
		t.Fatal("absent bucket")
	}
	bucket.bucketStatus = 200
	for range 2 {
		if err = c.PutChunk(ctx, h, raw); err != nil {
			t.Fatal(err)
		}
	}
	if p, e := c.GetChunk(ctx, h); e != nil || !bytes.Equal(p, raw) {
		t.Fatal(e)
	}
	name := "a/b%日本"
	u := aether.RefUpdate{NextCommit: &h, Version: fmt.Sprintf("%032x", 1)}
	cur, err := c.CompareAndSwapRef(ctx, name, u)
	if err != nil {
		t.Fatal(err)
	}
	if replay, e := c.CompareAndSwapRef(ctx, name, u); e != nil || replay.ETag != cur.ETag {
		t.Fatal("replay", e)
	}
	wrong := u
	wrong.Version = fmt.Sprintf("%032x", 2)
	for _, code := range []int{409, 412, 404} {
		bucket.forced = code
		wrong.ExpectedETag = cur.ETag
		now, e := c.CompareAndSwapRef(ctx, name, wrong)
		if !errors.Is(e, aether.ErrRefConflict) || code != 404 && now.ETag != cur.ETag || code == 404 && now.ETag != "" {
			t.Fatal(code, now, e)
		}
	}
	wrong.NextCommit = nil
	wrong.ExpectedETag = cur.ETag
	tomb, err := c.CompareAndSwapRef(ctx, name, wrong)
	if err != nil || tomb.Commit != nil {
		t.Fatal(err)
	}
	u.ExpectedETag = tomb.ETag
	u.Version = fmt.Sprintf("%032x", 3)
	if _, err = c.CompareAndSwapRef(ctx, name, u); err != nil {
		t.Fatal(err)
	}
	devices := make([]*aether.DB, 2)
	for i := range devices {
		devices[i], err = aether.Open("db", &aether.Options{FS: dst.New(int64(i))})
		if err != nil {
			t.Fatal(err)
		}
		defer devices[i].Close()
	}
	next, err := devices[0].Update("main", func(tx aether.WriteTx) error { return tx.Put([]byte("key"), []byte("r2")) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = devices[0].Push(ctx, c, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	fetched, e := devices[1].Pull(ctx, c, "main", aether.SyncOptions{})
	if e != nil || fetched.LocalHead != next {
		t.Fatal("S3 branch transfer", fetched, e)
	}
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) { measurePushReads(t, config, mode) })
	}
	results := make(chan error, 2)
	for i := range 2 {
		go func() {
			_, e := c.CompareAndSwapRef(ctx, "race", aether.RefUpdate{NextCommit: &h, Version: fmt.Sprintf("%032x", 10+i)})
			results <- e
		}()
	}
	a, b := <-results, <-results
	if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), aether.ErrRefConflict) {
		t.Fatal("creation race", a, b)
	}
	for k, o := range bucket.objects {
		if strings.Contains(k, "/chunks/") {
			o.p[0] ^= 1
		}
	}
	if _, err = c.GetChunk(ctx, h); !errors.Is(err, aether.ErrCorruptChunk) {
		t.Fatal("corrupt object", err)
	}
	if bucket.credentials.Load() < 10 {
		t.Fatal("credential callback not refreshed")
	}
}

func measurePushReads(t *testing.T, config Config, mode string) {
	t.Helper()
	ctx := t.Context()
	config.Prefix += "/" + mode
	var measuring atomic.Bool
	var chunkGets, refGets, chunkPuts, refPuts atomic.Int64
	base := config.HTTPClient.Transport
	config.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		resp, err := base.RoundTrip(r)
		if err == nil && measuring.Load() {
			switch r.Method {
			case "GET":
				if strings.Contains(r.URL.Path, "/chunks/") {
					chunkGets.Add(1)
				} else {
					refGets.Add(1)
				}
			case "PUT":
				if strings.Contains(r.URL.Path, "/chunks/") {
					chunkPuts.Add(1)
				} else {
					refPuts.Add(1)
				}
			}
		}
		return resp, err
	})}
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	db, err := aether.Open("db", &aether.Options{FS: dst.New(1), Clock: &dst.Clock{Time: 42}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Update("main", func(tx aether.WriteTx) error {
		for i := range 500 {
			if err := tx.Put(fmt.Appendf(nil, "key%04d", i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(phase string) {
		t.Helper()
		t.Logf("%s: chunk GET %d, ref GET %d, chunk PUT %d, ref PUT %d", phase, chunkGets.Load(), refGets.Load(), chunkPuts.Load(), refPuts.Load())
		if chunkGets.Load() != 0 || refGets.Load() != 2 || chunkPuts.Load() == 0 || refPuts.Load() != 1 {
			t.Fatal("unexpected push requests")
		}
		chunkGets.Store(0)
		refGets.Store(0)
		chunkPuts.Store(0)
		refPuts.Store(0)
	}
	measuring.Store(true)
	if _, err = db.Push(ctx, client, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	check("initial push")
	tip, err := db.Update("main", func(tx aether.WriteTx) error {
		return tx.Put([]byte("key0250"), bytes.Repeat([]byte("change"), 683))
	})
	if err != nil {
		t.Fatal(err)
	}
	if mode == "cold" {
		client, err = NewClient(config)
		if err != nil {
			t.Fatal(err)
		}
	}
	res, err := db.Push(ctx, client, "main", aether.SyncOptions{})
	if err != nil || res.Remote.Commit == nil || *res.Remote.Commit != tip {
		t.Fatal("one-key push", res, err)
	}
	check("one-key push")
}
