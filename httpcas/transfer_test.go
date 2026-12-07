package httpcas

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	mathrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type countedConn struct {
	net.Conn
	count *atomic.Int64
}

func (c countedConn) Write(p []byte) (int, error) {
	n, e := c.Conn.Write(p)
	c.count.Add(int64(n))
	return n, e
}

type meter struct {
	body, requests, queries, refs int
	chunks                        map[aether.Hash32]int
	kinds                         map[byte]int
	wire                          atomic.Int64
	mu                            sync.Mutex
}

func (m *meter) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.body, m.requests, m.queries, m.refs = 0, 0, 0, 0
	m.chunks = make(map[aether.Hash32]int)
	m.kinds = make(map[byte]int)
	m.wire.Store(0)
}
func measured(t *testing.T, r *dst.Remote) (*Client, *meter) {
	t.Helper()
	m := new(meter)
	m.reset()
	h := NewHandler(dst.Sink{Remote: r})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		p, e := io.ReadAll(req.Body)
		if e != nil {
			t.Error(e)
			return
		}
		req.Body = io.NopCloser(bytes.NewReader(p))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		response := rec.Body.Bytes()
		m.mu.Lock()
		m.requests++
		m.body += len(p) + len(response)
		path := req.URL.Path
		if strings.HasSuffix(path, ":missing") {
			m.queries++
		}
		if strings.HasPrefix(path, "/v1/refs/") {
			m.refs++
		}
		if strings.HasPrefix(path, "/v1/chunks/") {
			raw := p
			if req.Method == "GET" {
				raw = response
			}
			if len(raw) >= 16 {
				id, _ := protocol.ParseHash(strings.TrimPrefix(path, "/v1/chunks/"))
				m.chunks[id]++
				m.kinds[chunk.View(raw).Kind()]++
			}
		}
		m.mu.Unlock()
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(response)
	})}
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"cas.test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, cert, cert, pub, priv)
	if e != nil {
		t.Fatal(e)
	}
	ca, e := x509.ParseCertificate(der)
	if e != nil {
		t.Fatal(e)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	listener := dst.NewPipeListener()
	end := make(chan struct{})
	go func() {
		defer close(end)
		_ = srv.Serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}, MinVersion: tls.VersionTLS13}))
	}()
	tr := &http.Transport{DisableCompression: true, TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		a, b := net.Pipe()
		return listener.Connect(ctx, countedConn{b, &m.wire}, countedConn{a, &m.wire})
	}}
	t.Cleanup(func() { tr.CloseIdleConnections(); _ = srv.Close(); <-end })
	c, e := NewClient("https://cas.test", Config{HTTPClient: &http.Client{Transport: tr}, RemoteID: r.ID()})
	if e != nil {
		t.Fatal(e)
	}
	return c, m
}

type treeStore map[aether.Hash32][]byte

func (s treeStore) Put(p []byte) (aether.Hash32, error) {
	h := aether.Hash32(blake3.Sum256(p))
	s[h] = p
	return h, nil
}
func (s treeStore) Borrow(h aether.Hash32) (chunk.View, error) { return s[h], nil }
func TestIncompressibleBlobTransfer(t *testing.T) {
	r := dst.NewRemote()
	c, m := measured(t, r)
	ctx := context.Background()
	open := func(name string) *aether.DB {
		db, e := aether.Open(name, &aether.Options{FS: dst.New(1)})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	a, b := open("a"), open("b")
	_, e := a.Update("main", func(tx aether.WriteTx) error { return tx.Put(nil, nil) })
	if e != nil {
		t.Fatal(e)
	}
	if _, e = a.Push(ctx, c, "main", aether.SyncOptions{}); e != nil {
		t.Fatal(e)
	}
	if _, e = b.Pull(ctx, c, "main", aether.SyncOptions{}); e != nil {
		t.Fatal(e)
	}
	p := make([]byte, 1<<20)
	rng := mathrand.New(mathrand.NewSource(2026))
	for i := range p {
		p[i] = byte(rng.Uint32())
	}
	_, e = a.Update("main", func(tx aether.WriteTx) error { return tx.Put([]byte("blob"), p) })
	if e != nil {
		t.Fatal(e)
	}
	blob := aether.Hash32(blake3.Sum256(chunk.EncodeBlob(p)))
	for _, push := range []bool{true, false} {
		clear(r.Gets)
		clear(r.Puts)
		m.reset()
		if push {
			_, e = a.Push(ctx, c, "main", aether.SyncOptions{})
		} else {
			_, e = b.Pull(ctx, c, "main", aether.SyncOptions{})
		}
		if e != nil {
			t.Fatal(e)
		}
		m.mu.Lock()
		if m.body <= len(p) || m.body > len(p)+8192 || m.kinds[chunk.Blob] != 1 || push && r.Puts[blob] != 1 || !push && r.Gets[blob] != 1 {
			t.Error("blob transfer", push, m.body)
		}
		t.Logf("1 MiB blob push=%t body=%d wire_TLS=%d requests=%d", push, m.body, m.wire.Load(), m.requests)
		m.mu.Unlock()
	}
}

func TestSyncTransferBudget(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	store := treeStore(r.Chunks)
	const n = 1000000
	keys := make([]byte, 4*n)
	ms := make([]prolly.Mutation, n)
	for i := range ms {
		k := keys[i*4 : i*4+4]
		binary.BigEndian.PutUint32(k, uint32(i))
		ms[i] = prolly.Mutation{Key: k, Val: []byte{0}}
	}
	root, e := prolly.Build(store, ms)
	if e != nil {
		t.Fatal(e)
	}
	if len(store) != 3328 {
		t.Fatal(len(store))
	}
	base, _ := store.Put(chunk.EncodeCommit(root, 1, nil))
	known := map[aether.Hash32]bool{}
	for h := range store {
		known[h] = true
	}
	var leaves []chunk.View
	var walk func(aether.Hash32)
	walk = func(h aether.Hash32) {
		v := chunk.View(store[h])
		if v.Level() == 0 {
			leaves = append(leaves, v)
			return
		}
		for i := range v.Len() {
			walk(v.Item(i).Hash)
		}
	}
	walk(root)
	for _, spread := range []bool{false, true} {
		t.Run(fmt.Sprintf("spread=%t", spread), func(t *testing.T) {
			c, m := measured(t, r)
			branch := "main"
			delete(r.Refs, branch)
			state, e := c.CompareAndSwapRef(ctx, branch, aether.RefUpdate{NextCommit: &base, Version: fmt.Sprintf("%032x", 1)})
			if e != nil {
				t.Fatal(e)
			}
			open := func(name string) *aether.DB {
				db, e := aether.Open(name, &aether.Options{FS: dst.New(9), Clock: &dst.Clock{Time: 2}})
				if e != nil {
					t.Fatal(e)
				}
				t.Cleanup(func() { db.Close() })
				_, e = db.Pull(ctx, r, branch, aether.SyncOptions{})
				if e != nil {
					t.Fatal(e)
				}
				return db
			}
			src, dest := open("src"), open("dest")
			tip, e := src.Update(branch, func(tx aether.WriteTx) error {
				for i := range 100 {
					k := ms[500000+i].Key
					if spread {
						leaf := leaves[i*len(leaves)/100]
						k = leaf.Key(leaf.Len() / 2)
					}
					if e := tx.Put(k, []byte{1}); e != nil {
						return e
					}
				}
				return nil
			})
			if e != nil {
				t.Fatal(e)
			}
			for _, push := range []bool{true, false} {
				m.reset()
				clear(r.Gets)
				start := time.Now()
				var res aether.SyncResult
				if push {
					res, e = src.Push(ctx, c, branch, aether.SyncOptions{})
				} else {
					res, e = dest.Pull(ctx, c, branch, aether.SyncOptions{})
				}
				if e != nil || res.LocalHead != tip || res.Remote.ETag == state.ETag {
					t.Fatal(push, res, e)
				}
				if push {
					for id := range r.Gets {
						if known[id] {
							t.Fatal("handler rescanned verified closure", id)
						}
					}
				}
				m.mu.Lock()
				want := 4
				if spread {
					want = 146
				}
				trees := m.kinds[chunk.Leaf] + m.kinds[chunk.Internal]
				if trees != want || !spread && m.body > 64<<10 {
					t.Errorf("trees %d body %d", trees, m.body)
				}
				refs, queries := 1, 0
				if push {
					refs, queries = 2, 1
				}
				if m.kinds[chunk.Commit] != 1 || m.kinds[chunk.Schema] != 0 || m.refs != refs || m.queries != queries || m.requests != want+1+refs+queries {
					t.Errorf("chunk kinds %v refs %d missing %d requests %d", m.kinds, m.refs, m.queries, m.requests)
				}
				for id, n := range m.chunks {
					if known[id] || n != 1 {
						t.Error("retransmitted known chunk", id, n)
					}
				}
				t.Logf("push=%t tree=%d/%d commit=%d schema=%d refs=%d body=%d wire_TLS=%d requests=%d missing=%d elapsed=%s", push, trees, 3328+want, m.kinds[chunk.Commit], m.kinds[chunk.Schema], m.refs, m.body, m.wire.Load(), m.requests, m.queries, time.Since(start))
				m.mu.Unlock()
			}
			for h := range store {
				if !known[h] {
					delete(store, h)
				}
			}
		})
	}
}

type countedMissing struct {
	aether.Remote
	queries map[aether.Hash32]int
}

func (r countedMissing) MissingChunks(ctx context.Context, ids []aether.Hash32) ([]aether.Hash32, error) {
	for _, h := range ids {
		r.queries[h]++
	}
	return r.Remote.MissingChunks(ctx, ids)
}

func TestDelayedMergeOverHTTP(t *testing.T) {
	ctx := t.Context()
	client, wire := measured(t, dst.NewRemote())
	open := func(name string) *aether.DB {
		db, err := aether.Open(name, &aether.Options{FS: dst.New(1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	put := func(db *aether.DB, key string, value []byte) aether.Hash32 {
		h, err := db.Update("main", func(tx aether.WriteTx) error { return tx.Put([]byte(key), value) })
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	source, writer := open("source"), open("writer")
	old := put(source, "prior", nil)
	value := bytes.Repeat([]byte("old value"), 300)
	base := put(source, "blob", value)
	if _, err := source.Push(ctx, client, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Pull(ctx, client, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	local := put(writer, "local", nil)
	for i := range 14 {
		put(source, "blob", []byte{byte(i)})
	}
	if _, err := source.Push(ctx, client, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	wire.reset()
	r := countedMissing{client, make(map[aether.Hash32]int)}
	res, err := writer.Sync(ctx, r, "main", aether.SyncOptions{})
	if err != nil || res.Remote.Commit == nil || *res.Remote.Commit != res.LocalHead {
		t.Fatal(res, err)
	}
	wire.mu.Lock()
	defer wire.mu.Unlock()
	for _, h := range []aether.Hash32{old, base, blake3.Sum256(chunk.EncodeBlob(value))} {
		if r.queries[h] != 0 || wire.chunks[h] != 0 {
			t.Fatal(h, r.queries[h], wire.chunks[h])
		}
	}
	if r.queries[local] == 0 || wire.chunks[local] == 0 {
		t.Fatal("new commit missing from transfer")
	}
}
