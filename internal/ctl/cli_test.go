package ctl

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	a "github.com/mayahiro/aether-go"
	s "github.com/mayahiro/aether-go/examples/orders"
	"github.com/mayahiro/aether-go/httpcas"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/record"
	"github.com/mayahiro/aether-go/internal/storage"
)

func seed(t *testing.T) (string, string) {
	path := filepath.Join(t.TempDir(), "data")
	db, e := a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.MigrateSchema(t.Context(), db, "main"); e != nil {
		t.Fatal(e)
	}
	if e = db.Branch("before", "main"); e != nil {
		t.Fatal(e)
	}
	_, e = db.Update("main", func(tx a.WriteTx) error {
		if e := tx.Put([]byte("empty"), nil); e != nil {
			return e
		}
		v, _ := a.EncodeVector([]float32{1, 0}, 2, "cosine")
		n := ""
		return s.PutOrder(tx, s.Order{Key: "a", ID: "z", Amount: math.MinInt64, Note: &n, Embedding: &v})
	})
	if e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	def := filepath.Join(filepath.Dir(path), "search.json")
	if e = os.WriteFile(def, []byte(`{"version":1,"table_id":1,"indexed_fts":[2],"vector":{"field":3,"dimension":2,"metric":"cosine"}}`), 0600); e != nil {
		t.Fatal(e)
	}
	return path, def
}
func image(t *testing.T, p string) []byte {
	t.Helper()
	b, e := os.ReadFile(p)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func TestCommandProcess(t *testing.T) {
	db, def := seed(t)
	target := filepath.Join(filepath.Dir(db), "rows")
	exe := filepath.Join(t.TempDir(), "aetherctl")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", exe, "../../cmd/aetherctl")
	if b, e := build.CombinedOutput(); e != nil {
		t.Fatal(string(b), e)
	}
	invoke := func(want int, args ...string) []byte {
		t.Helper()
		c := exec.CommandContext(t.Context(), exe, args...)
		var out, stderr bytes.Buffer
		c.Stdout = &out
		c.Stderr = &stderr
		e := c.Run()
		code := 0
		if e != nil {
			var exit *exec.ExitError
			if !errors.As(e, &exit) {
				t.Fatal(e)
			}
			code = exit.ExitCode()
		}
		if code != want {
			t.Fatalf("%v: exit %d want %d %s %s", args, code, want, out.String(), stderr.String())
		}
		if slices.Contains(args, "--json") {
			var r struct{ OK bool }
			if e := json.Unmarshal(out.Bytes(), &r); e != nil || r.OK != (want == 0) {
				t.Fatal(out.String(), e)
			}
			if stderr.Len() != 0 {
				t.Fatal(stderr.String())
			}
		} else if want == 0 && (out.Len() == 0 || stderr.Len() != 0 || json.Valid(out.Bytes())) {
			t.Fatalf("invalid human output: %q %q", &out, &stderr)
		}
		return out.Bytes()
	}
	owned, err := a.Open(db, nil)
	if err != nil {
		t.Fatal(err)
	}
	lockedBytes := image(t, db)
	busy := invoke(1, "compact", "--json", db)
	if !bytes.Equal(lockedBytes, image(t, db)) || !bytes.Contains(busy, []byte(a.ErrAlreadyOpen.Error())) {
		t.Fatal(string(busy))
	}
	if err := owned.Close(); err != nil {
		t.Fatal(err)
	}
	invoke(0, "derived", "clean", "--json", db)
	invoke(1, "derived", "clean", "--table", "Order", "--json", db)
	if _, err := os.Lstat(db + ".derived"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("clean created sidecar", err)
	}
	invoke(0, "derived", "rebuild", "--table", "Order", "--definition", def, db)
	invoke(0, "derived", "rebuild", "--json", "--table", "Order", "--definition", def, db)
	before := image(t, db)
	before = append(before, []byte("uncommitted-tail")...)
	if e := os.WriteFile(db, before, 0600); e != nil {
		t.Fatal(e)
	}
	side := image(t, db+".derived")
	for _, cmd := range [][]string{{"inspect", "--table", "Order", "--definition", def}, {"verify", "--strict"}, {"branches"}, {"log", "--limit", "2"}, {"diff", "--from", "before", "--to", "main"}, {"diff", "--from", "before", "--to", "main", "--table", "Order"}, {"export", "--at", "main", "--table", "Order", "--out", target}} {
		for _, jsonMode := range []bool{false, true} {
			args := slices.Clone(cmd)
			if jsonMode {
				args = append(args, "--json")
			}
			invoke(0, append(args, db)...)
			if !bytes.Equal(before, image(t, db)) || !bytes.Equal(side, image(t, db+".derived")) {
				t.Fatal(cmd, "changed input or sidecar")
			}
		}
	}
	var row struct {
		Key    string
		Fields obj
	}
	if e := json.Unmarshal(image(t, target), &row); e != nil || row.Key != "YQ==" || row.Fields["amount"] != "-9223372036854775808" || row.Fields["note"] != "" || row.Fields["embedding"] != "AACAPwAAAAA=" {
		t.Fatal(row, e)
	}
	for _, dest := range []string{db, db + ".derived", filepath.Join(filepath.Dir(db), "linked")} {
		if strings.HasSuffix(dest, "linked") {
			if e := os.Link(db, dest); e != nil {
				t.Fatal(e)
			}
		}
		invoke(1, "export", "--json", "--out", dest, "--table", "Order", db)
	}
	invoke(2, "compact", "--keep-last", "-1", "--json", db)
	if !bytes.Equal(before, image(t, db)) || !bytes.Equal(side, image(t, db+".derived")) {
		t.Fatal("invalid retention changed bytes")
	}
	if e := os.Remove(filepath.Join(filepath.Dir(db), "linked")); e != nil {
		t.Fatal(e)
	}
	invoke(0, "derived", "clean", "--json", "--table", "Order", "--definition", def, db)
	if _, e := os.Stat(db + ".derived"); e != nil {
		t.Fatal(e)
	}
	invoke(0, "derived", "clean", "--json", db)
	invoke(0, "derived", "clean", "--json", db)
	if _, e := os.Stat(db + ".derived"); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	owned, err = a.Open(db, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = owned.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("more"), nil) })
	if err != nil {
		t.Fatal(err)
	}
	if err = owned.Close(); err != nil {
		t.Fatal(err)
	}
	var compact struct{ Result map[string]int64 }
	if err := json.Unmarshal(invoke(0, "compact", "--keep-last", "1", "--json", db), &compact); err != nil {
		t.Fatal(err)
	}
	compactKeys := []string{"after_bytes", "before_bytes", "duration_ns", "live_chunks", "reclaimed_bytes"}
	if keys := slices.Sorted(maps.Keys(compact.Result)); !slices.Equal(keys, compactKeys) {
		t.Errorf("compact result keys = %v, want %v", keys, compactKeys)
	}
	stats := compact.Result
	if stats["after_bytes"] != int64(len(image(t, db))) || stats["reclaimed_bytes"] != max(0, stats["before_bytes"]-stats["after_bytes"]) ||
		stats["before_bytes"] <= 0 || stats["live_chunks"] <= 0 || stats["duration_ns"] <= 0 {
		t.Errorf("unexpected compact statistics: %v", stats)
	}
	invoke(0, "compact", "--keep-duration", "1s", "--json", db)
	invoke(0, "verify", "--json", db)
	invoke(0, "verify", "--strict", "--json", db)
	invoke(3, "verify", "--no-history-cut", "--json", db)
	invoke(3, "verify", "--strict", "--no-history-cut", "--json", db)
	legacy := filepath.Join(t.TempDir(), "legacy")
	owned, err = a.Open(legacy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = owned.Close(); err != nil {
		t.Fatal(err)
	}
	original := append(image(t, legacy), []byte("uncommitted tail")...)
	original[8] = 2
	if err = os.WriteFile(legacy, original, 0600); err != nil {
		t.Fatal(err)
	}
	for _, flags := range [][]string{{"--keep-duration", "1s"}, {"--keep-last", "1"}} {
		result := invoke(1, append([]string{"compact"}, append(flags, "--json", legacy)...)...)
		if !bytes.Contains(result, []byte("corrupt")) || !bytes.Equal(original, image(t, legacy)) {
			t.Fatal(string(result))
		}
	}
	invoke(0, "compact", "--keep-all", "--json", db)
	containsAll(t, string(invoke(0, "help", "compact")), "\nResult: before_bytes, after_bytes, reclaimed_bytes, live_chunks, duration_ns\n")
	containsAll(t, string(invoke(0, "compact", "--keep-all", db)), compactKeys...)
	invoke(2, "sync", "push", "--partial", "--json", db)
	invoke(2, "sync", "status", "--secret-access-key", "x", "--json", db)
	for _, b := range [][]byte{nil, []byte("damaged")} {
		p := filepath.Join(t.TempDir(), "db")
		os.WriteFile(p, b, 0600)
		invoke(1, "verify", "--json", p)
		if !bytes.Equal(b, image(t, p)) {
			t.Fatal("modified malformed input")
		}
		if _, e := os.Stat(p + ".derived"); !errors.Is(e, os.ErrNotExist) {
			t.Fatal(e)
		}
	}
	p := filepath.Join(t.TempDir(), "absent")
	invoke(1, "inspect", "--json", p)
	invoke(1, "derived", "clean", "--json", p)
	if _, e := os.Stat(p + ".derived"); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	if _, e := os.Stat(p); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	foreign := []byte("unowned")
	os.WriteFile(db+".derived", foreign, 0600)
	invoke(1, "derived", "clean", "--json", db)
	if !bytes.Equal(foreign, image(t, db+".derived")) {
		t.Fatal("deleted foreign sidecar")
	}
}

type serving func(http.ResponseWriter, *http.Request)

func (fn serving) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	fn(w, r)
	return w.Result(), nil
}
func TestStatusWithoutLocalBranch(t *testing.T) {
	path, _ := seed(t)
	t.Setenv("AETHER_REMOTE_TOKEN", "")
	const endpoint = "https://cas.test"
	client, err := httpcas.NewClient(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	r := dst.NewRemote()
	handler := httpcas.NewHandler(dst.Sink{Remote: r})
	prior := http.DefaultTransport
	http.DefaultTransport = serving(handler.ServeHTTP)
	defer func() { http.DefaultTransport = prior }()
	f, err := (storage.OSFS{}).OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	store, names, err := storage.Recover(f)
	if err != nil {
		t.Fatal(err)
	}
	h := names["main"]
	edit := storage.EditMeta(store.Meta)
	value := make([]byte, 50)
	copy(value, h[:])
	value[32] = 0xab
	edit.Set(storage.BranchKey(5, client.ID(), "pending"), string(value))
	stage := storage.Stage{Base: store, Meta: edit}
	if err := stage.FinalizeMetadata(); err != nil {
		t.Fatal(err)
	}
	next, err := stage.Persist(f, store.Refs, new([storage.BlockSize]byte))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(next.Release(), store.Release(), f.Close()); err != nil {
		t.Fatal(err)
	}
	unknown := a.Hash32{42}
	for name, head := range map[string]*a.Hash32{"known": &h, "unknown": &unknown, "deleted": nil} {
		r.Refs[name] = a.RefState{Commit: head, ETag: `"v1"`, Version: "00112233445566778899aabbccddeeff"}
	}
	before := image(t, path)
	for _, branch := range []string{"pending", "known", "unknown", "deleted", "absent"} {
		var out bytes.Buffer
		code := Run(t.Context(), []string{"sync", "status", "--json", "--remote", endpoint, "--branch", branch, path}, &out, &out)
		if branch == "absent" {
			if code != 1 || !strings.Contains(out.String(), `"kind":"not_found"`) {
				t.Fatal(code, out.String())
			}
			continue
		}
		var data struct{ Result obj }
		if code != 0 || json.Unmarshal(out.Bytes(), &data) != nil {
			t.Fatal(branch, code, out.String())
		}
		v := data.Result
		if local, ok := v["local_head"]; !ok || local != nil || v["ahead"] != float64(0) {
			t.Fatal(branch, v)
		}
		switch branch {
		case "pending":
			if v["pending_cas"] != fmt.Sprintf("%x", value[32:48]) || v["behind"] != float64(0) {
				t.Fatal(v)
			}
		case "known":
			if v["remote_head"] != h.String() || v["behind"] != float64(2) {
				t.Fatal(v)
			}
		case "unknown":
			if v["remote_head"] != unknown.String() || v["behind"] != nil || v["reason"] == nil {
				t.Fatal(v)
			}
		}
	}
	if !bytes.Equal(before, image(t, path)) {
		t.Fatal("status changed the database")
	}
}

func TestPlaintextRemoteCredentials(t *testing.T) {
	t.Setenv("AWS_ENDPOINT_URL", "http://127.0.0.1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-only")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AETHER_REMOTE_TOKEN", "test-only")
	path, _ := seed(t)
	prior := http.DefaultTransport
	defer func() { http.DefaultTransport = prior }()
	for _, tc := range []struct {
		remote, auth string
		code         int
	}{{"s3://bucket", "AWS4-HMAC-SHA256 ", 1}, {"http://127.0.0.1", "Bearer test-only", 2}, {"http://127.0.0.1", "", 0}} {
		if tc.auth == "" {
			t.Setenv("AETHER_REMOTE_TOKEN", "")
		}
		calls := 0
		http.DefaultTransport = serving(func(w http.ResponseWriter, r *http.Request) {
			calls++
			auth := r.Header.Get("Authorization")
			if r.URL.Scheme != "http" || !strings.HasPrefix(auth, tc.auth) || tc.auth == "" && auth != "" {
				t.Error("unexpected remote authorization")
			}
			if r.Method == "HEAD" {
				w.WriteHeader(200)
				return
			}
			w.WriteHeader(404)
		})
		run := func(want int, flags ...string) {
			t.Helper()
			var out bytes.Buffer
			args := append([]string{"sync", "status", "--json", "--remote", tc.remote}, flags...)
			if code := Run(t.Context(), append(args, path), &out, &out); code != want || !json.Valid(out.Bytes()) {
				t.Fatal(tc.remote, code, out.String())
			}
		}
		run(tc.code)
		if tc.code != 0 {
			if calls != 0 {
				t.Fatal("sent credentials without opt-in")
			}
			run(0, "--allow-insecure-http")
		}
		if calls == 0 {
			t.Fatal("expected HTTP request")
		}
	}
}

func TestSyncCommands(t *testing.T) {
	for _, backend := range []string{"http", "s3"} {
		t.Run(backend, func(t *testing.T) {
			db, def := seed(t)
			other := filepath.Join(t.TempDir(), "partial")
			prior := http.DefaultTransport
			defer func() { http.DefaultTransport = prior }()
			remote := "https://cas.test"
			var transport serving
			if backend == "http" {
				t.Setenv("AETHER_REMOTE_TOKEN", "test-only")
				handler := httpcas.NewHandler(dst.Sink{Remote: dst.NewRemote()})
				transport = func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Authorization") != "Bearer test-only" {
						t.Error("missing bearer")
					}
					handler.ServeHTTP(w, r)
				}
			} else {
				remote = "s3://bucket/data"
				t.Setenv("AWS_ACCESS_KEY_ID", "test-only")
				t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
				t.Setenv("AWS_REGION", "auto")
				type object struct {
					data []byte
					tag  string
				}
				objects := map[string]object{}
				var mu sync.Mutex
				transport = func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					if "https://"+r.Host != os.Getenv("AWS_ENDPOINT_URL") {
						t.Errorf("S3 endpoint host %q", r.Host)
					}
					if !strings.Contains(r.Header.Get("Authorization"), "/auto/s3/aws4_request") {
						t.Error("missing SigV4")
					}
					key := r.URL.Path
					ref := strings.Contains(key, "/refs/")
					if r.Method == "GET" || ref && r.Method == "PUT" {
						if r.Header.Get("Accept-Encoding") != "identity" || !strings.Contains(r.Header.Get("Authorization"), "accept-encoding") {
							t.Errorf("unsigned or missing identity for %s %s", r.Method, key)
						}
					}
					if key == "/bucket" {
						w.WriteHeader(200)
						return
					}
					o, ok := objects[key]
					if r.Method == "PUT" {
						if r.Header.Get("If-Match") == "" && r.Header.Get("If-None-Match") != "*" {
							t.Error("unconditional PUT")
						}
						if match := r.Header.Get("If-Match"); match != "" && match != o.tag || r.Header.Get("If-None-Match") == "*" && ok {
							w.WriteHeader(412)
							return
						}
						raw, e := io.ReadAll(r.Body)
						if e != nil {
							t.Error(e)
						}
						o = object{raw, fmt.Sprintf("\"%d\"", len(objects)+1)}
						objects[key] = o
						ok = true
					}
					if !ok {
						w.WriteHeader(404)
						return
					}
					w.Header().Set("ETag", o.tag)
					if ref && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
						w.Header().Set("ETag", "W/"+o.tag)
						if r.Method == "GET" {
							w.Header().Set("Content-Encoding", "gzip")
							z := gzip.NewWriter(w)
							_, _ = z.Write(o.data)
							_ = z.Close()
							return
						}
					}
					if r.Method == "GET" {
						w.Write(o.data)
					} else {
						w.WriteHeader(200)
					}
				}
			}
			if backend == "s3" {
				tr := dst.PipeTransport(t, http.HandlerFunc(transport))
				tr.Proxy = nil
				tr.DialTLSContext = tr.DialContext
				http.DefaultTransport = tr
				t.Setenv("AWS_ENDPOINT_URL", "https://127.0.0.1")
			} else {
				http.DefaultTransport = transport
			}
			call := func(want int, args ...string) {
				t.Helper()
				var out, stderr bytes.Buffer
				code := Run(t.Context(), args, &out, &stderr)
				if code != want {
					t.Fatal(args, code, out.String(), stderr.String())
				}
				if slices.Contains(args, "--json") {
					var r struct{ OK bool }
					if e := json.Unmarshal(out.Bytes(), &r); e != nil || r.OK != (want == 0) || stderr.Len() != 0 {
						t.Fatalf("invalid JSON output: %q %q", &out, &stderr)
					}
				} else if out.Len() == 0 || stderr.Len() != 0 || json.Valid(out.Bytes()) {
					t.Fatalf("invalid human output: %q %q", &out, &stderr)
				}
			}
			source, e := a.Open(db, nil)
			if e != nil {
				t.Fatal(e)
			}
			_, e = source.Update("main", func(tx a.WriteTx) error { return s.PutOrder(tx, s.Order{Key: "z", ID: strings.Repeat("large", 8192)}) })
			if e != nil {
				t.Fatal(e)
			}
			source.Close()
			call(0, "sync", "push", "--remote", remote, "--concurrency", "1", "--json", db)
			if backend == "s3" {
				source, e = a.Open(db, nil)
				if e != nil {
					t.Fatal(e)
				}
				_, e = source.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("second"), nil) })
				if closeErr := source.Close(); e != nil || closeErr != nil {
					t.Fatal(e, closeErr)
				}
				call(0, "sync", "push", "--remote", remote, "--json", db)
			}
			call(0, "derived", "rebuild", "--table", "Order", "--definition", def, "--json", db)
			before := image(t, db)
			side := image(t, db+".derived")
			call(0, "sync", "status", "--remote", remote, "--json", db)
			call(0, "sync", "status", "--remote", remote, db)
			if !bytes.Equal(before, image(t, db)) || !bytes.Equal(side, image(t, db+".derived")) {
				t.Fatal("status changed db or sidecar")
			}
			call(0, "sync", "pull", "--remote", remote, "--concurrency", "4", "--partial", "--json", other)
			partial := image(t, other)
			call(0, "verify", "--json", other)
			call(3, "verify", "--strict", "--json", other)
			dest := other + ".jsonl"
			os.WriteFile(dest, []byte("preserve"), 0600)
			call(1, "export", "--table", "Order", "--out", dest, "--json", other)
			if string(image(t, dest)) != "preserve" {
				t.Fatal("partial export replaced prior output")
			}
			tmp, _ := filepath.Glob(filepath.Join(filepath.Dir(dest), ".aether-export-*"))
			if len(tmp) != 0 {
				t.Fatal(tmp)
			}
			if !bytes.Equal(partial, image(t, other)) {
				t.Fatal("strict modified partial DB")
			}
			call(0, "sync", "pull", "--remote", remote, "--preserve-history-boundaries", "--json", other)
			call(0, "verify", "--strict", "--json", other)
		})
	}
}
func TestLosslessExport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, e := a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	ts := a.TableSchema{TableID: 7, Name: "T"}
	for i, typ := range []a.FieldType{a.FieldFloat64, a.FieldBytes, a.FieldHash32, a.FieldTimestampNS, a.FieldUint64} {
		ts.Fields = append(ts.Fields, a.FieldSchema{FieldID: uint16(i), Name: fmt.Sprint(i), Type: typ, Nullable: true})
	}
	_, e = db.Update("main", func(tx a.WriteTx) error {
		if e := tx.SetSchema(a.Schema{Version: 1, Tables: []a.TableSchema{ts}}); e != nil {
			return e
		}
		c, e := tx.Table(7)
		if e != nil {
			return e
		}
		for i, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			if e = c.Put([]byte{byte(i)}, a.RecordBuilder{Values: []any{v, []byte{}, [32]byte{}, int64(-1), uint64(math.MaxUint64)}}); e != nil {
				return e
			}
		}
		return c.Put([]byte{4}, a.RecordBuilder{})
	})
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	out := path + ".jsonl"
	_, e = execute(context.Background(), options{db: path, out: out, table: "T", at: "main", cmd: "export"})
	if e != nil {
		t.Fatal(e)
	}
	text := string(image(t, out))
	for _, v := range []string{"\"NaN\"", "\"+Inf\"", "\"-Inf\"", "\"18446744073709551615\"", "\"-1\"", "\"\"", "null", strings.Repeat("0", 64)} {
		if !strings.Contains(text, v) {
			t.Fatal(text, v)
		}
	}
}

func TestDeclaredHistoryBoundary(t *testing.T) {
	path, _ := seed(t)
	fs := storage.OSFS{}
	f, e := fs.OpenOwned(path)
	if e != nil {
		t.Fatal(e)
	}
	store, names, e := storage.Recover(f)
	if e != nil {
		t.Fatal(e)
	}
	h := names["main"]
	v, e := store.Borrow(h)
	if e != nil {
		t.Fatal(e)
	}
	p := v.Parent(0)
	edit := storage.EditMeta(store.Meta)
	edit.Set(storage.HistoryKey(h, 0), string(p[:]))
	stage := storage.Stage{Base: store, Meta: edit}
	if e = stage.FinalizeMetadata(); e != nil {
		t.Fatal(e)
	}
	next, e := stage.Persist(f, store.Refs, new([storage.BlockSize]byte))
	if e != nil {
		t.Fatal(e)
	}
	next.Release()
	store.Release()
	f.Close()
	before := image(t, path)
	var out bytes.Buffer
	ctx := t.Context()
	for _, tc := range []struct {
		args []string
		code int
	}{{[]string{"verify", "--json"}, 0}, {[]string{"verify", "--strict", "--json"}, 0}, {[]string{"verify", "--no-history-cut", "--json"}, 3}, {[]string{"log", "--json"}, 0}} {
		out.Reset()
		if got := Run(ctx, append(tc.args, path), &out, io.Discard); got != tc.code || !strings.Contains(out.String(), "history_cut") {
			t.Fatal(tc.args, got, out.String())
		}
	}
	if !bytes.Equal(before, image(t, path)) {
		t.Fatal("read-only history changed")
	}
}

func TestVerifyBoundaryMatrix(t *testing.T) {
	ctx := t.Context()
	remote := dst.NewRemote()
	src, err := a.Open(filepath.Join(t.TempDir(), "source"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, key := range []string{"one", "two"} {
		if _, err := src.Update("main", func(tx a.WriteTx) error {
			return tx.Put([]byte(key), bytes.Repeat([]byte(key), 2048))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.Branch("incoming", "main"); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Push(ctx, remote, "incoming", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, missing := range []bool{false, true} {
		for _, cut := range []bool{false, true} {
			t.Run(fmt.Sprintf("missing=%t/cut=%t", missing, cut), func(t *testing.T) {
				path := verifyFixture(t, remote, missing, cut)
				dbBytes, side := image(t, path), image(t, path+".derived")
				for _, flags := range [][]string{nil, {"--strict"}, {"--no-history-cut"}, {"--strict", "--no-history-cut"}} {
					want := 0
					if missing && slices.Contains(flags, "--strict") || cut && slices.Contains(flags, "--no-history-cut") {
						want = 3
					}
					args := append([]string{"verify"}, flags...)
					run := func(flags ...string) string {
						t.Helper()
						argv := append(slices.Clone(args), flags...)
						var out, stderr bytes.Buffer
						if code := Run(ctx, append(argv, path), &out, &stderr); code != want || stderr.Len() != 0 {
							t.Fatalf("%v: code %d, stdout %s, stderr %s", argv, code, &out, &stderr)
						}
						if !bytes.Equal(dbBytes, image(t, path)) || !bytes.Equal(side, image(t, path+".derived")) {
							t.Fatal(argv, "verification changed the DB or sidecar")
						}
						return out.String()
					}
					m, c := verifyJSONResult(t, run("--json"), missing, cut, want)
					human := run()
					containsAll(t, human, "generation", "boundaries", fmt.Sprintf("missing_count  %d", m), fmt.Sprintf("history_cut_count  %d", c))
					if want == 3 {
						containsAll(t, human, "incomplete_closure", fmt.Sprintf("missing=%d, history_cut=%d", m, c))
					}
				}
			})
		}
	}
}

func verifyFixture(t *testing.T, remote a.Remote, missing, cut bool) string {
	t.Helper()
	ctx := t.Context()
	path, def := seed(t)
	db, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("more"), nil) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if cut && Run(ctx, []string{"compact", "--keep-last", "1", path}, io.Discard, io.Discard) != 0 {
		t.Fatal("compact --keep-last 1")
	}
	if missing {
		db, err = a.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pull(ctx, remote, "incoming", a.SyncOptions{Mode: a.SyncPartial}); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if Run(ctx, []string{"derived", "rebuild", "--table", "Order", "--definition", def, path}, io.Discard, io.Discard) != 0 {
		t.Fatal("build sidecar")
	}
	return path
}

func verifyJSONResult(t *testing.T, output string, missing, cut bool, want int) (int, int) {
	t.Helper()
	var reply struct {
		OK     bool
		Error  *struct{ Kind, Message string }
		Result struct {
			Generation uint64
			Boundaries []struct {
				Owner, Target, Reason string
				Role                  *uint8
				Slot                  *uint16
			}
			Missing *int `json:"missing_count"`
			Cut     *int `json:"history_cut_count"`
		}
	}
	if err := json.Unmarshal([]byte(output), &reply); err != nil || reply.OK != (want == 0) || (reply.Error != nil) != (want == 3) {
		t.Fatal(output, err)
	}
	r := reply.Result
	counts := map[string]int{}
	for _, edge := range r.Boundaries {
		if edge.Reason != "missing" && edge.Reason != "history_cut" || edge.Role == nil || edge.Slot == nil {
			t.Fatal(edge)
		}
		for _, address := range []string{edge.Owner, edge.Target} {
			if _, err := a.ParseHash32(address); err != nil {
				t.Fatal(edge, err)
			}
		}
		counts[edge.Reason]++
	}
	if r.Generation == 0 || r.Boundaries == nil || r.Missing == nil || r.Cut == nil ||
		*r.Missing != counts["missing"] || *r.Cut != counts["history_cut"] ||
		(*r.Missing > 0) != missing || (*r.Cut > 0) != cut {
		t.Fatal(output)
	}
	if reply.Error != nil {
		if reply.Error.Kind != "incomplete_closure" {
			t.Fatal(reply.Error)
		}
		containsAll(t, reply.Error.Message, fmt.Sprintf("missing=%d, history_cut=%d", *r.Missing, *r.Cut))
	}
	return *r.Missing, *r.Cut
}

func TestScopedCleanAndModelMismatch(t *testing.T) {
	path, _ := seed(t)
	db, e := a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	_, e = db.Update("main", func(tx a.WriteTx) error {
		return tx.SetSchema(a.Schema{Version: 2, Tables: []a.TableSchema{
			{TableID: 1, Name: "Order", Fields: []a.FieldSchema{{FieldID: 0, Name: "id", Type: a.FieldString}, {FieldID: 1, Name: "amount", Type: a.FieldInt64}, {FieldID: 2, Name: "note", Type: a.FieldString, Nullable: true}, {FieldID: 3, Name: "embedding", Type: a.FieldBytes, Nullable: true}}},
			{TableID: 2, Name: "Other", Fields: []a.FieldSchema{{Name: "text", Type: a.FieldString}}}}})
	})
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	call := func(code int, args ...string) obj {
		t.Helper()
		var b bytes.Buffer
		n := Run(t.Context(), append(args, "--json", path), &b, io.Discard)
		if n != code {
			t.Fatal(n, args, b.String())
		}
		var r obj
		json.Unmarshal(b.Bytes(), &r)
		return r
	}
	for _, name := range []string{"Order", "Other"} {
		call(0, "derived", "rebuild", "--kind", "columnar", "--table", name)
	}
	model := filepath.Join("..", "..", "internal", "vector", "testdata", "tiny.aemb")
	definition := path + ".json"
	text := fmt.Sprintf(`{"version":1,"table_id":1,"indexed_fts":[],"vector":{"auto_embed_from_field":2,"dimension":2,"metric":"cosine","model_id":"local","model_hash":"%s"}}`, strings.Repeat("0", 64))
	os.WriteFile(definition, []byte(text), 0600)
	before := image(t, path+".derived")
	r := call(1, "derived", "rebuild", "--table", "Order", "--kind", "vector", "--definition", definition, "--model", model)
	if r["error"].(map[string]any)["kind"] != "model_mismatch" || !bytes.Equal(before, image(t, path+".derived")) {
		t.Fatal(r)
	}
	os.WriteFile(definition, []byte(`{"version":1,"table_id":1,"indexed_fts":[2]}`), 0600)
	checkIndexes := func(at string, column, other, fts bool) {
		t.Helper()
		r := call(0, "inspect", "--at", at, "--definition", definition)
		idx := r["result"].(map[string]any)["derived"].(map[string]any)["indexes"].(map[string]any)
		order := idx["Order"].(map[string]any)
		if order["columnar"] != column || order["fts.2"] != fts || other && idx["Other"].(map[string]any)["columnar"] != true {
			t.Fatal(at, idx)
		}
	}
	call(0, "derived", "rebuild", "--table", "Order", "--at", "before", "--kind", "fts", "--definition", definition)
	call(0, "derived", "clean", "--table", "Order")
	checkIndexes("main", false, true, false)
	checkIndexes("before", false, false, true)
	call(0, "derived", "rebuild", "--table", "Order", "--definition", definition)
	mainBefore, sideBefore := image(t, path), image(t, path+".derived")
	r = call(1, "derived", "clean", "--table", "Order")
	if !strings.Contains(fmt.Sprint(r["error"]), "--definition") || !bytes.Equal(mainBefore, image(t, path)) || !bytes.Equal(sideBefore, image(t, path+".derived")) {
		t.Fatal("unidentified entry", r)
	}
	call(0, "derived", "clean", "--table", "Order", "--definition", definition)
	checkIndexes("main", false, true, false)
	checkIndexes("before", false, false, true)
}

func TestMaintenanceDoesNotCreateVanishedDatabase(t *testing.T) {
	path, def := seed(t)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"compact"}, {"compact", "--keep-last", "1"}, {"derived", "clean"}, {"derived", "clean", "--table", "Order"},
		{"derived", "rebuild", "--table", "Order", "--definition", def}, {"sync", "push", "--remote", "https://cas.test"},
	} {
		var out, stderr bytes.Buffer
		code := Run(t.Context(), append(args, "--json", path), &out, &stderr)
		if code != 1 || !bytes.Contains(out.Bytes(), []byte(`"kind":"not_found"`)) {
			t.Fatal(args, code, out.String())
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal(args, err)
		}
	}
}

func TestPullLegacyTipLeavesDestinationAbsent(t *testing.T) {
	r := dst.NewRemote()
	raw := make([]byte, 88)
	copy(raw, []byte{0x7b, 0xae, 1, 3})
	binary.LittleEndian.PutUint32(raw[8:], 72)
	h := a.Hash32(blake3.Sum256(raw))
	r.Chunks[h] = raw
	r.Refs["main"] = a.RefState{Commit: &h, Version: "0123456789abcdef0123456789abcdef", ETag: "\"legacy\""}
	handler := httpcas.NewHandler(dst.Sink{Remote: r})
	prior := http.DefaultTransport
	http.DefaultTransport = serving(handler.ServeHTTP)
	defer func() { http.DefaultTransport = prior }()
	path := filepath.Join(t.TempDir(), "absent")
	x := options{cmd: "sync", action: "pull", remote: "https://cas.test", branch: "main", db: path}
	_, err := execute(t.Context(), x)
	if !errors.Is(err, a.ErrCorruptChunk) || r.Gets[h] != 1 {
		t.Fatal(err, r.Gets)
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestInspectFormatAndIndexes(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty")
	db, err := a.Open(empty, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	populated, _ := seed(t)
	for _, path := range []string{empty, populated} {
		var out, stderr bytes.Buffer
		if Run(t.Context(), []string{"inspect", "--json", path}, &out, &stderr) != 0 {
			t.Fatal(out.String(), stderr.String())
		}
		var reply struct {
			Result struct {
				Format  int
				Derived struct{ Indexes map[string]map[string]bool }
			}
		}
		if err := json.Unmarshal(out.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		indexes := reply.Result.Derived.Indexes
		if reply.Result.Format != 1 || indexes == nil || (len(indexes) == 0) != (path == empty) {
			t.Fatal(reply)
		}
		if path == populated {
			if _, ok := indexes["Order"]["columnar"]; !ok {
				t.Fatal(indexes)
			}
		}
	}
}

func TestScopedDerivedUsesOwnedDatabaseAfterRename(t *testing.T) {
	path, definition := seed(t)
	replacement, _ := seed(t)
	prepare := func(p string) {
		db, err := a.Open(p, nil)
		if err != nil {
			t.Fatal(err)
		}
		if p == replacement {
			if err = db.Branch("replacement", "main"); err != nil {
				t.Fatal(err)
			}
		}
		if err = db.RebuildDerived(t.Context(), a.QueryTarget{Branch: "main"}, 1, "columnar", nil, nil); err != nil {
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	prepare(path)
	prepare(replacement)
	db, err := a.Open(path, &a.Options{FS: existingFS{}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, suffix := range []string{"", ".derived"} {
		if err = os.Rename(replacement+suffix, path+suffix); err != nil {
			t.Fatal(err)
		}
	}
	before := image(t, path+".derived")
	for _, action := range []string{"clean", "rebuild"} {
		x := options{cmd: "derived", action: action, db: path, at: "branch:replacement", table: "Order", kind: "columnar"}
		if _, err = runDerived(t.Context(), db, x); !errors.Is(err, a.ErrBranchNotFound) {
			t.Fatal(action, err)
		}
		x.at = "main"
		_, _ = runDerived(t.Context(), db, x)
		x.definition = definition
		_, _ = runDerived(t.Context(), db, x)
		if !bytes.Equal(before, image(t, path+".derived")) {
			t.Fatal(action, "changed replacement sidecar")
		}
	}
}

func TestSnapshotCommand(t *testing.T) {
	path, definition := seed(t)
	out := path + ".snapshot"
	cli := buildCLI(t, "aetherctl")
	cli.run(t, 0, "derived", "rebuild", "--table", "Order", "--definition", definition, path)
	db, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Branch("a,b", "main"); err != nil {
		t.Fatal(err)
	}
	src, side := image(t, path), image(t, path+".derived")
	result, stderr := cli.run(t, 0, "snapshot", "--out", out, "--keep-last", "1", "--branch", "main", "--branch", "a,b", "--branch", "main", "--json", path)
	var envelope struct {
		OK     bool
		Result map[string]json.RawMessage
	}
	if err := json.Unmarshal([]byte(result), &envelope); err != nil || !envelope.OK || stderr != "" {
		t.Fatal(result, stderr, err)
	}
	keys := slices.Sorted(maps.Keys(envelope.Result))
	if !slices.Equal(keys, []string{"after_bytes", "before_bytes", "branches", "duration_ns", "live_chunks", "out", "reclaimed_bytes"}) {
		t.Fatal(keys)
	}
	var dest string
	if json.Unmarshal(envelope.Result["out"], &dest) != nil || dest != out || string(envelope.Result["branches"]) != `["a,b","main"]` {
		t.Fatal(result)
	}
	verified, _ := cli.run(t, 0, "verify", "--strict", "--json", out)
	containsAll(t, verified, `"missing_count":0`, `"history_cut_count":1`)
	ro, err := a.OpenReadOnly(out)
	if err != nil {
		t.Fatal(err)
	}
	names, err := ro.Branches()
	sourceRows := path + ".source.jsonl"
	copyRows := path + ".copy.jsonl"
	for dbPath, rows := range map[string]string{path: sourceRows, out: copyRows} {
		cli.run(t, 0, "export", "--table", "Order", "--out", rows, dbPath)
	}
	if !bytes.Equal(image(t, sourceRows), image(t, copyRows)) {
		t.Fatal("typed rows differ")
	}
	ro.Close()
	if err != nil || !slices.Equal(names, []string{"a,b", "main"}) {
		t.Fatal(names, err)
	}
	for _, flags := range [][]string{{"--keep-all"}, {"--keep-duration", "24h"}, {"--keep-last", "2", "--keep-duration", "1h"}} {
		args := append([]string{"snapshot", "--out", out}, flags...)
		result, _ := cli.run(t, 0, append(args, path)...)
		containsAll(t, result, "before_bytes", "branches")
	}
	for _, args := range [][]string{{}, {"--out", out, "--keep-all", "--keep-last", "0"}, {"--out", out, "--keep-all", "--keep-duration", "1s"}, {"--out", out, "--keep-duration=-1s"}, {"--out", out, "--keep-last=-1"}} {
		cli.run(t, 2, append(append([]string{"snapshot"}, args...), path)...)
	}
	cli.run(t, 1, "snapshot", "--out", path, path)
	cli.run(t, 1, "snapshot", "--out", path+".derived", path)
	if !bytes.Equal(src, image(t, path)) || !bytes.Equal(side, image(t, path+".derived")) {
		t.Fatal("snapshot command modified source")
	}
	help := cli.help(t, "help", "snapshot")
	if help != cli.help(t, "snapshot", "--help") {
		t.Fatal("inconsistent snapshot help")
	}
	containsAll(t, help, "[read-only, no lock]", "--out", "--keep-all", "--keep-last", "--keep-duration", "--branch", "--json", "Exit codes", "Examples")
}

func TestVerifySecondaryIndexOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, e := a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	_, e = db.Update("main", func(tx a.WriteTx) error {
		schema := a.Schema{Version: 1, Tables: []a.TableSchema{{TableID: 1, Name: "T", Fields: []a.FieldSchema{{Name: "f", Type: a.FieldString}}}}}
		if err := a.RegisterSchemaWithIndexes(tx, schema, []a.IndexDefinition{{TableID: 1, IndexID: 1, Columns: []a.IndexColumn{{FieldID: 0}}}}); err != nil {
			return err
		}
		c, err := tx.Table(1)
		if err != nil {
			return err
		}
		return c.Put([]byte("k"), a.RecordBuilder{Values: []any{"value"}})
	})
	if e != nil {
		t.Fatal(e)
	}
	if e = db.Branch("shared", "main"); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	for _, enabled := range []bool{false, true} {
		args := []string{"verify", "--json"}
		if enabled {
			args = append(args, "--verify-indexes")
		}
		var out, stderr bytes.Buffer
		if exit := Run(t.Context(), append(args, path), &out, &stderr); exit != 0 {
			t.Fatal(exit, stderr.String())
		}
		var data struct{ Result map[string]any }
		if err := json.Unmarshal(out.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
		value, ok := data.Result["indexes_verified"]
		if ok != enabled || enabled && value != true {
			t.Fatal(out.String())
		}
	}
}

func commandEnvelope(t *testing.T, code int, path string, args ...string) obj {
	t.Helper()
	var out, stderr bytes.Buffer
	got := Run(t.Context(), append(args, "--json", path), &out, &stderr)
	var envelope obj
	if err := json.Unmarshal(out.Bytes(), &envelope); err != nil || got != code || stderr.Len() != 0 || envelope["ok"] != (code == 0) {
		t.Fatalf("%v: exit %d, %s %s", args, got, out.String(), stderr.String())
	}
	return envelope
}

func verificationFixture(t *testing.T, partial bool) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data")
	f, err := (storage.OSFS{}).OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	base, _, err := storage.Recover(f)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Release()
	stage := storage.Stage{Base: base}
	put := func(p []byte) a.Hash32 {
		h, e := stage.Put(p)
		if e != nil {
			t.Fatal(e)
		}
		return h
	}
	sh := a.Hash32{1}
	var root a.Hash32
	if !partial {
		schema := record.Schema{Version: 1, Tables: []record.TableSchema{{TableID: 1, Name: "T", Fields: []record.FieldSchema{{Name: "v", Type: record.Bool}}}}}
		p, e := chunk.EncodeSchema(schema)
		if e != nil {
			t.Fatal(e)
		}
		sh = put(p)
		d := index.Definition{TableID: 1, IndexID: 1, Unique: true, Columns: []index.Column{{FieldID: 0}}}
		root = put(chunk.EncodeTree(0, []chunk.Item{{Key: append(index.IDOf(d).Prefix(2), 1), Val: []byte("missing-row")}, {Key: index.IDOf(d).Prefix(3), Val: index.DefinitionValue(d)}}))
	}
	head := put(chunk.EncodeCommitRoots(a.Hash32{}, root, sh, 0, nil))
	if partial {
		stage.Meta = storage.EditMeta(base.Meta)
		id := a.Hash32{2}
		stage.Meta.Set("\x01", string(id[:]))
		stage.Meta.Set(storage.EdgeKey(chunk.Edge{Owner: head, Role: chunk.SchemaRole}), string(sh[:]))
	}
	refs := put(chunk.EncodeTree(0, []chunk.Item{{Key: []byte("main"), Val: head[:]}}))
	if err = stage.FinalizeMetadata(); err != nil {
		t.Fatal(err)
	}
	next, err := stage.Persist(f, refs, new([storage.BlockSize]byte))
	if err != nil {
		t.Fatal(err)
	}
	if err = errors.Join(next.Release(), f.Close()); err != nil {
		t.Fatal(err)
	}
	return path
}
func TestVerifyIndexesFailureEnvelopes(t *testing.T) {
	for _, partial := range []bool{false, true} {
		path := verificationFixture(t, partial)
		commandEnvelope(t, 0, path, "verify")
		for _, strict := range []bool{false, true} {
			args := []string{"verify", "--verify-indexes"}
			code, kind := 1, "corrupt"
			if partial {
				kind = "missing_chunk"
			}
			if strict {
				args = append(args, "--strict")
				if partial {
					code, kind = 3, "incomplete_closure"
				}
			}
			env := commandEnvelope(t, code, path, args...)
			if env["error"].(obj)["kind"] != kind {
				t.Fatal(env)
			}
			if result, _ := env["result"].(obj); result["indexes_verified"] != nil {
				t.Fatal(env)
			}
		}
	}
}
func TestChunkIndexCLI(t *testing.T) {
	path, _ := seed(t)
	indexPath := path + ".cidx"
	call := func(code int, args ...string) obj { return commandEnvelope(t, code, path, args...) }
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	if r := call(0, "index", "clean")["result"].(obj); r["removed"] != false {
		t.Fatal(r)
	}
	r := call(0, "index", "build")["result"].(obj)
	raw := image(t, indexPath)
	if r["bytes"] != float64(len(raw)) || r["entries"] != float64(binary.LittleEndian.Uint64(raw[104:])) || r["generation"] != float64(binary.LittleEndian.Uint64(raw[16:])) {
		t.Fatal(r)
	}
	out := path + ".snapshot"
	r = call(0, "snapshot", "--with-index", "--out", out)["result"].(obj)
	if len(r) != 8 || r["chunk_index_bytes"] != float64(len(image(t, out+".cidx"))) {
		t.Fatal(r)
	}
	r = call(0, "snapshot", "--out", out)["result"].(obj)
	if len(r) != 7 {
		t.Fatal(r)
	}
	busy, e := a.Open(path, nil)
	ok(e)
	for _, action := range []string{"build", "clean"} {
		if call(1, "index", action)["error"].(obj)["kind"] != "already_open" {
			t.Fatal(action)
		}
	}
	ok(busy.Close())
	if call(0, "index", "clean")["result"].(obj)["removed"] != true {
		t.Fatal("clean")
	}

	for _, name := range []string{indexPath, strings.ToUpper(filepath.Base(indexPath))} {
		dst := name
		if name != indexPath {
			dir := filepath.Dir(path)
			if _, err := os.Stat(filepath.Join(dir, strings.ToUpper(filepath.Base(path)))); err != nil {
				continue
			}
			dst = filepath.Join(dir, name)
		}
		call(1, "export", "--table", "Order", "--out", dst)
		call(1, "snapshot", "--out", dst)
	}
	alias := path + ".future"
	ok(os.Symlink(alias+".hop", indexPath))
	ok(os.Symlink(alias, alias+".hop"))
	call(1, "export", "--table", "Order", "--out", alias)
	call(1, "snapshot", "--out", alias)
	call(1, "index", "clean")
	call(1, "index", "build")
	ok(os.Remove(indexPath))
	ok(os.WriteFile(indexPath, []byte("personal"), 0600))
	call(1, "index", "build")
	call(1, "index", "clean")
	if !bytes.Equal(image(t, indexPath), []byte("personal")) {
		t.Fatal("unknown file overwritten")
	}
	ok(os.Remove(indexPath))
	ok(os.WriteFile(indexPath, raw, 0600))
	ok(os.Link(indexPath, indexPath+".link"))
	call(1, "index", "build")
	call(1, "index", "clean")
	ok(os.Remove(indexPath + ".link"))
	ok(os.Remove(indexPath))
	ok(os.Mkdir(indexPath, 0700))
	call(1, "index", "build")
	call(1, "index", "clean")
	ok(os.Remove(indexPath))
	ok(os.WriteFile(indexPath, raw, 0600))
	body := image(t, path)
	body[storage.DataStart] ^= 1
	ok(os.WriteFile(path, body, 0600))
	if call(1, "verify")["error"].(obj)["kind"] != "corrupt" {
		t.Fatal("verify trusted sidecar")
	}
}
