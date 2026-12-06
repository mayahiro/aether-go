package httpcas

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

func TestIdentityAndWeakTag(t *testing.T) {
	const weak = `W/"weak"`
	raw := chunk.EncodeCommit(aether.Hash32{}, 1, nil)
	h := aether.Hash32(blake3.Sum256(raw))
	u := aether.RefUpdate{NextCommit: &h, Version: fmt.Sprintf("%032x", 1)}
	body, _ := protocol.RefBody(&h, u.Version)
	if _, err := protocol.ReadRef(body, weak); protocol.ValidTag(weak) || !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal("accepted weak tag", err)
	}
	var calls atomic.Int64
	tr := dst.PipeTransport(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/probe" {
			if got := r.Header.Get("Accept-Encoding"); got != "gzip" {
				t.Errorf("transport sent %q on plain GET", got)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		calls.Add(1)
		if r.Header.Get("Accept-Encoding") != "identity" {
			t.Error(r.Method, r.URL.Path, r.Header)
		}
		if strings.Contains(r.URL.Path, "/chunks/") {
			w.Write(raw)
			return
		}
		w.Header().Set("ETag", weak)
		w.Write(body)
	}))
	const endpoint = "http://127.0.0.1"
	client := &http.Client{Transport: tr}
	probe, err := client.Get(endpoint + "/probe")
	if err != nil {
		t.Fatal(err)
	}
	probe.Body.Close()
	prior := http.DefaultTransport
	http.DefaultTransport = tr
	defer func() { http.DefaultTransport = prior }()
	for _, hc := range []*http.Client{nil, client} {
		c, err := NewClient(endpoint, Config{HTTPClient: hc})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = c.GetChunk(t.Context(), h); err != nil {
			t.Fatal(err)
		}
		if _, err = c.GetRef(t.Context(), "main"); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(err)
		}
		if _, err = c.CompareAndSwapRef(t.Context(), "main", u); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(err)
		}
		bad := u
		bad.ExpectedETag = weak
		before := calls.Load()
		if _, err = c.CompareAndSwapRef(t.Context(), "main", bad); !errors.Is(err, protocol.ErrProtocol) || calls.Load() != before {
			t.Fatal("weak expectation reached remote", err)
		}
	}
}
