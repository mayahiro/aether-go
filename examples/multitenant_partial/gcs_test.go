package multitenantpartial

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mayahiro/aether-go/gcsremote"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestGCSRemotesSharedCredentialsAndConnections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "adc.json")
	if err := os.WriteFile(path, []byte(`{"type":"authorized_user","client_id":"test","client_secret":"test","refresh_token":"test"}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AETHER_GCS_TOKEN", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
	var exchanges, connections atomic.Int32
	tr := dst.PipeTransport(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Host {
		case "oauth2.googleapis.com":
			exchanges.Add(1)
			io.WriteString(w, `{"access_token":"tenant-token","expires_in":3600}`)
		case "storage.test":
			if r.Header.Get("Authorization") != "Bearer tenant-token" || !strings.HasPrefix(r.URL.Path, "/download/storage/v1/b/b/o/base/tenants/") {
				t.Error("unexpected tenant request", r.URL.Path)
			}
			w.Header().Set("X-Goog-Generation", "1")
			io.WriteString(w, `{"version":"00000000000000000000000000000001","commit":null}`)
		default:
			t.Error("unexpected destination", r.Host)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	tr.Proxy = nil
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "storage.test:443" {
			connections.Add(1)
		}
		return tr.DialContext(ctx, network, addr)
	}
	original := http.DefaultTransport
	http.DefaultTransport = tr
	t.Cleanup(func() { http.DefaultTransport = original })
	cfg := gcsremote.Config{Endpoint: "https://storage.test", Bucket: "b", Prefix: "base"}
	for run := int32(1); run <= 2; run++ {
		factory := GCSRemotes(cfg)
		for _, id := range []string{"a", "b", "a"} {
			remote, err := factory("tenants/" + id)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = remote.GetRef(t.Context(), "main"); err != nil {
				t.Fatal(err)
			}
		}
		if exchanges.Load() != run || connections.Load() != run {
			t.Fatalf("after %d factories: exchanges=%d storage connections=%d", run, exchanges.Load(), connections.Load())
		}
	}
}

func TestGCSRemotesAuthenticationModes(t *testing.T) {
	t.Setenv("AETHER_GCS_TOKEN", "ambient")
	t.Setenv("STORAGE_EMULATOR_HOST", "emulator.test")
	source := func(context.Context) (string, error) { return "explicit", nil }
	for _, tc := range []struct {
		name, endpoint, host, auth string
		anonymous                  bool
		source                     gcsremote.TokenSource
	}{
		{name: "inferred emulator", host: "emulator.test"},
		{name: "explicit anonymous", endpoint: "http://custom.test", host: "custom.test", anonymous: true},
		{name: "explicit credentials", endpoint: "https://custom.test", host: "custom.test", source: source, auth: "Bearer explicit"},
		{name: "explicit endpoint with ADC", endpoint: "https://custom.test", host: "custom.test", auth: "Bearer ambient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := dst.PipeTransport(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Host != tc.host || r.Header.Get("Authorization") != tc.auth {
					t.Error("unexpected host or authorization")
				}
				w.Header().Set("X-Goog-Generation", "1")
				io.WriteString(w, `{"version":"00000000000000000000000000000001","commit":null}`)
			}))
			tr.Proxy = nil
			tr.DialTLSContext = tr.DialContext
			factory := GCSRemotes(gcsremote.Config{Endpoint: tc.endpoint, Bucket: "b", TokenSource: tc.source, Anonymous: tc.anonymous, HTTPClient: &http.Client{Transport: tr}})
			t.Setenv("STORAGE_EMULATOR_HOST", "other.test")
			remote, err := factory("tenants/a")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = remote.GetRef(t.Context(), "main"); err != nil {
				t.Fatal(err)
			}
		})
	}
	if _, err := GCSRemotes(gcsremote.Config{Bucket: "b", TokenSource: source})("tenants/a"); err == nil {
		t.Fatal("accepted credentials for plain HTTP emulator")
	}
}
