package ctl

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

type routeTransport func(*http.Request) (*http.Response, error)

func (f routeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGCSCommandRouting(t *testing.T) {
	t.Setenv("AWS_ENDPOINT_URL", "https://aws.example")
	t.Setenv("AWS_REGION", "us-west-2")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("AETHER_GCS_TOKEN", "test-gcs-token")
	t.Setenv("AETHER_REMOTE_TOKEN", "test-http-token")
	t.Setenv("STORAGE_EMULATOR_HOST", "emulator.example")
	bucket := dst.NewGCSBucket("b", "tenant")
	var aws, emulator, gcs atomic.Int32
	original := http.DefaultTransport
	http.DefaultTransport = routeTransport(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		switch r.URL.Host {
		case "aws.example":
			aws.Add(1)
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") || strings.Contains(r.Header.Get("Authorization"), "test-gcs-token") {
				t.Error("AWS authentication")
			}
			w.WriteHeader(403)
		case "emulator.example":
			emulator.Add(1)
			if r.Header.Get("Authorization") != "" {
				t.Error("credential on emulator")
			}
			bucket.ServeHTTP(w, r)
		case "gcs.example", "storage.googleapis.com":
			gcs.Add(1)
			if r.Header.Get("Authorization") != "Bearer test-gcs-token" {
				t.Error("GCS authentication")
			}
			bucket.ServeHTTP(w, r)
		default:
			t.Errorf("unexpected host %s", r.URL.Host)
			w.WriteHeader(400)
		}
		return w.Result(), nil
	})
	defer func() { http.DefaultTransport = original }()
	db, _ := seed(t)
	local := filepath.Join(t.TempDir(), "db")
	call := func(want int, action string, args ...string) {
		t.Helper()
		var out, stderr bytes.Buffer
		opts := append([]string{"sync", action, "--json"}, args...)
		code := Run(context.Background(), opts, &out, &stderr)
		if code != want || !json.Valid(out.Bytes()) || stderr.Len() != 0 {
			t.Fatal(opts, code, out.String(), stderr.String())
		}
	}
	for _, action := range []string{"status", "push", "pull"} {
		call(2, action, "--allow-insecure-http", "--remote", "gs://b/tenant", db)
	}
	if emulator.Load()+gcs.Load()+aws.Load() != 0 {
		t.Fatal("invalid option reached a remote")
	}
	for _, args := range [][]string{{"--remote", "gs://b/tenant", db}, {"--endpoint", "https://gcs.example", "--remote", "gs://b/tenant", db}} {
		call(0, "push", args...)
	}
	call(0, "pull", "--remote", "gs://b/tenant", "--partial", "--concurrency", "2", local)
	call(0, "pull", "--remote", "gs://b/tenant", "--preserve-history-boundaries", local)
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	call(0, "status", "--remote", "gs://b/tenant", db)
	for _, uri := range []string{"gs:///bad", "gs://user@b/tenant", "gs://b/tenant?x", "gs://b/tenant#x"} {
		call(2, "status", "--remote", uri, db)
	}
	call(2, "status", "--remote", "gs://b/tenant", "--region=", db)
	if aws.Load() != 0 || emulator.Load() == 0 || gcs.Load() == 0 {
		t.Fatal(aws.Load(), emulator.Load(), gcs.Load())
	}
	call(1, "status", "--remote", "s3://b/tenant", db)
	if aws.Load() != 1 {
		t.Fatal("S3 requests", aws.Load())
	}
}
