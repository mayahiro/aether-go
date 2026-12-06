package protocol_test

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"testing"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/httpcas"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/s3remote"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type trackedBody struct {
	*bytes.Reader
	closed bool
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

func TestDrainBeforeRetryOrFollowup(t *testing.T) {
	raw := chunk.EncodeCommit(aether.Hash32{}, 1, nil)
	h := aether.Hash32(blake3.Sum256(raw))
	for _, backend := range []string{"s3", "http"} {
		for _, code := range []int{201, 404, 409, 412, 503} {
			t.Run(fmt.Sprintf("%s/%d", backend, code), func(t *testing.T) {
				var bodies []*trackedBody
				check := func() {
					for _, b := range bodies {
						if !b.closed || b.Len() != 0 {
							t.Fatalf("response closed=%t, unread=%d", b.closed, b.Len())
						}
					}
				}
				client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
					check()
					status := code
					data := []byte("response body")
					if len(bodies) > 0 {
						status = 200
						if req.Method == "GET" {
							data = raw
						}
					}
					b := &trackedBody{Reader: bytes.NewReader(data)}
					bodies = append(bodies, b)
					return &http.Response{StatusCode: status, Body: b, ContentLength: int64(len(data))}, nil
				})}
				var remote aether.Remote
				var err error
				if backend == "http" {
					remote, err = httpcas.NewClient("https://cas.example", httpcas.Config{HTTPClient: client})
				} else {
					remote, err = s3remote.NewClient(s3remote.Config{Endpoint: "https://s3.example", Region: "test", Bucket: "test", Credentials: s3remote.Credentials{AccessKeyID: "example", SecretAccessKey: "testing"}, HTTPClient: client})
				}
				if err != nil {
					t.Fatal(err)
				}
				if code == 404 {
					_, err = remote.GetChunk(t.Context(), h)
					if !errors.Is(err, aether.ErrRemoteChunkMissing) {
						t.Fatal(err)
					}
				} else {
					err = remote.PutChunk(t.Context(), h, raw)
					if backend == "http" && (code == 409 || code == 412) {
						if !errors.Is(err, protocol.StatusError(code)) {
							t.Fatal(err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
				}
				check()
			})
		}
	}
	large := &trackedBody{Reader: bytes.NewReader(make([]byte, 128<<10))}
	protocol.DrainClose(large)
	if !large.closed || large.Len() != 64<<10 {
		t.Fatal("drain limit", large.Len())
	}
}

func TestPooledTransportKeepsDefaults(t *testing.T) {
	original := http.DefaultTransport
	defer func() { http.DefaultTransport = original }()
	base := &http.Transport{MaxIdleConns: 10, MaxIdleConnsPerHost: 1}
	http.DefaultTransport = base
	for _, concurrency := range []int{0, 16, 64} {
		cloned := protocol.DefaultHTTPClient(concurrency).Transport.(*http.Transport)
		want := max(64, concurrency*2)
		if cloned == base || cloned.MaxIdleConnsPerHost < want || cloned.MaxIdleConns < 2*want || base.MaxIdleConns != 10 || base.MaxIdleConnsPerHost != 1 {
			t.Fatal("connection pool", concurrency, cloned.MaxIdleConnsPerHost, cloned.MaxIdleConns)
		}
	}
	calls := 0
	http.DefaultTransport = roundTrip(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
	})
	c, err := httpcas.NewClient("https://cas.example")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetRef(t.Context(), "main")
	if !errors.Is(err, aether.ErrBranchNotFound) || calls != 1 {
		t.Fatal("custom default transport", calls, err)
	}
}
