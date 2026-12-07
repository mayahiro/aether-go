// Package catalogrelease publishes immutable catalog snapshots through a conditional manifest.
package catalogrelease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/mayahiro/aether-go/gcsremote"
)

// GCS stores release files separately from the chunk remote.
type GCS struct {
	bucket string
	token  gcsremote.TokenSource
	client *http.Client
}

// NewGCS configures release I/O against the production HTTPS JSON API.
// Supply the same reusable token source used by gcsremote, or nil for ADC.
func NewGCS(bucket string, token gcsremote.TokenSource, client *http.Client) (*GCS, error) {
	if bucket == "" || bucket == "." || strings.Contains(bucket, "..") || strings.IndexFunc(bucket, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.')
	}) >= 0 {
		return nil, errors.New("invalid GCS bucket")
	}
	if token == nil {
		token = gcsremote.DefaultTokenSource()
	}
	if client == nil {
		client = http.DefaultClient
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &GCS{bucket, token, &copy}, nil
}

type status int

func (e status) Error() string { return fmt.Sprintf("release storage HTTP status %d", e) }

func (s *GCS) request(ctx context.Context, method, api, name string, q url.Values, body io.Reader, size int64, kind string) (*http.Response, error) {
	target := "https://storage.googleapis.com" + api + "/storage/v1/b/" + s.bucket + "/o"
	if name != "" {
		target += "/" + url.PathEscape(name)
	}
	req, err := http.NewRequestWithContext(ctx, method, target+"?"+q.Encode(), body)
	if err != nil {
		return nil, err
	}
	token, err := s.token(ctx)
	if err != nil {
		return nil, err
	}
	if token == "" || strings.IndexFunc(token, func(r rune) bool { return r <= 32 || r > 126 }) >= 0 {
		return nil, errors.New("invalid access token")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept-Encoding", "identity")
	if kind != "" {
		req.Header.Set("Content-Type", kind)
		req.ContentLength = size
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		resp.Body.Close()
		return nil, status(resp.StatusCode)
	}
	return resp, nil
}

func smallBody(r io.Reader) ([]byte, error) {
	const limit = 64 << 10
	p, err := io.ReadAll(io.LimitReader(r, limit+1))
	if len(p) > limit {
		return nil, errors.New("oversize release metadata")
	}
	return p, err
}

func generationOK(s string) bool {
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == s
}

func generation(resp *http.Response) (string, error) {
	defer resp.Body.Close()
	p, err := smallBody(resp.Body)
	if err != nil {
		return "", err
	}
	var meta struct{ Generation string }
	if json.Unmarshal(p, &meta) != nil || !generationOK(meta.Generation) {
		return "", errors.New("invalid object generation")
	}
	return meta.Generation, nil
}

func (s *GCS) stat(ctx context.Context, name string) (string, error) {
	resp, err := s.request(ctx, "GET", "", name, url.Values{"fields": {"generation"}}, nil, 0, "")
	if err != nil {
		return "", err
	}
	return generation(resp)
}

func (s *GCS) open(ctx context.Context, name, gen string) (io.ReadCloser, error) {
	resp, err := s.request(ctx, "GET", "/download", name, url.Values{"alt": {"media"}, "generation": {gen}}, nil, 0, "")
	if err != nil {
		return nil, err
	}
	if h := resp.Header.Get("X-Goog-Generation"); h != "" && h != gen {
		resp.Body.Close()
		return nil, errors.New("release generation mismatch")
	}
	return resp.Body, nil
}

func (s *GCS) put(ctx context.Context, name, expected, kind string, r io.ReadSeeker) (string, error) {
	size, err := r.Seek(0, io.SeekEnd)
	if err != nil {
		return "", err
	}
	if _, err = r.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	q := url.Values{"uploadType": {"media"}, "name": {name}, "ifGenerationMatch": {expected}, "fields": {"generation"}}
	resp, err := s.request(ctx, "POST", "/upload", "", q, io.LimitReader(r, size), size, kind)
	if err != nil {
		return "", err
	}
	return generation(resp)
}

func (s *GCS) immutable(ctx context.Context, name string, r io.ReadSeeker) (string, error) {
	gen, err := s.put(ctx, name, "0", "application/octet-stream", r)
	if !errors.Is(err, status(412)) {
		return gen, err
	}
	gen, err = s.stat(ctx, name)
	if err != nil {
		return "", err
	}
	existing, err := s.open(ctx, name, gen)
	if err != nil {
		return "", err
	}
	defer existing.Close()
	if _, err = r.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	want, got := sha256.New(), sha256.New()
	if _, err = io.Copy(want, r); err != nil {
		return "", err
	}
	if _, err = io.Copy(got, existing); err != nil {
		return "", err
	}
	if !bytes.Equal(want.Sum(nil), got.Sum(nil)) {
		return "", errors.New("different bytes at immutable release name")
	}
	return gen, nil
}
