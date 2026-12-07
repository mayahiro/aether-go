// Package gcsremote implements a generation-conditional content store using the GCS JSON API.
package gcsremote

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
)

const defaultEndpoint = "https://storage.googleapis.com"
const jsonLimit = 64 << 10

// TokenSource returns a current OAuth2 access token. Calls may run concurrently.
type TokenSource func(context.Context) (string, error)

// Config selects a GCS content store and its authentication and transport.
type Config struct {
	// Endpoint defaults to STORAGE_EMULATOR_HOST, then the production JSON API.
	Endpoint string
	// Bucket and Prefix locate the objects for one store.
	Bucket, Prefix string
	// TokenSource defaults to ADC, except for anonymous emulator connections.
	TokenSource TokenSource
	// Anonymous disables authentication for an explicitly selected custom endpoint.
	Anonymous bool
	// RemoteID overrides the identity derived from endpoint, bucket and prefix.
	RemoteID aether.Hash32
	// HTTPClient performs storage requests. Redirects are disabled on a private copy.
	HTTPClient *http.Client
	// HeadConcurrency bounds parallel existence probes and verification. Zero selects 16.
	HeadConcurrency int
}

// Client accesses immutable chunks and conditionally published branch references.
type Client struct {
	cfg      Config
	endpoint url.URL
	id       aether.Hash32
	store    protocol.ChunkStore
	verify   *protocol.ObjectVerifier
}

func validBucket(s string) bool {
	return s != "" && s != "." && !strings.ContainsAny(s, "/%?#@:\\") && !strings.Contains(s, "..") &&
		strings.IndexFunc(s, func(r rune) bool { return r <= ' ' || r == 127 }) < 0
}

func noRedirect(client *http.Client) *http.Client {
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &copy
}

// NewClient validates a configuration without performing network I/O.
// Bearer authentication requires HTTPS. An inferred emulator uses anonymous access by default.
func NewClient(c Config) (*Client, error) {
	if !validBucket(c.Bucket) || c.HeadConcurrency < 0 {
		return nil, protocol.ErrProtocol
	}
	if c.Endpoint == "" {
		if emulator := os.Getenv("STORAGE_EMULATOR_HOST"); emulator != "" {
			c.Endpoint = emulator
			if !strings.Contains(emulator, "://") {
				c.Endpoint = "http://" + emulator
			}
			if c.TokenSource == nil {
				c.Anonymous = true
			}
		} else {
			c.Endpoint = defaultEndpoint
		}
	}
	u, err := protocol.Normalize(c.Endpoint)
	if err != nil || u.ForceQuery || strings.Contains(c.Endpoint, "#") || u.Hostname() == "" {
		return nil, protocol.ErrProtocol
	}
	if c.Anonymous {
		if c.TokenSource != nil || strings.TrimSuffix(u.Hostname(), ".") == "storage.googleapis.com" {
			return nil, protocol.ErrProtocol
		}
	} else {
		if u.Scheme != "https" {
			return nil, protocol.ErrProtocol
		}
		if c.TokenSource == nil {
			c.TokenSource = DefaultTokenSource()
		}
	}
	if c.HeadConcurrency == 0 {
		c.HeadConcurrency = protocol.DefaultConcurrency
	}
	if c.HTTPClient == nil {
		c.HTTPClient = protocol.DefaultHTTPClient(c.HeadConcurrency)
	}
	c.HTTPClient = noRedirect(c.HTTPClient)
	c.Prefix = strings.Trim(c.Prefix, "/")
	return newStore(c, *u), nil
}

func newStore(c Config, endpoint url.URL) *Client {
	id := protocol.ID(c.RemoteID, "gcs:"+endpoint.String()+"/"+c.Bucket+"/"+url.PathEscape(c.Prefix))
	client := &Client{cfg: c, endpoint: endpoint, id: id}
	client.verify = protocol.NewObjectVerifier(c.HeadConcurrency, client.getChunk)
	return client
}

// Sub returns the store under a relative object prefix, sharing credentials and
// HTTP connections. Slashes at either end are ignored. An empty prefix returns c.
// Each child derives its ID from its full location and keeps its own verification state.
func (c *Client) Sub(prefix string) *Client {
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		return c
	}
	cfg := c.cfg
	cfg.Prefix = c.object(prefix)
	cfg.RemoteID = aether.Hash32{}
	return newStore(cfg, c.endpoint)
}

// ID identifies the store independently of its credentials.
func (c *Client) ID() aether.Hash32 { return c.id }

func (c *Client) object(key string) string {
	if c.cfg.Prefix == "" {
		return key
	}
	return c.cfg.Prefix + "/" + key
}

func (c *Client) request(ctx context.Context, method, api, key string, q url.Values, contentType string, p []byte, retry bool) (*http.Response, error) {
	u := c.endpoint
	base := api + "/storage/v1/b/"
	raw := u.EscapedPath() + base + url.PathEscape(c.cfg.Bucket) + "/o"
	u.Path += base + c.cfg.Bucket + "/o"
	if key != "" {
		name := c.object(key)
		raw += "/" + url.PathEscape(name)
		u.Path += "/" + name
	}
	u.RawPath = raw
	u.RawQuery = q.Encode()
	return protocol.Do(ctx, c.cfg.HTTPClient, retry, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(p))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept-Encoding", "identity")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if c.cfg.TokenSource != nil {
			token, err := c.cfg.TokenSource(ctx)
			if err != nil {
				return nil, err
			}
			token, err = cleanToken(token)
			if err != nil {
				return nil, err
			}
			req.Header.Set("Authorization", "Bearer "+token)
		}
		return req, nil
	})
}

func (c *Client) media(ctx context.Context, key, generation string, retry bool) (*http.Response, error) {
	q := url.Values{"alt": {"media"}}
	if generation != "" {
		q.Set("ifGenerationMatch", generation)
	}
	return c.request(ctx, http.MethodGet, "/download", key, q, "", nil, retry)
}

func (c *Client) metadata(ctx context.Context, key string) (*http.Response, error) {
	return c.request(ctx, http.MethodGet, "", key, url.Values{"fields": {"generation"}}, "", nil, true)
}

func (c *Client) upload(ctx context.Context, key, generation, kind string, p []byte, retry bool) (*http.Response, error) {
	q := url.Values{"uploadType": {"media"}, "name": {c.object(key)}, "ifGenerationMatch": {generation}, "fields": {"generation"}}
	return c.request(ctx, http.MethodPost, "/upload", "", q, kind, p, retry)
}

func (c *Client) checkPrefix(ctx context.Context) error {
	q := url.Values{"maxResults": {"1"}, "fields": {"kind"}}
	if c.cfg.Prefix != "" {
		q.Set("prefix", c.cfg.Prefix+"/")
	}
	resp, err := c.request(ctx, http.MethodGet, "", "", q, "", nil, true)
	if err != nil {
		return err
	}
	protocol.DrainClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return protocol.StatusError(resp.StatusCode)
	}
	return nil
}

func (c *Client) readError(ctx context.Context, code int, missing error) error {
	if code == http.StatusNotFound {
		if err := c.checkPrefix(ctx); err != nil {
			return err
		}
		return missing
	}
	return protocol.StatusError(code)
}

// MissingChunks probes distinct objects concurrently and returns absent hashes in input order.
func (c *Client) MissingChunks(ctx context.Context, hashes []aether.Hash32) ([]aether.Hash32, error) {
	ids, err := protocol.Unique(hashes)
	if err != nil {
		return nil, err
	}
	missing := make([]bool, len(ids))
	err = protocol.Parallel(ctx, len(ids), c.cfg.HeadConcurrency, func(ctx context.Context, i int) error {
		resp, err := c.metadata(ctx, protocol.ChunkKey(ids[i]))
		if err != nil {
			return err
		}
		protocol.DrainClose(resp.Body)
		switch resp.StatusCode {
		case 200:
			return nil
		case 404:
			missing[i] = true
			return nil
		default:
			return protocol.StatusError(resp.StatusCode)
		}
	})
	if err != nil {
		return nil, err
	}
	var result []aether.Hash32
	for i, absent := range missing {
		if absent {
			result = append(result, ids[i])
		}
	}
	if len(result) > 0 {
		if err := c.checkPrefix(ctx); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// GetChunk downloads and validates caller-owned bytes.
func (c *Client) GetChunk(ctx context.Context, h aether.Hash32) ([]byte, error) {
	return c.getChunk(ctx, h, nil)
}

func (c *Client) getChunk(ctx context.Context, h aether.Hash32, budget *protocol.PrefetchBudget) ([]byte, error) {
	if h == (aether.Hash32{}) {
		return nil, aether.ErrCorruptChunk
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget != nil && budget.Exhausted() {
		return nil, nil
	}
	resp, err := c.media(ctx, protocol.ChunkKey(h), "", true)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		protocol.DrainClose(resp.Body)
		return nil, c.readError(ctx, resp.StatusCode, aether.ErrRemoteChunkMissing)
	}
	defer protocol.DrainClose(resp.Body)
	limit := int64(16 + aether.MaxBlobBytes)
	if protocol.IsHintChunk(ctx) {
		limit = chunk.MaxCommitBytes
	}
	p, err := protocol.ReadChunk(ctx, resp, h, limit, budget)
	if err == nil && p != nil && !protocol.IsHintChunk(ctx) {
		c.verify.Chunks.Add(h, p)
	}
	return p, err
}

// PutChunk validates the chunk before creation and checks the bytes of an existing object.
func (c *Client) PutChunk(ctx context.Context, h aether.Hash32, p []byte) error {
	if err := protocol.ValidateChunk(h, p); err != nil {
		return err
	}
	resp, err := c.upload(ctx, protocol.ChunkKey(h), "0", "application/octet-stream", p, true)
	if err != nil {
		return err
	}
	protocol.DrainClose(resp.Body)
	switch resp.StatusCode {
	case 200, 201:
		c.verify.Chunks.Add(h, p)
	case 409, 412:
		if _, err := c.GetChunk(ctx, h); err != nil {
			return err
		}
	default:
		return protocol.StatusError(resp.StatusCode)
	}
	protocol.ConfirmPut(ctx, h, &c.store)
	return nil
}

func formatGenerationETag(gen string) (string, error) {
	n, err := strconv.ParseInt(gen, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != gen {
		return "", protocol.ErrProtocol
	}
	return strconv.Quote(gen), nil
}

func parseExpectedGeneration(tag string) (string, error) {
	if tag == "" {
		return "0", nil
	}
	if len(tag) < 3 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return "", protocol.ErrProtocol
	}
	gen := tag[1 : len(tag)-1]
	_, err := formatGenerationETag(gen)
	return gen, err
}

func readGeneration(resp *http.Response) (string, error) {
	p, err := protocol.Body(resp.Body, jsonLimit)
	if err != nil {
		return "", err
	}
	m, err := protocol.Object(p, "generation")
	if err != nil {
		return "", err
	}
	var gen string
	if json.Unmarshal(m["generation"], &gen) != nil {
		return "", protocol.ErrProtocol
	}
	_, err = formatGenerationETag(gen)
	return gen, err
}
