// Package s3remote implements a signed S3-compatible CAS remote.
package s3remote

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// Credentials holds a signing key pair and optional temporary session token.
type Credentials struct{ AccessKeyID, SecretAccessKey, SessionToken string }

// CredentialsProvider supplies current signing credentials for a request.
type CredentialsProvider func(context.Context) (Credentials, error)

// Config selects a bucket, addressing style, credentials and transport.
type Config struct {
	// Endpoint is the HTTP or HTTPS S3 service endpoint.
	Endpoint string
	// Region is the signing region. Use auto for Cloudflare R2.
	Region string
	// Bucket and Prefix locate the immutable chunks and mutable references.
	Bucket, Prefix string
	// PathStyle places the bucket in the path instead of the hostname.
	PathStyle bool
	// Credentials are used when CredentialsProvider is nil.
	Credentials Credentials
	// CredentialsProvider can refresh temporary credentials.
	CredentialsProvider CredentialsProvider
	// RemoteID overrides the normalized endpoint, bucket and prefix identity.
	RemoteID aether.Hash32
	// HTTPClient performs signed requests.
	HTTPClient *http.Client
	// HeadConcurrency bounds parallel existence probes and publication reads. Zero selects 16.
	HeadConcurrency int
}

// Client accesses a single S3-compatible content store.
type Client struct {
	cfg      Config
	endpoint url.URL
	id       aether.Hash32
	verifyMu sync.Mutex
	verified *graph.Cache
	store    protocol.ChunkStore
	putCache chunkCache
}

// NewClient configures a signed remote without performing network I/O.
func NewClient(c Config) (*Client, error) {
	u, err := protocol.Normalize(c.Endpoint)
	if err != nil {
		return nil, err
	}
	if c.Bucket == "" || strings.ContainsAny(c.Bucket, "/ %?#@:") || c.Region == "" || c.HeadConcurrency < 0 || c.CredentialsProvider == nil && (c.Credentials.AccessKeyID == "" || c.Credentials.SecretAccessKey == "") {
		return nil, protocol.ErrProtocol
	}
	c.Prefix = strings.Trim(c.Prefix, "/")
	if c.HeadConcurrency == 0 {
		c.HeadConcurrency = protocol.DefaultConcurrency
	}
	if c.HTTPClient == nil {
		c.HTTPClient = protocol.DefaultHTTPClient(c.HeadConcurrency)
	}
	// Signed requests must never be redirected with a session token to another host.
	client := *c.HTTPClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.HTTPClient = &client
	return &Client{cfg: c, endpoint: *u, id: protocol.ID(c.RemoteID, u.String()+"/"+c.Bucket+"/"+escape(c.Prefix, true)), verified: graph.NewCache()}, nil
}

// ID identifies the bucket and prefix independent of credentials or addressing style.
func (c *Client) ID() aether.Hash32 { return c.id }
func (c *Client) request(ctx context.Context, method, key string, p []byte, headers http.Header, retry bool) (*http.Response, error) {
	u := c.endpoint
	if c.cfg.PathStyle {
		u.Path += "/" + c.cfg.Bucket
	} else {
		u.Host = c.cfg.Bucket + "." + u.Host
	}
	if key != "" {
		u.Path += "/"
		if c.cfg.Prefix != "" {
			u.Path += c.cfg.Prefix + "/"
		}
		u.Path += key
	}
	if u.Path == "" {
		u.Path = "/"
	}
	u.RawPath = escape(u.Path, true)
	return protocol.Do(ctx, c.cfg.HTTPClient, retry, func() (*http.Request, error) {
		cred := c.cfg.Credentials
		if provider := c.cfg.CredentialsProvider; provider != nil {
			var err error
			cred, err = provider(ctx)
			if err != nil {
				return nil, err
			}
		}
		if cred.AccessKeyID == "" || cred.SecretAccessKey == "" {
			return nil, protocol.ErrProtocol
		}
		req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(p))
		if err != nil {
			return nil, err
		}
		for k, vs := range headers {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		if method == "GET" || method == "PUT" && strings.HasPrefix(key, "refs/") {
			req.Header.Set("Accept-Encoding", "identity")
		}
		sign(req, c.cfg.Region, cred, time.Now(), p)
		return req, nil
	})
}
func chunkKey(h aether.Hash32) string { s := protocol.Hex(h); return "chunks/" + s[:2] + "/" + s }
func (c *Client) bucket(ctx context.Context) error {
	resp, err := c.request(ctx, "HEAD", "", nil, nil, true)
	if err != nil {
		return err
	}
	protocol.DrainClose(resp.Body)
	if resp.StatusCode != 200 {
		return protocol.StatusError(resp.StatusCode)
	}
	return nil
}

// MissingChunks probes distinct objects in parallel and preserves their input order.
func (c *Client) MissingChunks(ctx context.Context, hashes []aether.Hash32) ([]aether.Hash32, error) {
	ids, err := protocol.Unique(hashes)
	if err != nil {
		return nil, err
	}
	missing := make([]bool, len(ids))
	err = protocol.Parallel(ctx, len(ids), c.cfg.HeadConcurrency, func(ctx context.Context, i int) error {
		resp, err := c.request(ctx, "HEAD", chunkKey(ids[i]), nil, nil, true)
		if err != nil {
			return err
		}
		protocol.DrainClose(resp.Body)
		switch resp.StatusCode {
		case 200:
		case 404:
			missing[i] = true
		default:
			return protocol.StatusError(resp.StatusCode)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []aether.Hash32
	for i, b := range missing {
		if b {
			out = append(out, ids[i])
		}
	}
	if len(out) > 0 {
		if err = c.bucket(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// GetChunk retrieves and verifies an immutable object.
func (c *Client) GetChunk(ctx context.Context, h aether.Hash32) ([]byte, error) {
	return c.getChunk(ctx, h, nil)
}

func (c *Client) getChunk(ctx context.Context, h aether.Hash32, budget *prefetchBudget) ([]byte, error) {
	if h == (aether.Hash32{}) {
		return nil, aether.ErrCorruptChunk
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget != nil && budget.exhausted() {
		return nil, nil
	}
	resp, err := c.request(ctx, "GET", chunkKey(h), nil, nil, true)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		protocol.DrainClose(resp.Body)
	}
	if resp.StatusCode == 404 {
		if err = c.bucket(ctx); err != nil {
			return nil, err
		}
		return nil, aether.ErrRemoteChunkMissing
	}
	if resp.StatusCode != 200 {
		return nil, protocol.StatusError(resp.StatusCode)
	}
	defer protocol.DrainClose(resp.Body)
	limit := int64(16 + aether.MaxBlobBytes)
	if protocol.IsHintChunk(ctx) {
		limit = chunk.MaxCommitBytes
	}
	p, err := readChunk(ctx, resp, h, limit, budget)
	if err == nil && p != nil && !protocol.IsHintChunk(ctx) {
		c.putCache.add(h, p)
	}
	return p, err
}

// PutChunk conditionally creates an object and verifies any existing object.
func (c *Client) PutChunk(ctx context.Context, h aether.Hash32, p []byte) error {
	if err := protocol.ValidateChunk(h, p); err != nil {
		return err
	}
	resp, err := c.request(ctx, "PUT", chunkKey(h), p, http.Header{"If-None-Match": {"*"}, "Content-Type": {"application/octet-stream"}}, true)
	if err != nil {
		return err
	}
	protocol.DrainClose(resp.Body)
	switch resp.StatusCode {
	case 200, 201:
		c.putCache.add(h, p)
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

// GetRef retrieves a reference or its deletion marker.
func (c *Client) GetRef(ctx context.Context, branch string) (aether.RefState, error) {
	var zero aether.RefState
	name, err := protocol.Name(branch)
	if err != nil {
		return zero, aether.ErrInvalidBranchName
	}
	protocol.OfferHistory(ctx, c.id, branch, protocol.HistoryHint{Get: c.getHint})
	resp, err := c.request(ctx, "GET", "refs/"+name+".json", nil, nil, true)
	if err != nil {
		return zero, err
	}
	if resp.StatusCode != 200 {
		protocol.DrainClose(resp.Body)
	}
	if resp.StatusCode == 404 {
		if err = c.bucket(ctx); err != nil {
			return zero, err
		}
		return zero, aether.ErrBranchNotFound
	}
	if resp.StatusCode != 200 {
		return zero, protocol.StatusError(resp.StatusCode)
	}
	defer protocol.DrainClose(resp.Body)
	p, err := protocol.Body(resp.Body, 8192)
	if err != nil {
		return zero, err
	}
	return protocol.ReadRef(p, resp.Header.Get("ETag"))
}

// CompareAndSwapRef publishes an object using the signed conditional header.
func (c *Client) CompareAndSwapRef(ctx context.Context, branch string, u aether.RefUpdate) (state aether.RefState, err error) {
	defer func() {
		if err == nil {
			protocol.OfferHistory(ctx, c.id, branch, protocol.HistoryHint{Put: c.putHint})
		}
	}()
	var zero aether.RefState
	name, err := protocol.Name(branch)
	if err != nil {
		return zero, aether.ErrInvalidBranchName
	}
	if _, err = protocol.UpdateBody(u); err != nil {
		return zero, err
	}
	p, err := protocol.RefBody(u.NextCommit, u.Version)
	if err != nil {
		return zero, err
	}
	cur, err := c.GetRef(ctx, branch)
	if err != nil && !errors.Is(err, aether.ErrBranchNotFound) {
		return zero, err
	}
	if cur.Version == u.Version {
		if protocol.Equal(cur.Commit, u.NextCommit) {
			return cur, nil
		}
		return zero, protocol.ErrProtocol
	}
	if cur.ETag != u.ExpectedETag {
		return cur, &aether.RefConflictError{Current: cur}
	}
	if u.NextCommit != nil {
		if proof, ok := protocol.MatchVerifiedCAS(ctx, &c.store, c.id, branch, cur, u); ok {
			err = protocol.Parallel(ctx, len(proof.VerifyOnly), c.cfg.HeadConcurrency, func(ctx context.Context, i int) error {
				_, err := c.GetChunk(ctx, proof.VerifyOnly[i])
				return err
			})
		} else {
			err = c.verifyCandidate(ctx, cur.Commit, *u.NextCommit)
		}
		if err != nil {
			if errors.Is(err, chunk.ErrCorrupt) {
				return zero, errors.Join(aether.ErrCorruptChunk, err)
			}
			return zero, err
		}
	}
	headers := http.Header{"Content-Type": {"application/json"}}
	if u.ExpectedETag == "" {
		headers.Set("If-None-Match", "*")
	} else {
		headers.Set("If-Match", u.ExpectedETag)
	}
	resp, err := c.request(ctx, "PUT", "refs/"+name+".json", p, headers, false)
	if err != nil {
		return zero, err
	}
	protocol.DrainClose(resp.Body)
	switch resp.StatusCode {
	case 200, 201:
		return protocol.ReadRef(p, resp.Header.Get("ETag"))
	case 404:
		if u.ExpectedETag == "" {
			return zero, protocol.StatusError(404)
		}
		if err = c.bucket(ctx); err != nil {
			return zero, err
		}
		return zero, &aether.RefConflictError{}
	case 409, 412:
		cur, err := c.GetRef(ctx, branch)
		if err != nil && !errors.Is(err, aether.ErrBranchNotFound) {
			return zero, err
		}
		if cur.Version == u.Version && protocol.Equal(cur.Commit, u.NextCommit) {
			return cur, nil
		}
		return cur, &aether.RefConflictError{Current: cur}
	}
	return zero, protocol.StatusError(resp.StatusCode)
}
