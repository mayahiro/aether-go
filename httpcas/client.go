// Package httpcas implements HTTP CAS v1 clients and handlers.
package httpcas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// Config selects a transport and an optional stable identity.
type Config struct {
	// HTTPClient performs requests. Nil uses the default client.
	HTTPClient *http.Client
	// RemoteID overrides the digest of the normalized base URL.
	RemoteID aether.Hash32
}

// Client accesses a remote over HTTP CAS v1.
type Client struct {
	base string
	id   aether.Hash32
	http *http.Client
}

// NewClient creates a client for an HTTP or HTTPS base URL.
func NewClient(endpoint string, options ...Config) (*Client, error) {
	u, err := protocol.Normalize(endpoint)
	if err != nil {
		return nil, err
	}
	var c Config
	if len(options) > 1 {
		return nil, protocol.ErrProtocol
	}
	if len(options) == 1 {
		c = options[0]
	}
	if c.HTTPClient == nil {
		c.HTTPClient = protocol.DefaultHTTPClient(protocol.DefaultConcurrency)
	}
	return &Client{u.String(), protocol.ID(c.RemoteID, u.String()), c.HTTPClient}, nil
}

// ID identifies the immutable content store.
func (c *Client) ID() aether.Hash32 { return c.id }
func (c *Client) request(ctx context.Context, method, path string, body []byte, content string, retry bool) (*http.Response, error) {
	return protocol.Do(ctx, c.http, retry, func() (*http.Request, error) {
		r, err := http.NewRequestWithContext(ctx, method, c.base+"/v1/"+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		if method == "GET" || strings.HasPrefix(path, "refs/") {
			r.Header.Set("Accept-Encoding", "identity")
		}
		if content != "" {
			r.Header.Set("Content-Type", content)
		}
		return r, nil
	})
}

// MissingChunks batches distinct addresses and checks the order of each reply.
func (c *Client) MissingChunks(ctx context.Context, hashes []aether.Hash32) ([]aether.Hash32, error) {
	unique, err := protocol.Unique(hashes)
	if err != nil {
		return nil, err
	}
	var out []aether.Hash32
	for batch := range slices.Chunk(unique, 1000) {
		resp, err := c.request(ctx, "POST", "chunks:missing", protocol.ListBody(batch, "hashes"), "application/json", true)
		if err != nil {
			return nil, err
		}
		p, err := protocol.Body(resp.Body, 70000)
		protocol.DrainClose(resp.Body)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != 200 {
			return nil, protocol.StatusError(resp.StatusCode)
		}
		miss, err := protocol.HashList(p, "missing")
		if err != nil {
			return nil, err
		}
		i := 0
		for _, h := range miss {
			for i < len(batch) && batch[i] != h {
				i++
			}
			if i == len(batch) {
				return nil, protocol.ErrProtocol
			}
			i++
		}
		out = append(out, miss...)
	}
	return out, nil
}

// GetChunk verifies the size, digest and encoding of the response.
func (c *Client) GetChunk(ctx context.Context, h aether.Hash32) ([]byte, error) {
	if h == (aether.Hash32{}) {
		return nil, aether.ErrCorruptChunk
	}
	resp, err := c.request(ctx, "GET", "chunks/"+protocol.Hex(h), nil, "", true)
	if err != nil {
		return nil, err
	}
	defer protocol.DrainClose(resp.Body)
	if resp.StatusCode == 404 {
		return nil, aether.ErrRemoteChunkMissing
	}
	if resp.StatusCode != 200 {
		return nil, protocol.StatusError(resp.StatusCode)
	}
	p, err := protocol.Body(resp.Body, 16+aether.MaxBlobBytes)
	if errors.Is(err, protocol.ErrTooLarge) {
		return nil, aether.ErrCorruptChunk
	}
	if err != nil {
		return nil, err
	}
	if err = protocol.ValidateChunk(h, p); err != nil {
		return nil, err
	}
	return p, nil
}

// PutChunk validates and durably uploads a chunk.
func (c *Client) PutChunk(ctx context.Context, h aether.Hash32, p []byte) error {
	if err := protocol.ValidateChunk(h, p); err != nil {
		return err
	}
	resp, err := c.request(ctx, "PUT", "chunks/"+protocol.Hex(h), p, "application/octet-stream", true)
	if err != nil {
		return err
	}
	defer protocol.DrainClose(resp.Body)
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return protocol.StatusError(resp.StatusCode)
	}
	return nil
}

// GetRef retrieves the current state, including tombstones.
func (c *Client) GetRef(ctx context.Context, branch string) (aether.RefState, error) {
	return c.ref(ctx, branch, nil)
}

// CompareAndSwapRef conditionally replaces the reference.
func (c *Client) CompareAndSwapRef(ctx context.Context, branch string, u aether.RefUpdate) (aether.RefState, error) {
	return c.ref(ctx, branch, &u)
}
func (c *Client) ref(ctx context.Context, branch string, u *aether.RefUpdate) (aether.RefState, error) {
	var zero aether.RefState
	name, err := protocol.Name(branch)
	if err != nil {
		return zero, aether.ErrInvalidBranchName
	}
	method, content := "GET", ""
	var body []byte
	if u != nil {
		method, content = "POST", "application/json"
		body, err = protocol.UpdateBody(*u)
		if err != nil {
			return zero, err
		}
	}
	resp, err := c.request(ctx, method, "refs/"+name, body, content, u == nil)
	if err != nil {
		return zero, err
	}
	defer protocol.DrainClose(resp.Body)
	switch resp.StatusCode {
	case 404:
		return zero, aether.ErrBranchNotFound
	case 422:
		return zero, aether.ErrCorruptChunk
	case 200, 409:
	default:
		return zero, protocol.StatusError(resp.StatusCode)
	}
	p, err := protocol.Body(resp.Body, 8192)
	if err != nil {
		return zero, err
	}
	tag := resp.Header.Get("ETag")
	if resp.StatusCode == 409 {
		m, err := protocol.Object(p, "current")
		if err != nil {
			return zero, err
		}
		var cur aether.RefState
		if string(m["current"]) != "null" {
			cur, err = protocol.ReadRef(m["current"], tag)
			if err != nil {
				return zero, err
			}
		} else if tag != "" {
			return zero, protocol.ErrProtocol
		}
		return cur, &aether.RefConflictError{Current: cur}
	}
	state, err := protocol.ReadRef(p, tag)
	if err == nil && u != nil && (state.Version != u.Version || !protocol.Equal(state.Commit, u.NextCommit)) {
		return zero, protocol.ErrProtocol
	}
	return state, err
}
func conflictBody(cur aether.RefState) []byte {
	var v json.RawMessage
	if cur.ETag != "" {
		v, _ = protocol.RefBody(cur.Commit, cur.Version)
	}
	p, _ := json.Marshal(struct {
		Current json.RawMessage `json:"current"`
	}{v})
	return p
}
