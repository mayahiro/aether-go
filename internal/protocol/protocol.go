// Package protocol implements the shared content and reference wire formats.
package protocol

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

type Hash = chunk.Hash32

var (
	ErrConflict = errors.New("aether: ref conflict")
	ErrCorrupt  = errors.New("aether: corrupt remote chunk")
	ErrMissing  = errors.New("aether: remote chunk missing")
	ErrBranch   = errors.New("aether: branch not found")
	ErrProtocol = errors.New("aether: invalid remote response")
	ErrTooLarge = errors.New("aether: remote body too large")
)

// RefState describes an observed reference. Nil Commit with an ETag is a tombstone.
type RefState struct {
	// Commit identifies the tip. Nil represents an absent or deleted reference.
	Commit *Hash
	// Version is the lowercase operation ID of the latest publication.
	Version string
	// ETag is the exact quoted strong validator, or empty for an absent reference.
	ETag string
}

// RefUpdate supplies the expected strong ETag, candidate and operation ID.
type RefUpdate struct {
	// ExpectedETag is empty for creation and includes the quotes for a replacement.
	ExpectedETag string
	// NextCommit selects a new tip. Nil creates a tombstone.
	NextCommit *Hash
	// Version identifies this logical operation across retries.
	Version string
}

// RefConflictError reports the most recently observed state.
type RefConflictError struct{ Current RefState }

// Error describes the failed comparison.
func (e *RefConflictError) Error() string { return ErrConflict.Error() }

// Unwrap identifies a reference conflict for errors.Is.
func (e *RefConflictError) Unwrap() error { return ErrConflict }

func Hex(h Hash) string { return hex.EncodeToString(h[:]) }
func ParseHash(s string) (Hash, error) {
	var h Hash
	if len(s) != 64 || strings.ToLower(s) != s {
		return h, ErrProtocol
	}
	_, err := hex.Decode(h[:], []byte(s))
	if err != nil || h == (Hash{}) {
		return Hash{}, ErrProtocol
	}
	return h, nil
}
func Name(branch string) (string, error) {
	if !chunk.ValidName([]byte(branch)) {
		return "", ErrProtocol
	}
	return base64.RawURLEncoding.EncodeToString([]byte(branch)), nil
}
func Branch(name string) (string, error) {
	b, err := base64.RawURLEncoding.Strict().DecodeString(name)
	if err != nil || !chunk.ValidName(b) || base64.RawURLEncoding.EncodeToString(b) != name {
		return "", ErrProtocol
	}
	return string(b), nil
}
func ValidTag(s string) bool {
	if len(s) < 2 || len(s) > 65535 || s[0] != '"' || s[len(s)-1] != '"' {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		if s[i] <= 32 || s[i] == '"' || s[i] == 127 {
			return false
		}
	}
	return true
}
func ValidVersion(s string) bool {
	if len(s) != 32 || strings.ToLower(s) != s {
		return false
	}
	v, err := hex.DecodeString(s)
	return err == nil && [16]byte(v) != ([16]byte{})
}
func ValidateChunk(h Hash, p []byte) error {
	if len(p) > 16+chunk.MaxBlobBytes || h == (Hash{}) || Hash(blake3.Sum256(p)) != h {
		return ErrCorrupt
	}
	if _, err := chunk.DecodeFormat(p, 2); err != nil {
		return ErrCorrupt
	}
	return nil
}
func Normalize(endpoint string) (*url.URL, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, ErrProtocol
	}
	u.Host = strings.ToLower(u.Host)
	if u.Scheme == "http" {
		u.Host = strings.TrimSuffix(u.Host, ":80")
	} else {
		u.Host = strings.TrimSuffix(u.Host, ":443")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = strings.TrimRight(u.RawPath, "/")
	return u, nil
}
func ID(explicit Hash, location string) Hash {
	if explicit != (Hash{}) {
		return explicit
	}
	return Hash(blake3.Sum256([]byte(location)))
}

func Body(r io.Reader, limit int64) ([]byte, error) {
	p, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(p)) > limit {
		return nil, ErrTooLarge
	}
	return p, err
}
func Object(p []byte, keys ...string) (map[string]json.RawMessage, error) {
	if !utf8.Valid(p) {
		return nil, ErrProtocol
	}
	d := json.NewDecoder(bytes.NewReader(p))
	t, err := d.Token()
	if err != nil || t != json.Delim('{') {
		return nil, ErrProtocol
	}
	m := make(map[string]json.RawMessage)
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, ErrProtocol
		}
		k, ok := key.(string)
		if !ok || m[k] != nil {
			return nil, ErrProtocol
		}
		var v json.RawMessage
		if d.Decode(&v) != nil {
			return nil, ErrProtocol
		}
		m[k] = v
	}
	if _, err = d.Token(); err != nil {
		return nil, ErrProtocol
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, ErrProtocol
	}
	for _, k := range keys {
		if m[k] == nil {
			return nil, ErrProtocol
		}
	}
	return m, nil
}
func commitValue(h *Hash) any {
	if h == nil {
		return nil
	}
	return Hex(*h)
}
func RefBody(h *Hash, version string) ([]byte, error) {
	if !ValidVersion(version) || h != nil && *h == (Hash{}) {
		return nil, ErrProtocol
	}
	return json.Marshal(struct {
		Commit  any    `json:"commit"`
		Version string `json:"version"`
	}{commitValue(h), version})
}
func parseRef(p []byte, key string) (*Hash, string, map[string]json.RawMessage, error) {
	m, err := Object(p, key, "version")
	if err != nil {
		return nil, "", nil, err
	}
	var v string
	if json.Unmarshal(m["version"], &v) != nil || !ValidVersion(v) {
		return nil, "", nil, ErrProtocol
	}
	if string(m[key]) == "null" {
		return nil, v, m, nil
	}
	var s string
	if json.Unmarshal(m[key], &s) != nil {
		return nil, "", nil, ErrProtocol
	}
	h, err := ParseHash(s)
	return &h, v, m, err
}
func ReadRef(p []byte, tag string) (RefState, error) {
	if !ValidTag(tag) {
		return RefState{}, ErrProtocol
	}
	h, v, _, err := parseRef(p, "commit")
	return RefState{h, v, tag}, err
}
func UpdateBody(u RefUpdate) ([]byte, error) {
	if _, err := RefBody(u.NextCommit, u.Version); err != nil || u.ExpectedETag != "" && !ValidTag(u.ExpectedETag) {
		return nil, ErrProtocol
	}
	return json.Marshal(struct {
		Expected string `json:"expected_etag"`
		Next     any    `json:"next_commit"`
		Version  string `json:"version"`
	}{u.ExpectedETag, commitValue(u.NextCommit), u.Version})
}
func ReadUpdate(p []byte) (RefUpdate, error) {
	h, v, m, err := parseRef(p, "next_commit")
	if err != nil {
		return RefUpdate{}, err
	}
	var tag string
	if len(m["expected_etag"]) == 0 || m["expected_etag"][0] != '"' || json.Unmarshal(m["expected_etag"], &tag) != nil || tag != "" && !ValidTag(tag) {
		return RefUpdate{}, ErrProtocol
	}
	return RefUpdate{tag, h, v}, nil
}
func Equal(a, b *Hash) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
func HashList(p []byte, key string) ([]Hash, error) {
	m, err := Object(p, key)
	if err != nil {
		return nil, err
	}
	var hashes []string
	if len(m[key]) == 0 || m[key][0] != '[' || json.Unmarshal(m[key], &hashes) != nil {
		return nil, ErrProtocol
	}
	if len(hashes) > 1000 {
		return nil, ErrTooLarge
	}
	out := make([]Hash, len(hashes))
	for i, s := range hashes {
		out[i], err = ParseHash(s)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
func ListBody(hashes []Hash, key string) []byte {
	v := make([]string, len(hashes))
	for i, h := range hashes {
		v[i] = Hex(h)
	}
	p, _ := json.Marshal(map[string][]string{key: v})
	return p
}
func Unique(hashes []Hash) ([]Hash, error) {
	seen := map[Hash]bool{}
	out := make([]Hash, 0, len(hashes))
	for _, h := range hashes {
		if h == (Hash{}) {
			return nil, ErrProtocol
		}
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	return out, nil
}

const MaxRefBytes = 6*65535 + 1024

type StatusError int

func (e StatusError) Error() string { return fmt.Sprintf("aether: remote HTTP status %d", e) }

// Do retries idempotent reads and immutable writes. Ref CAS is reconciled by its caller.
func Do(ctx context.Context, c *http.Client, retry bool, makeRequest func() (*http.Request, error)) (*http.Response, error) {
	for i := 0; ; i++ {
		req, err := makeRequest()
		if err != nil {
			return nil, err
		}
		resp, err := c.Do(req)
		if !retry || i == 3 || (err == nil && resp.StatusCode != 429 && resp.StatusCode < 500) {
			return resp, err
		}
		if resp != nil {
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(1<<i) * 10 * time.Millisecond):
		}
	}
}
