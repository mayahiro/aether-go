package gcsremote

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// GetRef returns the ref body and a quoted generation from the same revision.
func (c *Client) GetRef(ctx context.Context, branch string) (aether.RefState, error) {
	var zero aether.RefState
	name, err := protocol.Name(branch)
	if err != nil {
		return zero, aether.ErrInvalidBranchName
	}
	protocol.OfferHistory(ctx, c.id, branch, protocol.HistoryHint{Get: c.getHint})
	key := "refs/" + name + ".json"
	resp, err := c.media(ctx, key, "", true)
	if err != nil {
		return zero, err
	}
	if resp.StatusCode != 200 || resp.Header.Get("X-Goog-Generation") != "" {
		return c.refResponse(ctx, resp, "")
	}
	protocol.DrainClose(resp.Body)
	for range 3 {
		meta, err := c.metadata(ctx, key)
		if err != nil {
			return zero, err
		}
		if meta.StatusCode != 200 {
			protocol.DrainClose(meta.Body)
			return zero, c.readError(ctx, meta.StatusCode, aether.ErrBranchNotFound)
		}
		gen, err := readGeneration(meta)
		protocol.DrainClose(meta.Body)
		if err != nil {
			return zero, err
		}
		resp, err = c.media(ctx, key, gen, true)
		if err != nil {
			return zero, err
		}
		if resp.StatusCode != 412 {
			return c.refResponse(ctx, resp, gen)
		}
		protocol.DrainClose(resp.Body)
	}
	return zero, protocol.ErrProtocol
}

func (c *Client) refResponse(ctx context.Context, resp *http.Response, gen string) (aether.RefState, error) {
	var zero aether.RefState
	if resp.StatusCode != 200 {
		protocol.DrainClose(resp.Body)
		return zero, c.readError(ctx, resp.StatusCode, aether.ErrBranchNotFound)
	}
	defer protocol.DrainClose(resp.Body)
	if observed := resp.Header.Get("X-Goog-Generation"); observed != "" {
		if gen != "" && observed != gen {
			return zero, protocol.ErrProtocol
		}
		gen = observed
	}
	tag, err := formatGenerationETag(gen)
	if err != nil {
		return zero, err
	}
	p, err := protocol.Body(resp.Body, jsonLimit)
	if err != nil {
		return zero, err
	}
	return protocol.ReadRef(p, tag)
}

func policyRejection(resp *http.Response) bool {
	if resp.StatusCode != 412 {
		return false
	}
	p, err := protocol.Body(resp.Body, jsonLimit)
	if err != nil {
		return false
	}
	var status struct {
		Error struct{ Errors []struct{ Reason string } }
	}
	if json.Unmarshal(p, &status) != nil {
		return false
	}
	known := false
	for _, detail := range status.Error.Errors {
		if detail.Reason == "conditionNotMet" {
			return false
		}
		known = known || detail.Reason != ""
	}
	return known
}

func (c *Client) current(ctx context.Context, branch string) (aether.RefState, error) {
	cur, err := c.GetRef(ctx, branch)
	if errors.Is(err, aether.ErrBranchNotFound) {
		return aether.RefState{}, nil
	}
	return cur, err
}

func sameOperation(cur aether.RefState, u aether.RefUpdate) (aether.RefState, error) {
	if !protocol.Equal(cur.Commit, u.NextCommit) {
		return aether.RefState{}, protocol.ErrProtocol
	}
	return cur, nil
}

// CompareAndSwapRef verifies the candidate closure before publishing under ifGenerationMatch.
func (c *Client) CompareAndSwapRef(ctx context.Context, branch string, u aether.RefUpdate) (state aether.RefState, err error) {
	defer func() {
		if err == nil {
			protocol.OfferHistory(ctx, c.id, branch, protocol.HistoryHint{Put: c.putHint})
		}
	}()
	name, err := protocol.Name(branch)
	if err != nil {
		return state, aether.ErrInvalidBranchName
	}
	gen, err := parseExpectedGeneration(u.ExpectedETag)
	if err != nil {
		return state, err
	}
	p, err := protocol.RefBody(u.NextCommit, u.Version)
	if err != nil {
		return state, err
	}
	cur, err := c.current(ctx, branch)
	if err != nil {
		return state, err
	}
	if cur.Version == u.Version {
		return sameOperation(cur, u)
	}
	if cur.ETag != u.ExpectedETag {
		return cur, &aether.RefConflictError{Current: cur}
	}
	if err = c.verify.VerifyUpdate(ctx, &c.store, c.id, branch, cur, u); err != nil {
		return state, err
	}
	resp, err := c.upload(ctx, "refs/"+name+".json", gen, "application/json", p, false)
	if err != nil {
		return state, err
	}
	code := resp.StatusCode
	switch code {
	case 200, 201:
		defer protocol.DrainClose(resp.Body)
		next, err := readGeneration(resp)
		if err != nil {
			return state, err
		}
		tag, _ := formatGenerationETag(next)
		return protocol.ReadRef(p, tag)
	case 409, 412:
		rejected := policyRejection(resp)
		protocol.DrainClose(resp.Body)
		if rejected {
			return state, protocol.StatusError(code)
		}
		cur, err = c.current(ctx, branch)
		if err != nil {
			return state, err
		}
		if cur.Version == u.Version {
			return sameOperation(cur, u)
		}
		if cur.ETag != u.ExpectedETag {
			return cur, &aether.RefConflictError{Current: cur}
		}
	default:
		protocol.DrainClose(resp.Body)
		if code == 404 && u.ExpectedETag != "" {
			return state, c.readError(ctx, code, &aether.RefConflictError{})
		}
	}
	return state, protocol.StatusError(code)
}

func (c *Client) getHint(ctx context.Context, head protocol.Hash) ([]protocol.Hash, bool) {
	ctx, cancel := context.WithTimeout(ctx, protocol.HintTimeout)
	defer cancel()
	resp, err := c.media(ctx, protocol.HintKey(head), "", false)
	if err != nil {
		return nil, false
	}
	defer protocol.DrainClose(resp.Body)
	if resp.StatusCode != 200 {
		return nil, false
	}
	p, err := protocol.Body(resp.Body, protocol.HintHeaderBytes+32*protocol.MaxHintAncestors)
	if err != nil {
		return nil, false
	}
	return protocol.DecodeHint(p, head)
}

func (c *Client) putHint(ctx context.Context, head protocol.Hash, ancestors []protocol.Hash) {
	p := protocol.EncodeHint(head, ancestors)
	if p == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, protocol.HintTimeout)
	defer cancel()
	resp, err := c.upload(ctx, protocol.HintKey(head), "0", "application/octet-stream", p, false)
	if err == nil {
		protocol.DrainClose(resp.Body)
	}
}
