package s3remote

import (
	"context"
	"encoding/binary"
	"net/http"

	"github.com/mayahiro/aether-go/internal/protocol"
)

const hintHeaderBytes = 38

func hintKey(head protocol.Hash) string {
	h := protocol.Hex(head)
	return "hints/" + h[:2] + "/" + h
}

func (c *Client) putHint(ctx context.Context, head protocol.Hash, ancestors []protocol.Hash) {
	if len(ancestors) < protocol.MinHintAncestors || len(ancestors) > protocol.MaxHintAncestors {
		return
	}
	p := make([]byte, hintHeaderBytes, hintHeaderBytes+32*len(ancestors))
	copy(p, "AHN1")
	copy(p[4:], head[:])
	binary.BigEndian.PutUint16(p[36:], uint16(len(ancestors)))
	for _, h := range ancestors {
		p = append(p, h[:]...)
	}
	headers := http.Header{"If-None-Match": {"*"}, "Content-Type": {"application/octet-stream"}}
	resp, err := c.request(ctx, "PUT", hintKey(head), p, headers, false)
	if err == nil {
		protocol.DrainClose(resp.Body)
	}
}

func (c *Client) getHint(ctx context.Context, head protocol.Hash) ([]protocol.Hash, bool) {
	resp, err := c.request(ctx, "GET", hintKey(head), nil, nil, false)
	if err != nil {
		return nil, false
	}
	defer protocol.DrainClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	p, err := protocol.Body(resp.Body, hintHeaderBytes+32*protocol.MaxHintAncestors)
	if err != nil {
		return nil, false
	}
	return decodeHint(p, head)
}

func decodeHint(p []byte, head protocol.Hash) ([]protocol.Hash, bool) {
	if len(p) < hintHeaderBytes || string(p[:4]) != "AHN1" || protocol.Hash(p[4:36]) != head {
		return nil, false
	}
	n := int(binary.BigEndian.Uint16(p[36:]))
	if n == 0 || n > protocol.MaxHintAncestors || len(p) != hintHeaderBytes+32*n {
		return nil, false
	}
	seen := map[protocol.Hash]bool{head: true, {}: true}
	out := make([]protocol.Hash, 0, n)
	for i := range n {
		h := protocol.Hash(p[hintHeaderBytes+32*i:])
		if seen[h] {
			return nil, false
		}
		seen[h] = true
		out = append(out, h)
	}
	return out, true
}
