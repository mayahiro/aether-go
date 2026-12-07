package s3remote

import (
	"context"
	"net/http"

	"github.com/mayahiro/aether-go/internal/protocol"
)

func (c *Client) putHint(ctx context.Context, head protocol.Hash, ancestors []protocol.Hash) {
	p := protocol.EncodeHint(head, ancestors)
	if p == nil {
		return
	}
	headers := http.Header{"If-None-Match": {"*"}, "Content-Type": {"application/octet-stream"}}
	resp, err := c.request(ctx, "PUT", protocol.HintKey(head), p, headers, false)
	if err == nil {
		protocol.DrainClose(resp.Body)
	}
}

func (c *Client) getHint(ctx context.Context, head protocol.Hash) ([]protocol.Hash, bool) {
	resp, err := c.request(ctx, "GET", protocol.HintKey(head), nil, nil, false)
	if err != nil {
		return nil, false
	}
	defer protocol.DrainClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	p, err := protocol.Body(resp.Body, protocol.HintHeaderBytes+32*protocol.MaxHintAncestors)
	if err != nil {
		return nil, false
	}
	return protocol.DecodeHint(p, head)
}
