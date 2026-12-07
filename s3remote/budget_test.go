package s3remote

import (
	"github.com/mayahiro/aether-go/internal/protocol"
	"net/http"
	"testing"
)

func TestExhaustedBudgetSkipsGET(t *testing.T) {
	cfg := newTestBucket(t).config
	cfg.HTTPClient = &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		t.Fatal("zero budget sent a GET")
		return nil, nil
	})}
	if p, err := bucketClient(t, cfg).getChunk(t.Context(), protocol.Hash{1}, &protocol.PrefetchBudget{}); p != nil || err != nil {
		t.Fatal(p, err)
	}
}
