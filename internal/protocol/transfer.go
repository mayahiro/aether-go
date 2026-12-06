package protocol

import (
	"context"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
)

const DefaultConcurrency = 16

func Parallel(ctx context.Context, count, concurrency int, work func(context.Context, int) error) error {
	if count <= 1 || concurrency == 1 {
		for i := range count {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work(ctx, i); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	if concurrency == 0 {
		concurrency = DefaultConcurrency
	}
	workers, cancel := context.WithCancel(ctx)
	defer cancel()
	var next atomic.Int64
	var wg sync.WaitGroup
	var once sync.Once
	var failure error
	for range min(count, concurrency) {
		wg.Go(func() {
			for workers.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				if err := work(workers, i); err != nil {
					once.Do(func() { failure = err; cancel() })
					return
				}
			}
		})
	}
	wg.Wait()
	if failure != nil {
		return failure
	}
	return ctx.Err()
}

func DrainClose(body io.ReadCloser) {
	if body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
		_ = body.Close()
	}
}

func PooledTransport(rt http.RoundTripper, concurrency int) http.RoundTripper {
	tr, ok := rt.(*http.Transport)
	if !ok {
		return rt
	}
	tr = tr.Clone()
	perHost := max(64, min(concurrency, math.MaxInt/4)*2)
	tr.MaxIdleConnsPerHost = max(tr.MaxIdleConnsPerHost, perHost)
	if tr.MaxIdleConns != 0 {
		tr.MaxIdleConns = max(tr.MaxIdleConns, perHost*2)
	}
	return tr
}

func DefaultHTTPClient(concurrency int) *http.Client {
	client := *http.DefaultClient
	if client.Transport == nil {
		client.Transport = PooledTransport(http.DefaultTransport, concurrency)
	}
	return &client
}
