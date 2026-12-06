package dst

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
)

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "cas.test" }

type PipeListener struct {
	accept chan net.Conn
	done   chan struct{}
	once   sync.Once
}

func (p *PipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-p.accept:
		return c, nil
	case <-p.done:
		return nil, net.ErrClosed
	}
}
func (p *PipeListener) Close() error   { p.once.Do(func() { close(p.done) }); return nil }
func (p *PipeListener) Addr() net.Addr { return pipeAddr{} }

func NewPipeListener() *PipeListener {
	return &PipeListener{accept: make(chan net.Conn), done: make(chan struct{})}
}

func (p *PipeListener) Connect(ctx context.Context, client, server net.Conn) (net.Conn, error) {
	select {
	case p.accept <- server:
		return client, nil
	case <-ctx.Done():
		client.Close()
		server.Close()
		return nil, ctx.Err()
	case <-p.done:
		client.Close()
		server.Close()
		return nil, net.ErrClosed
	}
}

func PipeTransport(t testing.TB, handler http.Handler) *http.Transport {
	t.Helper()
	ln := NewPipeListener()
	srv := &http.Server{Handler: handler}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		return ln.Connect(ctx, client, server)
	}
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		srv.Close()
		ln.Close()
		<-done
	})
	return tr
}
