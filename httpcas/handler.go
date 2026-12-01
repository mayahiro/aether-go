package httpcas

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// Store owns durable immutable chunks and atomically compares and updates refs.
type Store interface {
	// HasChunk tests for a durable chunk.
	HasChunk(context.Context, aether.Hash32) (bool, error)
	// GetChunk returns immutable bytes or ErrRemoteChunkMissing.
	GetChunk(context.Context, aether.Hash32) ([]byte, error)
	// PutChunk persists verified bytes and reports whether the object was created.
	PutChunk(context.Context, aether.Hash32, []byte) (bool, error)
	// GetRef reads the current state or ErrBranchNotFound.
	GetRef(context.Context, string) (aether.RefState, error)
	// CompareAndSwapRef atomically compares the opaque ETag and stores the update.
	CompareAndSwapRef(context.Context, string, aether.RefUpdate) (aether.RefState, error)
}
type handler struct {
	s        Store
	mu       sync.Mutex
	verified *graph.Cache
}

// NewHandler serves HTTP CAS v1 backed by a store whose chunks remain immutable.
func NewHandler(s Store) http.Handler { return &handler{s: s, verified: graph.NewCache()} }
func reply(w http.ResponseWriter, code int, content string, p []byte) {
	if content != "" {
		w.Header().Set("Content-Type", content)
	}
	w.WriteHeader(code)
	if len(p) > 0 {
		_, _ = w.Write(p)
	}
}
func readBody(w http.ResponseWriter, r *http.Request, n int64) ([]byte, bool) {
	p, err := protocol.Body(r.Body, n)
	if err != nil {
		code := 400
		if errors.Is(err, protocol.ErrTooLarge) {
			code = 413
		}
		w.WriteHeader(code)
		return nil, false
	}
	return p, true
}
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	ctx := r.Context()
	switch {
	case path == "/v1/chunks:missing" && r.Method == "POST":
		p, ok := readBody(w, r, 100000)
		if !ok {
			return
		}
		list, err := protocol.HashList(p, "hashes")
		if err != nil {
			if errors.Is(err, protocol.ErrTooLarge) {
				w.WriteHeader(413)
			} else {
				w.WriteHeader(400)
			}
			return
		}
		list, _ = protocol.Unique(list)
		var missing []aether.Hash32
		for _, id := range list {
			ok, err := h.s.HasChunk(ctx, id)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			if !ok {
				missing = append(missing, id)
			}
		}
		reply(w, 200, "application/json", protocol.ListBody(missing, "missing"))
	case strings.HasPrefix(path, "/v1/chunks/"):
		id, err := protocol.ParseHash(strings.TrimPrefix(path, "/v1/chunks/"))
		if err != nil {
			w.WriteHeader(400)
			return
		}
		switch r.Method {
		case "GET":
			p, err := h.s.GetChunk(ctx, id)
			if errors.Is(err, aether.ErrRemoteChunkMissing) {
				w.WriteHeader(404)
				return
			}
			if err != nil {
				w.WriteHeader(500)
				return
			}
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			reply(w, 200, "application/octet-stream", p)
		case "PUT":
			p, ok := readBody(w, r, 16+aether.MaxBlobBytes)
			if !ok {
				return
			}
			if len(p) >= 16 && (p[3] == chunk.Leaf || p[3] == chunk.Internal) && len(p) > chunk.MaxChunkBytes {
				w.WriteHeader(413)
				return
			}
			if protocol.ValidateChunk(id, p) != nil {
				w.WriteHeader(400)
				return
			}
			created, err := h.s.PutChunk(ctx, id, p)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			if created {
				w.WriteHeader(201)
			} else {
				w.WriteHeader(200)
			}
		default:
			w.WriteHeader(405)
		}
	case strings.HasPrefix(path, "/v1/refs/"):
		w.Header().Set("Cache-Control", "no-store")
		branch, err := protocol.Branch(strings.TrimPrefix(path, "/v1/refs/"))
		if err != nil {
			w.WriteHeader(400)
			return
		}
		h.ref(w, r, branch)
	default:
		w.WriteHeader(404)
	}
}

type reader struct {
	ctx context.Context
	s   Store
}

func (r reader) Borrow(h aether.Hash32) (chunk.View, error) {
	p, err := r.s.GetChunk(r.ctx, h)
	if err == nil {
		err = protocol.ValidateChunk(h, p)
	}
	return p, err
}
func sendRef(w http.ResponseWriter, cur aether.RefState) {
	p, err := protocol.RefBody(cur.Commit, cur.Version)
	if err != nil || !protocol.ValidTag(cur.ETag) {
		w.WriteHeader(500)
		return
	}
	w.Header().Set("ETag", cur.ETag)
	reply(w, 200, "application/json", p)
}
func sendConflict(w http.ResponseWriter, cur aether.RefState) {
	if cur.ETag != "" {
		w.Header().Set("ETag", cur.ETag)
	}
	reply(w, 409, "application/json", conflictBody(cur))
}
func (h *handler) ref(w http.ResponseWriter, r *http.Request, branch string) {
	ctx := r.Context()
	cur, err := h.s.GetRef(ctx, branch)
	if errors.Is(err, aether.ErrBranchNotFound) {
		cur = aether.RefState{}
	} else if err != nil {
		w.WriteHeader(500)
		return
	}
	if r.Method == "GET" {
		if cur.ETag == "" {
			w.WriteHeader(404)
			return
		}
		sendRef(w, cur)
		return
	}
	if r.Method != "POST" {
		w.WriteHeader(405)
		return
	}
	p, ok := readBody(w, r, protocol.MaxRefBytes)
	if !ok {
		return
	}
	u, err := protocol.ReadUpdate(p)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	if cur.Version == u.Version {
		if protocol.Equal(cur.Commit, u.NextCommit) {
			sendRef(w, cur)
		} else {
			w.WriteHeader(422)
		}
		return
	}
	if cur.ETag != u.ExpectedETag {
		sendConflict(w, cur)
		return
	}
	if u.NextCommit != nil {
		rr := reader{ctx, h.s}
		h.mu.Lock()
		err = h.verified.Verify(rr, *u.NextCommit, nil)
		h.mu.Unlock()
		if err == nil && cur.Commit != nil {
			ok, err = graph.Ancestor(rr, *cur.Commit, *u.NextCommit)
			if !ok && err == nil {
				err = aether.ErrCorruptChunk
			}
		}
		if err != nil {
			if errors.Is(err, aether.ErrCorruptChunk) || errors.Is(err, chunk.ErrCorrupt) || errors.Is(err, aether.ErrRemoteChunkMissing) {
				w.WriteHeader(422)
			} else {
				w.WriteHeader(500)
			}
			return
		}
	}
	cur, err = h.s.CompareAndSwapRef(ctx, branch, u)
	var conflict *aether.RefConflictError
	if errors.As(err, &conflict) {
		sendConflict(w, conflict.Current)
		return
	}
	if err != nil {
		w.WriteHeader(500)
		return
	}
	sendRef(w, cur)
}
