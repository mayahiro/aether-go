package aether

import (
	"context"
	"errors"

	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

// Remote stores immutable chunks and conditionally updated branch references.
// A commit returned by GetRef has a complete, immutable closure in this store,
// including all ancestor commits, schemas, data and table trees, and blobs.
// Sync operations may call GetChunk or PutChunk concurrently and wait for all
// calls to return on cancellation. Implementations should honor the supplied
// context. Set SyncOptions.Concurrency to one for serial chunk transfers.
type Remote interface {
	// ID identifies the content store independently of its credentials.
	ID() Hash32
	// MissingChunks returns absent addresses in input order.
	MissingChunks(context.Context, []Hash32) ([]Hash32, error)
	// GetChunk returns caller-owned unpadded bytes.
	GetChunk(context.Context, Hash32) ([]byte, error)
	// PutChunk durably adds an immutable chunk.
	PutChunk(context.Context, Hash32, []byte) error
	// GetRef reads a branch or its deletion record.
	GetRef(context.Context, string) (RefState, error)
	// CompareAndSwapRef publishes a candidate under its expected ETag.
	CompareAndSwapRef(context.Context, string, RefUpdate) (RefState, error)
}

// RefState holds the current commit, operation ID and quoted ETag.
type RefState = protocol.RefState

// RefUpdate describes one logical conditional publication.
type RefUpdate = protocol.RefUpdate

// RefConflictError carries the current state after a failed conditional update.
type RefConflictError = protocol.RefConflictError

var (
	// ErrRefConflict identifies a failed conditional reference update.
	ErrRefConflict = protocol.ErrConflict
	// ErrCorruptChunk indicates invalid received bytes or inconsistent dependencies.
	ErrCorruptChunk = protocol.ErrCorrupt
	// ErrHistoryBoundary indicates an intentionally omitted parent edge.
	ErrHistoryBoundary = storage.ErrHistoryBoundary
	// ErrRemoteUnavailable indicates that a lazy read has no connected source.
	ErrRemoteUnavailable = errors.New("aether: remote unavailable")
	// ErrRemoteChunkMissing indicates that the remote lacks a required chunk.
	ErrRemoteChunkMissing = protocol.ErrMissing
	// ErrRemoteMismatch indicates a different source from the outstanding boundaries.
	ErrRemoteMismatch = errors.New("aether: remote identity mismatch")
	// ErrSyncOutcomeUnknown indicates an unconfirmed remote publication.
	ErrSyncOutcomeUnknown = errors.New("aether: sync outcome unknown")
	// ErrMissingLocalChunks indicates a write requiring uncached data.
	ErrMissingLocalChunks = storage.ErrMissingLocalChunks
)

// MissingChunksError lists missing addresses needed by a local write.
type MissingChunksError = storage.MissingChunksError

// SyncOutcomeUnknownError holds the operation ID for reconciliation after reconnecting.
type SyncOutcomeUnknownError struct {
	Version string
	Cause   error
}

// Error describes the unconfirmed operation.
func (e *SyncOutcomeUnknownError) Error() string {
	return ErrSyncOutcomeUnknown.Error() + " (" + e.Version + ")"
}

// Unwrap exposes the outcome and underlying transport error.
func (e *SyncOutcomeUnknownError) Unwrap() []error { return []error{ErrSyncOutcomeUnknown, e.Cause} }
