// Package aether is an embedded, single-file, versioned key-value database.
package aether

import (
	"encoding/hex"
	"errors"
	"iter"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

// Hash32 identifies a canonical chunk by its unkeyed BLAKE3 digest.
type Hash32 = chunk.Hash32

// ParseHash32 decodes exactly 64 ASCII hexadecimal digits, including the zero digest.
func ParseHash32(s string) (Hash32, error) {
	var h Hash32
	if len(s) == hex.EncodedLen(len(h)) {
		if _, err := hex.Decode(h[:], []byte(s)); err == nil {
			return h, nil
		}
	}
	return Hash32{}, ErrInvalidHash
}

const (
	// TargetChunkBytes is the target size of tree nodes.
	TargetChunkBytes = chunk.TargetChunkBytes
	// MaxChunkBytes is the maximum encoded size of a tree node.
	MaxChunkBytes = chunk.MaxChunkBytes
	// MaxKeyBytes is the maximum length of a key.
	MaxKeyBytes = chunk.MaxKeyBytes
	// MaxInlineValueBytes is the largest value stored directly in a leaf.
	MaxInlineValueBytes = chunk.MaxInlineValueBytes
	// MaxBlobBytes is the maximum length of a value.
	MaxBlobBytes = chunk.MaxBlobBytes
)

var (
	// ErrInvalidHash indicates that a digest is not exactly 64 hexadecimal digits.
	ErrInvalidHash = errors.New("aether: expected 64 hexadecimal digits")
	// ErrAlreadyOpen indicates that another writer owns the file.
	ErrAlreadyOpen = storage.ErrAlreadyOpen
	// ErrCorrupt indicates an invalid persistent structure or a missing reference.
	ErrCorrupt = chunk.ErrCorrupt
	// ErrClosed indicates that the handle or transaction has expired.
	ErrClosed = errors.New("aether: closed")
	// ErrCommitNotFound indicates that an address does not identify a committed commit chunk.
	ErrCommitNotFound = errors.New("aether: commit not found")
	// ErrNoCommit indicates that the source branch has never been committed.
	ErrNoCommit = errors.New("aether: branch has no commit")
	// ErrBranchNotFound indicates an unknown source or target branch for a lookup.
	ErrBranchNotFound = protocol.ErrBranch
	// ErrBranchExists indicates that a branch name is already in use.
	ErrBranchExists = errors.New("aether: branch exists")
	// ErrCommitUnknown indicates that a failed publication may already be durable.
	ErrCommitUnknown = storage.ErrCommitUnknown
	// ErrNeedsRecovery requires closing the database and reopening it before further operations.
	ErrNeedsRecovery = errors.New("aether: recovery required")
	// ErrKeyTooLarge indicates that a mutation exceeded MaxKeyBytes.
	ErrKeyTooLarge = chunk.ErrKeyTooLarge
	// ErrValueTooLarge indicates that a mutation exceeded MaxBlobBytes.
	ErrValueTooLarge = chunk.ErrValueTooLarge
	// ErrInvalidBranchName indicates invalid UTF-8 or a length outside 1 through 255 bytes.
	ErrInvalidBranchName = errors.New("aether: invalid branch name")
	// ErrMaxTreeDepth indicates that another level would exceed the one-byte level field.
	ErrMaxTreeDepth = prolly.ErrMaxTreeDepth
	// ErrGenerationOverflow indicates that the generation counter is exhausted.
	ErrGenerationOverflow = storage.ErrGenerationOverflow
	// ErrTxMutateDuringScan indicates an attempted mutation during a transaction scan.
	ErrTxMutateDuringScan = errors.New("aether: mutation during scan")
	// ErrChunkNotFound indicates that a requested raw chunk is absent.
	ErrChunkNotFound = storage.ErrChunkNotFound
)

// Entry is a borrowed, read-only key/value pair.
type Entry struct {
	// Key is the stored byte string.
	Key []byte
	// Value is the inline value or resolved blob payload.
	Value []byte
}

// Reader reads the visible key/value set in unsigned byte order.
type Reader interface {
	// Get returns the value and its presence. Nil and empty keys are equivalent.
	Get(key []byte) (val []byte, ok bool, err error)
	// Scan visits [start,end). Nil bounds are open. Returning false stops iteration.
	Scan(start, end []byte, yield func(Entry) bool) error
	// Count returns the number of visible keys.
	Count() (uint64, error)
}

// Snapshot borrows immutable bytes until Close. Finish all reads before closing.
type Snapshot interface {
	Reader
	// Schema returns an owned copy of the snapshot schema, or nil before its introduction.
	Schema() (*Schema, error)
	// Table opens a typed collection at the pinned commit.
	Table(tableID uint32) (Collection, error)
	// CommitHash returns the commit address, or zero for the initial main branch.
	CommitHash() Hash32
	// Close releases this snapshot and its borrowed slices. Repeated calls are safe.
	Close() error
}

// WriteTx belongs to one goroutine for the duration of Update's callback.
// Read results are borrowed until the next mutation or the end of the callback.
type WriteTx interface {
	Reader
	// SetSchema stages a compatible schema for this commit.
	SetSchema(Schema) error
	// Table opens a mutable collection in this transaction.
	Table(tableID uint32) (WriteCollection, error)
	// BaseCommitHash returns the branch head at the start of the transaction.
	BaseCommitHash() Hash32
	// Put copies a key and value into the transaction.
	Put(key, val []byte) error
	// Delete removes a key if present. The caller may reuse key immediately.
	Delete(key []byte) error
}

// ScanSeq yields rows in order followed by one terminal error if scanning fails.
// The reader and bounds must remain valid throughout iteration.
func ScanSeq(r Reader, start, end []byte) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		stopped := false
		err := r.Scan(start, end, func(e Entry) bool { stopped = !yield(e, nil); return !stopped })
		if err != nil && !stopped {
			yield(Entry{}, err)
		}
	}
}

// ChunkStore provides content-addressed storage of raw, unpadded chunks.
type ChunkStore interface {
	// Get returns a caller-owned copy or ErrChunkNotFound.
	Get(h Hash32) ([]byte, error)
	// Put stages a valid chunk, deduplicating equal addresses.
	Put(chunk []byte) (Hash32, error)
	// Has reports whether a chunk is present, including staged writes.
	Has(h Hash32) (bool, error)
}

var _ ChunkStore = (*storage.Stage)(nil)

// FS acquires exclusive ownership of files, including aliases of an existing file.
type FS = storage.FS

// CompactFS extends FS with optional recovery and replacement operations.
type CompactFS = storage.CompactFS

// CompactWork owns a durable candidate and its namespace operations.
type CompactWork = storage.CompactWork

// File is the owned random-access storage and durability boundary.
type File = storage.File

// Mapping is a read-only view retained until its last owning generation is released.
type Mapping = storage.Mapping

// Clock supplies timestamps for newly written commits.
type Clock interface {
	// NowUnixNano returns a signed Unix timestamp in nanoseconds.
	NowUnixNano() int64
}

// Options overrides default OS storage and wall-clock timestamps.
type Options struct {
	// Durability selects the crash guarantee for local updates.
	Durability Durability
	// MaxBatchSize limits callbacks per group. Zero selects 128.
	MaxBatchSize int
	// MaxBatchDelay limits the coalescing delay before acquiring the writer. Zero selects 5 ms.
	MaxBatchDelay time.Duration
	// SearchDefinitions configures optional table-local search indexes.
	SearchDefinitions []SearchDefinition
	// Models maps application model names to immutable offline embedders.
	Models map[string]*StaticEmbedder
	// Remote supplies the fetch source when opening a partial database.
	Remote Remote
	// FS supplies the storage backend. Nil selects the OS filesystem.
	FS FS
	// Clock supplies commit timestamps. Nil selects the system clock.
	Clock Clock
	// AutoCompact configures optional background file replacement.
	AutoCompact AutoCompactOptions
	// VerifyMode selects full recovery or lazy verification of a trusted database and chunk index.
	VerifyMode VerifyMode
	// PersistChunkIndex publishes the optional index during compaction and clean shutdown.
	// Open returns ErrChunkIndexUnsupported if the backend cannot persist an index.
	PersistChunkIndex bool
}
