package aether

import (
	"bytes"
	"errors"
	"fmt"
	"iter"
	"math"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/merge"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/storage"
)

var (
	// ErrNoCommonAncestor indicates disjoint histories.
	ErrNoCommonAncestor = merge.ErrNoCommonAncestor
	// ErrCannotDeleteMainBranch protects the main branch.
	ErrCannotDeleteMainBranch = errors.New("aether: cannot delete main branch")
	// ErrInvalidResolution indicates a deletion carrying a nonempty value.
	ErrInvalidResolution = errors.New("aether: invalid conflict resolution")
)

// Conflict describes incompatible changes to one key. Values are resolved blob payloads.
type Conflict struct {
	// Key identifies the conflicting entry.
	Key []byte
	// BaseVal, OursVal and TheirsVal contain the values from the base, target and source.
	BaseVal, OursVal, TheirsVal []byte
	// BaseExists, OursExists and TheirsExists distinguish empty values from absence.
	BaseExists, OursExists, TheirsExists bool
}

// Resolution supplies a replacement for a conflicting key.
type Resolution struct {
	// Value is copied before the resolver is called again.
	Value []byte
	// Delete removes the key and requires an empty Value.
	Delete bool
}

// ConflictResolver chooses a result for conflicting changes.
type ConflictResolver interface {
	// Resolve borrows read-only bytes for this call. The database writer is held.
	Resolve(Conflict) (Resolution, error)
}

// ResolveFunc adapts a function to ConflictResolver.
type ResolveFunc func(Conflict) (Resolution, error)

// Resolve invokes the adapted function.
func (f ResolveFunc) Resolve(c Conflict) (Resolution, error) { return f(c) }

// MergeConflictError owns every unresolved conflict in ascending key order.
type MergeConflictError struct {
	// Conflicts remains valid after closing the database.
	Conflicts []Conflict
}

// Error reports the number of conflicting keys.
func (e *MergeConflictError) Error() string {
	return fmt.Sprintf("aether: %d merge conflicts", len(e.Conflicts))
}

type resolutionMode uint8

const (
	// ResolveAbort collects all conflicts and leaves the target unchanged.
	ResolveAbort resolutionMode = iota
	// ResolveOurs keeps the target side of each conflict.
	ResolveOurs
	// ResolveTheirs takes the source side of each conflict.
	ResolveTheirs
)

func (c Conflict) clone() Conflict {
	c.Key = bytes.Clone(c.Key)
	c.BaseVal = bytes.Clone(c.BaseVal)
	c.OursVal = bytes.Clone(c.OursVal)
	c.TheirsVal = bytes.Clone(c.TheirsVal)
	return c
}

// Resolve implements ConflictResolver for the built-in policies.
func (mode resolutionMode) Resolve(c Conflict) (Resolution, error) {
	switch mode {
	case ResolveOurs:
		return Resolution{Value: c.OursVal, Delete: !c.OursExists}, nil
	case ResolveTheirs:
		return Resolution{Value: c.TheirsVal, Delete: !c.TheirsExists}, nil
	default:
		return Resolution{}, &MergeConflictError{[]Conflict{c.clone()}}
	}
}

type mergeOptions struct {
	ff       bool
	resolver ConflictResolver
}

// MergeOption configures a single Merge.
type MergeOption func(*mergeOptions)

// WithFastForward moves the target directly to the source when ancestry permits it.
func WithFastForward() MergeOption { return func(o *mergeOptions) { o.ff = true } }

// WithResolver chooses a conflict policy. Nil selects ResolveAbort.
func WithResolver(r ConflictResolver) MergeOption { return func(o *mergeOptions) { o.resolver = r } }

// Merge incorporates source into target, returning the new target head.
// The default records ordered target and source parents and aborts on conflicts.
// Resolver callbacks run under the writer lock and must not reenter a writer or Close.
// ErrCommitUnknown returns the candidate head so it can be checked after reopening.
func (db *DB) Merge(target, source string, opts ...MergeOption) (Hash32, error) {
	db.writer.Lock()
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return Hash32{}, err
	}
	a, err := g.head(target)
	if err != nil {
		return Hash32{}, err
	}
	b, err := g.head(source)
	if err != nil {
		return Hash32{}, err
	}
	if a == (Hash32{}) || b == (Hash32{}) {
		return Hash32{}, ErrNoCommit
	}
	if a == b {
		return a, nil
	}
	base, err := merge.Base(g.store, a, b)
	if err != nil {
		return Hash32{}, err
	}
	if base == b {
		return a, nil
	}
	if g.store.Generation == math.MaxUint64 {
		return Hash32{}, ErrGenerationOverflow
	}
	var o mergeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.resolver == nil {
		o.resolver = ResolveAbort
	}
	stage := &storage.Stage{Base: g.store}
	if base == a && o.ff {
		err = db.publish(g, stage, target, b)
		if err != nil && !errors.Is(err, ErrCommitUnknown) {
			return Hash32{}, err
		}
		return b, err
	}
	root, err := g.root(b)
	if err != nil {
		return Hash32{}, err
	}
	if base != a {
		ours, err := g.root(a)
		if err != nil {
			return Hash32{}, err
		}
		ancestor, err := g.root(base)
		if err != nil {
			return Hash32{}, err
		}
		root, err = mergeTrees(stage, ancestor, ours, root, o.resolver)
		if err != nil {
			return Hash32{}, err
		}
	}
	return db.finishCommit(g, stage, target, root, []Hash32{a, b})
}

func incoming(e DiffEntry) prolly.Mutation {
	return prolly.Mutation{Key: e.Key, Val: e.NewVal, Blob: e.NewIsBlob, Delete: e.Op == DiffDelete}
}

func mergeTrees(s *storage.Stage, base, ours, theirs Hash32, resolver ConflictResolver) (Hash32, error) {
	next, stop := iter.Pull2(prolly.Diff(s.Base, base, ours))
	defer stop()
	left, err, ok := next()
	var changes []prolly.Mutation
	var conflicts []Conflict
	for right, rerr := range prolly.Diff(s.Base, base, theirs) {
		if rerr != nil {
			return Hash32{}, rerr
		}
		for ok && err == nil && bytes.Compare(left.Key, right.Key) < 0 {
			left, err, ok = next()
		}
		if err != nil {
			return Hash32{}, err
		}
		m := incoming(right)
		if !ok || !bytes.Equal(left.Key, right.Key) {
			changes = append(changes, m)
			continue
		}
		if left.Op == right.Op && left.NewIsBlob == right.NewIsBlob && bytes.Equal(left.NewVal, right.NewVal) {
			continue
		}
		mode, builtin := resolver.(resolutionMode)
		if builtin && mode == ResolveOurs {
			continue
		}
		if !builtin || mode != ResolveTheirs {
			c := Conflict{Key: right.Key, BaseExists: right.Op != DiffAdd, OursExists: left.Op != DiffDelete, TheirsExists: right.Op != DiffDelete}
			values := [3][]byte{right.OldVal, left.NewVal, right.NewVal}
			for i, blob := range [...]bool{right.OldIsBlob, left.NewIsBlob, right.NewIsBlob} {
				if blob {
					v, err := s.Base.Borrow(Hash32(values[i]))
					if err != nil {
						return Hash32{}, err
					}
					if v.Kind() != chunk.Blob {
						return Hash32{}, ErrCorrupt
					}
					values[i] = v.Payload()
				}
			}
			c.BaseVal, c.OursVal, c.TheirsVal = values[0], values[1], values[2]
			if builtin && mode == ResolveAbort {
				conflicts = append(conflicts, c.clone())
				continue
			}
			result, err := resolver.Resolve(c)
			if err != nil {
				return Hash32{}, err
			}
			if result.Delete && len(result.Value) > 0 {
				return Hash32{}, ErrInvalidResolution
			}
			if len(result.Value) > MaxBlobBytes {
				return Hash32{}, ErrValueTooLarge
			}
			m = prolly.Mutation{Key: right.Key, Val: bytes.Clone(result.Value), Delete: result.Delete}
		}
		changes = append(changes, m)
	}
	for ok && err == nil {
		_, err, ok = next()
	}
	if err != nil {
		return Hash32{}, err
	}
	if len(conflicts) > 0 {
		return Hash32{}, &MergeConflictError{conflicts}
	}
	return prolly.Apply(s, ours, changes)
}

// DeleteBranch removes a branch reference. Existing snapshots keep their data.
func (db *DB) DeleteBranch(name string) error {
	db.writer.Lock()
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return err
	}
	if name == "main" {
		return ErrCannotDeleteMainBranch
	}
	if _, err = g.head(name); err != nil {
		return err
	}
	if g.store.Generation == math.MaxUint64 {
		return ErrGenerationOverflow
	}
	return db.publish(g, &storage.Stage{Base: g.store}, name, Hash32{})
}
