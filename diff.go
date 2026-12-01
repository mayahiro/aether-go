package aether

import (
	"github.com/mayahiro/aether-go/internal/prolly"
	"iter"
)

// DiffOp describes a change between two stored versions of a key.
type DiffOp = prolly.DiffOp

const (
	// DiffAdd marks a newly present key.
	DiffAdd = prolly.DiffAdd
	// DiffDelete marks a removed key.
	DiffDelete = prolly.DiffDelete
	// DiffModify marks a changed value.
	DiffModify = prolly.DiffModify
)

// DiffEntry contains read-only bytes valid until yield returns.
// A blob side contains its 32-byte address. Op distinguishes absence from an empty value.
type DiffEntry = prolly.DiffEntry

// DiffCommits compares two committed versions in ascending key order.
// Each iteration pins one generation and reports at most one terminal error.
func (db *DB) DiffCommits(from, to Hash32) iter.Seq2[DiffEntry, error] {
	return db.diff(func(g *generation) (Hash32, Hash32, error) {
		a, err := g.root(from)
		if err != nil {
			return a, Hash32{}, err
		}
		b, err := g.root(to)
		return a, b, err
	})
}

// DiffBranches resolves both heads anew at the start of each iteration.
// An uncommitted main denotes the empty tree. Stop iteration to release the reader.
func (db *DB) DiffBranches(from, to string) iter.Seq2[DiffEntry, error] {
	return db.diff(func(g *generation) (Hash32, Hash32, error) {
		root := func(name string) (Hash32, error) {
			h, err := g.head(name)
			if err != nil || h == (Hash32{}) {
				return h, err
			}
			return g.root(h)
		}
		a, err := root(from)
		if err != nil {
			return a, Hash32{}, err
		}
		b, err := root(to)
		return a, b, err
	})
}

func (db *DB) diff(roots func(*generation) (Hash32, Hash32, error)) iter.Seq2[DiffEntry, error] {
	return func(yield func(DiffEntry, error) bool) {
		g, err := db.acquire()
		if err != nil {
			yield(DiffEntry{}, err)
			return
		}
		defer g.release()
		a, b, err := roots(g)
		if err != nil {
			yield(DiffEntry{}, err)
			return
		}
		prolly.Diff(g.store, a, b)(yield)
	}
}
