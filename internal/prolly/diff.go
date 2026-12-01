package prolly

import (
	"bytes"
	"iter"
)

// DiffOp identifies the change to one key.
type DiffOp uint8

const (
	// DiffAdd introduces a key.
	DiffAdd DiffOp = iota + 1
	// DiffDelete removes a key.
	DiffDelete
	// DiffModify replaces a value.
	DiffModify
)

// DiffEntry borrows the leaf representations on either side of a change.
type DiffEntry struct {
	// Op indicates which sides exist, including present empty values.
	Op DiffOp
	// Key is the changed key.
	Key []byte
	// OldVal and NewVal contain inline bytes or a 32-byte blob address.
	OldVal, NewVal []byte
	// OldIsBlob and NewIsBlob identify the sides that contain addresses.
	OldIsBlob, NewIsBlob bool
}

type diffCursor struct {
	path  [256]frame
	depth int
	root  Hash
}

func (c *diffCursor) open(r Reader, h Hash, level int) error {
	if c.root != (Hash{}) {
		c.root = Hash{}
		return nil
	}
	v, err := node(r, h, level)
	if err != nil {
		return err
	}
	c.path[c.depth] = frame{node: v}
	c.depth++
	return nil
}

func (c *diffCursor) advance() {
	if c.root != (Hash{}) {
		c.root = Hash{}
		c.depth = 0
		return
	}
	for c.depth > 0 {
		f := &c.path[c.depth-1]
		f.index++
		if f.index < f.node.Len() {
			return
		}
		c.depth--
	}
}

func (c *diffCursor) front() (level int, key []byte, hash Hash) {
	if c.depth == 0 {
		return -2, nil, Hash{}
	}
	f := &c.path[c.depth-1]
	if c.root != (Hash{}) {
		return int(f.node.Level()), f.node.Key(f.node.Len() - 1), c.root
	}
	key = f.node.Key(f.index)
	if f.node.Level() == 0 {
		return -1, key, Hash{}
	}
	return int(f.node.Level()) - 1, key, f.node.Item(f.index).Hash
}

func (c *diffCursor) take() ([]byte, bool) {
	f := &c.path[c.depth-1]
	val, blob := f.node.Value(f.index)
	c.advance()
	return val, blob
}

// Diff visits differing stored values in key order and skips matching subtrees.
func Diff(r Reader, from, to Hash) iter.Seq2[DiffEntry, error] {
	return func(yield func(DiffEntry, error) bool) {
		if from == to {
			return
		}
		var a, b diffCursor
		for _, side := range [...]struct {
			c    *diffCursor
			root Hash
		}{{&a, from}, {&b, to}} {
			if side.root != (Hash{}) {
				if err := side.c.open(r, side.root, -1); err != nil {
					yield(DiffEntry{}, err)
					return
				}
				side.c.root = side.root
			}
		}
		for a.depth+b.depth > 0 {
			al, ak, ah := a.front()
			bl, bk, bh := b.front()
			if al >= 0 && al == bl && ah == bh {
				a.advance()
				b.advance()
				continue
			}
			if al >= 0 || bl >= 0 {
				var err error
				if al > bl || (al == bl && bytes.Compare(ak, bk) <= 0) {
					err = a.open(r, ah, al)
				} else {
					err = b.open(r, bh, bl)
				}
				if err != nil {
					yield(DiffEntry{}, err)
					return
				}
				continue
			}
			var e DiffEntry
			cmp := bytes.Compare(ak, bk)
			switch {
			case b.depth == 0 || (a.depth != 0 && cmp < 0):
				e.Op, e.Key = DiffDelete, ak
				e.OldVal, e.OldIsBlob = a.take()
			case a.depth == 0 || cmp > 0:
				e.Op, e.Key = DiffAdd, bk
				e.NewVal, e.NewIsBlob = b.take()
			default:
				e.Op, e.Key = DiffModify, ak
				e.OldVal, e.OldIsBlob = a.take()
				e.NewVal, e.NewIsBlob = b.take()
				if e.OldIsBlob == e.NewIsBlob && bytes.Equal(e.OldVal, e.NewVal) {
					continue
				}
			}
			if !yield(e, nil) {
				return
			}
		}
	}
}
