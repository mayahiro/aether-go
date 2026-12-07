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
	var next frame
	var err error
	if c.depth == 0 {
		next.node, err = node(r, h, level)
	} else {
		next, err = c.path[c.depth-1].child(r)
	}
	if err != nil {
		return err
	}
	c.path[c.depth] = next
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
	return func(yield func(DiffEntry, error) bool) { diffRange(r, r, from, to, nil, nil, yield) }
}

func (c *diffCursor) trim(start, end []byte) {
	for c.depth > 0 {
		level, key, _ := c.front()
		if start != nil && bytes.Compare(key, start) < 0 {
			c.advance()
			continue
		}
		if end != nil {
			if level < 0 && bytes.Compare(key, end) >= 0 {
				c.depth = 0
				return
			}
			for i := c.depth - 1; i >= 0; i-- {
				f := &c.path[i]
				if f.index > 0 && bytes.Compare(f.node.Key(f.index-1), end) >= 0 {
					c.depth = 0
					return
				}
			}
		}
		break
	}
}

func DiffRange(left, right Reader, from, to Hash, start, end []byte) iter.Seq2[DiffEntry, error] {
	return func(yield func(DiffEntry, error) bool) { diffRange(left, right, from, to, start, end, yield) }
}
func diffRange(left, right Reader, from, to Hash, start, end []byte, yield func(DiffEntry, error) bool) {
	if from == to {
		return
	}
	var a, b diffCursor
	if err := a.init(left, from); err != nil {
		yield(DiffEntry{}, err)
		return
	}
	if err := b.init(right, to); err != nil {
		yield(DiffEntry{}, err)
		return
	}
	for a.depth+b.depth > 0 {
		a.trim(start, end)
		b.trim(start, end)
		if a.depth+b.depth == 0 {
			break
		}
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
				err = a.open(left, ah, al)
			} else {
				err = b.open(right, bh, bl)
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

func (c *diffCursor) init(r Reader, h Hash) error {
	if h == (Hash{}) {
		return nil
	}
	if err := c.open(r, h, -1); err != nil {
		return err
	}
	c.root = h
	return nil
}
