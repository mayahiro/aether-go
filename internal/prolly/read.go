// Package prolly builds and reads canonical content-defined trees.
package prolly

import (
	"bytes"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type Hash = chunk.Hash32
type Reader interface {
	Borrow(Hash) (chunk.View, error)
}

type Store interface {
	Reader
	Put([]byte) (Hash, error)
}

func node(r Reader, h Hash, level int) (chunk.View, error) {
	v, err := r.Borrow(h)
	if err != nil {
		return nil, err
	}
	if (v.Kind() != chunk.Leaf && v.Kind() != chunk.Internal) || (level >= 0 && int(v.Level()) != level) {
		return nil, chunk.ErrCorrupt
	}
	return v, nil
}

func value(r Reader, v chunk.View, i int) ([]byte, error) {
	p, blob := v.Value(i)
	if !blob {
		return p, nil
	}
	b, err := r.Borrow(Hash(p))
	if err != nil {
		return nil, err
	}
	if b.Kind() != chunk.Blob {
		return nil, chunk.ErrCorrupt
	}
	return b.Payload(), nil
}

func Get(r Reader, root Hash, key []byte) ([]byte, bool, error) {
	if root == (Hash{}) || len(key) > chunk.MaxKeyBytes {
		return nil, false, nil
	}
	v, err := node(r, root, -1)
	if err != nil {
		return nil, false, err
	}
	f := frame{node: v}
	for {
		v := f.node
		i := v.LowerBound(key)
		if i == v.Len() {
			return nil, false, nil
		}
		if v.Level() == 0 {
			if !bytes.Equal(v.Key(i), key) {
				return nil, false, nil
			}
			p, err := value(r, v, i)
			return p, err == nil, err
		}
		f.index = i
		f, err = f.child(r)
		if err != nil {
			return nil, false, err
		}
	}
}

func Count(r Reader, root Hash) (uint64, error) {
	if root == (Hash{}) {
		return 0, nil
	}
	v, err := node(r, root, -1)
	if err != nil {
		return 0, err
	}
	return v.Count(), nil
}

func Scan(r Reader, root Hash, start, end []byte, yield func([]byte, []byte) bool) error {
	if root == (Hash{}) || (start != nil && end != nil && bytes.Compare(start, end) >= 0) {
		return nil
	}
	v, err := node(r, root, -1)
	if err != nil {
		return err
	}
	_, err = walk(r, frame{node: v}, start, end, yield)
	return err
}

func walk(r Reader, f frame, start, end []byte, yield func([]byte, []byte) bool) (bool, error) {
	v := f.node
	i := 0
	if start != nil {
		i = v.LowerBound(start)
	}
	for ; i < v.Len(); i++ {
		k := v.Key(i)
		if v.Level() == 0 {
			if end != nil && bytes.Compare(k, end) >= 0 {
				return false, nil
			}
			p, err := value(r, v, i)
			if err != nil {
				return false, err
			}
			if !yield(k, p) {
				return false, nil
			}
		} else {
			f.index = i
			child, err := f.child(r)
			if err != nil {
				return false, err
			}
			more, err := walk(r, child, start, end, yield)
			if !more || err != nil {
				return false, err
			}
			if end != nil && bytes.Compare(k, end) >= 0 {
				return false, nil
			}
			start = nil
		}
	}
	return true, nil
}

func ReverseScan(r Reader, root Hash, start, end []byte, yield func([]byte, []byte) bool) error {
	if root == (Hash{}) || (start != nil && end != nil && bytes.Compare(start, end) >= 0) {
		return nil
	}
	v, err := node(r, root, -1)
	if err != nil {
		return err
	}
	_, err = reverseWalk(r, frame{node: v}, start, end, yield)
	return err
}

func reverseWalk(r Reader, f frame, start, end []byte, yield func([]byte, []byte) bool) (bool, error) {
	v := f.node
	i := v.Len() - 1
	if end != nil {
		bound := v.LowerBound(end)
		if v.Level() == 0 {
			i = bound - 1
		} else {
			i = min(i, bound)
		}
	}
	for ; i >= 0; i-- {
		k := v.Key(i)
		if start != nil && bytes.Compare(k, start) < 0 {
			return false, nil
		}
		if v.Level() == 0 {
			p, err := value(r, v, i)
			if err != nil {
				return false, err
			}
			if !yield(k, p) {
				return false, nil
			}
		} else {
			f.index = i
			child, err := f.child(r)
			if err != nil {
				return false, err
			}
			more, err := reverseWalk(r, child, start, end, yield)
			if err != nil || !more {
				return false, err
			}
			end = nil
		}
	}
	return true, nil
}
