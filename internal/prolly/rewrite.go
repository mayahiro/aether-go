package prolly

import (
	"bytes"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type frame struct {
	node  chunk.View
	index int
	lower []byte
}

func (f frame) child(r Reader) (frame, error) {
	i := f.index
	v, err := node(r, f.node.Item(i).Hash, int(f.node.Level())-1)
	if err != nil {
		return frame{}, err
	}
	lower := f.lower
	if i > 0 {
		lower = f.node.Key(i - 1)
	}
	if !bytes.Equal(v.Key(v.Len()-1), f.node.Key(i)) || lower != nil && bytes.Compare(lower, v.Key(0)) >= 0 {
		return frame{}, chunk.ErrCorrupt
	}
	return frame{node: v, lower: lower}, nil
}

type cursor struct {
	store Reader
	root  chunk.View
	path  []frame
}

func (c *cursor) seek(key []byte) error {
	f := frame{node: c.root}
	for i := range c.path {
		pos := f.node.LowerBound(key)
		if pos == f.node.Len() {
			pos--
		}
		f.index = pos
		c.path[i] = f
		if i+1 < len(c.path) {
			var err error
			f, err = f.child(c.store)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *cursor) current() chunk.Item {
	f := c.path[len(c.path)-1]
	return f.node.Item(f.index)
}

func (c *cursor) move(step int) (bool, error) {
	for i := len(c.path) - 1; i >= 0; i-- {
		f := &c.path[i]
		next := f.index + step
		if next < 0 || next == f.node.Len() {
			continue
		}
		f.index = next
		for j := i + 1; j < len(c.path); j++ {
			child, err := f.child(c.store)
			if err != nil {
				return false, err
			}
			if step < 0 {
				child.index = child.node.Len() - 1
			}
			c.path[j] = child
			f = &c.path[j]
		}
		return true, nil
	}
	return false, nil
}

func (c *cursor) start(key []byte) error {
	if err := c.seek(key); err != nil {
		return err
	}
	_, err := c.move(-1)
	return err
}

func rewrite(s Store, root chunk.View, level int, changes []edit) ([]edit, error) {
	c := cursor{s, root, make([]frame, int(root.Level())-level)}
	if err := c.start(changes[0].item.Key); err != nil {
		return nil, err
	}
	b := builder{store: s, level: byte(level)}
	var replaced []chunk.Item
	for {
		ref := c.current()
		child, err := c.path[len(c.path)-1].child(s)
		v := child.node
		if err != nil {
			return nil, err
		}
		n := 0
		for n < len(changes) && bytes.Compare(changes[n].item.Key, ref.Key) <= 0 {
			n++
		}
		// A hard cut can rejoin at the first unchanged entry of the next old node.
		if len(b.group) > 0 && len(changes) == 0 && 16+b.size+v.Item(0).Size(b.level) > chunk.MaxChunkBytes {
			if err = b.flush(); err != nil {
				return nil, err
			}
		} else {
			replaced = append(replaced, ref)
			if err = merge(v, changes[:n], b.add); err != nil {
				return nil, err
			}
		}
		changes = changes[n:]
		if len(b.group) == 0 && len(changes) == 0 {
			break
		}
		if len(b.group) == 0 {
			if err = c.start(changes[0].item.Key); err != nil {
				return nil, err
			}
			if bytes.Compare(c.current().Key, ref.Key) > 0 {
				continue
			}
			if err = c.seek(ref.Key); err != nil {
				return nil, err
			}
		}
		more, err := c.move(1)
		if err != nil {
			return nil, err
		}
		if !more {
			for _, m := range changes {
				if !m.remove {
					if err = b.add(m.item); err != nil {
						return nil, err
					}
				}
			}
			break
		}
	}
	if err := b.flush(); err != nil {
		return nil, err
	}
	return diff(replaced, b.nodes), nil
}
