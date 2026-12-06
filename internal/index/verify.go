package index

import (
	"bytes"
	"context"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
)

func Verify(ctx context.Context, r prolly.Reader, root chunk.Hash32, s *record.Schema) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	scan := func(lo, hi []byte, visit func([]byte, []byte) error) error {
		var bad error
		err := prolly.Scan(r, root, lo, hi, func(k, v []byte) bool {
			if bad = ctx.Err(); bad == nil {
				bad = visit(k, v)
			}
			return bad == nil
		})
		if err != nil {
			return err
		}
		return bad
	}
	defs := map[uint32][]Definition{}
	for e, err := range prolly.DiffRange(r, r, chunk.Hash32{}, root, []byte{3}, []byte{4}) {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.NewIsBlob || s == nil {
			return chunk.ErrCorrupt
		}
		d, err := ParseDefinition(s, e.Key, e.NewVal)
		if err != nil {
			return err
		}
		defs[d.TableID] = append(defs[d.TableID], d)
	}
	expected := make(map[string][]byte)
	for id, list := range defs {
		t := s.Table(id)
		lo := ID{Table: id}.Prefix(1)[:5]
		if err := scan(lo, NextPrefix(lo), func(k, v []byte) error {
			if len(k) < 6 {
				return chunk.ErrCorrupt
			}
			row, err := record.Parse(t, v)
			if err != nil {
				return chunk.ErrCorrupt
			}
			for _, d := range list {
				key, val, err := EncodeEntry(d, t, row, k[5:])
				if err != nil {
					return chunk.ErrCorrupt
				}
				if _, ok := expected[string(key)]; ok {
					return chunk.ErrCorrupt
				}
				expected[string(key)] = val
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for e, err := range prolly.DiffRange(r, r, chunk.Hash32{}, root, []byte{2}, []byte{3}) {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		want, ok := expected[string(e.Key)]
		if e.NewIsBlob || !ok || !bytes.Equal(want, e.NewVal) {
			return chunk.ErrCorrupt
		}
		delete(expected, string(e.Key))
	}
	if len(expected) > 0 {
		return chunk.ErrCorrupt
	}
	return ctx.Err()
}
