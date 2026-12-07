package storage

import (
	"context"

	"github.com/mayahiro/aether-go/internal/chunk"
)

func (s *Store) recoverWithIndex(ctx context.Context, f File, fs ChunkIndexFS, lazy bool) (map[string]Hash, error) {
	if fs == nil {
		return s.recoverIndex(ctx)
	}
	var d *diskIndex
	if file, err := fs.OpenChunkIndex(f); err == nil {
		d, err = readDiskIndex(ctx, file, s, lazy)
		if closeErr := file.Close(); err == nil && closeErr != nil {
			d.release()
			d = nil
		}
	}
	if d == nil {
		return s.recoverIndex(ctx)
	}
	if lazy {
		s.disk, s.anchors = d, d.anchors
		names, err := verify(s, true)
		if err == nil && ctx.Err() == nil {
			return names, nil
		}
		s.disk, s.anchors, s.Meta = nil, anchors{}, nil
		d.release()
		return s.recoverIndex(ctx)
	}
	names, err := s.recoverIndex(ctx)
	if err != nil {
		d.release()
		return nil, err
	}
	probe := Store{Super: s.Super, anchors: d.anchors, disk: d}
	if err = probe.compareIndex(ctx, s); err != nil {
		d.release()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	} else {
		s.index, s.disk = nil, d
	}
	return names, nil
}

func (s *Store) compareIndex(ctx context.Context, recovered *Store) error {
	if s.anchors != recovered.anchors || s.entryCount() != recovered.entryCount() {
		return chunk.ErrCorrupt
	}
	for idx := recovered.index; idx != nil; idx = idx.older {
		for i, e := range idx.top.slots {
			if i%1024 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if e.hash != (Hash{}) {
				if actual, ok := s.locate(e.hash); !ok || actual != e {
					return chunk.ErrCorrupt
				}
			}
		}
	}
	return ctx.Err()
}

func (s *Store) Verify(ctx context.Context) error {
	scratch := &Store{Super: s.Super, region: s.region, OnBorrow: func(Hash) error { return ctx.Err() }}
	if _, err := scratch.recoverIndex(ctx); err != nil {
		return err
	}
	if err := s.compareIndex(ctx, scratch); err != nil {
		return err
	}
	s.fullyVerified.Store(true)
	return nil
}

type PreparedChunkIndex struct {
	disk *diskIndex
}

func (s *Store) PrepareChunkIndex(ctx context.Context, work ChunkIndexWork) (*PreparedChunkIndex, error) {
	f := work.Candidate()
	p, verified, err := s.encodeChunkIndex(ctx)
	if err != nil {
		return nil, err
	}
	if err = WriteAt(f, p, 0); err != nil {
		return nil, err
	}
	if err = f.Sync(); err != nil {
		return nil, err
	}
	d, err := readDiskIndex(ctx, f, s, false)
	if err != nil {
		return nil, err
	}
	d.verified = verified
	return &PreparedChunkIndex{disk: d}, nil
}

func (p *PreparedChunkIndex) Adopt(s *Store) *Store {
	next := &Store{Super: s.Super, Meta: s.Meta, anchors: s.anchors, disk: p.disk, region: s.region, OnBorrow: s.OnBorrow}
	if s.FullyVerified() {
		next.fullyVerified.Store(true)
		next.disk.verified = nil
	}
	next.region.refs.Add(1)
	p.disk = nil
	return next
}
func (p *PreparedChunkIndex) Close() error {
	if p.disk != nil {
		return p.disk.release()
	}
	return nil
}
