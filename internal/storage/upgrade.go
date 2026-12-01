package storage

import (
	"context"
	"math"
)

func Upgrade(ctx context.Context, s *Store, f File) (*Store, map[string]Hash, error) {
	if s.Generation == math.MaxUint64 {
		return nil, nil, ErrGenerationOverflow
	}
	if err := f.Truncate(int64(s.Tail)); err != nil {
		return nil, nil, err
	}
	for pos := uint64(DataStart); pos < s.Tail; {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		end := min(pos+1<<20, s.Tail)
		if err := WriteAt(f, s.region.Bytes()[pos:end], int64(pos)); err != nil {
			return nil, nil, err
		}
		pos = end
	}
	super := s.Super
	super.Format = 2
	next, names, _, err := finishCandidate(ctx, f, super, 0)
	return next, names, err
}
