package storage

import (
	"context"
	"errors"
	"math"
	"os"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
)

func CheckRetentionFormat(f File, emptyFormat uint32) error {
	format, err := fileFormat(f, emptyFormat)
	if err != nil {
		return err
	}
	if format != 2 {
		return ErrRetentionUnsupported
	}
	return nil
}

func OpenForRetention(fs FS, path string, emptyFormat uint32) (File, error) {
	open := fs.OpenOwned
	if emptyFormat != 2 {
		if existing, ok := fs.(interface{ OpenExistingDatabase(string) (File, error) }); ok {
			open = existing.OpenExistingDatabase
		}
	}
	f, err := open(path)
	if errors.Is(err, os.ErrNotExist) && emptyFormat != 2 {
		return nil, ErrRetentionUnsupported
	}
	if err != nil {
		return nil, err
	}
	if err = CheckRetentionFormat(f, emptyFormat); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

type retainedHistory struct {
	keep               map[Hash]bool
	conflict, distance map[Hash]int
	countOnly          int
	edits              *MetaEdit
}

func planHistory(ctx context.Context, s *Store, roots []Hash, count int, age time.Duration, now int64) (*retainedHistory, error) {
	r := &retainedHistory{keep: make(map[Hash]bool), edits: EditMeta(s.Meta)}
	var protected []Hash
	for key := range s.Meta.Entries("\x04") {
		end := len(key) - 64
		protected = append(protected, Hash([]byte(key[end:])), Hash([]byte(key[end+32:])))
		head, ok, err := prolly.Get(s, s.Refs, []byte(key[35:end]))
		if err != nil {
			return nil, err
		}
		if ok {
			protected = append(protected, Hash(head))
		}
	}
	var err error
	r.conflict, err = r.walk(ctx, s, protected, 0, nil)
	if err != nil {
		return nil, err
	}
	if count > 0 {
		r.distance, err = r.walk(ctx, s, roots, count, nil)
		if err != nil {
			return nil, err
		}
		if age == 0 {
			r.countOnly = count
		}
	}
	if age > 0 {
		cutoff := int64(math.MinInt64)
		if now >= math.MinInt64+int64(age) {
			cutoff = now - int64(age)
		}
		if _, err = r.walk(ctx, s, roots, 0, &cutoff); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *retainedHistory) walk(ctx context.Context, s *Store, roots []Hash, limit int, cutoff *int64) (map[Hash]int, error) {
	distance := make(map[Hash]int)
	var queue []Hash
	add := func(h Hash, d int) {
		distance[h] = d
		r.keep[h] = true
		queue = append(queue, h)
	}
	for _, h := range roots {
		if _, ok := distance[h]; !ok && h != (Hash{}) {
			add(h, 0)
		}
	}
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h := queue[0]
		queue = queue[1:]
		d := distance[h] + 1
		if limit > 0 && d >= limit {
			continue
		}
		v, err := s.Borrow(h)
		if err != nil {
			return nil, err
		}
		for i := range v.Len() {
			p := v.Parent(i)
			if _, seen := distance[p]; seen || s.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
				continue
			}
			if cutoff != nil {
				parent, err := s.Borrow(p)
				if err != nil {
					return nil, err
				}
				if parent.TimestampNS() < *cutoff {
					continue
				}
			}
			add(p, d)
		}
	}
	return distance, nil
}

func (r *retainedHistory) cut(meta *Metadata, edge chunk.Edge, parent Hash) {
	if meta.Cut(edge, parent) {
		return
	}
	if meta.Missing(edge, parent) {
		_, protected := r.conflict[edge.Owner]
		if protected || r.countOnly == 0 || r.distance[edge.Owner] < r.countOnly-1 {
			return
		}
		r.edits.Delete(EdgeKey(edge))
	}
	r.edits.Set(HistoryKey(edge.Owner, edge.Slot), string(parent[:]))
}
