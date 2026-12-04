package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/derived"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
	"github.com/mayahiro/aether-go/internal/storage"
)

type viewID struct {
	Commit, Schema, Config Hash32
	Table                  uint32
	Kind                   byte
}

func (k viewID) digest() derived.Key {
	b := append([]byte{'A', 'D', 'V', 1, k.Kind}, k.Commit[:]...)
	b = append(b, k.Schema[:]...)
	b = append(b, k.Config[:]...)
	b = binary.LittleEndian.AppendUint32(b, k.Table)
	return blake3.Sum256(b)
}

type viewJob struct {
	done chan struct{}
	v    any
	err  error
}
type tableStats struct {
	scans, aggregates, rows atomic.Uint64
	scheduled               atomic.Bool
}
type analyticsState struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	fs     DerivedFS
	path   string
	owner  *physicalFile
	opened bool
	disk   *derived.Store
	views  map[viewID]any
	jobs   map[viewID]*viewJob
	slots  chan struct{}
	defs   map[uint32]SearchDefinition
	models map[string]*StaticEmbedder
	stats  sync.Map
}

func (a *analyticsState) init(fs FS, path string, o *Options, db *DB) error {
	a.fs, _ = fs.(DerivedFS)
	a.path = path
	a.owner = db.physicalFile
	a.defs = map[uint32]SearchDefinition{}
	a.models = map[string]*StaticEmbedder{}
	a.views = map[viewID]any{}
	a.jobs = map[viewID]*viewJob{}
	a.slots = make(chan struct{}, 2)
	if o != nil {
		for n, m := range o.Models {
			if n == "" || m == nil || m.model == nil {
				return ErrInvalidModel
			}
			a.models[n] = m
		}
		for _, d := range o.SearchDefinitions {
			if e := db.RegisterSearchDefinition(d); e != nil {
				return e
			}
		}
	}
	if len(a.defs) > 0 {
		a.disk = derived.Open(a.fs, a.path, a.owner.file)
		a.opened = true
	} else {
		a.disk = derived.OpenExisting(a.fs, a.path, a.owner.file)
		a.opened = a.disk != nil
	}
	return nil
}
func (a *analyticsState) shutdown() {
	a.mu.Lock()
	a.mu.Unlock()
	a.wg.Wait()
	a.mu.Lock()
	a.disk.Close()
	a.views = nil
	a.mu.Unlock()
}
func (a *analyticsState) replaced(f *physicalFile, s *storage.Store) func() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.owner = f
	disk := a.disk
	for k := range a.views {
		if _, e := s.Lookup(k.Commit); e != nil {
			delete(a.views, k)
		}
	}
	s.Retain()
	return func() {
		defer s.Release()
		disk.Rebind(f.file)
		disk.Collect(func(k derived.Key) bool { _, e := s.Lookup(Hash32(k)); return e == nil })
	}
}
func (a *analyticsState) sidecar() *derived.Store {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.opened {
		a.disk = derived.Open(a.fs, a.path, a.owner.file)
		a.opened = true
	}
	return a.disk
}
func (a *analyticsState) memory(k viewID) any { a.mu.Lock(); defer a.mu.Unlock(); return a.views[k] }

type tableQuery struct {
	rebuild    bool
	models     map[string]*StaticEmbedder
	selectKeys func() (map[string]bool, error)
	ctx        context.Context
	cancel     context.CancelFunc
	stop       func() bool
	db         *DB
	s          *snapshot
	table      Collection
}

func (db *DB) openQuery(ctx context.Context, target QueryTarget, tableID uint32) (*tableQuery, error) {
	if ctx == nil || (target.Branch == "") == (target.Commit == (Hash32{})) || tableID == 0 {
		return nil, ErrInvalidQuery
	}
	a := &db.analytics
	a.mu.Lock()
	if db.closing.Load() {
		a.mu.Unlock()
		return nil, ErrClosed
	}
	a.wg.Add(1)
	a.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(db.life, cancel)
	q := &tableQuery{db: db, ctx: ctx, cancel: cancel, stop: stop}
	g, err := db.acquire()
	if err == nil {
		h := target.Commit
		if target.Branch != "" {
			h, err = g.head(target.Branch)
		}
		if err == nil {
			q.s, err = db.snapshot(ctx, g, h)
		}
		if err == nil {
			q.table, err = q.s.Table(tableID)
		}
		if q.s == nil {
			g.release()
		}
	}
	if err != nil {
		q.close()
		return nil, err
	}
	return q, nil
}
func (q *tableQuery) close() {
	if q.s != nil {
		q.s.Close()
	}
	q.stop()
	q.cancel()
	q.db.analytics.wg.Done()
}
func (q *tableQuery) id(kind byte, config Hash32) viewID {
	return viewID{q.s.head, q.s.schemaID, config, q.table.table.TableID, kind}
}
func cached[T any](q *tableQuery, k viewID, decode func([]byte) (T, error), build func() (T, error), encode func(T) ([]byte, error)) (T, error) {
	if q.db == nil {
		return build()
	}
	if q.rebuild {
		var zero T
		v, e := build()
		if e != nil {
			return zero, e
		}
		if e = q.ctx.Err(); e != nil {
			return zero, e
		}
		raw, e := encode(v)
		if e != nil {
			return zero, e
		}
		if raw == nil {
			return zero, ErrCorrupt
		}
		a := &q.db.analytics
		disk := a.sidecar()
		a.mu.Lock()
		defer a.mu.Unlock()
		if disk == nil || a.disk != disk || a.owner != q.s.g.owner {
			return zero, ErrInvalidQuery
		}
		if !disk.Put(k.digest(), derived.Key(k.Commit), raw) {
			return zero, errors.New("aether: failed to publish derived index")
		}
		a.views[k] = v
		return v, nil
	}
	a := &q.db.analytics
	var zero T
	for {
		if e := q.ctx.Err(); e != nil {
			return zero, e
		}
		a.mu.Lock()
		if v, ok := a.views[k]; ok {
			a.mu.Unlock()
			return v.(T), nil
		}
		if j := a.jobs[k]; j != nil {
			a.mu.Unlock()
			select {
			case <-q.ctx.Done():
				return zero, q.ctx.Err()
			case <-j.done:
				if errors.Is(j.err, context.Canceled) || errors.Is(j.err, context.DeadlineExceeded) {
					continue
				}
				if j.err != nil {
					return zero, j.err
				}
				return j.v.(T), nil
			}
		}
		j := &viewJob{done: make(chan struct{})}
		a.jobs[k] = j
		a.mu.Unlock()
		var v T
		var err error
		select {
		case a.slots <- struct{}{}:
			disk := a.sidecar()
			var loaded bool
			if decode != nil {
				loaded = disk.Load(k.digest(), func(raw []byte) bool { v, err = decode(raw); return err == nil })
			}
			if !loaded {
				v, err = build()
				if err == nil {
					err = q.ctx.Err()
				}
				if err == nil && encode != nil && disk != nil {
					if raw, e := encode(v); e == nil && raw != nil {
						a.mu.Lock()
						if a.owner == q.s.g.owner {
							disk.Put(k.digest(), derived.Key(k.Commit), raw)
						}
						a.mu.Unlock()
					}
				}
			}
			<-a.slots
		case <-q.ctx.Done():
			err = q.ctx.Err()
		}
		a.mu.Lock()
		if err == nil {
			err = q.db.life.Err()
		}
		if err == nil {
			if a.owner == q.s.g.owner {
				a.views[k] = v
			}
			j.v = v
		}
		j.err = err
		delete(a.jobs, k)
		close(j.done)
		a.mu.Unlock()
		return v, err
	}
}
func encodeGob[T any](v T) ([]byte, error) {
	var b bytes.Buffer
	e := gob.NewEncoder(&b).Encode(v)
	return b.Bytes(), e
}
func decodeGob[T any](p []byte) (T, error) {
	var v T
	e := gob.NewDecoder(bytes.NewReader(p)).Decode(&v)
	return v, e
}

func (q *tableQuery) base(k viewID, usable func(any) bool) (*snapshot, any) {
	if q.db == nil || q.rebuild {
		return nil, nil
	}
	s := q.s
	g := s.g
	h := s.head
	for h != (Hash32{}) && q.ctx.Err() == nil {
		v, e := g.store.Lookup(h)
		if e != nil || v.Kind() != chunk.Commit || v.Len() == 0 {
			return nil, nil
		}
		parent := v.Parent(0)
		if g.store.Meta.Cut(chunk.Edge{Owner: h, Role: chunk.ParentRole}, parent) {
			return nil, nil
		}
		k.Commit = parent
		h = parent
		if view := q.db.analytics.memory(k); view != nil && usable(view) {
			old, e := q.db.snapshot(q.ctx, g, h)
			if e == nil && old.schemaID == s.schemaID {
				return old, view
			}
		}
	}
	return nil, nil
}
func (q *tableQuery) scan(fn func(string, RecordView) error) error {
	var cause error
	var rows uint64
	err := q.table.scan(nil, nil, func(k []byte, v RecordView) bool {
		rows++
		cause = q.ctx.Err()
		if cause == nil {
			cause = fn(string(k), v)
		}
		return cause == nil
	})
	if err != nil {
		return err
	}
	if cause == nil && q.db != nil {
		q.db.scanned(q.s.head, q.table.table.TableID, q.s.schemaID, rows)
	}
	return cause
}
func (q *tableQuery) diff(old *snapshot, fn func(string, *RecordView, *RecordView) error) error {
	id := q.table.table.TableID
	lo := primary(nil, id, nil)
	hi := []byte{2}
	if id != math.MaxUint32 {
		hi = primary(nil, id+1, nil)
	}
	row := func(s *snapshot, raw []byte, blob bool) (*RecordView, error) {
		if blob {
			v, e := s.reader.Borrow(Hash32(raw))
			if e != nil {
				return nil, e
			}
			if v.Kind() != chunk.Blob {
				return nil, ErrCorrupt
			}
			raw = v.Payload()
		}
		v, e := record.Parse(s.schema.Table(id), raw)
		if e != nil {
			return nil, ErrCorrupt
		}
		return &v, nil
	}
	for x, e := range prolly.DiffRange(old.reader, q.s.reader, old.tableRoot, q.s.tableRoot, lo, hi) {
		if e != nil {
			return e
		}
		if e = q.ctx.Err(); e != nil {
			return e
		}
		if len(x.Key) < 6 {
			return ErrCorrupt
		}
		var before, after *RecordView
		if x.Op != prolly.DiffAdd {
			before, e = row(old, x.OldVal, x.OldIsBlob)
			if e != nil {
				return e
			}
		}
		if x.Op != prolly.DiffDelete {
			after, e = row(q.s, x.NewVal, x.NewIsBlob)
			if e != nil {
				return e
			}
		}
		if e = fn(string(x.Key[5:]), before, after); e != nil {
			return e
		}
	}
	return q.ctx.Err()
}

type projection struct {
	groups []*columnar.Group
	n      int
}

func (q *tableQuery) row(key string, v RecordView) *columnar.Row {
	r := &columnar.Row{Key: key, Values: make([]columnar.Value, len(q.table.table.Fields))}
	for i, f := range q.table.table.Fields {
		r.Values[i] = columnar.Read(v, f).Owned()
	}
	return r
}
func (q *tableQuery) projection() (*projection, error) {
	return cached(q, q.id('C', Hash32{}), func(p []byte) (*projection, error) {
		out := &projection{}
		if len(p) < 4 {
			return nil, ErrCorrupt
		}
		count := binary.LittleEndian.Uint32(p)
		p = p[4:]
		for range count {
			if len(p) < 4 {
				return nil, ErrCorrupt
			}
			n := int(binary.LittleEndian.Uint32(p))
			p = p[4:]
			if n > len(p) {
				return nil, ErrCorrupt
			}
			g, e := columnar.Decode(q.table.table, p[:n])
			if e != nil {
				return nil, e
			}
			if len(out.groups) > 0 && out.groups[len(out.groups)-1].Keys[len(out.groups[len(out.groups)-1].Keys)-1] >= g.Keys[0] {
				return nil, ErrCorrupt
			}
			out.groups = append(out.groups, g)
			out.n += len(g.Keys)
			p = p[n:]
		}
		if len(p) != 0 {
			return nil, ErrCorrupt
		}
		return out, nil
	}, func() (*projection, error) {
		out := &projection{}
		builder := columnar.Builder{Table: q.table.table}
		err := q.scan(func(k string, v RecordView) error { out.n++; return builder.Add(*q.row(k, v)) })
		if err == nil {
			builder.Flush()
			out.groups = builder.Groups
		}
		return out, err
	}, func(v *projection) ([]byte, error) {
		p := binary.LittleEndian.AppendUint32(nil, uint32(len(v.groups)))
		for _, g := range v.groups {
			b, e := g.Encode()
			if e != nil {
				return nil, e
			}
			p = binary.LittleEndian.AppendUint32(p, uint32(len(b)))
			p = append(p, b...)
		}
		return p, nil
	})
}

type tableDelta struct {
	base    *projection
	changed map[string]*columnar.Row
}

func (q *tableQuery) projected() (*tableDelta, error) {
	if q.db == nil {
		return nil, nil
	}
	k := q.id('C', Hash32{})
	a := &q.db.analytics
	if v := a.memory(k); v != nil {
		return &tableDelta{base: v.(*projection)}, nil
	}
	if disk := a.sidecar(); disk.Has(k.digest()) {
		v, e := q.projection()
		return &tableDelta{base: v}, e
	}
	dk := q.id('D', Hash32{})
	if v := a.memory(dk); v != nil {
		return v.(*tableDelta), nil
	}
	old, view := q.base(k, func(any) bool { return true })
	if old == nil {
		return nil, nil
	}
	return cached(q, dk, nil, func() (*tableDelta, error) {
		d := &tableDelta{base: view.(*projection), changed: map[string]*columnar.Row{}}
		e := q.diff(old, func(key string, _ *RecordView, after *RecordView) error {
			var r *columnar.Row
			if after != nil {
				r = q.row(key, *after)
			}
			d.changed[key] = r
			return nil
		})
		if e != nil {
			return nil, e
		}
		return d, nil
	}, nil)
}
func (q *tableQuery) stats() *tableStats {
	if q.db == nil {
		return &tableStats{}
	}
	return q.db.analytics.tableStats(q.table.table.TableID)
}
func (a *analyticsState) tableStats(id uint32) *tableStats {
	if v, ok := a.stats.Load(id); ok {
		return v.(*tableStats)
	}
	v, _ := a.stats.LoadOrStore(id, &tableStats{})
	return v.(*tableStats)
}
func (db *DB) scheduleProjection(h Hash32, id uint32, stats *tableStats) {
	a := &db.analytics
	a.mu.Lock()
	defer a.mu.Unlock()
	if db.closing.Load() || !stats.scheduled.CompareAndSwap(false, true) {
		return
	}
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		defer stats.scheduled.Store(false)
		db.ProjectColumnar(db.life, QueryTarget{Commit: h}, id)
	}()
}

func (db *DB) scanned(head Hash32, id uint32, schema Hash32, rows uint64) {
	stats := db.analytics.tableStats(id)
	stats.scans.Add(1)
	n := stats.rows.Add(rows)
	if n > 10000 && n-rows <= 10000 {
		a := &db.analytics
		k := viewID{Commit: head, Schema: schema, Table: id, Kind: 'C'}
		a.mu.Lock()
		already := a.jobs[k] != nil || a.views[k] != nil || a.disk.Has(k.digest())
		a.mu.Unlock()
		if !already {
			db.scheduleProjection(head, id, stats)
		}
	}
}
