package aether

import (
	"context"
	"encoding/binary"
	"errors"
	"math"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
	"github.com/mayahiro/aether-go/internal/storage"
)

// Schema describes a version and its tables in increasing TableID order.
type Schema = record.Schema

// TableSchema holds a nonzero table ID, a unique name and its ordered fields.
type TableSchema = record.TableSchema

// FieldSchema defines a numbered field, including its type and NULL policy.
type FieldSchema = record.FieldSchema

// FieldType selects a canonical record representation.
type FieldType = record.FieldType

const (
	// FieldBool stores a boolean.
	FieldBool = record.Bool
	// FieldInt64 stores a signed integer.
	FieldInt64 = record.Int64
	// FieldUint64 stores an unsigned integer.
	FieldUint64 = record.Uint64
	// FieldFloat64 stores an IEEE 754 double.
	FieldFloat64 = record.Float64
	// FieldTimestampNS stores signed Unix nanoseconds.
	FieldTimestampNS = record.TimestampNS
	// FieldBytes stores an arbitrary byte string.
	FieldBytes = record.Bytes
	// FieldString stores UTF-8 text.
	FieldString = record.String
	// FieldHash32 stores an application-defined 32-byte value.
	FieldHash32 = record.Hash32
)

// RecordView borrows a validated row for the lifetime of its reader.
type RecordView = record.View

// RecordBuilder holds scalar values in field order, with nil representing NULL.
type RecordBuilder = record.Builder

var (
	// ErrUpgradeRequired indicates that the operation requires file format two.
	ErrUpgradeRequired = errors.New("aether: format upgrade required")
	// ErrInvalidSchema indicates a malformed schema definition.
	ErrInvalidSchema = record.ErrInvalidSchema
	// ErrIncompatibleSchema indicates conflicting or unsupported schema evolution.
	ErrIncompatibleSchema = record.ErrIncompatibleSchema
	// ErrTableNotFound indicates an undefined table ID.
	ErrTableNotFound = errors.New("aether: table not found")
	// ErrFieldNotFound indicates an unknown field ID or incorrect accessor type.
	ErrFieldNotFound = record.ErrFieldNotFound
	// ErrInvalidRecord indicates an invalid row or primary key.
	ErrInvalidRecord = record.ErrInvalidRecord
)

func loadSchema(r prolly.Reader, h Hash32) (*Schema, error) {
	if h == (Hash32{}) {
		return nil, nil
	}
	v, err := r.Borrow(h)
	if err != nil {
		return nil, err
	}
	if v.Kind() != chunk.Schema {
		return nil, ErrCorrupt
	}
	return record.Decode(v.Payload(), v.Len())
}
func (db *DB) snapshot(ctx context.Context, g *generation, h Hash32) (*snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := &snapshot{db: db, g: g, head: h, reader: g.store}
	if db.readOnly {
		s.db = nil
	}
	if g.store.Flags&1 != 0 {
		s.reader = db.lazyReader(ctx, g, h)
	}
	if h == (Hash32{}) {
		return s, nil
	}
	v, err := s.reader.Borrow(h)
	if err != nil {
		if _, e := g.store.Lookup(h); e == ErrChunkNotFound && !g.store.Meta.Target(h) {
			return nil, ErrCommitNotFound
		}
		return nil, err
	}
	if v.Kind() != chunk.Commit {
		return nil, ErrCommitNotFound
	}
	s.root = v.Root()
	s.tableRoot = v.TableRoot()
	s.schemaID = v.SchemaHash()
	s.schema, err = loadSchema(s.reader, s.schemaID)
	return s, err
}
func (s *snapshot) Schema() (*Schema, error) {
	if s.g == nil {
		return nil, ErrClosed
	}
	if s.g.store.Format != 2 {
		return nil, ErrUpgradeRequired
	}
	if s.schema == nil {
		return nil, nil
	}
	result := s.schema.Clone()
	return &result, nil
}

func (t *transaction) initTables() error {
	if t.base.Format != 2 || t.head == (Hash32{}) {
		return nil
	}
	v, err := t.base.Borrow(t.head)
	if err != nil {
		return err
	}
	t.tableRoot, t.schemaHash = v.TableRoot(), v.SchemaHash()
	t.schema, err = loadSchema(t.base, t.schemaHash)
	t.baseSchema = t.schema
	return err
}
func (t *transaction) SetSchema(s Schema) error {
	if t.closed {
		return ErrClosed
	}
	if t.base.Format != 2 {
		return ErrUpgradeRequired
	}
	if t.scanning != 0 {
		return ErrTxMutateDuringScan
	}
	raw, err := chunk.EncodeSchema(s)
	if err != nil {
		return err
	}
	h := Hash32(blake3.Sum256(raw))
	if h == t.schemaHash {
		return nil
	}
	// A commit records a single direct evolution from its parent.
	if err = record.Evolution(t.baseSchema, &s, true); err != nil {
		return err
	}
	if t.rows != nil {
		for _, row := range t.rows.changes {
			if row.Delete {
				continue
			}
			table := s.Table(binary.BigEndian.Uint32(row.Key[1:]))
			if table == nil {
				return ErrIncompatibleSchema
			}
			if _, err := record.Parse(table, row.Val); err != nil {
				return ErrIncompatibleSchema
			}
		}
	}
	copy := s.Clone()
	t.schema = &copy
	t.schemaHash = h
	t.schemaRaw = raw
	return nil
}
func (t *transaction) stageTables(stage *storage.Stage) (Hash32, Hash32, error) {
	if t.schemaRaw != nil {
		if _, err := stage.Put(t.schemaRaw); err != nil {
			return Hash32{}, Hash32{}, err
		}
	}
	root := t.tableRoot
	var err error
	if t.rows != nil {
		root, err = prolly.Apply(stage, root, t.rows.sorted())
	}
	return t.schemaHash, root, err
}

// Collection reads one table. Keys and rows returned by Scan are borrowed.
type Collection struct {
	localOnly bool
	typed     bool
	snap      *snapshot
	tx        *transaction
	table     *TableSchema
}

// WriteCollection reads and mutates one table within an Update callback.
type WriteCollection struct{ tableReader }
type tableReader = Collection

func (s *snapshot) Table(id uint32) (Collection, error) {
	if s.g == nil {
		return Collection{}, ErrClosed
	}
	if s.g.store.Format != 2 {
		return Collection{}, ErrUpgradeRequired
	}
	t := s.schema.Table(id)
	if t == nil {
		return Collection{}, ErrTableNotFound
	}
	return Collection{snap: s, table: t}, nil
}
func (t *transaction) Table(id uint32) (WriteCollection, error) {
	if t.closed {
		return WriteCollection{}, ErrClosed
	}
	if t.base.Format != 2 {
		return WriteCollection{}, ErrUpgradeRequired
	}
	schema := t.schema.Table(id)
	if schema == nil {
		return WriteCollection{}, ErrTableNotFound
	}
	if t.rows == nil {
		t.rows = &transaction{base: t.base, root: t.tableRoot, changes: map[string]prolly.Mutation{}}
	}
	return WriteCollection{Collection{tx: t, table: schema}}, nil
}
func primary(buf []byte, id uint32, k []byte) []byte {
	buf = append(buf, 1)
	buf = binary.BigEndian.AppendUint32(buf, id)
	return append(buf, k...)
}
func (c Collection) active() error {
	if c.snap != nil && c.snap.g != nil {
		return nil
	}
	if c.tx != nil && !c.tx.closed {
		if c.definition() == nil {
			return ErrTableNotFound
		}
		return nil
	}
	return ErrClosed
}
func (c Collection) localRead() bool {
	return c.localOnly || c.typed && c.snap.db != nil && c.snap.db.closing.Load()
}
func (c Collection) reader() prolly.Reader {
	if l, ok := c.snap.reader.(*lazy); ok && c.localRead() {
		return localReader{l}
	}
	return c.snap.reader
}
func (c Collection) definition() *TableSchema {
	if c.tx != nil {
		return c.tx.schema.Table(c.table.TableID)
	}
	return c.table
}

// Get returns a validated row, its presence and any read error.
func (c Collection) Get(key []byte) (RecordView, bool, error) {
	if err := c.active(); err != nil {
		return RecordView{}, false, err
	}
	if len(key) == 0 || len(key) > MaxKeyBytes-5 {
		return RecordView{}, false, ErrInvalidRecord
	}
	var buf [MaxKeyBytes]byte
	k := primary(buf[:0], c.table.TableID, key)
	var raw []byte
	var ok bool
	var err error
	if c.snap != nil {
		raw, ok, err = prolly.Get(c.reader(), c.snap.tableRoot, k)
	} else {
		raw, ok, err = c.tx.rows.Get(k)
	}
	if !ok || err != nil {
		return RecordView{}, false, err
	}
	v, err := record.Parse(c.definition(), raw)
	if err != nil {
		return RecordView{}, false, ErrCorrupt
	}
	return v, true, nil
}

// Scan visits primary keys in [start,end). Nil bounds cover the whole table.
func (c Collection) Scan(start, end []byte, yield func([]byte, RecordView) bool) error {
	if c.snap == nil || c.snap.db == nil || start != nil || end != nil || c.localRead() {
		return c.scan(start, end, yield)
	}
	var count uint64
	full := true
	err := c.scan(nil, nil, func(k []byte, v RecordView) bool { count++; full = yield(k, v); return full })
	if err == nil && full && !c.localRead() {
		c.snap.db.scanned(c.snap.head, c.table.TableID, c.snap.schemaID, count)
	}
	return err
}

// ReverseScan visits borrowed rows in descending primary-key order over [start,end).
func (c Collection) ReverseScan(start, end []byte, yield func([]byte, RecordView) bool) error {
	return c.scanOrder(start, end, true, yield)
}

func (c Collection) scan(start, end []byte, yield func([]byte, RecordView) bool) error {
	return c.scanOrder(start, end, false, yield)
}

func (c Collection) scanOrder(start, end []byte, desc bool, yield func([]byte, RecordView) bool) error {
	if err := c.active(); err != nil {
		return err
	}
	if len(start) > MaxKeyBytes-5 || len(end) > MaxKeyBytes-5 {
		return ErrInvalidRecord
	}
	bounds := func(a, b []byte) ([]byte, []byte) {
		id := c.table.TableID
		lo := primary(a, id, start)
		var hi []byte
		switch {
		case end != nil:
			hi = primary(b[:0], id, end)
		case id == math.MaxUint32:
			hi = append(b, 2)
		default:
			hi = primary(b[:0], id+1, nil)
		}
		return lo, hi
	}
	var bad error
	table := c.definition()
	visit := func(k, raw []byte) bool {
		v, err := record.Parse(table, raw)
		if err != nil || len(k) < 6 {
			bad = ErrCorrupt
			return false
		}
		return yield(k[5:], v)
	}
	var err error
	if c.snap != nil {
		var a, b [MaxKeyBytes]byte
		lo, hi := bounds(a[:0], b[:0])
		if desc {
			err = prolly.ReverseScan(c.reader(), c.snap.tableRoot, lo, hi, visit)
		} else {
			err = prolly.Scan(c.reader(), c.snap.tableRoot, lo, hi, visit)
		}
	} else {
		c.tx.scanning++
		defer func() { c.tx.scanning-- }()
		lo, hi := bounds(nil, nil)
		err = c.tx.rows.scan(lo, hi, desc, func(e Entry) bool { return visit(e.Key, e.Value) })
	}
	if err != nil {
		return err
	}
	return bad
}

// Put inserts or replaces a complete row, copying its primary key and values.
func (c WriteCollection) Put(key []byte, b RecordBuilder) error {
	if err := c.active(); err != nil {
		return err
	}
	if c.tx.scanning != 0 {
		return ErrTxMutateDuringScan
	}
	if len(key) == 0 || len(key) > MaxKeyBytes-5 {
		return ErrInvalidRecord
	}
	raw, err := b.Encode(c.definition())
	if err != nil {
		return err
	}
	return c.tx.rows.Put(primary(nil, c.table.TableID, key), raw)
}

// Delete removes the row if present.
func (c WriteCollection) Delete(key []byte) error {
	if err := c.active(); err != nil {
		return err
	}
	if c.tx.scanning != 0 {
		return ErrTxMutateDuringScan
	}
	if len(key) == 0 || len(key) > MaxKeyBytes-5 {
		return ErrInvalidRecord
	}
	return c.tx.rows.Delete(primary(nil, c.table.TableID, key))
}
