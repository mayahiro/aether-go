// Package record implements canonical schemas and typed rows.
package record

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"unicode/utf8"
)

var (
	ErrInvalidSchema      = errors.New("aether: invalid schema")
	ErrIncompatibleSchema = errors.New("aether: incompatible schema")
	ErrInvalidRecord      = errors.New("aether: invalid record")
	ErrFieldNotFound      = errors.New("aether: unknown field or incorrect field type")
)

var le = binary.LittleEndian

// FieldType identifies a canonical scalar representation.
type FieldType byte

const (
	Bool FieldType = iota + 1
	Int64
	Uint64
	Float64
	TimestampNS
	Bytes
	String
	Hash32
)

// FieldSchema describes one numbered slot.
type FieldSchema struct {
	// FieldID equals the zero-based slot index.
	FieldID uint16
	// Name is unique within the table.
	Name string
	// Type selects the scalar representation.
	Type FieldType
	// Nullable permits NULL values. Deprecated marks retained legacy fields.
	Nullable, Deprecated bool
}

// TableSchema describes one table and its slots in ID order.
type TableSchema struct {
	// TableID is nonzero and stable across schema versions.
	TableID uint32
	// Name is unique within the schema.
	Name string
	// Fields contains at least one definition, ordered by FieldID.
	Fields []FieldSchema
}

// Schema describes a versioned set of tables in increasing ID order.
type Schema struct {
	// Version starts at one and increments on each schema change.
	Version uint32
	// Tables contains the definitions in ascending TableID order.
	Tables []TableSchema
}

// Table looks up a definition by its numeric ID.
func (s *Schema) Table(id uint32) *TableSchema {
	if s == nil {
		return nil
	}
	i, ok := slices.BinarySearchFunc(s.Tables, id, func(t TableSchema, id uint32) int {
		if t.TableID < id {
			return -1
		}
		if t.TableID > id {
			return 1
		}
		return 0
	})
	if !ok {
		return nil
	}
	return &s.Tables[i]
}

// Clone returns an independently mutable copy.
func (s Schema) Clone() Schema {
	s.Tables = slices.Clone(s.Tables)
	for i := range s.Tables {
		s.Tables[i].Fields = slices.Clone(s.Tables[i].Fields)
	}
	return s
}

func Encode(s Schema) ([]byte, error) {
	if s.Version == 0 || len(s.Tables) > math.MaxUint16 {
		return nil, ErrInvalidSchema
	}
	body := le.AppendUint32(nil, s.Version)
	body = le.AppendUint16(body, uint16(len(s.Tables)))
	body = le.AppendUint16(body, 0)
	names := map[string]bool{}
	var last uint32
	valid := func(n string) bool { return len(n) > 0 && len(n) <= math.MaxUint16 && utf8.ValidString(n) }
	for _, t := range s.Tables {
		if t.TableID <= last || !valid(t.Name) || names[t.Name] || len(t.Fields) == 0 || len(t.Fields) > math.MaxUint16 {
			return nil, ErrInvalidSchema
		}
		last = t.TableID
		names[t.Name] = true
		body = le.AppendUint32(body, t.TableID)
		body = le.AppendUint16(body, uint16(len(t.Name)))
		body = le.AppendUint16(body, uint16(len(t.Fields)))
		body = append(body, t.Name...)
		fields := map[string]bool{}
		for i, f := range t.Fields {
			if int(f.FieldID) != i || !valid(f.Name) || fields[f.Name] || f.Type < Bool || f.Type > Hash32 {
				return nil, ErrInvalidSchema
			}
			fields[f.Name] = true
			var flags byte
			if f.Nullable {
				flags |= 1
			}
			if f.Deprecated {
				flags |= 2
			}
			body = le.AppendUint16(body, f.FieldID)
			body = append(body, byte(f.Type), flags)
			body = le.AppendUint16(body, uint16(len(f.Name)))
			body = append(body, f.Name...)
			if len(body) > 1<<24 {
				return nil, ErrInvalidSchema
			}
		}
	}
	return body, nil
}

func Decode(body []byte, count int) (*Schema, error) {
	if len(body) < 8 || len(body) > 1<<24 || int(le.Uint16(body[4:])) != count || le.Uint16(body[6:]) != 0 || le.Uint32(body) == 0 {
		return nil, ErrInvalidSchema
	}
	s := Schema{Version: le.Uint32(body)}
	body = body[8:]
	names := map[string]bool{}
	var last uint32
	for range count {
		if len(body) < 8 {
			return nil, ErrInvalidSchema
		}
		id, n, nf := le.Uint32(body), int(le.Uint16(body[4:])), int(le.Uint16(body[6:]))
		body = body[8:]
		if id <= last || nf == 0 || n == 0 || len(body) < n || !utf8.Valid(body[:n]) {
			return nil, ErrInvalidSchema
		}
		t := TableSchema{TableID: id, Name: string(body[:n])}
		body = body[n:]
		if names[t.Name] || nf > len(body)/7 {
			return nil, ErrInvalidSchema
		}
		names[t.Name] = true
		last = id
		fields := map[string]bool{}
		for i := range nf {
			if len(body) < 6 {
				return nil, ErrInvalidSchema
			}
			fid, typ, flags, n := le.Uint16(body), FieldType(body[2]), body[3], int(le.Uint16(body[4:]))
			body = body[6:]
			if int(fid) != i || typ < Bool || typ > Hash32 || flags > 3 || n == 0 || n > len(body) || !utf8.Valid(body[:n]) {
				return nil, ErrInvalidSchema
			}
			name := string(body[:n])
			body = body[n:]
			if fields[name] {
				return nil, ErrInvalidSchema
			}
			fields[name] = true
			t.Fields = append(t.Fields, FieldSchema{fid, name, typ, flags&1 != 0, flags&2 != 0})
		}
		s.Tables = append(s.Tables, t)
	}
	if len(body) != 0 {
		return nil, ErrInvalidSchema
	}
	return &s, nil
}

// Evolution checks a direct or transitive forward change between validated schemas.
func Evolution(old, next *Schema, direct bool) error {
	if old == nil {
		if next != nil && next.Version > 0 && (!direct || next.Version == 1) {
			return nil
		}
		return ErrIncompatibleSchema
	}
	if next == nil {
		return ErrIncompatibleSchema
	}
	if direct && old.Version == math.MaxUint32 {
		return ErrInvalidSchema
	}
	if next.Version <= old.Version || (direct && next.Version != old.Version+1) {
		return ErrIncompatibleSchema
	}
	for _, t := range old.Tables {
		n := next.Table(t.TableID)
		if n == nil || n.Name != t.Name || len(n.Fields) < len(t.Fields) {
			return ErrIncompatibleSchema
		}
		for i, f := range t.Fields {
			g := n.Fields[i]
			if f.Deprecated && !g.Deprecated {
				return ErrIncompatibleSchema
			}
			f.Deprecated = g.Deprecated
			if f != g {
				return ErrIncompatibleSchema
			}
		}
		for _, f := range n.Fields[len(t.Fields):] {
			if !f.Nullable {
				return ErrIncompatibleSchema
			}
		}
	}
	return nil
}
