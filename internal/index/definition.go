// Package index implements the physical secondary-index format.
package index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

const MaxColumns = 16

var ErrInvalid = errors.New("aether: invalid index definition")

// Column identifies a zero-based record field and its sort direction.
type Column struct {
	// FieldID is the zero-based slot in the physical schema.
	FieldID uint16
	// Desc reverses this entire column encoding.
	Desc bool
}

// Definition describes the physical tuple for one table and index ID.
type Definition struct {
	TableID uint32
	IndexID uint16
	Unique  bool
	Columns []Column
}
type ID struct {
	Table uint32
	Index uint16
}

func IDOf(d Definition) ID { return ID{d.TableID, d.IndexID} }
func Equal(d Definition, e Definition) bool {
	return IDOf(d) == IDOf(e) && d.Unique == e.Unique && slices.Equal(d.Columns, e.Columns)
}
func (id ID) Prefix(tag byte) []byte {
	k := binary.BigEndian.AppendUint32([]byte{tag}, id.Table)
	return binary.BigEndian.AppendUint16(k, id.Index)
}
func (id ID) Bounds() ([]byte, []byte) {
	lo := id.Prefix(2)
	if id.Index < 65535 {
		id.Index++
		return lo, id.Prefix(2)
	}
	if id.Table < 0xffffffff {
		return lo, (ID{id.Table + 1, 0}).Prefix(2)
	}
	return lo, []byte{3}
}
func NextPrefix(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 255 {
			hi := bytes.Clone(p[:i+1])
			hi[i]++
			return hi
		}
	}
	return nil
}

// CheckStorage validates a table key and its leaf storage class before following any Blob edge.
func CheckStorage(k []byte, blob bool) error {
	if len(k) < 6 || binary.BigEndian.Uint32(k[1:]) == 0 {
		return chunk.ErrCorrupt
	}
	switch k[0] {
	case 1:
		return nil
	case 2, 3:
		if blob || len(k) < 7 || k[0] == 3 && len(k) != 7 || binary.BigEndian.Uint16(k[5:]) == 0 {
			return chunk.ErrCorrupt
		}
	default:
		return chunk.ErrCorrupt
	}
	return nil
}
func ReadID(k []byte) ID { return ID{binary.BigEndian.Uint32(k[1:]), binary.BigEndian.Uint16(k[5:])} }
func Valid(d Definition, t *record.TableSchema) bool {
	if t == nil || t.TableID != d.TableID || d.TableID == 0 || d.IndexID == 0 || len(d.Columns) < 1 || len(d.Columns) > MaxColumns {
		return false
	}
	for i, c := range d.Columns {
		if int(c.FieldID) >= len(t.Fields) {
			return false
		}
		for _, prev := range d.Columns[:i] {
			if prev.FieldID == c.FieldID {
				return false
			}
		}
	}
	return true
}
func DefinitionValue(d Definition) []byte {
	b := []byte{1, 0, byte(len(d.Columns))}
	if d.Unique {
		b[1] = 1
	}
	for _, c := range d.Columns {
		b = binary.LittleEndian.AppendUint16(b, c.FieldID)
		var flags byte
		if c.Desc {
			flags = 1
		}
		b = append(b, flags)
	}
	return b
}

// ParseDefinition also checks schema-independent syntax while a partial schema is missing.
func ParseDefinition(s *record.Schema, k, v []byte) (Definition, error) {
	var d Definition
	if len(k) != 7 || k[0] != 3 || len(v) < 6 || v[0] != 1 || v[1] > 1 || v[2] == 0 || v[2] > MaxColumns || len(v) != 3+3*int(v[2]) {
		return d, chunk.ErrCorrupt
	}
	id := ReadID(k)
	if id.Table == 0 || id.Index == 0 {
		return d, chunk.ErrCorrupt
	}
	d = Definition{id.Table, id.Index, v[1] == 1, make([]Column, 0, v[2])}
	for i := 3; i < len(v); i += 3 {
		fid := binary.LittleEndian.Uint16(v[i:])
		if v[i+2] > 1 {
			return d, chunk.ErrCorrupt
		}
		for _, c := range d.Columns {
			if c.FieldID == fid {
				return d, chunk.ErrCorrupt
			}
		}
		d.Columns = append(d.Columns, Column{fid, v[i+2] == 1})
	}
	if s != nil && !Valid(d, s.Table(d.TableID)) {
		return d, chunk.ErrCorrupt
	}
	return d, nil
}
