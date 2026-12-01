package record

import (
	"encoding/binary"
	"math"
	"reflect"
	"unicode/utf8"
	"unsafe"
)

const canonicalNaN = 0x7ff8000000000000

// View borrows a validated row until its snapshot or transaction expires.
type View struct {
	raw          []byte
	table        *TableSchema
	count, slots int
}

func slotStart(count int) int { return 8 + ((count+63)/64)*8 }

func Parse(t *TableSchema, raw []byte) (View, error) {
	var invalid View
	if len(raw) < 8 || len(raw) > 1<<24 || le.Uint16(raw) != 1 || le.Uint32(raw[4:]) != 0 {
		return invalid, ErrInvalidRecord
	}
	n := int(le.Uint16(raw[2:]))
	start := slotStart(n)
	pos := start + 8*n
	if n == 0 || n > len(t.Fields) || pos > len(raw) {
		return invalid, ErrInvalidRecord
	}
	for i := (n+7)/8 + 8; i < start; i++ {
		if raw[i] != 0 {
			return invalid, ErrInvalidRecord
		}
	}
	if n%8 != 0 && raw[8+n/8]>>(n%8) != 0 {
		return invalid, ErrInvalidRecord
	}
	v := View{raw, t, n, start}
	for i, f := range t.Fields {
		if i >= n {
			if !f.Nullable {
				return invalid, ErrInvalidRecord
			}
			continue
		}
		s := raw[start+i*8:]
		bits := le.Uint64(s)
		if v.null(i) {
			if !f.Nullable || bits != 0 {
				return invalid, ErrInvalidRecord
			}
			continue
		}
		switch f.Type {
		case Bool:
			if bits > 1 {
				return invalid, ErrInvalidRecord
			}
		case Float64:
			if bits == 1<<63 || (math.IsNaN(math.Float64frombits(bits)) && bits != canonicalNaN) {
				return invalid, ErrInvalidRecord
			}
		case Bytes, String, Hash32:
			off, length := uint64(le.Uint32(s)), uint64(le.Uint32(s[4:]))
			if f.Type == Hash32 && length != 32 {
				return invalid, ErrInvalidRecord
			}
			if length == 0 {
				if off != 0 {
					return invalid, ErrInvalidRecord
				}
				continue
			}
			if off != uint64(pos) || length > uint64(len(raw)-pos) {
				return invalid, ErrInvalidRecord
			}
			end := pos + int(length)
			if f.Type == String && !utf8.Valid(raw[pos:end]) {
				return invalid, ErrInvalidRecord
			}
			pos = end
		}
	}
	if pos != len(raw) {
		return invalid, ErrInvalidRecord
	}
	return v, nil
}

func (v View) null(i int) bool { return i >= v.count || v.raw[8+i/8]&(1<<(i%8)) != 0 }
func (v View) slot(id uint16, t FieldType) ([]byte, bool, error) {
	if v.table == nil || int(id) >= len(v.table.Fields) || v.table.Fields[id].Type != t {
		return nil, false, ErrFieldNotFound
	}
	if v.null(int(id)) {
		return nil, false, nil
	}
	pos := v.slots + int(id)*8
	return v.raw[pos : pos+8], true, nil
}
func (v View) number(id uint16, t FieldType) (uint64, bool, error) {
	p, ok, err := v.slot(id, t)
	if !ok {
		return 0, false, err
	}
	return le.Uint64(p), true, nil
}
func (v View) payload(id uint16, t FieldType) ([]byte, bool, error) {
	p, ok, err := v.slot(id, t)
	if !ok {
		return nil, false, err
	}
	start := int(le.Uint32(p))
	end := start + int(le.Uint32(p[4:]))
	return v.raw[start:end:end], true, nil
}

// Bool reads a boolean. The second result reports a non-NULL value.
func (v View) Bool(id uint16) (bool, bool, error) {
	n, ok, err := v.number(id, Bool)
	return n != 0, ok, err
}

// Int64 reads a signed integer.
func (v View) Int64(id uint16) (int64, bool, error) {
	n, ok, err := v.number(id, Int64)
	return int64(n), ok, err
}

// Uint64 reads an unsigned integer.
func (v View) Uint64(id uint16) (uint64, bool, error) { return v.number(id, Uint64) }

// Float64 reads a floating-point value.
func (v View) Float64(id uint16) (float64, bool, error) {
	n, ok, err := v.number(id, Float64)
	return math.Float64frombits(n), ok, err
}

// TimestampNS reads signed Unix nanoseconds.
func (v View) TimestampNS(id uint16) (int64, bool, error) {
	n, ok, err := v.number(id, TimestampNS)
	return int64(n), ok, err
}

// Bytes borrows a byte string.
func (v View) Bytes(id uint16) ([]byte, bool, error) { return v.payload(id, Bytes) }

// String borrows a UTF-8 string for the lifetime of the view.
func (v View) String(id uint16) (string, bool, error) {
	p, ok, err := v.payload(id, String)
	return unsafe.String(unsafe.SliceData(p), len(p)), ok, err
}

// Hash32 reads a 32-byte application value.
func (v View) Hash32(id uint16) ([32]byte, bool, error) {
	p, ok, err := v.payload(id, Hash32)
	if !ok {
		return [32]byte{}, false, err
	}
	return [32]byte(p), true, nil
}

// IsNull reports whether a valid column has a NULL value.
func (v View) IsNull(id uint16) (bool, error) {
	if v.table == nil || int(id) >= len(v.table.Fields) {
		return false, ErrFieldNotFound
	}
	return v.null(int(id)), nil
}

// Builder supplies Go scalar values in field order. Nil represents NULL.
type Builder struct {
	// Values holds bool, int64, uint64, float64, []byte, string, or [32]byte values.
	Values []any
}

// Encode produces an owned canonical row for the supplied table.
func (b Builder) Encode(t *TableSchema) ([]byte, error) {
	if t == nil {
		return nil, ErrInvalidRecord
	}
	n := len(t.Fields)
	if len(b.Values) > n || n == 0 || n > 65535 {
		return nil, ErrInvalidRecord
	}
	start := slotStart(n)
	raw := make([]byte, start+8*n)
	le.PutUint16(raw, 1)
	le.PutUint16(raw[2:], uint16(n))
	for i, f := range t.Fields {
		var val any
		if i < len(b.Values) {
			val = b.Values[i]
		}
		if val == nil {
			if !f.Nullable {
				return nil, ErrInvalidRecord
			}
			raw[8+i/8] |= 1 << (i % 8)
			continue
		}
		slot := raw[start+i*8:]
		var bits uint64
		var payload []byte
		var ok bool
		switch f.Type {
		case Bool:
			var x bool
			x, ok = val.(bool)
			if x {
				bits = 1
			}
		case Int64, TimestampNS:
			var x int64
			x, ok = val.(int64)
			bits = uint64(x)
		case Uint64:
			bits, ok = val.(uint64)
		case Float64:
			var x float64
			x, ok = val.(float64)
			if x != 0 {
				bits = math.Float64bits(x)
			}
			if math.IsNaN(x) {
				bits = canonicalNaN
			}
		case Bytes:
			payload, ok = val.([]byte)
		case String:
			var s string
			s, ok = val.(string)
			ok = ok && utf8.ValidString(s)
			if len(s) > 1<<24-len(raw) {
				return nil, ErrInvalidRecord
			}
			payload = []byte(s)
		case Hash32:
			var h [32]byte
			h, ok = val.([32]byte)
			if !ok {
				rv := reflect.ValueOf(val)
				if rv.Kind() == reflect.Array && rv.Type().ConvertibleTo(reflect.TypeFor[[32]byte]()) {
					h = rv.Convert(reflect.TypeFor[[32]byte]()).Interface().([32]byte)
					ok = true
				}
			}
			payload = h[:]
		}
		if !ok || len(payload) > 1<<24-len(raw) {
			return nil, ErrInvalidRecord
		}
		if len(payload) > 0 {
			binary.LittleEndian.PutUint32(slot, uint32(len(raw)))
			le.PutUint32(slot[4:], uint32(len(payload)))
			raw = append(raw, payload...)
		} else {
			le.PutUint64(slot, bits)
		}
	}
	return raw, nil
}
