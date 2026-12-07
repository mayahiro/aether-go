package index

import (
	"bytes"
	"encoding/binary"
	"math"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

const sign uint64 = 1 << 63
const nan uint64 = 0x7ff8000000000000

func invert(b []byte) {
	for i := range b {
		b[i] = ^b[i]
	}
}

func AppendValue(dst []byte, f record.FieldSchema, desc bool, value any, prefix bool) ([]byte, error) {
	k, err := AppendBound(dst, f, desc, value, prefix)
	if err == nil && len(k) > chunk.MaxKeyBytes {
		return nil, chunk.ErrKeyTooLarge
	}
	return k, err
}

// AppendBound retains one extra byte to compare arbitrarily long search operands with legal keys.
func AppendBound(dst []byte, f record.FieldSchema, desc bool, value any, prefix bool) ([]byte, error) {
	const boundSize = chunk.MaxKeyBytes + 1
	if len(dst) >= boundSize {
		var scratch [34]byte
		if _, err := appendOperand(scratch[:0], f, desc, value, prefix, 0); err != nil {
			return nil, err
		}
		return dst[:boundSize], nil
	}
	return appendOperand(dst, f, desc, value, prefix, boundSize-len(dst))
}

func appendOperand(dst []byte, f record.FieldSchema, desc bool, value any, prefix bool, remaining int) ([]byte, error) {
	const boundSize = chunk.MaxKeyBytes + 1
	start := len(dst)
	if value == nil {
		if !f.Nullable {
			return nil, ErrInvalid
		}
		if desc {
			return append(dst, 255), nil
		}
		return append(dst, 0), nil
	}
	if f.Nullable {
		dst = append(dst, 1)
		remaining = max(0, remaining-1)
	}
	var ok bool
	switch f.Type {
	case record.Bool:
		var v bool
		v, ok = value.(bool)
		var b byte
		if v {
			b = 1
		}
		dst = append(dst, b)
	case record.Uint64:
		var v uint64
		v, ok = value.(uint64)
		dst = binary.BigEndian.AppendUint64(dst, v)
	case record.Int64, record.TimestampNS:
		var v int64
		v, ok = value.(int64)
		dst = binary.BigEndian.AppendUint64(dst, uint64(v)^sign)
	case record.Float64:
		var v float64
		v, ok = value.(float64)
		u := math.Float64bits(v)
		if v == 0 {
			u = 0
		} else if math.IsNaN(v) {
			u = nan
		}
		if u&sign != 0 {
			u = ^u
		} else {
			u ^= sign
		}
		dst = binary.BigEndian.AppendUint64(dst, u)
	case record.Hash32:
		var v [32]byte
		v, ok = value.([32]byte)
		dst = append(dst, v[:]...)
	case record.String, record.Bytes:
		var p []byte
		if f.Type == record.String {
			var s string
			s, ok = value.(string)
			ok = ok && utf8.ValidString(s)
			p = []byte(s[:min(len(s), remaining)])
		} else {
			p, ok = value.([]byte)
			p = p[:min(len(p), remaining)]
		}
		for _, b := range p {
			dst = append(dst, b)
			if b == 0 {
				dst = append(dst, 255)
			}
		}
		if !prefix {
			dst = append(dst, 0, 0)
		}
	}
	if !ok {
		return nil, ErrInvalid
	}
	dst = dst[:min(len(dst), boundSize)]
	if desc {
		invert(dst[start:])
	}
	return dst, nil
}
func rowValue(row record.View, f record.FieldSchema) (any, bool, error) {
	switch f.Type {
	case record.Bool:
		return row.Bool(f.FieldID)
	case record.Int64:
		return row.Int64(f.FieldID)
	case record.Uint64:
		return row.Uint64(f.FieldID)
	case record.Float64:
		return row.Float64(f.FieldID)
	case record.TimestampNS:
		return row.TimestampNS(f.FieldID)
	case record.Bytes:
		return row.Bytes(f.FieldID)
	case record.String:
		return row.String(f.FieldID)
	case record.Hash32:
		return row.Hash32(f.FieldID)
	}
	return nil, false, chunk.ErrCorrupt
}

func EncodeEntry(d Definition, t *record.TableSchema, row record.View, pk []byte) (k, v []byte, err error) {
	k = IDOf(d).Prefix(2)
	hasNull := false
	for _, c := range d.Columns {
		f := t.Fields[c.FieldID]
		val, ok, err := rowValue(row, f)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			val = nil
			hasNull = true
		}
		k, err = AppendValue(k, f, c.Desc, val, false)
		if err != nil {
			return nil, nil, err
		}
	}
	if d.Unique && !hasNull {
		return k, bytes.Clone(pk), nil
	}
	if len(k)+len(pk) > chunk.MaxKeyBytes {
		return nil, nil, chunk.ErrKeyTooLarge
	}
	return append(k, pk...), nil, nil
}

func consume(f record.FieldSchema, desc bool, p []byte) (n int, null bool, err error) {
	var mask byte
	if desc {
		mask = 255
	}
	if f.Nullable {
		if len(p) == 0 || p[0]^mask > 1 {
			return 0, false, chunk.ErrCorrupt
		}
		if p[0] == mask {
			return 1, true, nil
		}
		n = 1
		p = p[1:]
	}
	width := 8
	switch f.Type {
	case record.Bool:
		if len(p) == 0 || p[0]^mask > 1 {
			return 0, false, chunk.ErrCorrupt
		}
		width = 1
	case record.Float64:
		if len(p) < 8 {
			return 0, false, chunk.ErrCorrupt
		}
		u := binary.BigEndian.Uint64(p)
		if desc {
			u = ^u
		}
		if u&sign != 0 {
			u ^= sign
		} else {
			u = ^u
		}
		if u == sign || math.IsNaN(math.Float64frombits(u)) && u != nan {
			return 0, false, chunk.ErrCorrupt
		}
	case record.Hash32:
		width = 32
	case record.String, record.Bytes:
		var decoded [chunk.MaxKeyBytes]byte
		used := 0
		for i := 0; i < len(p); i++ {
			b := p[i] ^ mask
			if b == 0 {
				i++
				if i >= len(p) {
					break
				}
				switch p[i] ^ mask {
				case 0:
					if f.Type == record.String && !utf8.Valid(decoded[:used]) {
						return 0, false, chunk.ErrCorrupt
					}
					return n + i + 1, false, nil
				case 255:
				default:
					return 0, false, chunk.ErrCorrupt
				}
			}
			if f.Type == record.String {
				decoded[used] = b
				used++
			}
		}
		return 0, false, chunk.ErrCorrupt
	}
	if len(p) < width {
		return 0, false, chunk.ErrCorrupt
	}
	return n + width, false, nil
}

// SplitKey validates a key and reports whether the primary key belongs in the value.
func SplitKey(d Definition, t *record.TableSchema, k []byte) (suffix []byte, inValue bool, err error) {
	if len(k) < 7 || len(k) > chunk.MaxKeyBytes || k[0] != 2 || ReadID(k) != IDOf(d) {
		return nil, false, chunk.ErrCorrupt
	}
	p := k[7:]
	hasNull := false
	for _, c := range d.Columns {
		n, null, err := consume(t.Fields[c.FieldID], c.Desc, p)
		if err != nil {
			return nil, false, err
		}
		hasNull = hasNull || null
		p = p[n:]
	}
	inValue = d.Unique && !hasNull
	if inValue && len(p) != 0 || !inValue && (len(p) == 0 || len(p) > chunk.MaxKeyBytes-5) {
		return nil, false, chunk.ErrCorrupt
	}
	return p, inValue, nil
}
func DecodeEntry(d Definition, t *record.TableSchema, k, v []byte) ([]byte, error) {
	pk, inValue, err := SplitKey(d, t, k)
	if err != nil {
		return nil, err
	}
	if inValue {
		if len(v) == 0 || len(v) > chunk.MaxKeyBytes-5 {
			return nil, chunk.ErrCorrupt
		}
		return v, nil
	}
	if len(v) != 0 {
		return nil, chunk.ErrCorrupt
	}
	return pk, nil
}
