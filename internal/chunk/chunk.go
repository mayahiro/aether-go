// Package chunk encodes and validates the canonical AetherDB chunk format.
package chunk

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/record"
)

type Hash32 [32]byte

// String returns the 64 lowercase hexadecimal digits of the digest.
func (h Hash32) String() string { return hex.EncodeToString(h[:]) }

// Format preserves byte-wise hexadecimal formatting, including width and precision.
func (h Hash32) Format(s fmt.State, verb rune) {
	format := fmt.FormatString(s, verb)
	switch {
	case verb == 'v' && s.Flag('#'):
		raw := fmt.Sprintf(format, [32]byte(h))
		fmt.Fprintf(s, "%T%s", h, strings.TrimPrefix(raw, "[32]uint8"))
	case verb == 'v' || verb == 's' || verb == 'q':
		fmt.Fprintf(s, format, h.String())
	default:
		fmt.Fprintf(s, format, [32]byte(h))
	}
}

const (
	Leaf byte = iota + 1
	Internal
	Commit
	Blob
	Schema
)
const (
	TargetChunkBytes    = 4096
	MaxChunkBytes       = 16384
	MaxKeyBytes         = 2048
	MaxInlineValueBytes = 2048
	MaxBlobBytes        = 1 << 24
	MaxCommitBytes      = 120 + 2*32
)

var (
	ErrHistoryBoundary = errors.New("aether: history boundary")
	ErrCorrupt         = errors.New("aether: corrupt database")
	ErrKeyTooLarge     = errors.New("aether: key too large")
	ErrValueTooLarge   = errors.New("aether: value too large")
)
var le = binary.LittleEndian

func ValidName(k []byte) bool { return len(k) > 0 && len(k) <= 255 && utf8.Valid(k) }

type Item struct {
	Key, Val []byte
	Hash     Hash32
	Count    uint64
}

func (e Item) Size(level byte) int {
	if level > 0 {
		return 48 + len(e.Key)
	}
	if e.Hash != (Hash32{}) {
		return 8 + len(e.Key) + 32
	}
	return 8 + len(e.Key) + len(e.Val)
}

type View []byte

func (v View) Kind() byte  { return v[3] }
func (v View) Level() byte { return v[4] }
func (v View) Len() int    { return int(le.Uint16(v[6:])) }
func (v View) slot(i int) []byte {
	if v.Kind() == Leaf {
		return v[16+8*i:]
	}
	return v[16+48*i:]
}

func (v View) Key(i int) []byte {
	p := v.slot(i)
	off, n := int(le.Uint16(p)), int(le.Uint16(p[2:]))
	return v[off : off+n : off+n]
}

func (v View) Value(i int) ([]byte, bool) {
	p := v.slot(i)
	off, meta := int(le.Uint16(p[4:])), le.Uint16(p[6:])
	end := off + int(meta&0x7fff)
	return v[off:end:end], meta>>15 != 0
}

func (v View) Item(i int) Item {
	e := Item{Key: v.Key(i)}
	if v.Kind() == Internal {
		p := v.slot(i)
		e.Count = le.Uint64(p[8:])
		e.Hash = Hash32(p[16:48])
		return e
	}
	val, blob := v.Value(i)
	if blob {
		e.Hash = Hash32(val)
	} else {
		e.Val = val
	}
	e.Count = 1
	return e
}

func (v View) Count() uint64 {
	if v.Kind() == Leaf {
		return uint64(v.Len())
	}
	var n uint64
	for i := 0; i < v.Len(); i++ {
		n += le.Uint64(v.slot(i)[8:])
	}
	return n
}

func (v View) LowerBound(key []byte) int {
	lo, hi := 0, v.Len()
	for lo < hi {
		m := (lo + hi) / 2
		if bytes.Compare(v.Key(m), key) < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

func (v View) Root() Hash32       { return Hash32(v[16:48]) }
func (v View) TimestampNS() int64 { return int64(le.Uint64(v[80:])) }
func (v View) Parent(i int) Hash32 {
	return Hash32(v[120+32*i : 152+32*i])
}
func (v View) SchemaHash() Hash32 { return Hash32(v[48:80]) }
func (v View) TableRoot() Hash32 {
	return Hash32(v[88:120])
}
func (v View) Payload() []byte { return v[16:len(v):len(v)] }

func header(kind, level byte, n, size int) View {
	v := make(View, size)
	le.PutUint16(v, 0xae7b)
	v[2] = 1
	v[3] = kind
	v[4] = level
	le.PutUint16(v[6:], uint16(n))
	le.PutUint32(v[8:], uint32(size-16))
	return v
}

func EncodeTree(level byte, entries []Item) View {
	kind, stride := Leaf, 8
	if level > 0 {
		kind, stride = Internal, 48
	}
	size := 16
	for _, e := range entries {
		size += e.Size(level)
	}
	v := header(kind, level, len(entries), size)
	pos := 16 + stride*len(entries)
	for i, e := range entries {
		p := v.slot(i)
		le.PutUint16(p, uint16(pos))
		le.PutUint16(p[2:], uint16(len(e.Key)))
		pos += copy(v[pos:], e.Key)
		if level > 0 {
			le.PutUint64(p[8:], e.Count)
			copy(p[16:48], e.Hash[:])
			continue
		}
		le.PutUint16(p[4:], uint16(pos))
		if e.Hash != (Hash32{}) {
			le.PutUint16(p[6:], 0x8020)
			pos += copy(v[pos:], e.Hash[:])
		} else {
			le.PutUint16(p[6:], uint16(len(e.Val)))
			pos += copy(v[pos:], e.Val)
		}
	}
	return v
}

func EncodeBlob(value []byte) View {
	v := header(Blob, 0, 0, 16+len(value))
	copy(v[16:], value)
	return v
}

func EncodeCommit(root Hash32, timestamp int64, parents []Hash32) View {
	return EncodeCommitRoots(root, Hash32{}, Hash32{}, timestamp, parents)
}

func EncodeCommitRoots(raw, table, schema Hash32, timestamp int64, parents []Hash32) View {
	v := header(Commit, 0, len(parents), 120+32*len(parents))
	copy(v[16:], raw[:])
	copy(v[48:], schema[:])
	le.PutUint64(v[80:], uint64(timestamp))
	copy(v[88:], table[:])
	for i, h := range parents {
		copy(v[120+i*32:], h[:])
	}
	return v
}
func EncodeSchema(s record.Schema) (View, error) {
	body, err := record.Encode(s)
	if err != nil {
		return nil, err
	}
	v := header(Schema, 0, len(s.Tables), 16+len(body))
	copy(v[16:], body)
	return v, nil
}
func Decode(raw []byte) (View, error) {
	if len(raw) < 16 || le.Uint16(raw) != 0xae7b || raw[2] != 1 || raw[5] != 0 || le.Uint32(raw[12:]) != 0 || uint64(le.Uint32(raw[8:])) != uint64(len(raw)-16) {
		return nil, ErrCorrupt
	}
	v := View(raw[:len(raw):len(raw)])
	n := v.Len()
	switch v.Kind() {
	case Leaf, Internal:
		if (v.Kind() == Leaf) != (v.Level() == 0) || n == 0 || len(v) > MaxChunkBytes {
			return nil, ErrCorrupt
		}
		stride := 8
		if v.Kind() == Internal {
			stride = 48
		}
		pos := 16 + stride*n
		if pos > len(v) {
			return nil, ErrCorrupt
		}
		var prev []byte
		var total uint64
		for i := 0; i < n; i++ {
			p := v.slot(i)
			off, klen := int(le.Uint16(p)), int(le.Uint16(p[2:]))
			if off != pos || klen > MaxKeyBytes || klen > len(v)-pos {
				return nil, ErrCorrupt
			}
			key := v[pos : pos+klen]
			if i > 0 && bytes.Compare(prev, key) >= 0 {
				return nil, ErrCorrupt
			}
			prev = key
			pos += klen
			if v.Kind() == Internal {
				count := le.Uint64(p[8:])
				if le.Uint32(p[4:]) != 0 || count == 0 || ^uint64(0)-total < count || Hash32(p[16:48]) == (Hash32{}) {
					return nil, ErrCorrupt
				}
				total += count
				continue
			}
			meta := le.Uint16(p[6:])
			length := int(meta & 0x7fff)
			if int(le.Uint16(p[4:])) != pos || length > len(v)-pos {
				return nil, ErrCorrupt
			}
			if meta>>15 != 0 {
				if meta != 0x8020 || Hash32(v[pos:pos+32]) == (Hash32{}) {
					return nil, ErrCorrupt
				}
			} else if length > MaxInlineValueBytes {
				return nil, ErrCorrupt
			}
			pos += length
		}
		if pos != len(v) {
			return nil, ErrCorrupt
		}
	case Commit:
		if v.Level() != 0 || n > 2 || len(v) != 120+32*n || v.SchemaHash() == (Hash32{}) && v.TableRoot() != (Hash32{}) {
			return nil, ErrCorrupt
		}
		for i := 0; i < n; i++ {
			if v.Parent(i) == (Hash32{}) {
				return nil, ErrCorrupt
			}
		}
	case Schema:
		if v.Level() != 0 {
			return nil, ErrCorrupt
		}
		if _, err := record.Decode(v.Payload(), n); err != nil {
			return nil, ErrCorrupt
		}
	case Blob:
		if v.Level() != 0 || n != 0 || len(v) <= 16+MaxInlineValueBytes || len(v) > 16+MaxBlobBytes {
			return nil, ErrCorrupt
		}
	default:
		return nil, ErrCorrupt
	}
	return v, nil
}
