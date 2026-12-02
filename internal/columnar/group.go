package columnar

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/record"
)

const MaxRows = 65536
const (
	packed byte = iota + 1
	runs
	floats
	bools
	hashes
	stringsRaw
	dictionary
)

var ErrGroup = errors.New("aether: invalid columnar group")

type Row struct {
	Key    string
	Values []Value
}
type Column struct {
	Type   record.FieldType
	Values []Value
	Zone   Zone
}
type Group struct {
	Keys    []string
	Columns []Column
}

func NewGroup(t *record.TableSchema, rows []Row) *Group {
	g := &Group{Keys: make([]string, len(rows)), Columns: make([]Column, len(t.Fields))}
	for i, f := range t.Fields {
		g.Columns[i] = Column{Type: f.Type, Values: make([]Value, len(rows))}
	}
	for i, r := range rows {
		g.Keys[i] = r.Key
		for j, v := range r.Values {
			c := &g.Columns[j]
			c.Values[i] = v
			c.Zone.Add(v)
		}
	}
	return g
}
func align(n uint64) uint64 { return (n + 7) &^ 7 }
func pad(p []byte) []byte   { return append(p, make([]byte, align(uint64(len(p)))-uint64(len(p)))...) }
func appendStrings(dst []byte, values []string) []byte {
	var off uint32
	dst = le.AppendUint32(dst, 0)
	for _, s := range values {
		off += uint32(len(s))
		dst = le.AppendUint32(dst, off)
	}
	for _, s := range values {
		dst = append(dst, s...)
	}
	return dst
}
func appendValue(p []byte, v Value) []byte {
	p = append(p, byte(v.Type))
	if v.Type == 0 {
		return p
	}
	if v.Type >= record.Bytes {
		p = le.AppendUint32(p, uint32(len(v.Text)))
		return append(p, v.Text...)
	}
	return le.AppendUint64(p, v.Bits)
}
func zoneBytes(z *Zone, t record.FieldType) []byte {
	p := make([]byte, 0, 64)
	for _, v := range [...]uint64{z.Nulls, z.NaNs, z.PosInf, z.NegInf} {
		p = le.AppendUint32(p, uint32(v))
	}
	p = appendValue(p, z.Min)
	p = appendValue(p, z.Max)
	switch t {
	case record.Int64, record.Uint64:
		p = le.AppendUint64(p, z.Int.Lo)
		p = le.AppendUint64(p, z.Int.Hi)
	case record.Float64:
		p = z.Sum.Append(p)
	}
	return p
}

type layout struct {
	codec, width byte
	base, size   uint64
	dict         map[string]uint16
}

func order(v Value, t record.FieldType) uint64 {
	u := v.Bits
	if t == record.Int64 || t == record.TimestampNS {
		u ^= 1 << 63
	}
	return u
}
func dictionarySize(distinct, payload, rows uint64) uint64 {
	return 4 + 4*(distinct+1) + payload + 2*rows
}

func (c *Column) layout() layout {
	n := uint64(len(c.Values))
	l := layout{}
	switch c.Type {
	case record.Bool:
		l.codec = bools
		l.size = (n + 7) / 8
	case record.Float64:
		l.codec = floats
		l.size = n * 8
	case record.Hash32:
		l.codec = hashes
		l.size = n * 32
	case record.Int64, record.Uint64, record.TimestampNS:
		if c.Zone.Min.Type != 0 {
			l.base = order(c.Zone.Min, c.Type)
			l.width = byte(bits.Len64(order(c.Zone.Max, c.Type) - l.base))
		}
		l.codec = packed
		l.size = 16 + (n*uint64(l.width)+7)/8
		var prev, nruns uint64
		for i, v := range c.Values {
			x := order(v, c.Type)
			if v.Type == 0 {
				x = l.base
			}
			if i == 0 || x != prev {
				nruns++
				prev = x
			}
		}
		if align(nruns*12) < align(l.size) {
			l.codec = runs
			l.size = nruns * 12
		}
	case record.Bytes, record.String:
		l.codec = stringsRaw
		l.size = 4 * (n + 1)
		dict := map[string]uint16{}
		var total uint64
		for _, v := range c.Values {
			l.size += uint64(len(v.Text))
			if v.Type != 0 {
				if _, ok := dict[v.Text]; !ok {
					dict[v.Text] = 0
					total += uint64(len(v.Text))
				}
			}
		}
		cost := dictionarySize(uint64(len(dict)), total, n)
		if align(cost) < align(l.size) {
			l.codec = dictionary
			l.size = cost
			l.dict = dict
		}
	}
	return l
}
func (l layout) encode(c *Column) []byte {
	p := make([]byte, l.size)
	n := len(c.Values)
	switch l.codec {
	case packed:
		le.PutUint64(p, l.base)
		p[8] = l.width
		var pos uint64
		for _, v := range c.Values {
			x := order(v, c.Type) - l.base
			if v.Type == 0 {
				x = 0
			}
			for left := l.width; left > 0; {
				shift := byte(pos % 8)
				k := min(left, 8-shift)
				p[16+pos/8] |= byte(x) << shift
				x >>= k
				pos += uint64(k)
				left -= k
			}
		}
	case runs:
		p = p[:0]
		var prev uint64
		var count uint32
		for _, v := range c.Values {
			x := order(v, c.Type)
			if v.Type == 0 {
				x = l.base
			}
			if count > 0 && x != prev {
				p = le.AppendUint32(p, count)
				p = le.AppendUint64(p, prev)
				count = 0
			}
			prev = x
			count++
		}
		if count > 0 {
			p = le.AppendUint32(p, count)
			p = le.AppendUint64(p, prev)
		}
	case floats:
		for i, v := range c.Values {
			le.PutUint64(p[8*i:], v.Bits)
		}
	case bools:
		for i, v := range c.Values {
			p[i/8] |= byte(v.Bits) << (i % 8)
		}
	case hashes:
		for i, v := range c.Values {
			copy(p[i*32:], v.Text)
		}
	case stringsRaw:
		values := make([]string, n)
		for i, v := range c.Values {
			values[i] = v.Text
		}
		p = appendStrings(p[:0], values)
	case dictionary:
		keys := make([]string, 0, len(l.dict))
		for k := range l.dict {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for i, k := range keys {
			l.dict[k] = uint16(i)
		}
		p = le.AppendUint32(p[:0], uint32(len(keys)))
		p = appendStrings(p, keys)
		for _, v := range c.Values {
			p = le.AppendUint16(p, l.dict[v.Text])
		}
	}
	return p
}

type columnPlan struct {
	layout
	zone []byte
}

func (g *Group) plan() (uint64, []columnPlan, uint64) {
	n := len(g.Keys)
	if n == 0 || n > MaxRows {
		return math.MaxUint64, nil, 0
	}
	size := align(uint64(24 + 16*len(g.Columns) + len(g.Keys[0]) + len(g.Keys[n-1])))
	keyLen := 4 * (uint64(n) + 1)
	for _, k := range g.Keys {
		keyLen += uint64(len(k))
	}
	size += align(keyLen)
	plans := make([]columnPlan, len(g.Columns))
	for i, c := range g.Columns {
		l := c.layout()
		z := zoneBytes(&c.Zone, c.Type)
		size += align(uint64(len(z))) + align(uint64((n+7)/8)) + align(l.size)
		plans[i] = columnPlan{l, z}
	}
	return size, plans, keyLen
}
func (g *Group) Encode() ([]byte, error) {
	size, plans, keyLen := g.plan()
	if size > math.MaxUint32 {
		return nil, ErrGroup
	}
	n := len(g.Keys)
	p := make([]byte, 24+16*len(plans), size)
	copy(p, "ARG1")
	le.PutUint32(p[4:], uint32(n))
	le.PutUint32(p[8:], uint32(len(plans)))
	le.PutUint32(p[12:], uint32(keyLen))
	le.PutUint32(p[16:], uint32(len(g.Keys[0])))
	le.PutUint32(p[20:], uint32(len(g.Keys[n-1])))
	p = append(p, g.Keys[0]...)
	p = append(p, g.Keys[n-1]...)
	p = pad(p)
	p = pad(appendStrings(p, g.Keys))
	for i, l := range plans {
		c := &g.Columns[i]
		d := p[24+16*i:]
		le.PutUint16(d, uint16(i))
		d[2] = byte(c.Type)
		d[3] = l.codec
		le.PutUint32(d[4:], uint32(len(p)))
		le.PutUint32(d[8:], uint32(len(l.zone)))
		le.PutUint32(d[12:], uint32(l.size))
		p = pad(append(p, l.zone...))
		bitmap := make([]byte, (n+7)/8)
		for j, v := range c.Values {
			if v.Type == 0 {
				bitmap[j/8] |= 1 << (j % 8)
			}
		}
		p = pad(append(p, bitmap...))
		p = pad(append(p, l.encode(c)...))
	}
	return p, nil
}
func Split(t *record.TableSchema, rows []Row, limit uint64) ([]*Group, error) {
	builder := Builder{Table: t, Limit: limit}
	for _, r := range rows {
		if e := builder.Add(r); e != nil {
			return nil, e
		}
	}
	builder.Flush()
	return builder.Groups, nil
}
func stringsAt(raw []byte, n int) ([]string, int, bool) {
	if len(raw) < 4*(n+1) || le.Uint32(raw) != 0 {
		return nil, 0, false
	}
	base := 4 * (n + 1)
	values := make([]string, n)
	var last uint32
	for i := range n {
		next := le.Uint32(raw[4+4*i:])
		if next < last || uint64(next) > uint64(len(raw)-base) {
			return nil, 0, false
		}
		values[i] = string(raw[base+int(last) : base+int(next)])
		last = next
	}
	return values, base + int(last), true
}
func decodeColumn(typ record.FieldType, codec byte, p, bitmap []byte, n int) ([]Value, bool) {
	vals := make([]Value, n)
	for i := range vals {
		vals[i].Type = typ
	}
	switch codec {
	case packed, runs:
		if typ != record.Int64 && typ != record.Uint64 && typ != record.TimestampNS {
			return nil, false
		}
		if codec == packed {
			if len(p) < 16 || p[8] > 64 {
				return nil, false
			}
			base, w := le.Uint64(p), p[8]
			if len(p) != 16+(n*int(w)+7)/8 {
				return nil, false
			}
			var pos uint64
			for i := range vals {
				var x uint64
				for j := byte(0); j < w; {
					s := byte(pos % 8)
					k := min(w-j, 8-s)
					x |= uint64((p[16+pos/8]>>s)&byte((1<<k)-1)) << j
					j += k
					pos += uint64(k)
				}
				vals[i].Bits = base + x
			}
		} else {
			idx := 0
			for len(p) >= 12 {
				run := int(le.Uint32(p))
				if run == 0 || run > n-idx {
					return nil, false
				}
				for j := range run {
					vals[idx+j].Bits = le.Uint64(p[4:])
				}
				idx += run
				p = p[12:]
			}
			if idx != n || len(p) != 0 {
				return nil, false
			}
		}
		if typ != record.Uint64 {
			for i := range vals {
				vals[i].Bits ^= 1 << 63
			}
		}
	case floats:
		if typ != record.Float64 || len(p) != n*8 {
			return nil, false
		}
		for i := range vals {
			vals[i].Bits = le.Uint64(p[8*i:])
		}
	case bools:
		if typ != record.Bool || len(p) != (n+7)/8 {
			return nil, false
		}
		for i := range vals {
			vals[i].Bits = uint64(p[i/8] >> (i % 8) & 1)
		}
	case hashes:
		if typ != record.Hash32 || len(p) != 32*n {
			return nil, false
		}
		for i := range vals {
			vals[i].Text = string(p[32*i : 32*i+32])
		}
	case stringsRaw, dictionary:
		if typ != record.Bytes && typ != record.String {
			return nil, false
		}
		if codec == stringsRaw {
			v, end, ok := stringsAt(p, n)
			if !ok || end != len(p) {
				return nil, false
			}
			for i, s := range v {
				vals[i].Text = s
			}
		} else {
			if len(p) < 4 {
				return nil, false
			}
			count := int(le.Uint32(p))
			if count > n {
				return nil, false
			}
			v, end, ok := stringsAt(p[4:], count)
			if !ok || len(p) != 4+end+2*n {
				return nil, false
			}
			p = p[4+end:]
			for i := range vals {
				if bitmap[i/8]&(1<<(i%8)) != 0 {
					continue
				}
				idx := int(le.Uint16(p[i*2:]))
				if idx >= count {
					return nil, false
				}
				vals[i].Text = v[idx]
			}
		}
	default:
		return nil, false
	}
	for i := range vals {
		if bitmap[i/8]&(1<<(i%8)) != 0 {
			vals[i] = Value{}
		}
	}
	return vals, true
}
func Decode(t *record.TableSchema, p []byte) (*Group, error) {
	if len(p) < 24 || string(p[:4]) != "ARG1" {
		return nil, ErrGroup
	}
	n, nc := int(le.Uint32(p[4:])), len(t.Fields)
	if n < 1 || n > MaxRows || uint32(nc) != le.Uint32(p[8:]) || len(p) < 24+16*nc {
		return nil, ErrGroup
	}
	keyLen, lo, hi := uint64(le.Uint32(p[12:])), uint64(le.Uint32(p[16:])), uint64(le.Uint32(p[20:]))
	dir := uint64(24 + 16*nc)
	at := align(dir + lo + hi)
	if at+keyLen > uint64(len(p)) {
		return nil, ErrGroup
	}
	keys, end, ok := stringsAt(p[at:at+keyLen], n)
	if !ok || uint64(end) != keyLen || keys[0] != string(p[dir:dir+lo]) || keys[n-1] != string(p[dir+lo:dir+lo+hi]) {
		return nil, ErrGroup
	}
	for i, k := range keys {
		if len(k) > 2043 || len(k) == 0 || i > 0 && cmp.Compare(keys[i-1], k) >= 0 {
			return nil, ErrGroup
		}
	}
	at += align(keyLen)
	g := &Group{Keys: keys, Columns: make([]Column, nc)}
	for i, f := range t.Fields {
		d := p[24+16*i:]
		if le.Uint16(d) != uint16(i) || d[2] != byte(f.Type) || uint64(le.Uint32(d[4:])) != at {
			return nil, ErrGroup
		}
		z, size := uint64(le.Uint32(d[8:])), uint64(le.Uint32(d[12:]))
		bm := at + align(z)
		data := bm + align(uint64((n+7)/8))
		next := data + align(size)
		if next > uint64(len(p)) {
			return nil, ErrGroup
		}
		v, ok := decodeColumn(f.Type, d[3], p[data:data+size], p[bm:bm+uint64((n+7)/8)], n)
		if !ok {
			return nil, ErrGroup
		}
		c := &g.Columns[i]
		c.Type = f.Type
		c.Values = v
		for _, x := range v {
			if x.Type == 0 && !f.Nullable || x.Type == record.String && !utf8.ValidString(x.Text) || x.Type == record.Float64 && (x.Bits == 1<<63 || x.NaN() && x.Bits != 0x7ff8000000000000) {
				return nil, ErrGroup
			}
			c.Zone.Add(x)
		}
		if string(zoneBytes(&c.Zone, c.Type)) != string(p[at:at+z]) {
			return nil, ErrGroup
		}
		at = next
	}
	if at != uint64(len(p)) {
		return nil, ErrGroup
	}
	canonical, e := g.Encode()
	if e != nil || !bytes.Equal(canonical, p) {
		return nil, ErrGroup
	}
	return g, nil
}
