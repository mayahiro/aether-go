package aether

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/record"
)

type recordFixture struct {
	All, Null, NegativeZero, Payload, Old string
	Invalid                               []string
	Hashes                                []string
}
type schemaFixture struct {
	Initial, Evolved, Fork vectorChunk
	MinKey, MaxKey, MaxEnd string
}
type fileFixture struct {
	Clean, Partial        []string
	Chunks                []vectorChunk
	Parent, Tip, MetaRoot string
}

type schemaBoundary struct {
	Bytes         int  `json:"bytes"`
	LastNameBytes int  `json:"last_name_bytes"`
	Valid         bool `json:"valid"`
}

func fixedChunk(v []byte) vectorChunk {
	return vectorChunk{fmt.Sprintf("%x", blake3.Sum256(v)), v[3], v[4], hex.EncodeToString(v)}
}
func schemaOracle(s Schema) []byte {
	body := little.AppendUint32(nil, s.Version)
	body = little.AppendUint16(body, uint16(len(s.Tables)))
	body = append(body, 0, 0)
	for _, tab := range s.Tables {
		body = little.AppendUint32(body, tab.TableID)
		body = little.AppendUint16(body, uint16(len(tab.Name)))
		body = little.AppendUint16(body, uint16(len(tab.Fields)))
		body = append(body, tab.Name...)
		for _, f := range tab.Fields {
			body = little.AppendUint16(body, f.FieldID)
			var flags byte
			if f.Nullable {
				flags = 1
			}
			if f.Deprecated {
				flags += 2
			}
			body = append(body, byte(f.Type), flags)
			body = little.AppendUint16(body, uint16(len(f.Name)))
			body = append(body, f.Name...)
		}
	}
	v := refHeader(5, 0, len(s.Tables), 16+len(body))
	copy(v[16:], body)
	return v
}
func fixtureBlocks(g uint64, refs, meta Hash32, flags, tail uint64) []string {
	blocks := make([]string, 2)
	for i := range 2 {
		p := make([]byte, 4096)
		copy(p, "AETHERDB")
		little.PutUint32(p[8:], 1)
		little.PutUint64(p[16:], g+uint64(i))
		copy(p[24:], refs[:])
		little.PutUint64(p[56:], tail)
		little.PutUint64(p[64:], flags)
		copy(p[72:], meta[:])
		h := blake3.Sum256(p[:104])
		copy(p[104:], h[:])
		blocks[(g+uint64(i)+1)%2] = hex.EncodeToString(p)
	}
	return blocks
}
func TestGenerateFormatVectors(t *testing.T) {
	if !*makeVectors {
		t.Skip("explicit fixture generation")
	}
	save := func(name string, data any) {
		p, e := json.MarshalIndent(data, "", "  ")
		requireOK(t, e)
		requireOK(t, os.WriteFile(fixturePath(name), append(p, '\n'), 0644))
	}
	all := make([]byte, 112)
	little.PutUint16(all, 1)
	little.PutUint16(all[2:], 8)
	for i, n := range []uint64{1, math.MaxUint64 - 22, 9, 0x7ff8000000000000, math.MaxUint64, 0, 0, 80 | 32<<32} {
		little.PutUint64(all[16+i*8:], n)
	}
	all[80] = 42
	null := bytes.Clone(all)
	null[8] = 0x60
	negative := bytes.Clone(all)
	clear(negative[40:48])
	bad := []string{}
	for _, pair := range [][2]int{{0, 2}, {4, 1}, {9, 1}, {16, 2}, {8, 1}, {47, 0xff}, {72, 79}, {76, 31}} {
		v := bytes.Clone(all)
		v[pair[0]] = byte(pair[1])
		bad = append(bad, hex.EncodeToString(v))
	}
	bad = append(bad, hex.EncodeToString(append(bytes.Clone(all), 0)))
	payload := bytes.Clone(all[:80])
	little.PutUint64(payload[56:], 80|2<<32)
	little.PutUint64(payload[64:], 82|3<<32)
	little.PutUint64(payload[72:], 85|32<<32)
	payload = append(payload, 0, 255)
	payload = append(payload, "猫"...)
	payload = append(payload, all[80:]...)
	for _, pair := range [][2]int{{64, 81}, {64, 83}, {82, 255}} {
		p := bytes.Clone(payload)
		p[pair[0]] = byte(pair[1])
		bad = append(bad, hex.EncodeToString(p))
	}
	rv := recordFixture{Payload: hex.EncodeToString(payload), All: hex.EncodeToString(all), Null: hex.EncodeToString(null), NegativeZero: hex.EncodeToString(negative), Old: hex.EncodeToString(all), Invalid: bad}
	for _, p := range [][]byte{all, null, negative, payload} {
		rv.Hashes = append(rv.Hashes, fmt.Sprintf("%x", blake3.Sum256(p)))
	}
	save("record_v1", rv)
	s := typedSchema()
	sv := schemaFixture{Initial: fixedChunk(schemaOracle(s)), MinKey: "0100000001", MaxKey: "01ffffffff", MaxEnd: "02"}
	s.Version = 2
	s.Tables[0].Fields = append(s.Tables[0].Fields, FieldSchema{FieldID: 8, Name: "extra", Type: FieldString, Nullable: true})
	sv.Evolved = fixedChunk(schemaOracle(s))
	s.Tables[0].Fields[8].Type = FieldBytes
	sv.Fork = fixedChunk(schemaOracle(s))
	save("schema_v1", sv)

	o := oracle{}
	parent := modelCommit(o, Hash32{}, 7)
	fv := fileFixture{Parent: fmt.Sprintf("%x", parent)}
	tail := uint64(8192)
	ordered := func(h Hash32) {
		v := o[h]
		fv.Chunks = append(fv.Chunks, fixedChunk(v))
		tail += uint64((len(v) + 7) &^ 7)
	}
	ordered(parent)
	schema := o.save(schemaOracle(typedSchema()))
	ordered(schema)
	table := o.tree([]Entry{{[]byte{1, 0, 0, 0, 1, 'k'}, all}})
	ordered(table)
	commit := refHeader(3, 0, 1, 152)
	copy(commit[48:], schema[:])
	little.PutUint64(commit[80:], 8)
	copy(commit[88:], table[:])
	copy(commit[120:], parent[:])
	cleanTip := o.save(commit)
	ordered(cleanTip)
	refs := o.tree([]Entry{{[]byte("main"), cleanTip[:]}})
	ordered(refs)
	fv.Clean = fixtureBlocks(1, refs, Hash32{}, 0, tail)
	missing := Hash32{13}
	row := refHeader(1, 0, 1, 16+8+1+32)
	little.PutUint16(row[16:], 24)
	little.PutUint16(row[18:], 1)
	little.PutUint16(row[20:], 25)
	little.PutUint16(row[22:], 0x8020)
	row[24] = 'k'
	copy(row[25:], missing[:])
	root := o.save(row)
	ordered(root)
	commit = bytes.Clone(commit)
	copy(commit[16:], root[:])
	tip := o.save(commit)
	ordered(tip)
	id := Hash32{1}
	key := func(kind byte) []byte {
		k := append([]byte{kind}, id[:]...)
		k = append(k, 4, 0)
		return append(k, "main"...)
	}
	edge := append([]byte{2}, root[:]...)
	edge = append(edge, 6, 0, 0)
	cut := append([]byte{3}, tip[:]...)
	cut = append(cut, 0, 0)
	pair := append(key(4), tip[:]...)
	pair = append(pair, parent[:]...)
	pending := append([]byte(nil), tip[:]...)
	pending = append(pending, bytes.Repeat([]byte{1}, 16)...)
	pending = append(pending, 3, 0, '"', 'a', '"')
	meta := o.tree([]Entry{{[]byte{1}, id[:]}, {edge, missing[:]}, {cut, parent[:]}, {pair, nil}, {key(5), pending}})
	ordered(meta)
	refs = o.tree([]Entry{{[]byte("main"), tip[:]}})
	ordered(refs)
	fv.MetaRoot = fmt.Sprintf("%x", meta)
	fv.Tip = fmt.Sprintf("%x", tip)
	fv.Partial = fixtureBlocks(3, refs, meta, 3, tail)
	save("file_v1", fv)
	creation := bytes.Clone(pending[:50])
	clear(creation[48:])
	noOperation, noCandidate := bytes.Clone(creation), bytes.Clone(creation)
	clear(noOperation[32:48])
	clear(noCandidate[:32])
	invalidTag, wrongLength := bytes.Clone(pending), bytes.Clone(pending)
	invalidTag[50] = 'x'
	wrongLength[48]++
	values := []map[string]any{}
	for _, tc := range []struct {
		name  string
		value []byte
		valid bool
	}{
		{"creation", creation, true}, {"replacement", pending, true},
		{"zero_operation", noOperation, false}, {"zero_candidate", noCandidate, false},
		{"unquoted", invalidTag, false}, {"length_mismatch", wrongLength, false},
		{"truncated", creation[:49], false},
	} {
		values = append(values, map[string]any{"name": tc.name, "value": hex.EncodeToString(tc.value), "valid": tc.valid})
	}
	const finalName = (1 << 24) - 17 - 256*6 - 255*65535
	save("format_boundaries_v1", map[string]any{
		"version": 1, "pending_key": hex.EncodeToString(key(5)), "pending": values,
		"schema_bodies": []schemaBoundary{{1 << 24, finalName, true}, {1<<24 + 1, finalName + 1, false}},
	})
}

func TestSchemaBoundaryVectors(t *testing.T) {
	var fixture struct {
		Version int
		Bodies  []schemaBoundary `json:"schema_bodies"`
	}
	readFixture(t, "format_boundaries_v1", &fixture)
	if fixture.Version != 1 || len(fixture.Bodies) != 2 {
		t.Fatal("incomplete schema boundaries")
	}
	for _, tc := range fixture.Bodies {
		table := TableSchema{TableID: 1, Name: "t"}
		for i := range 256 {
			n := 65535
			if i == 255 {
				n = tc.LastNameBytes
			}
			name := fmt.Sprintf("%03d", i) + strings.Repeat("x", n-3)
			table.Fields = append(table.Fields, FieldSchema{FieldID: uint16(i), Type: FieldBool, Name: name})
		}
		s := Schema{Version: 1, Tables: []TableSchema{table}}
		body := schemaOracle(s)[16:]
		if len(body) != tc.Bytes {
			t.Fatal("wrong schema length", len(body))
		}
		got, encErr := chunk.EncodeSchema(s)
		_, decErr := record.Decode(body, 1)
		if !tc.Valid {
			wantErr(t, encErr, ErrInvalidSchema)
			wantErr(t, decErr, ErrInvalidSchema)
			continue
		}
		requireOK(t, encErr)
		requireOK(t, decErr)
		if !bytes.Equal(got.Payload(), body) {
			t.Fatal("schema body differs")
		}
	}
}

func TestFormatVectors(t *testing.T) {
	var rv recordFixture
	var sv schemaFixture
	var fv fileFixture
	readFixture(t, "record_v1", &rv)
	readFixture(t, "schema_v1", &sv)
	readFixture(t, "file_v1", &fv)
	s := typedSchema()
	defs := []vectorChunk{sv.Initial, sv.Evolved, sv.Fork}
	for i, def := range defs {
		if i == 1 {
			s.Version++
			s.Tables[0].Fields = append(s.Tables[0].Fields, FieldSchema{FieldID: 8, Name: "extra", Type: FieldString, Nullable: true})
		} else if i == 2 {
			s.Tables[0].Fields[8].Type = FieldBytes
		}
		p, e := chunk.EncodeSchema(s)
		requireOK(t, e)
		if fixedChunk(p) != def {
			t.Fatal("schema", i)
		}
		_, e = chunk.Decode(p)
		requireOK(t, e)
	}
	if hex.EncodeToString(primary(nil, 1, nil)) != sv.MinKey || hex.EncodeToString(primary(nil, math.MaxUint32, nil)) != sv.MaxKey || sv.MaxEnd != "02" {
		t.Fatal("table bounds")
	}
	tab := typedSchema().Tables[0]
	b := rowValues()
	for i, expected := range []string{rv.All, rv.Null, rv.NegativeZero, rv.Payload} {
		switch i {
		case 1:
			b.Values[5], b.Values[6] = nil, nil
		case 2:
			b = rowValues()
			b.Values[3] = math.Copysign(0, -1)
		case 3:
			b = rowValues()
			b.Values[5] = []byte{0, 255}
			b.Values[6] = "猫"
		}
		p, e := b.Encode(&tab)
		requireOK(t, e)
		if hex.EncodeToString(p) != expected || fmt.Sprintf("%x", blake3.Sum256(p)) != rv.Hashes[i] {
			t.Fatal("record", i)
		}
		_, e = record.Parse(&tab, p)
		requireOK(t, e)
	}
	old, e := record.Parse(&s.Tables[0], fromHex(t, rv.Old))
	requireOK(t, e)
	isNull, e := old.IsNull(8)
	if !isNull || e != nil {
		t.Fatal(e)
	}
	for _, invalid := range rv.Invalid {
		_, err := record.Parse(&tab, fromHex(t, invalid))
		wantErr(t, err, ErrInvalidRecord)
	}
	image := func(blocks []string) []byte {
		p := fromHex(t, blocks[0]+blocks[1])
		tail := binary.LittleEndian.Uint64(p[56:])
		for _, item := range fv.Chunks {
			raw := fromHex(t, item.Raw)
			if fixedChunk(raw) != item {
				t.Fatal("address")
			}
			p = append(p, raw...)
			p = append(p, make([]byte, (-len(p))&7)...)
			if uint64(len(p)) == tail {
				break
			}
		}
		return p
	}
	fs := dst.New(1)
	fs.Restore("db", image(fv.Clean))
	db, e := Open("db", &Options{FS: fs})
	requireOK(t, e)
	requireOK(t, db.View("main", func(s Snapshot) error {
		v, err := db.current.Load().store.Borrow(s.CommitHash())
		if err != nil || v.TableRoot() == (Hash32{}) || fmt.Sprintf("%x", v.Parent(0)) != fv.Parent {
			t.Fatal("clean commit", err)
		}
		c, err := s.Table(1)
		if err != nil {
			return err
		}
		row, ok, err := c.Get([]byte("k"))
		if err != nil || !ok {
			t.Fatal("clean row", err)
		}
		n, ok, err := row.Int64(1)
		if err != nil || !ok || n != -23 {
			t.Fatal(n, ok, err)
		}
		return nil
	}))
	requireOK(t, db.Close())
	fs.Restore("db", image(fv.Partial))
	db, e = Open("db", &Options{FS: fs})
	requireOK(t, e)
	defer db.Close()
	g := db.current.Load()
	if fmt.Sprintf("%x", g.names["main"]) != fv.Tip || fmt.Sprintf("%x", g.store.MetaRoot) != fv.MetaRoot || g.store.Flags != 3 {
		t.Fatal("partial recovery")
	}
	cs, e := db.Conflicts("main")
	if len(cs) != 1 || e != nil {
		t.Fatal(cs, e)
	}
}
