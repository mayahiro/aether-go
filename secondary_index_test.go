package aether

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/prolly"
)

func secondarySchema(typ FieldType) Schema {
	return Schema{Version: 1, Tables: []TableSchema{{TableID: 1, Name: "Items", Fields: []FieldSchema{{Name: "value", Type: typ, Nullable: true}, {FieldID: 1, Name: "data", Type: FieldBytes, Nullable: true}}}}}
}
func secondaryDef(id uint16, unique, desc bool) IndexDefinition {
	return IndexDefinition{TableID: 1, IndexID: id, Unique: unique, Columns: []IndexColumn{{FieldID: 0, Desc: desc}}}
}
func keyView(k string, _ RecordView) string { return k }
func putIndexed(tx WriteTx, k string, val any) error {
	c, err := tx.Table(1)
	if err != nil {
		return err
	}
	return c.Put([]byte(k), RecordBuilder{Values: []any{val}})
}
func verifyHead(t *testing.T, db *DB) {
	t.Helper()
	requireOK(t, db.View("main", func(s Snapshot) error { return VerifyIndexes(t.Context(), s) }))
}
func TestSecondaryVectorAndPaging(t *testing.T) {
	raw, err := os.ReadFile("spec/vectors/secondary_index_v1.json")
	requireOK(t, err)
	var vector struct {
		Rows []struct {
			PK    string
			Value *string
		}
		Entries   []struct{ Key, Value string }
		Root      string `json:"expected_root_hash"`
		Oversized int    `json:"oversized_null_pk_bytes"`
	}
	requireOK(t, json.Unmarshal(raw, &vector))
	schema := secondarySchema(FieldString)
	table := &schema.Tables[0]
	table.TableID = math.MaxUint32
	table.Fields = table.Fields[:1]
	defs := []IndexDefinition{secondaryDef(1, false, false), secondaryDef(math.MaxUint16, true, true)}
	for i := range defs {
		defs[i].TableID = table.TableID
	}
	db := openNamed(t, dst.New(13), "indexed")
	_, err = db.Update("main", func(tx WriteTx) error {
		if err := RegisterSchemaWithIndexes(tx, schema, defs); err != nil {
			return err
		}
		c, err := tx.Table(table.TableID)
		if err != nil {
			return err
		}
		for _, r := range vector.Rows {
			pk, err := hex.DecodeString(r.PK)
			if err != nil {
				return err
			}
			var val any
			if r.Value != nil {
				val = *r.Value
			}
			if err = c.Put(pk, RecordBuilder{Values: []any{val}}); err != nil {
				return err
			}
			clear(pk)
		}
		wantErr(t, c.Put(bytes.Repeat([]byte{88}, vector.Oversized), RecordBuilder{}), ErrKeyTooLarge)
		return nil
	})
	requireOK(t, err)
	requireOK(t, db.View("main", func(s Snapshot) error {
		snap := s.(*snapshot)
		if snap.tableRoot.String() != vector.Root {
			t.Fatal(snap.tableRoot, vector.Root)
		}
		i := 0
		err := prolly.Scan(snap.reader, snap.tableRoot, nil, nil, func(k, v []byte) bool {
			if hex.EncodeToString(k) != vector.Entries[i].Key || hex.EncodeToString(v) != vector.Entries[i].Value {
				t.Fatal(i, k, v)
			}
			i++
			return true
		})
		requireOK(t, err)
		if i != len(vector.Entries) {
			t.Fatal(i)
		}
		for _, d := range defs {
			for _, reverse := range []bool{false, true} {
				q := BindIndex[string](s, table, d, keyView)
				if reverse {
					q = q.Desc()
				}
				var all []string
				for r, e := range q.Iter() {
					requireOK(t, e)
					all = append(all, r)
				}
				if len(all) != len(vector.Rows) {
					t.Fatal(all)
				}
				page := q
				for i, want := range all {
					n, e := page.Count()
					if e != nil || n != uint64(len(all)-i) {
						t.Fatal(i, n, e)
					}
					for row, e := range page.Limit(1).IterWithCursor() {
						if e != nil || row.Row != want {
							t.Fatal(i, e)
						}
						page = q.After(row.Cursor)
						clear(row.Cursor)
					}
				}
				n, e := page.Count()
				if n != 0 || e != nil {
					t.Fatal(n, e)
				}
				for i, tt := range []struct {
					q IndexQuery[string, string]
					n uint64
				}{{q.Prefix(""), 2}, {q.Prefix("\x00"), 1}, {q.IsNull(), 3}, {q.EQ(""), 1}, {q.Limit(0), 0}, {q.Where(func(k string) bool { return k == "c" }).Limit(1), 1}} {
					n, e := tt.q.Count()
					if n != tt.n || e != nil {
						t.Fatal(i, n, e)
					}
				}
				for _, bad := range []IndexQuery[string, string]{q.After(nil), q.After([]byte{4}), q.After(make([]byte, MaxKeyBytes)), q.Limit(-1)} {
					_, e := bad.Count()
					wantErr(t, e, ErrInvalidQuery)
				}
			}
		}
		k, ok, e := GetByUniqueIndex[string](s, table, defs[1], keyView, "")
		if k != "b" || !ok || e != nil {
			t.Fatal(k, ok, e)
		}
		return VerifyIndexes(t.Context(), s)
	}))
}
func checkUniqueViolation(t *testing.T, err error, id uint16, key, existing string) *UniqueViolationError {
	t.Helper()
	var v *UniqueViolationError
	if !errors.Is(err, ErrUniqueViolation) || !errors.As(err, &v) || v.TableID != 1 || v.IndexID != id || string(v.Key) != key || string(v.ExistingKey) != existing {
		t.Fatalf("wrong unique violation: %#v (%v)", v, err)
	}
	raw, err := json.Marshal(v)
	requireOK(t, err)
	var fields map[string]uint32
	requireOK(t, json.Unmarshal(raw, &fields))
	if len(fields) != 2 || fields["TableID"] != 1 || fields["IndexID"] != uint32(id) ||
		v.Error() != fmt.Sprintf("aether: unique index violation (table 1, index %d)", id) {
		t.Fatal(string(raw), v)
	}
	return v
}

func TestIndexFloatDomainAndWriteIsolation(t *testing.T) {
	db := openNamed(t, dst.New(14), "floats")
	s := secondarySchema(FieldFloat64)
	defs := []IndexDefinition{secondaryDef(1, true, false), secondaryDef(2, true, true)}
	_, err := db.Update("main", func(tx WriteTx) error {
		if err := RegisterSchemaWithIndexes(tx, s, defs); err != nil {
			return err
		}
		for i, x := range []any{nil, math.Inf(-1), float64(-1), float64(0), float64(1), math.Inf(1), math.NaN(), nil} {
			requireOK(t, putIndexed(tx, string(rune('a'+i)), x))
		}
		changes := len(tx.(*transaction).rows.changes)
		checkUniqueViolation(t, putIndexed(tx, "d", math.NaN()), 1, "d", "g")
		if changes != len(tx.(*transaction).rows.changes) {
			t.Fatal("failed put changed mutations")
		}
		for _, d := range defs {
			q := BindTxIndex[string](tx, &s.Tables[0], d, keyView)
			for _, tc := range []struct {
				q IndexQuery[string, string]
				n uint64
			}{{q, 8}, {q.EQ(math.NaN()), 0}, {q.IsNull(), 2}, {q.GE(float64(0)), 3}, {q.GT(math.Inf(1)), 0}, {q.LE(float64(0)), 3}, {q.LT(math.Inf(-1)), 0}, {q.Between(float64(-1), float64(1)), 3}, {q.Between(float64(1), float64(-1)), 0}, {q.Between(math.NaN(), float64(0)), 0}} {
				n, err := tc.q.Count()
				if n != tc.n || err != nil {
					t.Fatal(d, n, tc.n, err)
				}
			}
			k, ok, e := GetByUniqueIndexTx[string](tx, &s.Tables[0], d, keyView, math.NaN())
			if k != "" || ok || e != nil {
				t.Fatal(k, ok, e)
			}
			plan := q.Filter(Field[string, float64](0).GE(0)).Where(func(k string) bool {
				wantErr(t, tx.Put([]byte("x"), nil), ErrTxMutateDuringScan)
				wantErr(t, tx.SetSchema(s), ErrTxMutateDuringScan)
				wantErr(t, EnsureIndexes(tx, nil), ErrTxMutateDuringScan)
				return k != "d"
			}).Limit(1)
			for _, e := range plan.Keys() {
				wantErr(t, e, ErrInvalidQuery)
			}
			n, e := plan.Count()
			if n != 1 || e != nil {
				t.Fatal(n, e)
			}
			for range plan.Iter() {
				wantErr(t, putIndexed(tx, "x", nil), ErrTxMutateDuringScan)
				wantErr(t, tx.Delete(nil), ErrTxMutateDuringScan)
			}
		}
		c, _ := tx.Table(1)
		requireOK(t, c.Delete([]byte("d")))
		requireOK(t, putIndexed(tx, "z", math.Copysign(0, -1)))
		return nil
	})
	requireOK(t, err)
	verifyHead(t, db)
}
func TestIndexSchemaRollbackAndPrune(t *testing.T) {
	db := openNamed(t, dst.New(3), "migration")
	s := secondarySchema(FieldString)
	old, err := db.Update("main", func(tx WriteTx) error {
		requireOK(t, tx.SetSchema(s))
		requireOK(t, putIndexed(tx, "a", "same"))
		return putIndexed(tx, "b", "same")
	})
	requireOK(t, err)
	v2 := s.Clone()
	v2.Version++
	v2.Tables[0].Fields = append(v2.Tables[0].Fields, FieldSchema{FieldID: 2, Name: "extra", Type: FieldString, Nullable: true})
	defs := []IndexDefinition{secondaryDef(1, false, true), secondaryDef(2, true, false)}
	history := []Schema{s, v2}
	_, err = MigrateSchemaWithIndexes(t.Context(), db, "main", history, defs)
	checkUniqueViolation(t, err, 2, "b", "a")
	h, err := db.Head("main")
	if h != old || err != nil {
		t.Fatal(h, err)
	}
	_, err = db.Update("main", func(tx WriteTx) error {
		c, err := tx.Table(1)
		requireOK(t, err)
		requireOK(t, putIndexed(tx, "c", "three"))
		tr := tx.(*transaction)
		before := *tr
		changes := tr.rows.sorted()
		checkUniqueViolation(t, EnsureIndexes(tx, defs), 2, "b", "a")
		checkUniqueViolation(t, RegisterSchemaWithIndexes(tx, v2, defs), 2, "b", "a")
		if tr.schema != before.schema || tr.schemaHash != before.schemaHash || !bytes.Equal(tr.schemaRaw, before.schemaRaw) || tr.rows != before.rows || !reflect.DeepEqual(changes, tr.rows.sorted()) || !reflect.DeepEqual(before.indexes, tr.indexes) || before.noIndexes != tr.noIndexes {
			t.Fatal("registration changed transaction")
		}
		return c.Delete([]byte("b"))
	})
	requireOK(t, err)
	previous, _ := db.Head("main")
	newHead, err := MigrateSchemaWithIndexes(t.Context(), db, "main", history, defs)
	requireOK(t, err)
	commit, err := db.current.Load().store.Borrow(newHead)
	requireOK(t, err)
	if commit.Parent(0) != previous {
		t.Fatal("intermediate commit")
	}
	same, err := MigrateSchemaWithIndexes(t.Context(), db, "main", history, defs)
	if same != newHead || err != nil {
		t.Fatal(same, err)
	}
	verifyHead(t, db)
	bad := defs[0]
	bad.Unique = true
	_, err = PruneIndexes(t.Context(), db, "main", []IndexDefinition{bad})
	wantErr(t, err, ErrIncompatibleIndex)
	pruned, err := PruneIndexes(t.Context(), db, "main", defs[:1])
	requireOK(t, err)
	same, err = PruneIndexes(t.Context(), db, "main", defs[:1])
	if same != pruned || err != nil {
		t.Fatal(same, err)
	}
	_, err = db.Update("main", func(tx WriteTx) error {
		hash, _ := SchemaDigest(v2)
		_, e := BindWriteTableWithIndexes(tx, &v2.Tables[0], hash, defs)
		wantErr(t, e, ErrIndexNotReady)
		_, e = BindWriteTableWithIndexes(tx, &v2.Tables[0], hash, defs[1:])
		return e
	})
	requireOK(t, err)
	fresh := openNamed(t, dst.New(4), "staged")
	_, err = fresh.Update("main", func(tx WriteTx) error {
		requireOK(t, RegisterSchemaWithIndexes(tx, s, defs))
		requireOK(t, putIndexed(tx, "a", ""))
		for _, nullable := range []bool{false, true} {
			bad := s.Clone()
			if nullable {
				bad.Tables[0].Fields[0].Type = FieldBytes
			} else {
				bad.Tables[0].Fields[0].Nullable = false
			}
			wantErr(t, tx.SetSchema(bad), ErrIncompatibleSchema)
		}
		return nil
	})
	requireOK(t, err)
	verifyHead(t, fresh)
}
func TestIndexReadCrossCheckAndBlobIO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, nil)
	requireOK(t, err)
	defer db.Close()
	s := secondarySchema(FieldString)
	d := secondaryDef(1, true, false)
	_, err = db.Update("main", func(tx WriteTx) error {
		requireOK(t, RegisterSchemaWithIndexes(tx, s, []IndexDefinition{d}))
		c, _ := tx.Table(1)
		return c.Put([]byte("p"), RecordBuilder{Values: []any{"value", bytes.Repeat([]byte{1}, 3100)}})
	})
	requireOK(t, err)
	verifyHead(t, db)
	requireOK(t, db.View("main", func(snap Snapshot) error {
		s0 := snap.(*snapshot)
		store := s0.g.store
		root, err := store.Borrow(s0.tableRoot)
		requireOK(t, err)
		blob := root.Item(0).Hash
		store.OnBorrow = func(h Hash32) error {
			if h == blob {
				return ErrMissingLocalChunks
			}
			return nil
		}
		defer func() { store.OnBorrow = nil }()
		q := BindIndex[string](snap, &s.Tables[0], d, keyView)
		var keys []string
		for v, e := range q.Keys() {
			requireOK(t, e)
			keys = append(keys, v.Key)
		}
		if !slices.Equal(keys, []string{"p"}) {
			t.Fatal(keys)
		}
		n, e := q.Count()
		if n != 1 || e != nil {
			t.Fatal(n, e)
		}
		for _, e := range q.Iter() {
			wantErr(t, e, ErrMissingLocalChunks)
		}
		return nil
	}))
	out := filepath.Join(t.TempDir(), "export")
	_, err = db.ExportSnapshot(t.Context(), out, SnapshotExportOptions{})
	requireOK(t, err)
	ro, err := OpenReadOnly(out)
	requireOK(t, err)
	requireOK(t, ro.View("main", func(s Snapshot) error { return VerifyIndexes(t.Context(), s) }))
	requireOK(t, ro.Close())
	for _, missing := range []bool{false, true} {
		_, err = db.Update("main", func(tx WriteTx) error {
			c, _ := tx.Table(1)
			k := primary(nil, 1, []byte("p"))
			if missing {
				return c.tx.rows.Delete(k)
			}
			raw, _ := (RecordBuilder{Values: []any{"wrong"}}).Encode(c.definition())
			return c.tx.rows.putOwned(k, raw)
		})
		requireOK(t, err)
		requireOK(t, db.View("main", func(snap Snapshot) error {
			q := BindIndex[string](snap, &s.Tables[0], d, keyView)
			var got error
			for _, e := range q.Iter() {
				got = e
			}
			wantErr(t, got, ErrCorrupt)
			_, _, e := GetByUniqueIndex[string](snap, &s.Tables[0], d, keyView, "value")
			wantErr(t, e, ErrCorrupt)
			wantErr(t, VerifyIndexes(t.Context(), snap), ErrCorrupt)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			wantErr(t, VerifyIndexes(ctx, snap), context.Canceled)
			return nil
		}))
	}
}

func TestIndexBytePrefixesAndCursorIntersection(t *testing.T) {
	db := openNamed(t, dst.New(22), "bytes")
	s := secondarySchema(FieldBytes)
	defs := []IndexDefinition{secondaryDef(1, false, false), secondaryDef(2, false, true)}
	seedIndexes(t, db, s, defs)
	values := [][]byte{{}, {0}, {0, 255}, {0, 255, 0}, {255}}
	indexUpdate(t, db, "main", func(tx WriteTx) error {
		for i, v := range values {
			requireOK(t, putIndexed(tx, string('a'+rune(i)), v))
		}
		return putIndexed(tx, "n", nil)
	})
	requireOK(t, db.View("main", func(snap Snapshot) error {
		huge := bytes.Repeat([]byte{255}, MaxKeyBytes+1)
		for _, d := range defs {
			q := BindIndex[string](snap, &s.Tables[0], d, keyView)
			for _, tc := range []struct {
				plan IndexQuery[string, string]
				want string
			}{
				{q.Prefix([]byte{}), "abcde"}, {q.Prefix([]byte{0, 255}), "cd"}, {q.Prefix([]byte{0, 255, 0}), "d"},
				{q.Between([]byte{}, []byte{0, 255}), "abc"}, {q.LT(huge), "abcde"}, {q.GE(huge), ""}, {q.Prefix(huge), ""},
			} {
				var keys []byte
				for v, e := range tc.plan.Keys() {
					requireOK(t, e)
					keys = append(keys, v.Key[0])
				}
				if d.Columns[0].Desc {
					slices.Reverse(keys)
				}
				if string(keys) != tc.want {
					t.Fatalf("%v got %q want %q", d, keys, tc.want)
				}
			}
			for _, desc := range []bool{false, true} {
				ordered := q
				if desc {
					ordered = q.Desc()
				}
				var prefix []string
				for v, e := range ordered.Prefix([]byte{0}).Iter() {
					requireOK(t, e)
					prefix = append(prefix, v)
				}
				for v, e := range ordered.Keys() {
					requireOK(t, e)
					var got []string
					for row, e := range ordered.Prefix([]byte{0}).After(v.Cursor).Iter() {
						requireOK(t, e)
						got = append(got, row)
					}
					pos := slices.Index(prefix, v.Key)
					if pos >= 0 && !slices.Equal(got, prefix[pos+1:]) {
						t.Fatal(v.Key, got, prefix)
					}
					if pos < 0 && len(got) != 0 && !slices.Equal(got, prefix) {
						t.Fatal("outside cursor widened range", v.Key, got)
					}
				}
			}
		}
		return nil
	}))
}
func TestIndexPreflightAllDefinitions(t *testing.T) {
	db := openNamed(t, dst.New(25), "preflight")
	s := secondarySchema(FieldString)
	defs := []IndexDefinition{secondaryDef(1, false, false), secondaryDef(2, true, false)}
	defs[0].Columns[0].FieldID = 1
	seedIndexes(t, db, s, defs)
	indexUpdate(t, db, "main", func(tx WriteTx) error {
		c, _ := tx.Table(1)
		pk := []byte("key")
		first := RecordBuilder{Values: []any{"one", []byte("data")}}
		requireOK(t, c.Put(pk, first))
		clear(pk)
		before := c.tx.rows.sorted()
		attempt := []byte("other")
		err := c.Put(attempt, RecordBuilder{Values: []any{"one", []byte("other")}})
		clear(attempt)
		vErr := checkUniqueViolation(t, err, 2, "other", "key")
		clear(vErr.Key)
		clear(vErr.ExistingKey)
		wantErr(t, c.Put([]byte("key"), RecordBuilder{Values: []any{string(bytes.Repeat([]byte("a"), MaxKeyBytes)), []byte("changed")}}), ErrKeyTooLarge)
		if !reflect.DeepEqual(before, c.tx.rows.sorted()) {
			t.Fatal("preflight changed index entries")
		}
		requireOK(t, c.Put([]byte("key"), first))
		v, ok, e := GetByUniqueIndexTx[string](tx, &s.Tables[0], defs[1], keyView, "one")
		if v != "key" || !ok || e != nil {
			t.Fatal(v, ok, e)
		}
		return nil
	})
	verifyHead(t, db)
}

func TestIndexMigrationCandidateAndConcurrentHead(t *testing.T) {
	fs := dst.New(28)
	db := openNamed(t, fs, "migration")
	s := secondarySchema(FieldString)
	seedIndexes(t, db, s, nil)
	d := secondaryDef(1, true, false)
	ctx := t.Context()
	type result struct {
		head Hash32
		err  error
	}
	results := make(chan result, 4)
	for range cap(results) {
		go func() {
			h, err := MigrateSchemaWithIndexes(ctx, db, "main", []Schema{s}, []IndexDefinition{d})
			results <- result{h, err}
		}()
	}
	head := Hash32{}
	for range cap(results) {
		r := <-results
		requireOK(t, r.err)
		if head != (Hash32{}) && head != r.head {
			t.Fatal(head, r.head)
		}
		head = r.head
	}
	fs.Hook = func(p string) error {
		if p == "mid-super" {
			return errors.New("interrupted")
		}
		return nil
	}
	candidate, err := PruneIndexes(ctx, db, "main", []IndexDefinition{d})
	wantErr(t, err, ErrCommitUnknown)
	if candidate == (Hash32{}) || candidate == head {
		t.Fatal("missing candidate", candidate)
	}
	fs.Hook = nil
}

func TestIndexFreeDeletedStagedTable(t *testing.T) {
	db := openNamed(t, dst.New(34), "replace")
	s := secondarySchema(FieldString)
	indexUpdate(t, db, "main", func(tx WriteTx) error {
		requireOK(t, tx.SetSchema(s))
		c, _ := tx.Table(1)
		requireOK(t, putIndexed(tx, "k", "temporary"))
		requireOK(t, c.Delete([]byte("k")))
		return tx.SetSchema(Schema{Version: 1})
	})
	verifyHead(t, db)
}

func TestIndexQueryValidatesTrailingOperand(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	s := secondarySchema(FieldString)
	s.Tables[0].Fields[0].Nullable = false
	s.Tables[0].Fields[1].Type = FieldString
	d := secondaryDef(1, true, false)
	d.Columns = append(d.Columns, IndexColumn{FieldID: 1})
	_, err := db.Update("main", func(tx WriteTx) error { return RegisterSchemaWithIndexes(tx, s, []IndexDefinition{d}) })
	requireOK(t, err)
	requireOK(t, db.View("main", func(snap Snapshot) error {
		for _, n := range []int{2, 2042} {
			first := string(bytes.Repeat([]byte{'x'}, n))
			for _, bad := range []any{25, string([]byte{255}), nil} {
				q := BindIndex[string](snap, &s.Tables[0], d, keyView).EQ(first).EQ(bad)
				count, queryErr := q.Count()
				_, ok, uniqueErr := GetByUniqueIndex[string](snap, &s.Tables[0], d, keyView, first, bad)
				var want error
				if bad != nil {
					want = ErrInvalidQuery
				}
				if !errors.Is(queryErr, want) || !errors.Is(uniqueErr, want) || count != 0 || ok {
					t.Fatal(n, bad, count, ok, queryErr, uniqueErr)
				}
			}
		}
		return nil
	}))
}

func TestUniqueViolationAfterNaNBackfill(t *testing.T) {
	db := openNamed(t, dst.New(21), "nan")
	s := secondarySchema(FieldFloat64)
	indexUpdate(t, db, "main", func(tx WriteTx) error {
		requireOK(t, tx.SetSchema(s))
		requireOK(t, putIndexed(tx, "first", math.NaN()))
		return putIndexed(tx, "second", math.Float64frombits(0xfff8000000000002))
	})
	defs := []IndexDefinition{secondaryDef(7, true, false)}
	_, err := db.Update("main", func(tx WriteTx) error { return EnsureIndexes(tx, defs) })
	requireOK(t, db.Close())
	checkUniqueViolation(t, err, 7, "second", "first")
}
