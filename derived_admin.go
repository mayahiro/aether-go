package aether

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/derived"
)

// DerivedIndexKeys identifies the persisted indexes for a commit, schema and definition.
func DerivedIndexKeys(head, schema Hash32, table uint32, d *SearchDefinition) (map[string]Hash32, error) {
	id := viewID{Commit: head, Schema: schema, Table: table, Kind: 'C'}
	out := map[string]Hash32{"columnar": Hash32(id.digest())}
	if d == nil {
		return out, nil
	}
	def, e := d.canonical()
	if e != nil || def.TableID != table {
		return nil, ErrInvalidSearchDefinition
	}
	for _, field := range def.IndexedFTS {
		id.Kind = 'F'
		binary.LittleEndian.PutUint16(id.Config[:], field)
		out[fmt.Sprintf("fts.%d", field)] = Hash32(id.digest())
	}
	if def.Vector != nil {
		id.Kind = 'V'
		raw, e := json.Marshal(def.Vector)
		if e != nil {
			return nil, e
		}
		id.Config = blake3.Sum256(raw)
		out["vector"] = Hash32(id.digest())
	}
	return out, nil
}

// RebuildDerived materializes selected derived indexes at a single commit.
func (db *DB) RebuildDerived(ctx context.Context, target QueryTarget, table uint32, kind string, d *SearchDefinition, model *StaticEmbedder) error {
	q, e := db.openQuery(ctx, target, table)
	if e != nil {
		return e
	}
	defer q.close()
	q.rebuild = true
	if kind != "columnar" && kind != "fts" && kind != "vector" && kind != "all" {
		return ErrInvalidQuery
	}
	var def SearchDefinition
	if kind != "columnar" {
		if d == nil {
			return ErrInvalidSearchDefinition
		}
		def, e = q.definition(d)
		if e != nil {
			return e
		}
		if kind == "fts" && len(def.IndexedFTS) == 0 || kind == "vector" && def.Vector == nil {
			return ErrInvalidSearchDefinition
		}
		if v := def.Vector; v != nil && v.AutoEmbedFromField != nil && (kind == "vector" || kind == "all") {
			if e = checkModel(v, model); e != nil {
				return e
			}
			q.models = map[string]*StaticEmbedder{v.ModelID: model}
		}
	}
	if db.analytics.sidecar() == nil {
		return errors.New("aether: derived file unavailable")
	}
	if kind == "columnar" || kind == "all" {
		if _, e = q.projection(); e != nil {
			return e
		}
	}
	if kind == "fts" || kind == "all" {
		for _, id := range def.IndexedFTS {
			if _, e = q.fullText(&FTSQuery{Field: id}, nil); e != nil {
				return e
			}
		}
	}
	if (kind == "vector" || kind == "all") && def.Vector != nil {
		p, e := q.vectorIndexPlan(def)
		if e != nil {
			return e
		}
		if _, e = q.vectorIndex(p); e != nil {
			return e
		}
	}
	return nil
}

// DerivedEntries returns a copy of the owned sidecar's persisted index keys
// mapped to their commit addresses. It returns an error if the sidecar is unavailable.
func (db *DB) DerivedEntries() (map[Hash32]Hash32, error) {
	a := &db.analytics
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := db.active(); err != nil {
		return nil, err
	}
	entries := a.disk.Entries()
	if entries == nil {
		return nil, errors.New("aether: owned derived file unavailable")
	}
	return entries, nil
}

// CleanDerived removes the owned sidecar when keys is nil, or only the supplied persisted keys.
// Whole-file cleanup also succeeds when the sidecar is already absent.
func (db *DB) CleanDerived(keys map[string]Hash32) error {
	db.writer.Lock()
	defer db.writer.Unlock()
	if _, e := db.active(); e != nil {
		return e
	}
	a := &db.analytics
	a.mu.Lock()
	defer a.mu.Unlock()
	if keys == nil {
		var err error
		if a.disk == nil {
			err = derived.RemoveExisting(a.fs, a.path, a.owner.file)
		} else {
			err = a.disk.Remove(a.owner.file)
		}
		if err != nil {
			return err
		}
		a.disk = nil
		a.opened = false
		clear(a.views)
		return nil
	}
	if a.disk == nil {
		return errors.New("aether: owned derived file unavailable")
	}
	remove := map[derived.Key]bool{}
	for _, k := range keys {
		remove[derived.Key(k)] = true
	}
	if e := a.disk.FilterEntries(func(k, _ derived.Key) bool { return !remove[k] }); e != nil {
		return e
	}
	for k := range a.views {
		if remove[k.digest()] {
			delete(a.views, k)
		}
	}
	return nil
}
