package codegen

import (
	"encoding/json"
	"fmt"
	"slices"

	a "github.com/mayahiro/aether-go"
)

type IndexField struct {
	ID   uint16 `json:"id"`
	Desc bool   `json:"desc"`
}
type Index struct {
	TableID uint32       `json:"table_id"`
	IndexID uint16       `json:"index_id"`
	Unique  bool         `json:"unique"`
	Fields  []IndexField `json:"fields"`
}
type inputIndex struct {
	ID     uint16       `json:"id"`
	Name   string       `json:"name"`
	GoName string       `json:"go_name,omitempty"`
	Unique bool         `json:"unique"`
	Fields []IndexField `json:"fields"`
}

func indexShape(raw map[string]json.RawMessage, required ...string) error {
	for _, k := range required {
		if raw[k] == nil {
			return fmt.Errorf("missing index attribute %q", k)
		}
	}
	var cols []map[string]json.RawMessage
	if err := json.Unmarshal(raw["fields"], &cols); err != nil {
		return err
	}
	for _, c := range cols {
		if c["id"] == nil {
			return fmt.Errorf("missing index column id")
		}
	}
	return nil
}
func (d Index) valid(n int) bool {
	if d.TableID == 0 || d.IndexID == 0 || len(d.Fields) == 0 || len(d.Fields) > a.MaxIndexColumns {
		return false
	}
	for i, c := range d.Fields {
		if int(c.ID) >= n {
			return false
		}
		for _, prev := range d.Fields[:i] {
			if prev.ID == c.ID {
				return false
			}
		}
	}
	return true
}
func parseIndexes(ir *IR, t inputTable, n *Names) error {
	slices.SortFunc(t.Indexes, func(a, b inputIndex) int { return int(a.ID) - int(b.ID) })
	seen := map[string]bool{}
	for i, d := range t.Indexes {
		def := Index{t.ID, d.ID, d.Unique, d.Fields}
		if !def.valid(len(t.Fields)) || d.Name == "" || seen[d.Name] || i > 0 && t.Indexes[i-1].ID == d.ID {
			return a.ErrInvalidIndex
		}
		seen[d.Name] = true
		name, err := exported(d.Name, d.GoName)
		if err != nil {
			return err
		}
		ir.Indexes = append(ir.Indexes, def)
		n.Indexes = append(n.Indexes, name)
	}
	return nil
}
func compareIndex(a, b Index) int {
	if c := cmpID(a.TableID, b.TableID); c != 0 {
		return c
	}
	return int(a.IndexID) - int(b.IndexID)
}
func reconcileIndexes(l *Lock, ir IR, prev, s *a.Schema) error {
	active := map[[2]uint32]Index{}
	retired := map[[2]uint32]bool{}
	for group, list := range [][]Index{l.Indexes, l.RetiredIndexes} {
		for i, d := range list {
			id := [2]uint32{d.TableID, uint32(d.IndexID)}
			table := prev.Table(d.TableID)
			if table == nil || !d.valid(len(table.Fields)) || i > 0 && compareIndex(list[i-1], d) >= 0 {
				return a.ErrInvalidIndex
			}
			if group == 0 {
				active[id] = d
			} else {
				if _, ok := active[id]; ok {
					return a.ErrInvalidIndex
				}
				retired[id] = true
			}
		}
	}
	for _, d := range ir.Indexes {
		id := [2]uint32{d.TableID, uint32(d.IndexID)}
		if retired[id] {
			return fmt.Errorf("retired index %d/%d: %w", d.TableID, d.IndexID, a.ErrIncompatibleIndex)
		}
		if old, ok := active[id]; ok {
			if old.Unique != d.Unique || !slices.Equal(old.Fields, d.Fields) {
				return a.ErrIncompatibleIndex
			}
			delete(active, id)
		} else {
			for _, c := range d.Fields {
				if s.Table(d.TableID).Fields[c.ID].Deprecated {
					return fmt.Errorf("new index refers to deprecated field %d: %w", c.ID, a.ErrInvalidIndex)
				}
			}
		}
	}
	for _, d := range active {
		l.RetiredIndexes = append(l.RetiredIndexes, d)
	}
	slices.SortFunc(l.RetiredIndexes, compareIndex)
	l.Indexes = ir.Indexes
	if len(l.RetiredIndexes) > 0 && len(ir.Indexes) == 0 {
		seen := map[string]bool{"PruneIndexes": true}
		for _, n := range ir.GoNames {
			if err := checkNames(n, seen); err != nil {
				return err
			}
		}
	}
	return nil
}
func indexedNames(n Names, defs []Index) []string {
	var ids []string
	i := 0
	for _, d := range defs {
		if d.TableID != n.TableID {
			continue
		}
		name := n.Indexes[i]
		i++
		p := n.Plural + "By" + name
		ids = append(ids, p, p+"Tx")
		if d.Unique {
			g := "Get" + n.Table + "By" + name
			ids = append(ids, g, g+"Tx")
		}
		for j := range d.Fields {
			ids = append(ids, fmt.Sprintf("%sColumn%d", p, j+1))
		}
	}
	return ids
}
