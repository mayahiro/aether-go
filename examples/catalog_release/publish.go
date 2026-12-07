package catalogrelease

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	a "github.com/mayahiro/aether-go"
)

const manifestName = "releases/manifest.json"
const dbFile = "catalog.aether"

// Manifest pins every file in a release to an exact object generation.
type Manifest struct {
	Commit          string `json:"commit"`
	DBObject        string `json:"db_object"`
	DBGeneration    string `json:"db_generation"`
	IndexObject     string `json:"index_object,omitempty"`
	IndexGeneration string `json:"index_generation,omitempty"`
}

func (m Manifest) validate() error {
	h, err := a.ParseHash32(m.Commit)
	if err != nil || h == (a.Hash32{}) || h.String() != m.Commit || m.DBObject != "releases/"+m.Commit+".aether" || !generationOK(m.DBGeneration) {
		return errors.New("invalid release manifest")
	}
	if (m.IndexObject != "" || m.IndexGeneration != "") && (m.IndexObject != m.DBObject+".cidx" || !generationOK(m.IndexGeneration)) {
		return errors.New("invalid release index")
	}
	return nil
}

// Item owns the catalog key, unique SKU and arbitrary product data.
type Item struct {
	Key, SKU string
	Data     []byte
}

var catalogSchema = a.Schema{Version: 1, Tables: []a.TableSchema{{TableID: 1, Name: "Product", Fields: []a.FieldSchema{{Name: "sku", Type: a.FieldString}, {FieldID: 1, Name: "data", Type: a.FieldBytes}}}}}
var skuIndex = a.IndexDefinition{TableID: 1, IndexID: 1, Unique: true, Columns: []a.IndexColumn{{FieldID: 0}}}

func updateItems(tx a.WriteTx, items []Item) error {
	if err := a.RegisterSchemaWithIndexes(tx, catalogSchema, []a.IndexDefinition{skuIndex}); err != nil {
		return err
	}
	c, err := tx.Table(1)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := c.Delete([]byte(item.Key)); err != nil {
			return err
		}
	}
	for _, item := range items {
		err := c.Put([]byte(item.Key), a.RecordBuilder{Values: []any{item.SKU, item.Data}})
		var conflict *a.UniqueViolationError
		if errors.As(err, &conflict) {
			return fmt.Errorf("catalog SKU already assigned (index %d): %w", conflict.IndexID, err)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Publish pulls the latest catalog, applies replacements and publishes a matching snapshot.
// A manifest precondition failure leaves the newer publication visible.
func (s *GCS) Publish(ctx context.Context, db *a.DB, remote a.Remote, workDir string, items []Item) (Manifest, error) {
	var m Manifest
	expected, err := s.stat(ctx, manifestName)
	if errors.Is(err, status(404)) {
		expected = "0"
	} else if err != nil {
		return m, err
	}
	if _, err = db.Pull(ctx, remote, "main", a.SyncOptions{}); err != nil && !errors.Is(err, a.ErrBranchNotFound) {
		return m, err
	}
	if _, err = db.Update("main", func(tx a.WriteTx) error { return updateItems(tx, items) }); err != nil {
		return m, err
	}
	res, err := db.Push(ctx, remote, "main", a.SyncOptions{})
	if err != nil {
		return m, err
	}
	if res.Remote.Commit == nil || *res.Remote.Commit != res.LocalHead {
		return m, errors.New("push did not confirm the catalog head")
	}
	dir, err := os.MkdirTemp(workDir, "publish-")
	if err != nil {
		return m, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, dbFile)
	_, err = db.ExportSnapshot(ctx, path, a.SnapshotExportOptions{Branches: []string{"main"}, Policy: a.RetentionPolicy{KeepLastCommits: 1}, WriteChunkIndex: true})
	if err != nil {
		return m, err
	}
	ro, err := a.OpenReadOnlyContext(ctx, path)
	if err != nil {
		return m, err
	}
	head, err := ro.Head("main")
	if err = errors.Join(err, ro.Close()); err != nil {
		return m, err
	}
	if head != *res.Remote.Commit {
		return m, errors.New("exported catalog head changed after push")
	}
	m.Commit = head.String()
	m.DBObject = "releases/" + m.Commit + ".aether"
	m.IndexObject = m.DBObject + ".cidx"
	putFile := func(name, path string) (string, error) {
		f, err := os.Open(path)
		if err != nil {
			return "", err
		}
		defer f.Close()
		return s.immutable(ctx, name, f)
	}
	m.DBGeneration, err = putFile(m.DBObject, path)
	if err != nil {
		return Manifest{}, err
	}
	m.IndexGeneration, err = putFile(m.IndexObject, path+".cidx")
	if err != nil {
		return Manifest{}, err
	}
	p, err := json.Marshal(m)
	if err != nil {
		return Manifest{}, err
	}
	if _, err = s.put(ctx, manifestName, expected, "application/json", bytes.NewReader(p)); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func (s *GCS) manifest(ctx context.Context) (Manifest, error) {
	var m Manifest
	gen, err := s.stat(ctx, manifestName)
	if err != nil {
		return m, err
	}
	r, err := s.open(ctx, manifestName, gen)
	if err != nil {
		return m, err
	}
	defer r.Close()
	p, err := smallBody(r)
	if err != nil {
		return m, err
	}
	if err = json.Unmarshal(p, &m); err != nil {
		return m, err
	}
	return m, m.validate()
}

func saveFile(path string, r io.Reader) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	return errors.Join(err, f.Close())
}

func (s *GCS) download(ctx context.Context, dir string) (Manifest, error) {
	m, err := s.manifest(ctx)
	if err != nil {
		return m, err
	}
	file := func(name, gen, path string) error {
		r, err := s.open(ctx, name, gen)
		if err != nil {
			return err
		}
		defer r.Close()
		return saveFile(path, r)
	}
	path := filepath.Join(dir, dbFile)
	if err = file(m.DBObject, m.DBGeneration, path); err != nil {
		return m, err
	}
	if m.IndexObject != "" {
		err = file(m.IndexObject, m.IndexGeneration, path+".cidx")
	}
	return m, err
}

func owned(key []byte, row a.RecordView) (Item, error) {
	sku, _, err := row.String(0)
	if err != nil {
		return Item{}, err
	}
	data, _, err := row.Bytes(1)
	if err != nil {
		return Item{}, err
	}
	return Item{string(key), strings.Clone(sku), bytes.Clone(data)}, nil
}
