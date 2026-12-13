package aether

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/derived"
	"github.com/mayahiro/aether-go/internal/query"
	"github.com/mayahiro/aether-go/internal/simd"
	"github.com/mayahiro/aether-go/internal/storage"
	vectors "github.com/mayahiro/aether-go/internal/vector"
)

var (
	// ErrInvalidQuery identifies an invalid target, condition, measure, ranking or weight.
	ErrInvalidQuery = query.ErrInvalid
	// ErrInvalidSearchDefinition identifies a malformed or inapplicable search definition.
	ErrInvalidSearchDefinition = errors.New("aether: invalid search definition")
	// ErrInvalidVector identifies invalid dimensions, values or cosine directions.
	ErrInvalidVector = simd.ErrInvalid
	// ErrInvalidModel identifies an invalid AEMB model.
	ErrInvalidModel = vectors.ErrModel
	// ErrModelNotFound indicates that the named embedding model is unavailable.
	ErrModelNotFound = errors.New("aether: embedding model not found")
	// ErrModelMismatch indicates that a model has an unexpected digest or dimension.
	ErrModelMismatch = errors.New("aether: embedding model mismatch")
	// ErrAggregateOverflow indicates that an exact result exceeds its return type.
	ErrAggregateOverflow = columnar.ErrOverflow
)

// DerivedFS supplies exclusive sidecar creation, existing-file ownership and atomic replacement.
type DerivedFS = derived.FS

// DerivedIdentity identifies an owned file, its parent directory and hard links.
type DerivedIdentity = storage.DerivedIdentity

// FileIdentity holds a filesystem device and object number.
type FileIdentity = storage.FileIdentity

// QueryTarget selects exactly one branch name or nonzero commit.
type QueryTarget struct {
	Branch string
	Commit Hash32
}

// VectorDefinition selects one direct bytes field or one string field and named model.
// ModelHash is the lowercase hexadecimal BLAKE3 digest of the entire AEMB file.
type VectorDefinition struct {
	Field              *uint16 `json:"field,omitempty"`
	AutoEmbedFromField *uint16 `json:"auto_embed_from_field,omitempty"`
	Dimension          int     `json:"dimension"`
	Metric             string  `json:"metric"`
	ModelID            string  `json:"model_id,omitempty"`
	ModelHash          string  `json:"model_hash,omitempty"`
}

// SearchDefinition configures one table. JSON uses version one and sorted field IDs.
type SearchDefinition struct {
	Version    uint32            `json:"version"`
	TableID    uint32            `json:"table_id"`
	IndexedFTS []uint16          `json:"indexed_fts"`
	Vector     *VectorDefinition `json:"vector,omitempty"`
}

func (d SearchDefinition) canonical() (SearchDefinition, error) {
	if d.Version == 0 {
		d.Version = 1
	}
	if d.Version != 1 || d.TableID == 0 {
		return d, ErrInvalidSearchDefinition
	}
	d.IndexedFTS = append([]uint16{}, d.IndexedFTS...)
	slices.Sort(d.IndexedFTS)
	if len(slices.Compact(slices.Clone(d.IndexedFTS))) != len(d.IndexedFTS) {
		return d, ErrInvalidSearchDefinition
	}
	if d.Vector != nil {
		v := *d.Vector
		d.Vector = &v
		if (v.Field == nil) == (v.AutoEmbedFromField == nil) || v.Dimension <= 0 || uint64(v.Dimension) > math.MaxUint32 || v.Metric != simd.Dot && v.Metric != simd.L2 && v.Metric != simd.Cosine {
			return d, ErrInvalidSearchDefinition
		}
		if v.Field != nil {
			id := *v.Field
			v.Field = &id
			if v.ModelID != "" || v.ModelHash != "" {
				return d, ErrInvalidSearchDefinition
			}
		} else {
			id := *v.AutoEmbedFromField
			v.AutoEmbedFromField = &id
			b, e := hex.DecodeString(v.ModelHash)
			if v.ModelID == "" || !utf8.ValidString(v.ModelID) || e != nil || len(b) != 32 || hex.EncodeToString(b) != v.ModelHash {
				return d, ErrInvalidSearchDefinition
			}
		}
	}
	return d, nil
}

type definitionJSON SearchDefinition

// MarshalJSON returns a compact versioned UTF-8 search definition.
func (d SearchDefinition) MarshalJSON() ([]byte, error) {
	c, e := d.canonical()
	if e != nil {
		return nil, e
	}
	return json.Marshal(definitionJSON(c))
}

// UnmarshalJSON validates the version, fields and vector settings before assignment.
func (d *SearchDefinition) UnmarshalJSON(p []byte) error {
	var v definitionJSON
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	if !json.Valid(p) || !utf8.Valid(p) || dec.Decode(&v) != nil || v.Version != 1 {
		return ErrInvalidSearchDefinition
	}
	c, e := SearchDefinition(v).canonical()
	if e == nil {
		*d = c
	}
	return e
}

// StaticEmbedder is an immutable AEMB v1 model suitable for concurrent queries.
type StaticEmbedder struct{ model *vectors.Model }

// NewStaticEmbedder verifies a complete model and owns its vocabulary and weights.
func NewStaticEmbedder(data []byte) (*StaticEmbedder, error) {
	m, e := vectors.Parse(data)
	if e != nil {
		return nil, e
	}
	return &StaticEmbedder{m}, nil
}

// Hash returns the BLAKE3 digest of the model file.
func (m *StaticEmbedder) Hash() Hash32 {
	if m == nil || m.model == nil {
		return Hash32{}
	}
	return Hash32(m.model.Hash())
}

// Dimension returns the number of output components.
func (m *StaticEmbedder) Dimension() int {
	if m == nil || m.model == nil {
		return 0
	}
	return m.model.Dimension()
}

// Embed returns an owned unit vector, or nil when no direction can be computed.
func (m *StaticEmbedder) Embed(text string) []float32 {
	if m == nil || m.model == nil {
		return nil
	}
	return m.model.Embed(text)
}

// EncodeVector returns owned little-endian binary32 bytes for a direct vector column.
func EncodeVector(values []float32, dimension int, metric string) ([]byte, error) {
	if metric != simd.Dot && metric != simd.Cosine && metric != simd.L2 {
		return nil, ErrInvalidVector
	}
	return vectors.Bytes(values, dimension, metric)
}

// RegisterSearchDefinition installs a definition and optionally its named model.
// Register again after reopening, or supply Options.SearchDefinitions and Options.Models.
func (db *DB) RegisterSearchDefinition(d SearchDefinition, models ...*StaticEmbedder) error {
	c, e := d.canonical()
	if e != nil {
		return e
	}
	if len(models) > 1 || len(models) == 1 && (c.Vector == nil || c.Vector.AutoEmbedFromField == nil) {
		return ErrInvalidSearchDefinition
	}
	if len(models) == 1 {
		if e = checkModel(c.Vector, models[0]); e != nil {
			return e
		}
	}
	a := &db.analytics
	a.mu.Lock()
	defer a.mu.Unlock()
	if db.closing.Load() {
		return ErrClosed
	}
	a.defs[c.TableID] = c
	if len(models) == 1 {
		a.models[c.Vector.ModelID] = models[0]
	}
	return nil
}
func checkModel(v *VectorDefinition, m *StaticEmbedder) error {
	if m == nil {
		return ErrModelNotFound
	}
	if m.model == nil {
		return ErrInvalidModel
	}
	h := m.Hash()
	if m.Dimension() != v.Dimension || hex.EncodeToString(h[:]) != v.ModelHash {
		return ErrModelMismatch
	}
	return nil
}

// Condition selects a field using =, <, <=, >, >=, between, in, or is null.
type Condition = query.Condition

// Measure requests count(*), count, min, max, sum, or avg.
type Measure = query.Measure

// AggregateQuery applies all conditions before grouping and computing its measures.
type AggregateQuery struct {
	Where    []Condition
	GroupBy  []uint16
	Measures []Measure
}

// AggregateRow owns its grouping keys and values in query order.
type AggregateRow = query.AggregateRow

// AggregateResult identifies the evaluated commit and owns the resulting groups.
type AggregateResult struct {
	Commit Hash32
	Rows   []AggregateRow
}

// FTSQuery searches one indexed string field using and (default), or, or phrase mode.
type FTSQuery struct {
	Field      uint16
	Text, Mode string
	K          int
	Where      []Condition
	Definition *SearchDefinition
}

// VectorQuery searches by explicit vector or model input. Exact requests an exhaustive ranking.
type VectorQuery struct {
	Vector     []float32
	Text       string
	K          int
	Exact      bool
	Where      []Condition
	Definition *SearchDefinition
}

// HybridQuery configures two rank lists. K and Window apply to both nested requests.
// Conditions from active clauses apply to both lists. Explicit definitions must agree.
// A nil weight pair gives each list weight one. At least one weight must be
// positive and each nonzero weight must be in [1e-100, 1e100].
type HybridQuery struct {
	FTS        *FTSQuery
	Vector     *VectorQuery
	K, Window  int
	RequireFTS bool
	Fusion     string
	Weights    *[2]float64
	Where      []Condition
	Definition *SearchDefinition
}

// SearchHit owns a complete primary key and its BM25 score, metric value or fused score.
type SearchHit struct {
	Key   []byte
	Score float64
}

// SearchResult identifies the single evaluated commit and the ranked hits.
type SearchResult struct {
	Commit Hash32
	Hits   []SearchHit
}

// ProjectColumnar builds or loads a complete projection and returns its commit.
func (db *DB) ProjectColumnar(ctx context.Context, target QueryTarget, tableID uint32) (Hash32, error) {
	q, e := db.openQuery(ctx, target, tableID)
	if e != nil {
		return Hash32{}, e
	}
	defer q.close()
	_, e = q.projection()
	if e != nil {
		return Hash32{}, e
	}
	return q.s.head, nil
}
