package aether

import "iter"

// IndexRange is the terminal index scan returned by generated range builders.
type IndexRange[K ~string, V any] IndexQuery[K, V]

// IndexRows is an index scan with residual row conditions.
type IndexRows[K ~string, V any] IndexQuery[K, V]

// Filter adds typed predicates.
func (q IndexRange[K, V]) Filter(ps ...Predicate[V]) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).Filter(ps...))
}

// Where adds a row predicate.
func (q IndexRange[K, V]) Where(fn func(V) bool) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).Where(fn))
}

// Limit limits the number of matching results.
func (q IndexRange[K, V]) Limit(n int) IndexRange[K, V] {
	return IndexRange[K, V](IndexQuery[K, V](q).Limit(n))
}

// Desc reverses index order.
func (q IndexRange[K, V]) Desc() IndexRange[K, V] {
	return IndexRange[K, V](IndexQuery[K, V](q).Desc())
}

// After resumes beyond a copied cursor.
func (q IndexRange[K, V]) After(cursor []byte) IndexRange[K, V] {
	return IndexRange[K, V](IndexQuery[K, V](q).After(cursor))
}

// Iter streams checked rows.
func (q IndexRange[K, V]) Iter() iter.Seq2[V, error] { return IndexQuery[K, V](q).Iter() }

// IterWithCursor streams checked rows with owned cursors.
func (q IndexRange[K, V]) IterWithCursor() iter.Seq2[IndexRow[V], error] {
	return IndexQuery[K, V](q).IterWithCursor()
}

// Count counts the matching results.
func (q IndexRange[K, V]) Count() (uint64, error) { return IndexQuery[K, V](q).Count() }

// Keys streams keys without reading row data.
func (q IndexRange[K, V]) Keys() iter.Seq2[IndexEntry[K], error] { return IndexQuery[K, V](q).Keys() }

// Filter adds typed predicates.
func (q IndexRows[K, V]) Filter(ps ...Predicate[V]) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).Filter(ps...))
}

// Where adds a row predicate.
func (q IndexRows[K, V]) Where(fn func(V) bool) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).Where(fn))
}

// Limit limits the number of matching results.
func (q IndexRows[K, V]) Limit(n int) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).Limit(n))
}

// Desc reverses index order.
func (q IndexRows[K, V]) Desc() IndexRows[K, V] { return IndexRows[K, V](IndexQuery[K, V](q).Desc()) }

// After resumes beyond a copied cursor.
func (q IndexRows[K, V]) After(cursor []byte) IndexRows[K, V] {
	return IndexRows[K, V](IndexQuery[K, V](q).After(cursor))
}

// Iter streams checked rows.
func (q IndexRows[K, V]) Iter() iter.Seq2[V, error] { return IndexQuery[K, V](q).Iter() }

// IterWithCursor streams checked rows with owned cursors.
func (q IndexRows[K, V]) IterWithCursor() iter.Seq2[IndexRow[V], error] {
	return IndexQuery[K, V](q).IterWithCursor()
}

// Count counts the matching results.
func (q IndexRows[K, V]) Count() (uint64, error) { return IndexQuery[K, V](q).Count() }
