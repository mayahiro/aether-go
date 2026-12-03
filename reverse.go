package aether

import (
	"bytes"
	"iter"
)

// ReverseScanner supplies native descending iteration over [start,end).
type ReverseScanner interface {
	ReverseScan(start, end []byte, yield func(Entry) bool) error
}

// ReverseScan visits [start,end) in descending byte order. Nil bounds are open.
// Readers without ReverseScanner are buffered with owned copies of their entries.
func ReverseScan(r Reader, start, end []byte, yield func(Entry) bool) error {
	if rr, ok := r.(ReverseScanner); ok {
		return rr.ReverseScan(start, end, yield)
	}
	var rows []Entry
	err := r.Scan(start, end, func(e Entry) bool {
		rows = append(rows, Entry{bytes.Clone(e.Key), bytes.Clone(e.Value)})
		return true
	})
	if err != nil {
		return err
	}
	for i := len(rows) - 1; i >= 0; i-- {
		if !yield(rows[i]) {
			break
		}
	}
	return nil
}

// ReverseScanSeq yields descending entries and at most one terminal error.
func ReverseScanSeq(r Reader, start, end []byte) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		stopped := false
		err := ReverseScan(r, start, end, func(e Entry) bool { stopped = !yield(e, nil); return !stopped })
		if err != nil && !stopped {
			yield(Entry{}, err)
		}
	}
}
