//go:build !unix || aether_buffered

package storage

import (
	"io"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type bufferMapping []byte

func (m bufferMapping) Bytes() []byte { return m }
func (m bufferMapping) Close() error  { return nil }
func (f *osFile) MapReadOnly(n int64) (Mapping, error) {
	if n <= 0 || int64(int(n)) != n {
		return nil, chunk.ErrCorrupt
	}
	p := make([]byte, int(n))
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, n), p); err != nil {
		return nil, err
	}
	return bufferMapping(p), nil
}
