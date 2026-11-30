//go:build !darwin || aether_buffered

package storage

type writeMapping struct{}

func (writeMapping) flushMapped() error { return nil }
func (writeMapping) closeMapped() error { return nil }
