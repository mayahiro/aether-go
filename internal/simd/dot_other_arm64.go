//go:build !purego && !darwin && !linux

package simd

func dotProduct() bool { return false }
