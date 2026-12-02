//go:build !purego

package simd

import "syscall"

func dotProduct() bool {
	v, e := syscall.SysctlUint32("hw.optional.arm.FEAT_DotProd")
	return e == nil && v == 1
}
