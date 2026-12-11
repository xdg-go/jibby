// Copyright 2020 by David A. Golden. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package jibby

import (
	"encoding/binary"
	"math/bits"
)

// SWAR ("SIMD within a register") scanning tests eight input bytes per step
// by loading them as a little-endian uint64, so byte k of the input is bits
// 8k..8k+7.  Masks flag a byte by setting its high bit, so the first flagged
// byte is at index bits.TrailingZeros64(mask)/8.

const (
	swarOnes  = 0x0101010101010101
	swarHighs = 0x8080808080808080
	swarLows  = 0x7F7F7F7F7F7F7F7F
)

// stringSpecialMask flags bytes of x that end a string run: '"', '\\', or a
// control character below 0x20.  The lowest flag is exact.  A borrow out of a
// flagged byte may also flag bytes above it, so only the lowest flag is
// meaningful.
func stringSpecialMask(x uint64) uint64 {
	quote := x ^ (swarOnes * '"')
	backslash := x ^ (swarOnes * '\\')
	return ((quote-swarOnes)&^quote |
		(backslash-swarOnes)&^backslash |
		(x-swarOnes*0x20)&^x) & swarHighs
}

// nonZeroBytes flags the nonzero bytes of x.  Every flag is exact: adding
// 0x7F to a byte's low seven bits cannot carry into the next byte.
func nonZeroBytes(x uint64) uint64 {
	return ((x & swarLows) + swarLows | x) & swarHighs
}

// nonWhitespaceMask flags the bytes of x that are not JSON white space.
func nonWhitespaceMask(x uint64) uint64 {
	return nonZeroBytes(x^(swarOnes*' ')) &
		nonZeroBytes(x^(swarOnes*'\t')) &
		nonZeroBytes(x^(swarOnes*'\n')) &
		nonZeroBytes(x^(swarOnes*'\r'))
}

// scanStringRun returns the index of the first '"', '\\' or control
// character in buf at or after i, or len(buf) if there is none.
func scanStringRun(buf []byte, i int) int {
	for ; i+8 <= len(buf); i += 8 {
		if mask := stringSpecialMask(binary.LittleEndian.Uint64(buf[i:])); mask != 0 {
			return i + bits.TrailingZeros64(mask)/8
		}
	}
	for i < len(buf) && !stringSpecialByte[buf[i]] {
		i++
	}
	return i
}

// skipWhitespace returns the index of the first non-white-space byte in buf
// at or after i, or len(buf) if there is none.
func skipWhitespace(buf []byte, i int) int {
	for ; i+8 <= len(buf); i += 8 {
		if mask := nonWhitespaceMask(binary.LittleEndian.Uint64(buf[i:])); mask != 0 {
			return i + bits.TrailingZeros64(mask)/8
		}
	}
	for i < len(buf) && isWhitespace(buf[i]) {
		i++
	}
	return i
}

func isWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}
