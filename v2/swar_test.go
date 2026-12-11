package jibby

import (
	"math/rand"
	"testing"
)

func naiveScanStringRun(buf []byte, i int) int {
	for i < len(buf) && !stringSpecialByte[buf[i]] {
		i++
	}
	return i
}

func naiveSkipWhitespace(buf []byte, i int) int {
	for i < len(buf) && isWhitespace(buf[i]) {
		i++
	}
	return i
}

func checkScanners(t *testing.T, buf []byte) {
	t.Helper()
	for start := 0; start <= len(buf); start++ {
		if got, want := scanStringRun(buf, start), naiveScanStringRun(buf, start); got != want {
			t.Fatalf("scanStringRun(%q, %d) = %d, want %d", buf, start, got, want)
		}
		if got, want := skipWhitespace(buf, start), naiveSkipWhitespace(buf, start); got != want {
			t.Fatalf("skipWhitespace(%q, %d) = %d, want %d", buf, start, got, want)
		}
	}
}

// TestSWARScanners places every byte value at every position of buffers
// filled with ordinary, white space and high-bit bytes.
func TestSWARScanners(t *testing.T) {
	for _, filler := range []byte{'a', ' ', '\t', 0xC3, 0x80, 0xFF, 0x1F, 0x21} {
		for pos := 0; pos < 20; pos++ {
			for b := 0; b < 256; b++ {
				buf := make([]byte, 20)
				for i := range buf {
					buf[i] = filler
				}
				buf[pos] = byte(b)
				checkScanners(t, buf)
			}
		}
	}
}

// TestSWARScannersRandom uses short random buffers drawn from an alphabet
// weighted toward the bytes the scanners test and their neighbors.
func TestSWARScannersRandom(t *testing.T) {
	alphabet := []byte{' ', '\t', '\n', '\r', '"', '\\', 0x00, 0x01, 0x1F, 0x20, 0x21, 0x23, 0x5B, 0x5D, 0x7F, 0x80, 0xA0, 0xC3, 0xFF, 'a', 'z'}
	r := rand.New(rand.NewSource(1))
	for n := 0; n < 20000; n++ {
		buf := make([]byte, r.Intn(40))
		for i := range buf {
			buf[i] = alphabet[r.Intn(len(alphabet))]
		}
		checkScanners(t, buf)
	}
}
