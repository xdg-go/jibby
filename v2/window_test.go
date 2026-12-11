// Copyright 2020 by David A. Golden. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package jibby

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"testing"
)

// TestWindowMatchesBufio applies random sequences of readByte, unreadByte,
// peek and discard to a decoder window and the same calls to a bufio.Reader,
// and checks that the results and the final reader position match.  Small
// reads and a small buffer make most calls cross the end of the window,
// which ordinary decoding rarely does.
func TestWindowMatchesBufio(t *testing.T) {
	const bufSize = 16 // bufio's minimum
	input := make([]byte, 200)
	for i := range input {
		input[i] = byte('a' + i%26)
	}
	rng := rand.New(rand.NewSource(1))

	for range 500 {
		chunk := 1 + rng.Intn(bufSize)
		d := &Decoder{json: bufio.NewReaderSize(&chunkedReader{bytes.NewReader(input), chunk}, bufSize)}
		d.refreshWindow()
		ref := bufio.NewReaderSize(&chunkedReader{bytes.NewReader(input), chunk}, bufSize)

		var ops []string
		var readFailed bool
		for len(ops) < 100 {
			var got, want string
			op := rng.Intn(4)
			if op == 1 && readFailed {
				// The documented exception to matching bufio.
				op = 0
			}
			readFailed = false
			switch op {
			case 0:
				ops = append(ops, "readByte")
				ch, err := d.readByte()
				got = fmt.Sprint(ch, err)
				want = fmt.Sprint(ref.ReadByte())
				readFailed = err != nil
			case 1:
				ops = append(ops, "unreadByte")
				got = fmt.Sprint(d.unreadByte())
				want = fmt.Sprint(ref.UnreadByte())
			case 2:
				n := 1 + rng.Intn(bufSize)
				ops = append(ops, fmt.Sprintf("peek(%d)", n))
				b, err := d.peek(n)
				got = fmt.Sprintf("%q %v", b, err)
				b, err = ref.Peek(n)
				want = fmt.Sprintf("%q %v", b, err)
			case 3:
				n := 1 + rng.Intn(2*bufSize)
				ops = append(ops, fmt.Sprintf("discard(%d)", n))
				got = fmt.Sprint(d.discard(n))
				want = fmt.Sprint(ref.Discard(n))
			}
			if got != want {
				t.Fatalf("chunk %d, after %v: got %s; bufio gave %s", chunk, ops, got, want)
			}
		}

		d.syncWindow()
		rest, _ := io.ReadAll(d.json)
		refRest, _ := io.ReadAll(ref)
		if !bytes.Equal(rest, refRest) {
			t.Fatalf("chunk %d, after %v: reader holds %q; bufio holds %q", chunk, ops, rest, refRest)
		}
	}
}
