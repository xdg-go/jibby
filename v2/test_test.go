// Copyright 2020 by David A. Golden. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package jibby

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"io"
	"io/ioutil"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type unmarshalTestCase struct {
	label  string
	input  string
	output string
	errStr string
}

func testWithUnmarshal(t *testing.T, cases []unmarshalTestCase, extJSON bool) {
	t.Helper()

	for _, c := range cases {
		c := c
		t.Run(c.label, func(t *testing.T) {
			t.Parallel()

			var err error
			buf := make([]byte, 0, 256)
			if extJSON {
				buf, err = UnmarshalExtJSON([]byte(c.input), buf)
			} else {
				buf, err = Unmarshal([]byte(c.input), buf)
			}
			checkChunkedDecode(t, []byte(c.input), extJSON, 200, buf, err)
			if c.errStr != "" {
				var got string
				if err != nil {
					got = err.Error()
					t.Log(got)
				}
				if !strings.Contains(got, c.errStr) {
					t.Errorf("expected error with '%s', but got %v", c.errStr, got)
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				} else {
					c.output = strings.ToLower(c.output)
					expect, err := hex.DecodeString(c.output)
					if err != nil {
						t.Fatalf("error decoding test output: %v", err)
					}
					if !bytes.Equal(expect, buf) {
						t.Fatalf("Unmarshal doesn't match expected:\nGot:    %v\nExpect: %v", hex.EncodeToString(buf), c.output)
					}

				}
			}
		})
	}
}

func getTestFiles(t *testing.T, dir, prefix, suffix string) []string {
	files, err := ioutil.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	keep := make([]string, 0)
	for _, file := range files {
		name := file.Name()
		if prefix != "" {
			if !strings.HasPrefix(name, prefix) {
				continue
			}
		}
		if suffix != "" {
			if !strings.HasSuffix(name, suffix) {
				continue
			}
		}
		keep = append(keep, name)
	}

	return keep
}

// convertWithJibby decodes the first Extended JSON document of input.  It
// also checks that small reads give the same result.
func convertWithJibby(t *testing.T, input []byte) ([]byte, error) {
	t.Helper()
	got, err := decodeFirst(bytes.NewReader(input), true, 1000)
	checkChunkedDecode(t, input, true, 1000, got, err)
	return got, err
}

// decodeFirst decodes the first document read from r.
func decodeFirst(r io.Reader, extJSON bool, maxDepth int) ([]byte, error) {
	jib, err := NewDecoder(bufio.NewReader(r))
	if err != nil {
		return nil, err
	}
	jib.ExtJSON(extJSON)
	jib.MaxDepth(maxDepth)
	return jib.Decode(make([]byte, 0, 256))
}

// chunkedReader returns at most size bytes per Read.
type chunkedReader struct {
	r    io.Reader
	size int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if len(p) > c.size {
		p = p[:c.size]
	}
	return c.r.Read(p)
}

// Most tests buffer the whole input, so a value never straddles the end of
// the decoder's input window.  Reading in small, odd-sized chunks forces the
// window's refill paths and splits strings, escapes and numbers across
// refills.
var readChunkSizes = []int{1, 7, 61}

// checkChunkedDecode fails t unless decoding input in small reads gives
// wantOut and wantErr, the result of decoding it from a single buffer.
func checkChunkedDecode(t *testing.T, input []byte, extJSON bool, maxDepth int, wantOut []byte, wantErr error) {
	t.Helper()
	for _, size := range readChunkSizes {
		got, err := decodeFirst(&chunkedReader{bytes.NewReader(input), size}, extJSON, maxDepth)
		if errString(err) != errString(wantErr) {
			t.Errorf("%d-byte reads: got error %q; single buffer gave %q", size, errString(err), errString(wantErr))
		} else if !bytes.Equal(got, wantOut) {
			t.Errorf("%d-byte reads: got %x; single buffer gave %x", size, got, wantOut)
		}
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func convertWithGoDriver(input []byte) ([]byte, error) {
	var got bson.Raw
	err := bson.UnmarshalExtJSON(input, false, &got)
	return got, err
}

// objectify takes non-object top level value (e.g. `[ 42 ]`) and turns it into
// an object (e.g. `{ "a": [ 42 ] }`), as jibby only converts objects at the top
// level.  A BOM and leading white space is preserved.
func objectify(input []byte) []byte {
	// Skip over BOM and leading spaces
	i := bomLength(input)
	for i < len(input) {
		if input[i] != ' ' {
			break
		}
		i++
	}
	if input[i] != '{' {
		object := make([]byte, 0)
		object = append(object, input[0:i]...)
		object = append(object, []byte(`{"a":`)...)
		object = append(object, input[i:]...)
		object = append(object, '}')
		return object
	}
	return input
}

func bomLength(input []byte) int {
	if len(input) < 2 {
		return 0
	}
	if bytes.Equal(input[0:2], utf16BEBOM) || bytes.Equal(input[0:2], utf16LEBOM) {
		return 2
	}
	if len(input) < 3 {
		return 0
	}
	if bytes.Equal(input[0:3], utf8BOM) {
		return 3
	}
	if len(input) < 4 {
		return 0
	}
	if bytes.Equal(input[0:4], utf32BEBOM) || bytes.Equal(input[0:4], utf32LEBOM) {
		return 4
	}
	return 0
}
