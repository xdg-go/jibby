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
	"path/filepath"
	"strings"
	"testing"
)

const JSONTestSuite = "testdata/JSONTestSuite/test_parsing"
const JibbyTestSuite = "testdata/jibbytests"

// TestJSONTestSuite_Passing tests the seriot.ch corpus for
// cases that must pass.
func TestJSONTestSuite_Passing(t *testing.T) {
	t.Helper()
	t.Parallel()
	files := getTestFiles(t, JSONTestSuite, "y", ".json")
	for _, f := range files {
		path := filepath.Join(JSONTestSuite, f)
		t.Run(f, func(t *testing.T) {
			t.Parallel()
			testPassingConversion(t, path, nil)
		})
	}
}

// TestJibbyTestSuite_Passing tests a local corpus in the
// same format as the seriot.ch corpus that must pass.
func TestJibbyTestSuite_Passing(t *testing.T) {
	t.Helper()
	t.Parallel()
	files := getTestFiles(t, JibbyTestSuite, "y", ".json")
	for _, f := range files {
		path := filepath.Join(JibbyTestSuite, f)
		t.Run(f, func(t *testing.T) {
			t.Parallel()
			testPassingConversion(t, path, nil)
		})
	}
}

// For implementation defined behavior: these errors are allowed as we don't
// support the related features.
var allowedErrors = []string{
	ErrUnsupportedBOM.Error(),
	"value out of range", // large ints/floats
}

// We assume valid UTF-8; these files test handling invalid strings,
// so we skip these files.
var unsupportedTests = map[string]bool{
	"i_string_UTF-8_invalid_sequence.json":         true,
	"i_string_UTF8_surrogate_U+D800.json":          true,
	"i_string_invalid_utf-8.json":                  true,
	"i_string_iso_latin_1.json":                    true,
	"i_string_lone_utf8_continuation_byte.json":    true,
	"i_string_not_in_unicode_range.json":           true,
	"i_string_overlong_sequence_2_bytes.json":      true,
	"i_string_overlong_sequence_6_bytes.json":      true,
	"i_string_overlong_sequence_6_bytes_null.json": true,
	"i_string_truncated-utf-8.json":                true,
	"i_string_utf16BE_no_BOM.json":                 true,
	"i_string_utf16LE_no_BOM.json":                 true,
}

// TestJSONTestSuite_Passing tests the seriot.ch corpus for cases that are
// implementation defined.  Variables above define exclusions.
func TestJSONTestSuite_ImplDefined(t *testing.T) {
	t.Helper()
	t.Parallel()

	files := getTestFiles(t, JSONTestSuite, "i", ".json")
	for _, f := range files {
		if unsupportedTests[f] {
			continue
		}
		path := filepath.Join(JSONTestSuite, f)
		t.Run(f, func(t *testing.T) {
			t.Parallel()
			testPassingConversion(t, path, allowedErrors)
		})
	}
}

// GODRIVER-1947: The MongoDB Go driver doesn't properly handle surrogate pairs
// yet, so we allow different results for these.
var godriver1947 = map[string]bool{
	"y_string_unicode_U+1FFFE_nonchar.json":                  true,
	"y_string_unicode_U+10FFFE_nonchar.json":                 true,
	"y_string_surrogates_U+1D11E_MUSICAL_SYMBOL_G_CLEF.json": true,
	"y_string_last_surrogates_1_and_2.json":                  true,
	"y_string_accepted_surrogate_pair.json":                  true,
	"y_string_accepted_surrogate_pairs.json":                 true,
	"i_string_inverted_surrogates_U+1D11E.json":              true,
	"i_string_incomplete_surrogates_escape_valid.json":       true,
}

func testPassingConversion(t *testing.T, f string, allowedErrStrings []string) {
	t.Helper()
	text, err := ioutil.ReadFile(f)
	if err != nil {
		t.Fatalf("error reading %s: %v", f, err)
	}
	text = objectify(text)
	jibbyGot, err := convertWithJibby(t, text)
	if err != nil {
		for _, v := range allowedErrStrings {
			if strings.Contains(err.Error(), v) {
				return
			}
		}
		t.Fatalf("jibby error: %v\ntext: %s", err, string(text))
	}
	driverGot, err := convertWithGoDriver(text)
	if err != nil {
		// If Go driver can't parse, we can't compare against it.
		t.Logf("skipping, mongo go driver error: %v\ntext: %s", err, string(text))
		return
	}
	if !bytes.Equal(jibbyGot, driverGot) {
		baseName := filepath.Base(f)
		if godriver1947[baseName] {
			return
		}
		t.Fatalf("jibby doesn't match Go driver:\njibby:  %v\nDriver: %v", hex.EncodeToString(jibbyGot), hex.EncodeToString(driverGot))
	}
}

// TestJSONTestSuite_Failing tests the seriot.ch corpus for
// cases that must error.
func TestJSONTestSuite_Failing(t *testing.T) {
	t.Parallel()

	files := getTestFiles(t, JSONTestSuite, "n", ".json")
	for _, f := range files {
		path := filepath.Join(JSONTestSuite, f)
		t.Run(f, func(t *testing.T) {
			t.Parallel()
			testFailingConversion(t, path)
		})
	}
}

// TestJibbyTestSuite_Passing tests a local corpus in the
// same format as the seriot.ch corpus that must error.
func TestJibbyTestSuite_Failing(t *testing.T) {
	t.Parallel()

	files := getTestFiles(t, JibbyTestSuite, "n", ".json")
	for _, f := range files {
		path := filepath.Join(JibbyTestSuite, f)
		t.Run(f, func(t *testing.T) {
			t.Parallel()
			testFailingConversion(t, path)
		})
	}
}

func testFailingConversion(t *testing.T, f string) {
	t.Helper()
	var err error
	var jibbyGot []byte
	text, err := ioutil.ReadFile(f)
	if err != nil {
		t.Fatalf("error reading %s: %v", f, err)
	}
	jsonReader := bufio.NewReader(bytes.NewReader(text))
	jib, err := NewDecoder(jsonReader)
	for err == nil {
		jibbyGot, err = jib.Decode(make([]byte, 0, 256))
	}
	if err == nil {
		t.Fatalf("expected error but got none for '%s' ('%s')", string(text), hex.EncodeToString(jibbyGot))
	}

	for _, size := range readChunkSizes {
		chunkedErr := decodeStreamError(&chunkedReader{bytes.NewReader(text), size})
		if errString(chunkedErr) != errString(err) {
			t.Errorf("%d-byte reads: got error %q; single buffer gave %q", size, errString(chunkedErr), errString(err))
		}
	}
}

// decodeStreamError decodes documents from r until one fails, and returns
// that error.
func decodeStreamError(r io.Reader) error {
	jib, err := NewDecoder(bufio.NewReader(r))
	for err == nil {
		_, err = jib.Decode(make([]byte, 0, 256))
	}
	return err
}

// TestStreaming has tests for document streams, including different formats,
// empty lists, error cases, etc.
func TestStreaming(t *testing.T) {
	t.Parallel()

	type testCase struct {
		label  string
		input  string
		count  int
		errStr string
	}

	cases := []testCase{
		// Document streams
		{
			label:  "no docs",
			input:  "",
			count:  0,
			errStr: io.EOF.Error(),
		},
		{
			label:  "1 doc",
			input:  "{}",
			count:  1,
			errStr: io.EOF.Error(),
		},
		{
			label:  "1 doc, leading WS",
			input:  " {}",
			count:  1,
			errStr: io.EOF.Error(),
		},
		{
			label:  "2 docs, no WS",
			input:  "{}{}",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "2 docs, space separated",
			input:  "{} {}",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "2 docs, LF separated",
			input:  "{}\n{}",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "2 docs, CRLF separated",
			input:  "{}\r\n{}",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "3 docs, LF separated",
			input:  "{}\n{}\n{}",
			count:  3,
			errStr: io.EOF.Error(),
		},

		// Array of documents
		{
			label:  "array: no docs",
			input:  "[]",
			count:  0,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: one doc w/ WS",
			input:  "[ {} ]",
			count:  1,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 2 docs, no WS",
			input:  "[{},{}]",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 2 docs, space separated",
			input:  "[{}, {}]",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 2 docs, LF separated",
			input:  "[{},\n{}]",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 2 docs, CRLF separated",
			input:  "[{},\r\n{}]",
			count:  2,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 3 docs",
			input:  "[{},{},{}]",
			count:  3,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: 2 arrays",
			input:  "[{},{},{}]\n[{}]",
			count:  3,
			errStr: io.EOF.Error(),
		},
		{
			label:  "array: no comma",
			input:  "[{} {}]",
			count:  0,
			errStr: "expecting value-separator or end of array",
		},
		{
			label:  "array: not terminated",
			input:  "[{},{}",
			count:  1,
			errStr: "unexpected EOF",
		},

		// Non documents in stream
		{
			label:  "non-document",
			input:  `42`,
			count:  0,
			errStr: "Decode only supports object decoding",
		},
		{
			label:  "non-document after document",
			input:  `{} 42`,
			count:  1,
			errStr: "Decode only supports object decoding",
		},
		{
			label:  "non-document in array",
			input:  `[42]`,
			count:  0,
			errStr: "Decode only supports object decoding",
		},
		{
			label:  "start with array terminator",
			input:  `]{"a":"b"}`,
			count:  0,
			errStr: "Decode only supports object decoding",
		},
	}

	for _, c := range cases {
		c := c
		t.Run(c.label, func(t *testing.T) {
			t.Parallel()
			var err error
			jsonReader := bufio.NewReader(bytes.NewReader([]byte(c.input)))
			jib, err := NewDecoder(jsonReader)
			if err != nil && err != io.EOF {
				t.Fatalf("unexpected error: %v", err)
			}

			buf := make([]byte, 0, 256)
			var n int
			for err == nil {
				buf = buf[0:0]
				buf, err = jib.Decode(buf)
				if err != nil {
					break
				}
				n++
			}
			if n != c.count {
				t.Errorf("expected %d docs, but got %d", c.count, n)
			}
			if !strings.Contains(err.Error(), c.errStr) {
				t.Errorf("expected error with '%s', but got %v", c.errStr, err)
			}

		})
	}
}

// TestDepthLimit checks the ability to set a depth limit.
func TestDepthLimit(t *testing.T) {
	t.Parallel()

	testDepthLimit(t, `{"1":{"2":{"3":[{"5":"a"}]}}}`)
	testDepthLimit(t, `{"1":{"2":{"3":[["5","a"]]}}}`)
}

func testDepthLimit(t *testing.T, input string) {
	t.Helper()

	out := make([]byte, 0)

	jib, err := NewDecoder(bufio.NewReader(bytes.NewReader([]byte(input))))
	if err != nil {
		t.Fatal(err)
	}
	jib.MaxDepth(4)
	out, err = jib.Decode(out)
	if err == nil {
		t.Fatalf("expected error and got nil")
	}

	jib, err = NewDecoder(bufio.NewReader(bytes.NewReader([]byte(input))))
	if err != nil {
		t.Fatal(err)
	}
	jib.MaxDepth(5)
	_, err = jib.Decode(out)
	if err != nil {
		t.Fatalf("expected no error and got: %v", err)
	}

}

// TestDecodeReaderPosition checks that Decode leaves the bufio.Reader
// positioned just after the decoded object, and resumes correctly when the
// caller reads from it between calls.
func TestDecodeReaderPosition(t *testing.T) {
	input := `{"a":"x"}  !{"b":1} rest`
	r := bufio.NewReaderSize(strings.NewReader(input), 8192)
	dec, err := NewDecoder(r)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = dec.Decode(nil); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.Peek(r.Buffered()); string(got) != `  !{"b":1} rest` {
		t.Fatalf("after first Decode, reader holds %q", got)
	}

	// Caller consumes the separator itself.
	if _, err = r.Discard(3); err != nil {
		t.Fatal(err)
	}

	got, err := dec.Decode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "0c0000001062000100000000"; hex.EncodeToString(got) != want {
		t.Fatalf("second Decode: got %x, want %s", got, want)
	}
	if rest, _ := r.Peek(r.Buffered()); string(rest) != ` rest` {
		t.Fatalf("after second Decode, reader holds %q", rest)
	}
}

// splitReader returns its input in two reads: the first n bytes, then the
// rest.
type splitReader struct {
	input []byte
	n     int
}

func (s *splitReader) Read(p []byte) (int, error) {
	if len(s.input) == 0 {
		return 0, io.EOF
	}
	n := s.n
	if n == 0 || n > len(s.input) {
		n = len(s.input)
	}
	n = copy(p, s.input[:n])
	s.input = s.input[n:]
	s.n = 0
	return n, nil
}

// TestDecodeSplitReads ends the first read at every offset of each document.
// A long string precedes each value, so scanning reaches the value with the
// whole first read buffered, and the value straddles the end of the input
// window at each offset in turn.
func TestDecodeSplitReads(t *testing.T) {
	pad := strings.Repeat("a", 100)
	values := []string{
		`"` + pad + `\ud83d\ude00z"`,
		`"` + pad + `\ud83d\u00e9z"`,
		`"` + pad + `\ud83dxyzwvuts"`,
		`"` + pad + `\ud83d\nz"`,
		`"` + pad + `\u00e9\n\"z"`,
		`"` + pad + `\ud83d\uzzzz"`,
		`{"$numberInt":"123"}`,
		`{"$numberLong":"-1234567890123"}`,
		`{"$numberDouble":"1.5e10"}`,
		`{"$numberInt":"12x"}`,
		`-12345.678e9`,
		`123456789012345678901`,
		`[` + strings.Repeat(" ", 40) + `true,` + strings.Repeat("\n", 20) + `null]`,
	}
	for _, v := range values {
		input := []byte(`{"p":"` + pad + `","v":` + v + `}`)
		for _, extJSON := range []bool{false, true} {
			want, wantErr := decodeFirst(bytes.NewReader(input), extJSON, 200)
			for n := 1; n < len(input); n++ {
				got, err := decodeFirst(&splitReader{input, n}, extJSON, 200)
				if errString(err) != errString(wantErr) || !bytes.Equal(got, want) {
					t.Fatalf("%s with extJSON %v, split at %d:\ngot  %x, %v\nwant %x, %v", v, extJSON, n, got, err, want, wantErr)
				}
			}
		}
	}
}

// buffered returns the bytes r holds without reading more.
func buffered(r *bufio.Reader) string {
	b, _ := r.Peek(r.Buffered())
	return string(b)
}

// TestDecodeReaderPositionArray checks the reader position after NewDecoder
// and each Decode of a top-level array.
func TestDecodeReaderPositionArray(t *testing.T) {
	r := bufio.NewReaderSize(strings.NewReader(`  [{"a":1} , {"b":2}] rest`), 8192)
	dec, err := NewDecoder(r)
	if err != nil {
		t.Fatal(err)
	}
	if got := buffered(r); got != `{"a":1} , {"b":2}] rest` {
		t.Fatalf("after NewDecoder, reader holds %q", got)
	}

	want := []string{` {"b":2}] rest`, ` rest`, ` rest`}
	for i, w := range want {
		_, err := dec.Decode(nil)
		if i < 2 && err != nil {
			t.Fatalf("Decode %d: %v", i+1, err)
		}
		if i == 2 && err != io.EOF {
			t.Fatalf("Decode %d: got %v; want io.EOF", i+1, err)
		}
		if got := buffered(r); got != w {
			t.Fatalf("after Decode %d, reader holds %q; want %q", i+1, got, w)
		}
	}
}

// TestDecodeReaderPositionAfterError pins where a failed Decode leaves the
// reader.  The positions match the decoder before it read through a window;
// they are not a documented contract.
func TestDecodeReaderPositionAfterError(t *testing.T) {
	cases := []struct {
		input string
		rest  string
	}{
		{`{"a":x} rest`, `} rest`},
		{`{"a":1,} rest`, ` rest`},
		{`{"a":"b\q"} rest`, `\q"} rest`},
		{`{"a":12x} rest`, `12x} rest`},
		{`[{"a":1} {"b":2}] rest`, `"b":2}] rest`},
	}
	for _, c := range cases {
		r := bufio.NewReaderSize(strings.NewReader(c.input), 8192)
		dec, err := NewDecoder(r)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = dec.Decode(nil); err == nil {
			t.Fatalf("%s: expected error", c.input)
		}
		if got := buffered(r); got != c.rest {
			t.Errorf("%s: reader holds %q; want %q", c.input, got, c.rest)
		}
	}
}

// TestDecodeReaderPositionAfterRefill has the caller read between Decode
// calls in a way that makes bufio move its buffered bytes and read more, so
// the next Decode must not reuse its old view of the buffer.
func TestDecodeReaderPositionAfterRefill(t *testing.T) {
	first := `{"p":"` + strings.Repeat("a", 8100) + `"}`
	tail := strings.Repeat("x", 9000) // fills the refill, overwriting the old window bytes
	r := bufio.NewReaderSize(strings.NewReader(first+`{"b":1}`+tail), 8192)
	dec, err := NewDecoder(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dec.Decode(nil); err != nil {
		t.Fatal(err)
	}
	if r.Buffered() >= 300 {
		t.Fatalf("test setup: %d bytes buffered; Peek(300) must refill", r.Buffered())
	}
	if b, err := r.Peek(300); err != nil || !strings.HasPrefix(string(b), `{"b":1}x`) {
		t.Fatalf("caller Peek: got %.10q, %v", b, err)
	}

	got, err := dec.Decode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "0c0000001062000100000000"; hex.EncodeToString(got) != want {
		t.Fatalf("second Decode: got %x, want %s", got, want)
	}
	if rest, _ := io.ReadAll(r); string(rest) != tail {
		t.Fatalf("after second Decode, reader holds %d bytes; want %d x's", len(rest), len(tail))
	}
}
