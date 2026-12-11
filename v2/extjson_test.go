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
	"encoding/json"
	"fmt"
	"io"
	"io/ioutil"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestExtJSON tests a targeted subset of the MongoDB BSON corpus tests with a
// single, "normal" (non-edge case) conversion for each type.
func TestExtJSON(t *testing.T) {
	cases := []unmarshalTestCase{
		{
			label:  "$oid",
			input:  `{"a" : {"$oid" : "56e1fc72e0c917e9c4714161"}}`,
			output: "1400000007610056E1FC72E0C917E9C471416100",
		},
		{
			label:  "$symbol",
			input:  `{"a": {"$symbol": ""}}`,
			output: "0D0000000E6100010000000000",
		},
		{
			label:  "$numberInt",
			input:  `{"i" : {"$numberInt": "0"}}`,
			output: "0C0000001069000000000000",
		},
		{
			label:  "$numberLong",
			input:  `{"a" : {"$numberLong" : "-9223372036854775808"}}`,
			output: "10000000126100000000000000008000",
		},
		{
			label:  "$numberDouble",
			output: "1000000001640081E97DF41022B14300",
			input:  `{"d" : {"$numberDouble": "1.23456789012345677E+18"}}`,
		},
		{
			label:  "$numberDouble NaN",
			output: "10000000016400000000000000F87F00",
			input:  `{"d": {"$numberDouble": "NaN"}}`,
		},
		{
			label:  "$numberDouble Inf",
			output: "10000000016400000000000000F07F00",
			input:  `{"d": {"$numberDouble": "Infinity"}}`,
		},
		{
			label:  "$numberDouble -Inf",
			output: "10000000016400000000000000F0FF00",
			input:  `{"d": {"$numberDouble": "-Infinity"}}`,
		},
		{
			label:  "$numberDecimal",
			input:  `{"d" : {"$numberDecimal" : "0.1000000000000000000000000000000000"}}`,
			output: "18000000136400000000000A5BC138938D44C64D31FC2F00",
		},
		{
			label:  "$binary",
			input:  `{"x" : { "$binary" : {"base64" : "c//SZESzTGmQ6OfR38A11A==", "subType" : "03"}}}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary, hex type",
			input:  `{"x" : { "$binary" : {"base64" : "c//SZESzTGmQ6OfR38A11A==", "subType" : "F0"}}}`,
			output: "1D00000005780010000000F073FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary, empty",
			input:  `{"x" : { "$binary" : {"base64" : "", "subType" : "03"}}}`,
			output: "0D000000057800000000000300",
		},
		{
			label:  "$binary subtype 0x02",
			input:  `{"x" : { "$binary" : {"base64" : "//8=", "subType" : "02"}}}`,
			output: "13000000057800060000000202000000FFFF00",
		},
		{
			label:  "$binary, subtype too long",
			input:  `{"x" : { "$binary" : {"base64" : "c//SZESzTGmQ6OfR38A11A==", "subType" : "123"}}}`,
			errStr: "exceeds expected maximum length 2",
		},
		{
			label:  "$binary, single type digit",
			input:  `{"x" : { "$binary" : {"base64" : "c//SZESzTGmQ6OfR38A11A==", "subType" : "3"}}}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary, keys reversed",
			input:  `{"x" : { "$binary" : {"subType" : "03", "base64" : "c//SZESzTGmQ6OfR38A11A=="}}}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary subtype 0x02, keys reversed",
			input:  `{"x" : { "$binary" : {"subType" : "02", "base64" : "//8="}}}`,
			output: "13000000057800060000000202000000FFFF00",
		},
		{
			label:  "$binary legacy",
			input:  `{"x" : { "$binary" : "c//SZESzTGmQ6OfR38A11A==", "$type" : "03"}}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, hex type",
			input:  `{"x" : { "$binary" : "c//SZESzTGmQ6OfR38A11A==", "$type" : "F0"}}`,
			output: "1D00000005780010000000F073FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, single type digit",
			input:  `{"x" : { "$binary" : "c//SZESzTGmQ6OfR38A11A==", "$type" : "3"}}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, subtype 0x02",
			input:  `{"x" : { "$binary" : "//8=", "$type" : "02"}}`,
			output: "13000000057800060000000202000000FFFF00",
		},
		{
			label:  "$binary legacy, keys reversed",
			input:  `{"x" : { "$type" : "03", "$binary" : "c//SZESzTGmQ6OfR38A11A==" }}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, keys reversed, hex type",
			input:  `{"x" : { "$type" : "F0", "$binary" : "c//SZESzTGmQ6OfR38A11A==" }}`,
			output: "1D00000005780010000000F073FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, keys reversed, single type digit",
			input:  `{"x" : { "$type" : "03", "$binary" : "c//SZESzTGmQ6OfR38A11A==" }}`,
			output: "1D000000057800100000000373FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$binary legacy, subtype 0x02, keys reversed",
			input:  `{"x" : { "$type" : "02", "$binary" : "//8="}}`,
			output: "13000000057800060000000202000000FFFF00",
		},
		{
			label:  "$uuid, urn prefix, hyphens",
			input:  `{"x" : { "$uuid" : "urn:uuid:73ffd264-44b3-4c69-90e8-e7d1dfc035d4" }}`,
			output: "1D000000057800100000000473FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$uuid, no prefix, hyphens",
			input:  `{"x" : { "$uuid" : "73ffd264-44b3-4c69-90e8-e7d1dfc035d4" }}`,
			output: "1D000000057800100000000473FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$uuid, no prefix, uppercase, hyphens",
			input:  `{"x" : { "$uuid" : "73FFD264-44B3-4C69-90E8-E7D1DFC035D4" }}`,
			output: "1D000000057800100000000473FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$uuid, no prefix, no-hyphens",
			input:  `{"x" : { "$uuid" : "73ffd26444b34c6990e8e7d1dfc035d4" }}`,
			output: "1D000000057800100000000473FFD26444B34C6990E8E7D1DFC035D400",
		},
		{
			label:  "$uuid, weird-hyphens",
			input:  `{"x" : { "$uuid" : "73ffd26-444b34-c69-90e8-e7d1dfc035d4" }}`,
			errStr: "uuid conversion",
		},
		{
			label:  "$uuid, too long",
			input:  `{"x" : { "$uuid" : "deadbeef-73ffd26-444b34-c69-90e8-e7d1dfc035d4" }}`,
			errStr: "uuid conversion",
		},
		{
			label:  "$uuid, too short",
			input:  `{"x" : { "$uuid" : "3ffd26-444b34-c69-90e8-e7d1dfc035d4" }}`,
			errStr: "uuid conversion",
		},
		{
			label:  "$code",
			input:  `{"a" : {"$code" : "abababababab"}}`,
			output: "190000000D61000D0000006162616261626162616261620000",
		},
		{
			label:  "$code $scope",
			input:  `{"a" : {"$code" : "\u00e9\u0000d", "$scope" : {}}}`,
			output: "1A0000000F61001200000005000000C3A9006400050000000000",
		},
		{
			label:  "$code $scope, keys reversed",
			input:  `{"a" : {"$scope" : {}, "$code" : "\u00e9\u0000d"}}`,
			output: "1A0000000F61001200000005000000C3A9006400050000000000",
		},
		{
			label:  "$code and other field",
			input:  `{"a" : {"$code" : "\u00e9\u0000d", "_scope" : {}}}`,
			errStr: `expected "$scope"`,
		},
		{
			label:  "$timestamp",
			input:  `{"a" : {"$timestamp" : {"t" : 123456789, "i" : 42} } }`,
			output: "100000001161002A00000015CD5B0700",
		},
		{
			label:  "$timestamp, keys reversed",
			input:  `{"a" : {"$timestamp" : {"i" : 42, "t" : 123456789} } }`,
			output: "100000001161002A00000015CD5B0700",
		},
		{
			label:  "$timestamp, bad t number",
			input:  `{"":{"$timestamp":{"t":00,"i":0}}}`,
			errStr: "leading zeros not allowed",
		},
		{
			label:  "$timestamp, bad i number",
			input:  `{"":{"$timestamp":{"t":0,"i":00}}}`,
			errStr: "leading zeros not allowed",
		},
		{
			label:  "$timestamp, bad i number 2",
			input:  `{"":{"$timestamp":{"t":0,"i":a}}}`,
			errStr: "invalid character in number",
		},
		{
			label:  "$timestamp, bad i number 3",
			input:  `{"":{"$timestamp":{"t":0,"i":-1}}}`,
			errStr: "negative number not allowed",
		},
		{
			label:  "$timestamp, bad i number 4",
			input:  `{"":{"$timestamp":{"t":0,"i":-}}}`,
			errStr: "number not found",
		},
		{
			label:  "$timestamp, bad i number 5",
			input:  `{"":{"$timestamp":{"t":0,"i":111111111111111111111111111111}}}`,
			errStr: "number too long",
		},
		{
			label:  "$timestamp, bad i number 6",
			input:  `{"":{"$timestamp":{"t":0,"i":1.0}}}`,
			errStr: "uint conversion",
		},
		{
			label:  "$timestamp, missing i number",
			input:  `{"":{"$timestamp":{"t":0,"i":}}}`,
			errStr: "number not found",
		},
		{
			label:  "$timestamp, bad field",
			input:  `{"":{"$timestamp":{"time":0,"i":}}}`,
			errStr: `expecting '"'`,
		},
		{
			label:  "$regularExpression",
			input:  `{"a" : {"$regularExpression" : { "pattern": "abc", "options" : "im"}}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regularExpression, keys reversed",
			input:  `{"a" : {"$regularExpression" : {"options" : "im", "pattern": "abc"}}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regularExpression, options unsorted",
			input:  `{"a" : {"$regularExpression" : { "pattern": "abc", "options" : "mi"}}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regularExpression, illegal options",
			input:  `{"a" : {"$regularExpression" : { "pattern": "abc", "options" : "i0"}}}`,
			errStr: "parse error at `i0}}}`: invalid regular expression option '0'",
		},
		{
			label:  "$regularExpression, illegal options error context",
			input:  `{"a" : {"$regularExpression" : { "pattern": "abc", "options" : "i0"}}, "b": 1}`,
			errStr: "parse error at `i0}}, \"b\":...`: invalid regular expression option '0'",
		},
		{
			label:  "$regex string",
			input:  `{"a" : {"$regex" : "abc", "$options" : "im"}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regex string, keys reversed",
			input:  `{"a" : {"$options" : "im", "$regex" : "abc"}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regex string, keys reversed, options unsorted",
			input:  `{"a" : {"$options" : "mi", "$regex" : "abc"}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regex string, keys reversed, illegal options",
			input:  `{"a" : {"$options" : "i0", "$regex" : "abc"}}`,
			errStr: "invalid regular expression option '0'",
		},
		{
			label:  "$regex string, options unsorted",
			input:  `{"a" : {"$regex" : "abc", "$options" : "im"}}`,
			output: "0F0000000B610061626300696D0000",
		},
		{
			label:  "$regex string, illegal options",
			input:  `{"a" : {"$regex" : "abc", "$options" : "i0"}}`,
			errStr: "invalid regular expression option '0'",
		},
		{
			label:  "$regex string, single option",
			input:  `{"a" : {"$regex" : "abc", "$options" : "i"}}`,
			output: "0E0000000B610061626300690000",
		},
		{
			label:  "$regex string, single illegal option",
			input:  `{"a" : {"$regex" : "abc", "$options" : "0"}}`,
			errStr: "invalid regular expression option '0'",
		},
		{
			label:  "$regex document",
			input:  `{"a" : { "$regex": {"$regularExpression" : { "pattern": "abc", "options" : "im"}}, "$options" : "s"}}`,
			output: "2c000000036100240000000b2472656765780061626300696d0002246f7074696f6e73000200000073000000",
		},
		{
			label:  "$regex document, keys reversed",
			input:  `{"a" : { "$options" : "s", "$regex": {"$regularExpression" : { "pattern": "abc", "options" : "im"}}}}`,
			output: "2c0000000361002400000002246f7074696f6e73000200000073000b2472656765780061626300696d000000",
		},
		{
			label:  "$dbPointer",
			output: "1A0000000C610002000000620056E1FC72E0C917E9C471416100",
			input:  `{"a": {"$dbPointer": {"$ref": "b", "$id": {"$oid": "56e1fc72e0c917e9c4714161"}}}}`,
		},
		{
			label:  "$dbPointer, keys reversed",
			output: "1A0000000C610002000000620056E1FC72E0C917E9C471416100",
			input:  `{"a": {"$dbPointer": {"$id": {"$oid": "56e1fc72e0c917e9c4714161"}, "$ref": "b"}}}`,
		},
		{
			label:  "$dbPointer, invalid key",
			input:  `{"":{"$dbPointer":{"abc":""}}}`,
			errStr: `invalid key for $dbPointer`,
		},
		{
			label:  "$dbPointer, short key",
			input:  `{"":{"$dbPointer":{"":""}}}`,
			errStr: `string shorter than expected minimum length`,
		},
		{
			label:  "$dbPointer, $id not ObjectID error context",
			input:  `{"a": {"$dbPointer": {"$id": "abcdefghijklmnop", "$ref": "b"}}}`,
			errStr: "parse error at ` \"abcdefgh`: $dbPointer.$id must be BSON type 7, not type 2",
		},
		{
			label:  "$date, numberLong",
			output: "10000000096100000000000000000000",
			input:  `{"a" : {"$date" : {"$numberLong" : "0"}}}`,
		},
		{
			label:  "$date, ISO 8601",
			output: "10000000096100000000000000000000",
			input:  `{"a" : {"$date" : "1970-01-01T00:00:00Z"}}`,
		},
		{
			label:  "$date, ISO 8601 2",
			output: "1000000009610000a24a040000000000",
			input:  `{"a":{"$date":"1970-01-01T20:00:00Z"}}`,
		},
		{
			label:  "$date, numeric literal",
			input:  `{"a":{"$date":253402300800000}}`,
			output: "1000000009610000DC1FD277E6000000",
		},
		{
			label:  "$date, bad numeric literal",
			input:  `{"a":{"$date":253402.300800000}}`,
			errStr: `int conversion`,
		},
		{
			label:  "$date, bad ISO 8601",
			input:  `{"a" : {"$date" : "1970.01.01T00.00.00Z"}}`,
			errStr: `invalid $date value string`,
		},
		{
			label:  "$date, invalid object",
			input:  `{"a" : {"$date" : {"00000" : "0"}}}`,
			errStr: `shorter than expected minimum length`,
		},
		{
			label:  "$date, invalid parse",
			input:  `{"":{"$date":}}}`,
			errStr: `invalid value for $date`,
		},
		{
			label:  "$maxKey",
			input:  `{"a" : {"$maxKey" : 1}}`,
			output: "080000007F610000",
		},
		{
			label:  "$minKey",
			input:  `{"a" : {"$minKey" : 1}}`,
			output: "08000000FF610000",
		},
		{
			label:  "$undefined",
			input:  `{"a" : {"$undefined" : true}}`,
			output: "0800000006610000",
		},
		{
			label:  "top level not extended JSON",
			input:  `{"$symbol": "abc"}`,
			output: "16000000022473796d626f6c00040000006162630000",
		},
		{
			label:  "$type not extended JSON",
			input:  `{"":{"$type":""}}`,
			output: "180000000300110000000224747970650001000000000000",
		},
		{
			label:  "$type not extended JSON 2",
			input:  `{"":{"$type":7}}`,
			output: "1700000003001000000010247479706500070000000000",
		},
		{
			label:  "$type not extended JSON 3",
			input:  `{"":{"$type":{"$numberInt":"7"}}}`,
			output: "1700000003001000000010247479706500070000000000",
		},
		{
			label:  "$type not extended JSON 4",
			input:  `{"":{"$type":"00", "$binary":"//8=", "$ne":"a"}}`,
			output: "370000000300300000000224747970650003000000303000022462696e61727900050000002f2f383d0002246e65000200000061000000",
		},
		{
			label:  "$type not extended JSON 5",
			input:  `{"":{"$type":{"$type":0}}}`,
			output: "2300000003001c00000003247479706500100000001024747970650000000000000000",
		},
		{
			label:  "$options not extended JSON nor query",
			input:  `{"":{"$options":"","000" : ""}}`,
			output: "2500000003001e00000002246f7074696f6e73000100000000023030300001000000000000",
		},
		{
			label:  "$regex not extended JSON nor query",
			input:  `{"":{"$regex":"","options" : "im"}}`,
			output: "2900000003002200000002247265676578000100000000026f7074696f6e730003000000696d000000",
		},
		{
			label:  "$options not extended JSON nor query 2",
			input:  `{"":{"$options":"","$ne" : "a","$regex" : "abc"}}`,
			output: "3600000003002f00000002246f7074696f6e7300010000000002246e6500020000006100022472656765780004000000616263000000",
		},
		{
			label:  "$regex not extended JSON nor query 2",
			input:  `{"":{"$regex":"","$ne": "a", "$options" : "im"}}`,
			output: "3500000003002e0000000224726567657800010000000002246e650002000000610002246f7074696f6e730003000000696d000000",
		},
		{
			label:  "$options not extended JSON nor query 3",
			input:  `{"":{"$options":"","$regex" : "abc", "$ne":"a"}}`,
			output: "3600000003002f00000002246f7074696f6e730001000000000224726567657800040000006162630002246e65000200000061000000",
		},
		{
			label:  "$prefixed long key",
			input:  `{"a":{"$reallyreallyreallylongstring":{"$numberInt":"1"}}}`,
			output: "300000000361002800000010247265616c6c797265616c6c797265616c6c796c6f6e67737472696e6700010000000000",
		},
		{
			label:  "length 2 not extended JSON",
			input:  `{"a":{"$a":{"$numberInt":"1"}}}`,
			output: "150000000361000d00000010246100010000000000",
		},
		{
			label:  "length 4 not extended JSON",
			input:  `{"a":{"$aaa":{"$numberInt":"1"}}}`,
			output: "170000000361000f000000102461616100010000000000",
		},
		{
			label:  "length 5 not extended JSON",
			input:  `{"a":{"$aaaa":{"$numberInt":"1"}}}`,
			output: "180000000361001000000010246161616100010000000000",
		},
		{
			label:  "length 6 not extended JSON",
			input:  `{"a":{"$aaaaa":{"$numberInt":"1"}}}`,
			output: "19000000036100110000001024616161616100010000000000",
		},
		{
			label:  "length 7 not extended JSON",
			input:  `{"a":{"$aaaaaa":{"$numberInt":"1"}}}`,
			output: "1a00000003610012000000102461616161616100010000000000",
		},
		{
			label:  "length 8 not extended JSON",
			input:  `{"a":{"$aaaaaaa":{"$numberInt":"1"}}}`,
			output: "1b0000000361001300000010246161616161616100010000000000",
		},
		{
			label:  "length 10 not extended JSON",
			input:  `{"a":{"$aaaaaaaaa":{"$numberInt":"1"}}}`,
			output: "1d00000003610015000000102461616161616161616100010000000000",
		},
		{
			label:  "length 11 not extended JSON",
			input:  `{"a":{"$aaaaaaaaaa":{"$numberInt":"1"}}}`,
			output: "1e0000000361001600000010246161616161616161616100010000000000",
		},
		{
			label:  "length 13 not extended JSON",
			input:  `{"a":{"$aaaaaaaaaaaa":{"$numberInt":"1"}}}`,
			output: "2000000003610018000000102461616161616161616161616100010000000000",
		},
		{
			label:  "length 14 not extended JSON",
			input:  `{"a":{"$aaaaaaaaaaaaa":{"$numberInt":"1"}}}`,
			output: "210000000361001900000010246161616161616161616161616100010000000000",
		},
		{
			label:  "length 18 not extended JSON",
			input:  `{"a":{"$aaaaaaaaaaaaaaaaa":{"$numberInt":"1"}}}`,
			output: "250000000361001d0000001024616161616161616161616161616161616100010000000000",
		},
	}

	testWithUnmarshal(t, cases, true)
}

// Rest of this file tests using the MongoDB BSON Corpus:
// https://github.com/mongodb/specifications/tree/master/source/bson-corpus
// Licensed under Creative Commons by-nc-sa

const dataDir = "testdata/mongodb-corpus/tests"

type validCorpusCase struct {
	Description       string `json:"description"`
	CanonicalBSON     string `json:"canonical_bson"`
	CanonicalExtJSON  string `json:"canonical_extjson"`
	RelaxedExtJSON    string `json:"relaxed_extjson"`
	DegenerateBSON    string `json:"degenerate_bson"`
	DegenerateExtJSON string `json:"degenerate_extjson"`
	Lossy             bool   `json:"lossy"`
}

type parseErrorCorpusCase struct {
	Description string `json:"description"`
	Input       string `json:"string"`
}

type corpusFile struct {
	Description string                 `json:"description"`
	TestKey     string                 `json:"test_key"`
	Valid       []validCorpusCase      `json:"valid"`
	ParseErrors []parseErrorCorpusCase `json:"parseErrors"`
}

func TestBSONCorpus(t *testing.T) {
	t.Parallel()

	files, err := ioutil.ReadDir(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".json") {
			continue
		}
		data, err := ioutil.ReadFile(filepath.Join(dataDir, f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var testCase corpusFile
		err = json.Unmarshal(data, &testCase)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(f.Name(), func(t *testing.T) {
			if testCase.Valid != nil {
				testValidCorpusCases(t, f.Name(), testCase.Valid)
			}
			if testCase.ParseErrors != nil {
				testParseErrorCorpusCases(t, f.Name(), testCase.ParseErrors)
			}
		})
	}
}

func testValidCorpusCases(t *testing.T, name string, cases []validCorpusCase) {
	t.Run("valid", func(t *testing.T) {
		for _, c := range cases {
			c := c
			t.Run(c.Description, func(t *testing.T) {
				t.Parallel()

				if c.CanonicalExtJSON != "" && !c.Lossy {
					compareCorpusUnmarshal(t, c.CanonicalExtJSON, c.CanonicalBSON)
				}
				if c.DegenerateExtJSON != "" && !c.Lossy {
					compareCorpusUnmarshal(t, c.DegenerateExtJSON, c.CanonicalBSON)
				}
				if c.RelaxedExtJSON != "" {
					fromJibby, err := convertWithJibby(t, []byte(c.RelaxedExtJSON))
					if err != nil {
						t.Fatalf("jibby decoding: %v", err)
					}
					fromMongoDriver, err := convertWithGoDriver([]byte(c.RelaxedExtJSON))
					if err != nil {
						t.Fatalf("MongoDB driver decoding: %v", err)
					}
					// MongoDB Go Driver uses wrong NaN value, so skip that test
					if !bytes.Equal(fromJibby, fromMongoDriver) {
						if name != "double.json" || !strings.Contains(c.Description, "NaN") {
							t.Fatalf("Unmarshal doesn't match expected:\nGot:    %v\nExpect: %v", hex.EncodeToString(fromJibby), hex.EncodeToString(fromMongoDriver))
						}
					}
				}
			})
		}
	})
}

func compareCorpusUnmarshal(t *testing.T, input string, output string) {
	expect, err := hex.DecodeString(output)
	if err != nil {
		t.Fatalf("error decoding test output: %v", err)
	}
	out := make([]byte, 0, 256)
	jsonReader := bufio.NewReader(bytes.NewReader([]byte(input)))
	jib, err := NewDecoder(jsonReader)
	jib.ExtJSON(true)
	if err != nil && err != io.EOF {
		t.Fatalf("unexpected error: %v", err)
	}

	out, err = jib.Decode(out)
	if err != nil {
		t.Errorf("Decoding: %v", err)
	}
	checkChunkedDecode(t, []byte(input), true, 200, out, err)

	// We expect only one document: check for EOF
	buf := make([]byte, 0)
	_, err = jib.Decode(buf)
	if err != io.EOF {
		t.Errorf("Expected io.EOF but got: %v", err)
	}

	if !bytes.Equal(out, expect) {
		t.Fatalf("Unmarshal doesn't match expected:\nGot:    %v\nExpect: %v", hex.EncodeToString(out), output)
	}
}

var skipParseErrorCases = []string{
	"Bad DBRef",
	"Bad $date (number, not string or hash)",
}

func testParseErrorCorpusCases(t *testing.T, name string, cases []parseErrorCorpusCase) {
	t.Run("parse errors", func(t *testing.T) {
	LOOP:
		for _, c := range cases {
			for _, v := range skipParseErrorCases {
				if strings.Contains(c.Description, v) {
					continue LOOP
				}
			}
			c := c
			// decimal128 inputs aren't full documents
			if strings.Contains(name, "decimal128") {
				c.Input = fmt.Sprintf(`{"a":{"$numberDecimal":"%s"}}`, c.Input)
			}
			t.Run(c.Description, func(t *testing.T) {
				t.Parallel()
				_, err := convertWithJibby(t, []byte(c.Input))
				if err == nil {
					t.Fatalf("Expected error but got nil")
				}
				t.Log(err)
				if !strings.Contains(err.Error(), "parse error") {
					t.Fatalf("Error didn't contain 'parse error': %v", err)
				}
			})
		}
	})
}

// TestCompactNumberFastPath checks that compact $numberInt, $numberLong and
// $numberDouble objects, which take a fast path, decode exactly like the same
// objects with white space, which take the general path.
func TestCompactNumberFastPath(t *testing.T) {
	values := []struct {
		key   string
		value string
	}{
		{"$numberInt", "0"},
		{"$numberInt", "-42"},
		{"$numberInt", "+42"},
		{"$numberInt", "007"},
		{"$numberInt", "2147483647"},
		{"$numberInt", "-2147483648"},
		{"$numberInt", "2147483648"},
		{"$numberInt", "12345678901"},
		{"$numberInt", "1.5"},
		{"$numberInt", ""},
		{"$numberInt", "abc"},
		{"$numberLong", "1"},
		{"$numberLong", "-123456789012345678"},
		{"$numberLong", "9223372036854775807"},
		{"$numberLong", "-9223372036854775808"},
		{"$numberLong", "9223372036854775808"},
		{"$numberLong", "123456789012345678901"},
		{"$numberDouble", "1.0"},
		{"$numberDouble", "-1.23456789012345e-300"},
		{"$numberDouble", "Infinity"},
		{"$numberDouble", "-Infinity"},
		{"$numberDouble", "NaN"},
		{"$numberDouble", "1e400"},
		{"$numberDouble", "0x1p-2"},
		{"$numberDouble", "one"},
		{"$numberDouble", "0." + strings.Repeat("0", 340) + "1"},
		{"$numberDouble", strings.Repeat("1", 400)},
	}
	// Error context quotes the input, which differs by white space, so
	// compare errors without it.
	errContext := regexp.MustCompile("at `[^`]*`")
	decode := func(s string) string {
		got, err := UnmarshalExtJSON([]byte(s), nil)
		if err != nil {
			return "error: " + errContext.ReplaceAllString(err.Error(), "")
		}
		return hex.EncodeToString(got)
	}
	for _, v := range values {
		compact := fmt.Sprintf(`{"a":{"%s":"%s"},"b":[{"%s":"%s"}]}`, v.key, v.value, v.key, v.value)
		spaced := fmt.Sprintf(`{"a":{"%s" : "%s" },"b":[{"%s" : "%s" }]}`, v.key, v.value, v.key, v.value)
		if got, want := decode(compact), decode(spaced); got != want {
			t.Errorf("%s %q: compact gave %s; spaced gave %s", v.key, v.value, got, want)
		}
	}
}

// TestConvertCompactNumber calls the fast path directly, checking what it
// accepts and that it consumes nothing when it declines.
func TestConvertCompactNumber(t *testing.T) {
	accept := []struct {
		input    string
		bsonType byte
		value    string
		consumed int
	}{
		{`"$numberInt":"5"},"b":1}`, bsonInt32, "05000000", 17},
		{`"$numberInt":"-2147483648"}`, bsonInt32, "00000080", 27},
		{`"$numberLong":"-9"}`, bsonInt64, "f7ffffffffffffff", 19},
		{`"$numberDouble":"1.5"}`, bsonDouble, "000000000000f83f", 22},
	}
	for _, c := range accept {
		d := compactNumberDecoder(c.input)
		out, ok := d.convertCompactNumber([]byte{0}, 0)
		if !ok {
			t.Errorf("%s: declined", c.input)
			continue
		}
		if got, want := hex.EncodeToString(out), fmt.Sprintf("%02x%s", c.bsonType, c.value); got != want {
			t.Errorf("%s: got %s; want %s", c.input, got, want)
		}
		if d.consumed != c.consumed {
			t.Errorf("%s: consumed %d bytes; want %d", c.input, d.consumed, c.consumed)
		}
	}

	decline := []string{
		`"$numberInt":"5" }`,
		`"$numberInt":"5","x":1}`,
		`"$numberInt" : "5"}`,
		`"$numberInt":"abc"}`,
		`"$numberInt":""}`,
		`"$numberInt":"2147483648"}`,
		`"$numberInt":"123456789012"}`,
		`"$numberLong":"123456789012345678901"}`,
		`"$numberDouble":"1e400"}`,
		`"$numberInt":"5"`,
		`"$numberInt":"5`,
		`"$numberDecimal":"5"}`,
	}
	for _, input := range decline {
		d := compactNumberDecoder(input)
		if _, ok := d.convertCompactNumber([]byte{0}, 0); ok {
			t.Errorf("%s: accepted", input)
		}
		if d.consumed != 0 {
			t.Errorf("%s: consumed %d bytes after declining", input, d.consumed)
		}
	}
}

// compactNumberDecoder returns a Decoder whose input window holds all of
// input.
func compactNumberDecoder(input string) *Decoder {
	d := &Decoder{json: bufio.NewReader(strings.NewReader(input))}
	_, _ = d.json.Peek(len(input))
	d.refreshWindow()
	return d
}
