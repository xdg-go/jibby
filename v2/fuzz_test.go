// Copyright 2020 by David A. Golden. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package jibby_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/xdg-go/jibby/v2"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Fuzz targets run their seed corpus as ordinary tests under `go test`. To
// fuzz, run one target at a time, e.g.:
//
//	go test -run '^$' -fuzz '^FuzzXJSON$' .

var fuzzSeedDirs = []string{
	"testdata/JSONTestSuite/test_parsing",
	"testdata/jibbytests",
	"testdata/fuzz_seed_corpus",
}

func addSeedCorpus(f *testing.F) {
	f.Helper()
	for _, dir := range fuzzSeedDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			f.Fatalf("reading seed corpus: %v", err)
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				f.Fatalf("reading seed corpus: %v", err)
			}
			f.Add(data)
		}
	}
}

func FuzzCrash(f *testing.F) {
	addSeedCorpus(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = jibby.Unmarshal(data, make([]byte, 0))
	})
}

func FuzzCrashDriver(f *testing.F) {
	addSeedCorpus(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		var driverOut bson.Raw
		_ = bson.UnmarshalExtJSON(data, false, &driverOut)
	})
}

func FuzzJSON(f *testing.F) {
	addSeedCorpus(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		if shouldSkip(data, false) {
			return
		}

		jsonErr := unmarshalWithJSON(data)
		if errors.Is(jsonErr, errIgnore) || errors.Is(jsonErr, errPanicked) {
			return
		}

		_, jibbyErr := jibby.Unmarshal(data, make([]byte, 0))

		if jibbyErr != nil && jsonErr == nil {
			// jibby errors on long decimals that json allows
			if strings.Contains(jibbyErr.Error(), "number too long") {
				return
			}
			// jibby rejects null bytes in keys, per the BSON spec
			if strings.Contains(jibbyErr.Error(), "string escape mapped to null byte") {
				return
			}
			t.Fatalf("jibby errors when json succeeds: %v\ninput : %s", jibbyErr, trim(string(data)))
		}

		if jibbyErr == nil && jsonErr != nil {
			t.Fatalf("jibby succeeds when json errors: %v\ninput : %s", jsonErr, trim(string(data)))
		}
	})
}

func FuzzXJSON(f *testing.F) {
	addSeedCorpus(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		if shouldSkip(data, true) {
			return
		}

		jibbyOut, jibbyErr := jibby.UnmarshalExtJSON(data, make([]byte, 0))

		driverOut, driverErr := unmarshalWithDriver(data)
		if errors.Is(driverErr, errPanicked) {
			return
		}

		if jibbyErr != nil && driverErr == nil {
			if isDriverFalseNegative(jibbyErr) {
				return
			}
			t.Fatalf("driver succeeds when jibby errors: %v\ninput : %s", jibbyErr, trim(string(data)))
		}

		if jibbyErr == nil && driverErr != nil {
			t.Fatalf("jibby succeeds when driver errors: %v\ninput : %s", driverErr, trim(string(data)))
		}

		// If parse failed, no need to compare further
		if jibbyErr != nil {
			return
		}

		if !bytes.Equal(jibbyOut, driverOut) {
			t.Fatalf("not equal\ninput : %s\njibby : %s\ndriver: %s",
				trim(string(data)), hex.EncodeToString(jibbyOut), hex.EncodeToString(driverOut))
		}
	})
}

var errPanicked = errors.New("panicked")
var errIgnore = errors.New("ignore")

func unmarshalWithJSON(data []byte) (err error) {
	defer func() {
		r := recover()
		if r != nil {
			err = errPanicked
		}
	}()

	var jsonOut map[string]interface{}
	jsonErr := json.Unmarshal(data, &jsonOut)
	if jsonErr != nil && strings.Contains(jsonErr.Error(), "after top-level value") {
		return errIgnore
	}

	return jsonErr
}

func unmarshalWithDriver(data []byte) (out []byte, err error) {
	defer func() {
		r := recover()
		if r != nil {
			err = errPanicked
		}
	}()

	var driverOut bson.Raw
	driverErr := bson.UnmarshalExtJSON(data, false, &driverOut)
	return []byte(driverOut), driverErr
}

func trim(s string) string {
	if len(s) < 160 {
		return s
	}

	return s[0:160] + "..."
}

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}
var objectRE = regexp.MustCompile(`^\s*\{`)
var dollarCodeRE = regexp.MustCompile(`\{\s*"\$code"\s*:`)
var dollarScopeRE = regexp.MustCompile(`\{\s*"\$scope"\s*:`)
var dollarRegexRE = regexp.MustCompile(`\{\s*"\$regex"\s*:`)
var dollarTimestampRE = regexp.MustCompile(`\{\s*"\$timestamp"\s*:`)
var dollarOptionsRE = regexp.MustCompile(`\{\s*"\$options"\s*:`)
var dollarDoubleNaNRE = regexp.MustCompile(`\{\s*"\$numberDouble"\s*:\s*"(?i:NaN)"`)
var longSubtypeRE = regexp.MustCompile(`("(?s)\$type"\s*:\s*"...|(?s)"subType"\s*:\s*"...)`)
var topLevelExtJSONRE = regexp.MustCompile(`^\s*\{\s*"\$\w+"`)
var escapedQuoteRE = regexp.MustCompile(`"[^"]*\\'[^"]*"`)
var badISO8601ParseRE = regexp.MustCompile(`\{\s*"\$date"\s*:\s*"\d{4}-\d{2}-\d{2}T\d:\d{2}:\d{2}`) // ignore time zone offset
var badDateParseRE = regexp.MustCompile(`\{\s*"\$date"\s*:\s*-?\d+(\s|,|\}|\])`)

func shouldSkip(data []byte, extjson bool) bool {
	if len(data) > 2 && bytes.Equal(data[0:3], utf8BOM) {
		// encoding/json doens't support UTF-8 BOM
		return true
	}

	if !objectRE.Match(data) {
		// jibby only supports top level object.  Ignore array framing for fuzz
		// testing.
		return true
	}

	if extjson {
		if dollarCodeRE.Match(data) {
			// GODRIVER-1502: driver mishandles $code validation
			return true
		}
		if dollarScopeRE.Match(data) {
			// driver requires $code before $scope; jibby accepts either order
			return true
		}
		if longSubtypeRE.Match(data) {
			// GODRIVER-1505: driver allows long binary subtypes
			return true
		}
		if dollarTimestampRE.Match(data) {
			// GODRIVER-1506: driver doesn't limit 't'/'i' to uint32
			return true
		}
		if topLevelExtJSONRE.Match(data) {
			// GODRIVER-1504: driver tries to unmarshal top-level $-prefixed
			// keys as ExtJSON
			return true
		}
		if dollarRegexRE.Match(data) || dollarOptionsRE.Match(data) {
			// GODRIVER-1512: driver doesn't interpret $regex
			return true
		}
		if escapedQuoteRE.Match(data) {
			// GODRIVER-1513: driver allows escaping single-quote
			return true
		}
		if badISO8601ParseRE.Match(data) {
			// GODRIVER-1514: driver parses single-digit hours
			return true
		}
		if dollarDoubleNaNRE.Match(data) {
			// GODRIVER-1515: driver uses NaN with payload
			return true
		}
		if badDateParseRE.Match(data) {
			// GODRIVER-1517: driver parses integer literals
			return true
		}
	}

	return false
}

var driverFalseNegativeErrStrings = map[string]string{
	"$dbPointer.$id must be BSON type 7, not type 2": "GODRIVER-1501",
	"control characters not allowed in strings":      "GODRIVER-1503",
	"but attempted to read embedded document":        "GODRIVER-1504",
	// driver v2 decodes invalid hex in \u escapes as U+FFFD; v1 rejected it
	"converting unicode escape": "driver v2 regression",
	// driver accepts any $regularExpression options
	"invalid regular expression option": "driver",
}

// isDriverFalseNegative returns true for errors detected by jibby that the
// driver should have detected but failed to do so.
func isDriverFalseNegative(jibbyErr error) bool {
	for k := range driverFalseNegativeErrStrings {
		if strings.Contains(jibbyErr.Error(), k) {
			return true
		}
	}
	return false
}
