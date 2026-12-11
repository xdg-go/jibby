# jibby - High-performance streaming JSON-to-BSON decoder in Go

[![Go Reference](https://pkg.go.dev/badge/github.com/xdg-go/jibby.svg)](https://pkg.go.dev/github.com/xdg-go/jibby)
[![Go Report Card](https://goreportcard.com/badge/github.com/xdg-go/jibby)](https://goreportcard.com/report/github.com/xdg-go/jibby)
[![Github Actions](https://github.com/xdg-go/jibby/actions/workflows/test.yml/badge.svg)](https://github.com/xdg-go/jibby/actions/workflows/test.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

> _jibby: A general term to describe an exceptionally positive vibe, attitude,
> or influence._
>
> ~ Urban Dictionary

The jibby package provide high-performance conversion of
[JSON](https://www.json.org/) objects to [BSON](http://bsonspec.org/)
documents.  Key features include:

* stream decoding - white space delimited or from a JSON array container
* no reflection
* minimal abstraction
* minimal copy
* allocation-friendly

# Modules and MongoDB Go driver versions

Jibby uses the MongoDB Go driver internally and for testing.  Two modules
with the same API track the two major versions of the driver:

| Module | Driver | Minimum Go |
|---|---|---|
| `github.com/xdg-go/jibby` | `go.mongodb.org/mongo-driver` (v1) | 1.18 |
| `github.com/xdg-go/jibby/v2` | `go.mongodb.org/mongo-driver/v2` | 1.25 |

Pick the module that matches the driver your application already uses, so
your build does not pull in both drivers.  The examples below use the root
module; for v2, import `github.com/xdg-go/jibby/v2` instead.

# Examples

```golang
import (
	"bufio"
	"bytes"
	"log"

	"github.com/xdg-go/jibby"
)

func ExampleUnmarshal() {
	json := `{"a": 1, "b": "foo"}`
	bson := make([]byte, 0, 256)

	bson, err := jibby.Unmarshal([]byte(json), bson)
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleDecoder_Decode() {
	json := `{"a": 1, "b": "foo"}`
	bson := make([]byte, 0, 256)

	jsonReader := bufio.NewReaderSize(bytes.NewReader([]byte(json)), 8192)
	jib, err := jibby.NewDecoder(jsonReader)
	if err != nil {
		log.Fatal(err)
	}

	bson, err = jib.Decode(bson)
	if err != nil {
		log.Fatal(err)
	}
}
```

# Extended JSON

Jibby optionally supports the [MongoDB Extended JSON
v2](https://docs.mongodb.com/manual/reference/mongodb-extended-json/index.html)
format.  There is limited support for the v1 format -- specifically, the
`$type` and `$regex` keys use heuristics to determine whether these are
extended JSON or MongoDB query operators.

Escape sequences are not supported in Extended JSON keys or number formats,
only in naturally textual fields like `$symbol`, `$code`, etc.  In practice,
MongoDB Extended JSON generators should never output escape sequences in keys
and number fields anyway.

# Limitations

* Maximum depth defaults to 200 levels of nesting (but is configurable)
* Only well-formed UTF-8 encoding (including optional BOM) is supported.
* Numbers (floats and ints) must conform to formats/limits of Go's
  [strconv](https://golang.org/pkg/strconv/) library.
* Escape sequences not supported in extended JSON keys and some extended JSON
  values.

# Testing

Jibby is extensively tested.

Jibby's JSON-to-BSON output is compared against reference output from the
[MongoDB Go driver](https://pkg.go.dev/go.mongodb.org/mongo-driver).  Extended
JSON conversion is tested against the [MongoDB BSON
Corpus](https://github.com/mongodb/specifications/tree/master/source/bson-corpus).

JSON parsing support is tested against data sets from Nicholas Seriot's
[Parsing JSON is a Minefield](http://seriot.ch/parsing_json.php) article.  It
behaves correctly against all "y" (must support) tests and "n" (must error) tests.
It passes all "i" (implementation defined) tests except for cases exceeding
Go's numerical precision or with invalid/unsupported Unicode encoding.

# Performance

Performance varies with the shape of the input.  The table shows throughput
in MB/s for the v2 module on an Apple M4 with Go 1.27.  Absolute figures
depend on hardware; the ratios between columns are what carry over.

| Dataset | Size | jibby | jibby extjson | driver extjson | naive json->bson | extjson vs driver |
|---|---:|---:|---:|---:|---:|---:|
| twitter | 0.6 MB | 974 | 969 | 154 | 128 | 6.3× |
| citm_catalog | 1.7 MB | 1233 | 1177 | 171 | 164 | 6.9× |
| canada | 2.3 MB | 273 | 272 | 73 | 74 | 3.7× |
| twitter-canonical | 0.5 MB | – | 923 | 122 | 90 | 7.6× |
| text | 21 MB | 2961 | 3009 | 257 | 234 | 11.7× |
| ints | 31 MB | 384 | 374 | 53 | 49 | 7.1× |

The datasets:

- `twitter`, `citm_catalog` and `canada` are standard JSON parser benchmarks,
  from simdjson's [`jsonexamples`](https://github.com/simdjson/simdjson/tree/master/jsonexamples).
  `twitter` is API responses, with many strings and much non-ASCII text.
  `citm_catalog` is pretty-printed, with many small objects and integers.
  `canada` is GeoJSON, almost all floating-point coordinates; it is jibby's
  slowest case, because each number goes through `strconv.ParseFloat`.
- `twitter-canonical` is `twitter` converted to canonical Extended JSON, in
  which every number is a wrapper such as `{"$numberInt":"5"}`.  The plain
  `jibby` column is blank: without Extended JSON, jibby decodes the wrappers
  as ordinary subdocuments, which is different output.
- `text` and `ints` are synthetic streams of small documents: `text` holds
  long string values with some escapes and non-ASCII UTF-8, and `ints` holds
  only integer values.

The `jibby` and `jibby extjson` columns are jibby without and with Extended
JSON enabled.  The `driver extjson` column uses the MongoDB Go driver v2 in
streaming mode, decoding each document into `bson.Raw` from
`bson.NewExtJSONValueReader`.  The `naive json->bson` column uses Go's
`encoding/json` to decode to `map[string]interface{}`, then the driver's
`bson.Marshal`.  The last column divides `jibby extjson` by `driver extjson`,
since both accept Extended JSON.

To reproduce, put the datasets in `v2/testdata/bench` and run the benchmark
tool on each file:

```sh
# Download twitter.json, citm_catalog.json and canada.json from simdjson's
# jsonexamples into v2/testdata/bench, then:
go -C v2 run ./testdata/benchgen              # writes text.json, ints.json and others
go -C v2 run ./testdata/benchcanon testdata/bench/twitter.json
go -C v2 run ./testdata/jibbyperf testdata/bench/twitter.json
```

The tool reports each decoder's median throughput over at least five passes
and one second, after a warm-up pass.

# Copyright and License

Copyright 2020 by David A. Golden. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License").
You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
