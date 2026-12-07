# AGENTS.md

This file provides guidance to coding agents (Claude Code, Codex, etc.) when working with code in this repository.

## Project

jibby is a streaming JSON-to-BSON decoder in Go, with optional MongoDB Extended JSON v2 support (limited v1 support). Design goals: no reflection, minimal copying, allocation-friendly. Performance matters; avoid adding allocations or abstraction layers in the decode path.

## Two modules: v1 (root) and v2 (`v2/`)

- **Root** is `github.com/xdg-go/jibby`, built against `go.mongodb.org/mongo-driver` v1.
- **`v2/`** is `github.com/xdg-go/jibby/v2`, a separate module built against `go.mongodb.org/mongo-driver/v2`. It is a near-copy of the root package; only `extjson.go`, `test_test.go`, and `examples_test.go` differ, mostly in import paths and the driver v2 API (`bsontype`/`primitive` merged into `bson`, e.g. `bson.TypeString`, `bson.ParseDecimal128`).
- A bug fix in shared logic usually needs to land in both trees.
- `v2/testdata/{JSONTestSuite,jibbytests,mongodb-corpus}` and `v2/testdata/fuzzing/seed_corpus` are symlinks into the root `testdata/`. Edit fixtures in the root tree. Go source under `v2/testdata/` (`fuzzing/fuzz.go`, `jibbyperf/main.go`) is a real copy with `/v2` imports.
- `v2/testdata/jibbyperf` does not yet build: it still imports driver v1-era `bsonrw`/`bsontype` packages.

## Commands

```sh
go test ./...                              # v1 (root module)
go -C v2 test ./...                        # v2 module
go test -run 'TestBSONCorpus/int32.json' .  # single test / subtest (corpus subtests are named by file)
go test -race -coverprofile=coverage.out -covermode=atomic ./...   # what CI runs
go vet ./... && go -C v2 vet ./...
```

`go test ./...` at the root does not descend into `v2/` (nested module). CI (`.github/workflows/test.yml`) runs only the root module, on Go 1.13–1.16.

**Benchmark tool:** `go run ./testdata/jibbyperf <file.json>` compares jibby (plain and extjson) against the driver's `bsonrw` ExtJSON reader and a naive `encoding/json` + `bson.Marshal` path.

**Fuzzing:** `testdata/fuzzing/` is its own module using `go-fuzz` (not native Go fuzzing). Run `./fuzz-prep.sh` there, then `go-fuzz -bin=jibbyfuzz.zip -func=FuzzCrash`. See its README.

## Architecture

All decoding is methods on `Decoder` (`jibby.go`) over a `*bufio.Reader` (rebuffered to at least 8192 bytes so number/decimal lookahead can `Peek` without copying). `Unmarshal`/`UnmarshalExtJSON` are thin wrappers around a `Decoder`.

- **`jibby.go`** – `Decoder`, stream framing (whitespace-delimited objects or a single top-level `[...]` array), BOM handling, low-level read/peek helpers, parse-error formatting.
- **`json.go`** – recursive-descent `convert*` methods for plain JSON values. Each appends BSON to an output `[]byte` and returns it, `append`-style.
- **`extjson.go`** – `handleExtJSON` plus one `convert*` per Extended JSON type (`$oid`, `$date`, `$numberDecimal`, `$binary`, etc.).
- **`constants.go`** – BSON type bytes, extjson key byte slices, peek widths.

**Deferred type byte.** BSON writes an element's type byte before its key, but with Extended JSON the type of `{...}` is not known until the first key is seen. `convertObjectElement` appends a placeholder type byte and passes its position (`typeBytePos`) down; `convertValue`/`handleExtJSON` later call `overwriteTypeByte`. Document lengths are handled the same way: write a placeholder, then `overwriteLength` once the end is known. `topContainer` (-1) marks the top-level document, which has no type byte and is never treated as extjson.

**Extended JSON detection.** When extjson is enabled and an object's first key begins with `$`, `handleExtJSON` peeks up to 20 bytes, dispatches on key length then key bytes, and either consumes the value (returns a non-nil buffer) or returns `nil, nil` to fall back to ordinary object parsing. `$type`, `$regex`, and `$options` are ambiguous with MongoDB query operators and use heuristics (`dollarRegexQueryOpRe`, etc.).

Escape sequences are unsupported in extjson keys and number fields; only UTF-8 input is accepted; default max depth is 200 (`Decoder.MaxDepth`).

## Tests

- `test_test.go` holds the shared harness: `testWithUnmarshal` runs table cases of JSON input → expected hex BSON (or an error substring); `convertWithGoDriver` produces reference BSON via the MongoDB driver for comparison.
- `jibby_test.go` runs Nicolas Seriot's JSONTestSuite (`testdata/JSONTestSuite`, `y_`/`n_`/`i_` prefixes = must pass / must fail / implementation-defined) and jibby's own cases in `testdata/jibbytests`. `allowedErrors` and `unsupportedTests` list known, intentional deviations.
- `extjson_test.go` runs the MongoDB BSON corpus from `testdata/mongodb-corpus/tests` (`TestBSONCorpus`). The corpus is synced from the MongoDB specifications repo; jibby intentionally rejects null bytes in keys and regex patterns, per the BSON spec.

`CHANGELOG.md` has an `Unreleased` section; record user-visible behavior changes there.
