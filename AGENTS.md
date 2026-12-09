# AGENTS.md

This file provides guidance to coding agents (Claude Code, Codex, etc.) when working with code in this repository.

## Project

jibby is a streaming JSON-to-BSON decoder in Go, with optional MongoDB Extended JSON v2 support (limited v1 support). Design goals: no reflection, minimal copying, allocation-friendly. Performance matters; avoid adding allocations or abstraction layers in the decode path.

## Two modules: v1 (root) and v2 (`v2/`)

**The v1 root module is frozen.** Do not change the root module's Go code, `go.mod`/`go.sum`, or root `testdata/` unless the maintainer explicitly asks for or approves that specific change. v1 receives bug fixes only, and only with approval. All new work (features, performance, refactoring) goes in `v2/`. If a bug fixed in v2 also exists in v1, report it and ask before porting. Repository-wide files (`README.md`, `CHANGELOG.md`, `AGENTS.md`, `.github/`) may be updated to describe v2 work.

- **Root** is `github.com/xdg-go/jibby`, built against `go.mongodb.org/mongo-driver` v1.
- **`v2/`** is `github.com/xdg-go/jibby/v2`, a separate module built against `go.mongodb.org/mongo-driver/v2`, requiring Go 1.25 (the driver's minimum). It started as a copy of the root package, ported to the driver v2 API (`bsontype`/`primitive` merged into `bson`, e.g. `bson.TypeString`, `bson.ParseDecimal128`), and now diverges from it: v2 has its own performance work (`window.go`, `swar.go`, and changes to the shared files), plus `fuzz_test.go` and `bench_test.go`. Do not assume a root file matches its v2 counterpart.
- `v2/testdata/{JSONTestSuite,jibbytests,mongodb-corpus}` and `v2/testdata/fuzz_seed_corpus` (from `testdata/fuzzing/seed_corpus`) are copies of the root `testdata/`, not symlinks, because module zips omit symlinks and v2's tests must pass from the module cache. The `v2-fixtures` CI job fails if the copies differ, so changing them means changing root `testdata/`, which needs approval. Put v2-only test data elsewhere under `v2/testdata/`. `v2/testdata/jibbyperf/main.go` is a real copy, ported to the driver v2 API.

## Commands

```sh
go test ./...                              # v1 (root module)
go -C v2 test ./...                        # v2 module
go test -run 'TestBSONCorpus/int32.json' .  # single test / subtest (corpus subtests are named by file)
go test -race ./...                        # what CI runs (also in v2/)
go vet ./... && go -C v2 vet ./...
```

`go test ./...` at the root does not descend into `v2/` (nested module). CI (`.github/workflows/test.yml`) runs the root module on Go 1.18 and the v2 module on Go 1.25, each plus the two newest releases, and checks that v2's fixture copies match the root.

**Benchmarks (v2):** `go -C v2 test -run '^$' -bench BenchmarkDecode .` decodes every `v2/testdata/bench/*.json` file, plain and extjson; compare runs with `benchstat`. That directory is gitignored. `go -C v2 run ./testdata/benchgen` generates synthetic datasets into it, and `go -C v2 run ./testdata/benchcanon testdata/bench/<file>.json ...` writes a canonical Extended JSON copy of each file alongside it. Public corpora (`canada.json`, `twitter.json`, `citm_catalog.json` from simdjson's `jsonexamples/` or nativejson-benchmark's `data/`) can be added there too.

**Benchmark tool:** `go run ./testdata/jibbyperf <file.json>` compares jibby (plain and extjson) against the driver's streaming ExtJSON reader and a naive `encoding/json` + `bson.Marshal` path. The v2 copy runs with `go -C v2 run ./testdata/jibbyperf <file.json>`.

**Fuzzing (v1):** `testdata/fuzzing/` is its own module using `go-fuzz`. Run `./fuzz-prep.sh` there, then `go-fuzz -bin=jibbyfuzz.zip -func=FuzzCrash`. See its README.

**Fuzzing (v2):** native Go fuzzing in `v2/fuzz_test.go`; its seed corpus runs on every `go test`. Fuzz one target at a time: `go -C v2 test -run '^$' -fuzz '^FuzzXJSON$' .` Failing inputs land in `v2/testdata/fuzz/`. Known jibby/driver disagreements are tolerated by `shouldSkip` and `driverFalseNegativeErrStrings`.

## Architecture

All decoding is methods on `Decoder` (`jibby.go`) over a `*bufio.Reader` (rebuffered to at least 8192 bytes so number/decimal lookahead can `Peek` without copying). `Unmarshal`/`UnmarshalExtJSON` are thin wrappers around a `Decoder`.

- **`jibby.go`** – `Decoder`, stream framing (whitespace-delimited objects or a single top-level `[...]` array), BOM handling, low-level read/peek helpers, parse-error formatting.
- **`json.go`** – recursive-descent `convert*` methods for plain JSON values. Each appends BSON to an output `[]byte` and returns it, `append`-style.
- **`extjson.go`** – `handleExtJSON` plus one `convert*` per Extended JSON type (`$oid`, `$date`, `$numberDecimal`, `$binary`, etc.).
- **`constants.go`** – BSON type bytes, extjson key byte slices, peek widths.

In v2, input is read through a window over the `bufio.Reader`'s buffered bytes instead of a `bufio` call per byte:

- **`v2/window.go`** – `readByte`, `unreadByte`, `peek` and `discard` mirror the `bufio` methods, including single-byte unread. Never call `d.json` directly. `Decode` refreshes the window on entry and syncs `bufio` on exit, so the caller's reader position is exact between calls.
- **`v2/swar.go`** – scans strings and white space eight bytes at a time using `uint64` bit tricks.
- **`convertCompactNumber`** (`v2/extjson.go`) – a fast path for compact `{"$numberInt":"…"}`, `$numberLong` and `$numberDouble`. It declines, consuming nothing, on anything unexpected, so all errors come from the general path.

**Deferred type byte.** BSON writes an element's type byte before its key, but with Extended JSON the type of `{...}` is not known until the first key is seen. `convertObjectElement` appends a placeholder type byte and passes its position (`typeBytePos`) down; `convertValue`/`handleExtJSON` later call `overwriteTypeByte`. Document lengths are handled the same way: write a placeholder, then `overwriteLength` once the end is known. `topContainer` (-1) marks the top-level document, which has no type byte and is never treated as extjson.

**Extended JSON detection.** When extjson is enabled and an object's first key begins with `$`, `handleExtJSON` peeks up to 20 bytes, dispatches on key length then key bytes, and either consumes the value (returns a non-nil buffer) or returns `nil, nil` to fall back to ordinary object parsing. `$type`, `$regex`, and `$options` are ambiguous with MongoDB query operators and use heuristics (`dollarRegexQueryOpRe`, etc.).

Escape sequences are unsupported in extjson keys and number fields; only UTF-8 input is accepted; default max depth is 200 (`Decoder.MaxDepth`).

## Tests

- `test_test.go` holds the shared harness: `testWithUnmarshal` runs table cases of JSON input → expected hex BSON (or an error substring); `convertWithGoDriver` produces reference BSON via the MongoDB driver for comparison.
- `jibby_test.go` runs Nicolas Seriot's JSONTestSuite (`testdata/JSONTestSuite`, `y_`/`n_`/`i_` prefixes = must pass / must fail / implementation-defined) and jibby's own cases in `testdata/jibbytests`. `allowedErrors` and `unsupportedTests` list known, intentional deviations.
- `extjson_test.go` runs the MongoDB BSON corpus from `testdata/mongodb-corpus/tests` (`TestBSONCorpus`). The corpus is synced from the MongoDB specifications repo; jibby intentionally rejects null bytes in keys and regex patterns, per the BSON spec.

`CHANGELOG.md` has an `Unreleased` section; record user-visible behavior changes there.
