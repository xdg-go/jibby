# Changelog

## v2/v2.0.1 - 2026-12-09

### Fixes

- The parse error for an invalid `$regularExpression` option now quotes the
  input correctly.
- Legacy `{"$regex": ..., "$options": ...}` with a single option now keeps
  it.  The option was dropped, so `"$options": "i"` decoded with no options,
  and an invalid single option such as `"0"` went unreported.

## v0.1.11 - 2026-12-09

### Fixes

- The parse error for an invalid `$regularExpression` option now quotes the
  input correctly.
- Legacy `{"$regex": ..., "$options": ...}` with a single option now keeps
  it.  The option was dropped, so `"$options": "i"` decoded with no options,
  and an invalid single option such as `"0"` went unreported.

## Unreleased (v2)

### Performance

- Strings decode about 2x faster: literal runs are copied in bulk rather than
  byte by byte.
- Integers of up to 18 digits are parsed without `strconv`, speeding up
  integer-heavy input by about 20%.
- Arrays with more than 1000 elements no longer allocate for each key.
- The decoder reads directly from the `bufio.Reader`'s buffer instead of
  calling `ReadByte` for every character.  Pretty-printed input decodes up to
  2x faster.
- Compact `$numberInt`, `$numberLong` and `$numberDouble` objects, the usual
  form of canonical Extended JSON, take a fast path, speeding up canonical
  input by 10–30%.
- String and white space scanning test eight bytes at a time.  Long strings
  decode about 75% faster.

### Changes

- The decoder looks ahead by different amounts than before, so a read error
  other than `io.EOF` may surface in a different `Decode` call, or not at all
  when it follows the last document.

### Fixes

- Parse errors for an invalid `$regularExpression` option or a `$dbPointer`
  `$id` of the wrong type no longer repeat input in their context when the
  error is near the end of input.

## v2/v2.0.0 - 2026-12-08

First release of the `github.com/xdg-go/jibby/v2` module.

### Features

- Added the `github.com/xdg-go/jibby/v2` module, built against
  `go.mongodb.org/mongo-driver/v2` v2.10.1.  Its API matches the root module.
  It requires Go 1.25, the driver's minimum.

### Testing

- Synchronized BSON corpus tests with the MongoDB source corpus.
- Uses native Go fuzzing (`go test -fuzz`) in place of go-fuzz.  The fuzz
  seed corpus runs as part of `go test`.
- CI tests on Go 1.25 plus the two newest Go releases.

## v0.1.10 - 2026-12-08

### Dependencies

- Bump the MongoDB Go driver dependency from v1.5.1 to v1.17.10, the final
  v1 release.  This raises the minimum Go version from 1.13 to 1.18, the
  driver's minimum.  The older driver's Decimal128 parser took tens of
  seconds on `$numberDecimal` values with huge exponents (e.g.
  `0E+2147483647`); it now takes microseconds.
- Bump the `github.com/google/uuid` dependency from v1.3.0 to v1.6.0.
  `$uuid` values with an uppercase `URN:UUID:` prefix are now accepted.

### Testing

- Synchronized BSON corpus tests with the MongoDB source corpus.
- CI tests on Go 1.18 plus the two newest Go releases.

## v0.1.9 - 2021-10-27

### Behavior changes

- Following changes to the MongoDB Extended JSON specification, jibby now
  errors on literal null bytes in keys or in regular expression patterns or
  options.  This is a deviation from the JSONTestSuite by Nicholas Seriot,
  which permits nulls in keys, but is consistent with the BSON specification,
  which does not.

### Features

- Added support for the Extended JSON `$uuid` alias for parsing UUID strings
  as binary subtype 4.

### Testing

- Synchronized BSON corpus tests with the MongoDB source corpus.

## v0.1.8 - 2021-04-23

### Dependencies

- Bump MongoDB Go driver dependency to v1.5.1 to address
  [CVE-2021-20329](https://www.cvedetails.com/cve/CVE-2021-20329/)

## v0.1.7 - 2021-04-23

- Fix potential panic reading surrogate pairs across buffer boundaries

## v0.1.6 – 2021-04-04

### Bug fixes

- Add support for surrogate pair unicode escapes

- Fix rune conversion warning for Go 1.15+

## v0.1.5 – 2020-03-17

### Bug fixes

- Fix incorrect regex for `$options`

## v0.1.4 – 2020-03-17

### Behavior changes

- Parse errors returned as `ParseError` type

### Bug fixes

- Parses legacy $date with numeric literal value

## v0.1.3 – 2020-03-06

### Behavior changes

- Added `ErrUnsupportedBOM` as an error type returned for unsupported BOMs

## v0.1.2 – 2020-03-04

### Behavior changes

- Legacy Extended JSON parsing now will not error on ambiguous legacy Extended
  JSON keys: `$regex`, `$options`, `$type`.

### Bug Fixes

- Fix loop closure bug
- Fix special conversion of binary subtype 0x02

## v0.1.1 – 2020-03-03

### Prereqs

- Drop Go driver dependency version to v1.2.1  (tag: v0.1.1)

## v0.1.0 – 2020-03-03

- Initial release
