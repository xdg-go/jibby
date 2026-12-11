package jibby

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// BenchmarkDecode decodes every file in testdata/bench, which is gitignored.
// Generate it with `go -C v2 run ./testdata/benchgen`.
func BenchmarkDecode(b *testing.B) {
	files, _ := filepath.Glob(filepath.Join("testdata", "bench", "*.json"))
	if len(files) == 0 {
		b.Skip("no benchmark data; run `go -C v2 run ./testdata/benchgen`")
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			b.Fatal(err)
		}
		name := strings.TrimSuffix(filepath.Base(f), ".json")
		for _, ext := range []bool{false, true} {
			label := name
			if ext {
				label += "/extjson"
			} else {
				label += "/plain"
			}
			b.Run(label, func(b *testing.B) {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				out := make([]byte, 0, 1<<16)
				for i := 0; i < b.N; i++ {
					dec, err := NewDecoder(bufio.NewReaderSize(bytes.NewReader(data), 8192))
					if err != nil {
						b.Fatal(err)
					}
					dec.ExtJSON(ext)
					for {
						doc, err := dec.Decode(out[:0])
						if err == io.EOF {
							break
						}
						if err != nil {
							b.Fatal(err)
						}
						out = doc
					}
				}
			})
		}
	}
}
