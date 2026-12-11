// Command benchcanon converts plain JSON files to canonical Extended JSON v2
// for benchmarking.  Each input file, which may hold a stream of objects, is
// written next to itself as <name>-canonical.json, one document per line.
//
// Usage: go -C v2 run ./testdata/benchcanon testdata/bench/canada.json ...
package main

import (
	"bufio"
	"bytes"
	"io"
	"log"
	"os"
	"strings"

	"github.com/xdg-go/jibby/v2"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func main() {
	for _, path := range os.Args[1:] {
		if err := convert(path); err != nil {
			log.Fatalf("%s: %v", path, err)
		}
	}
}

func convert(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec, err := jibby.NewDecoder(bufio.NewReader(bytes.NewReader(data)))
	if err != nil {
		return err
	}

	outPath := strings.TrimSuffix(path, ".json") + "-canonical.json"
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for {
		doc, err := dec.Decode(nil)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		ext, err := bson.MarshalExtJSON(bson.Raw(doc), true, false)
		if err != nil {
			return err
		}
		w.Write(ext)
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Close()
}
