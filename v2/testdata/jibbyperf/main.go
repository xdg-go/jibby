package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/ioutil"
	"log"
	"os"
	"slices"
	"time"

	"github.com/xdg-go/jibby/v2"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: jibbyperf <json file>")
	}
	inputFile := os.Args[1]
	jsonData, err := ioutil.ReadFile(inputFile)
	if err != nil {
		log.Fatal(err)
	}
	measure("jibby", jsonData, func(in []byte) time.Duration { return benchJibby(in, false) })
	measure("jibby extjson", jsonData, func(in []byte) time.Duration { return benchJibby(in, true) })
	measure("driver extjson", jsonData, benchMongoDriverRW)
	measure("naive json->bson", jsonData, benchNaive)
}

// One pass over a small file takes about a millisecond, too short to time
// reliably, so measure repeats each pass at least minRuns times and for at
// least minTime.
const (
	minRuns = 5
	minTime = time.Second
)

// measure reports the median throughput of pass over input, after one
// untimed warm-up pass.  pass returns the time it took.
func measure(label string, input []byte, pass func([]byte) time.Duration) {
	pass(input)
	var times []time.Duration
	var total time.Duration
	for len(times) < minRuns || total < minTime {
		elapsed := pass(input)
		times = append(times, elapsed)
		total += elapsed
	}
	slices.Sort(times)
	reportResult(label, len(input), times[len(times)/2])
}

func benchJibby(input []byte, extJSON bool) time.Duration {
	bson := make([]byte, 0, 256)

	jsonReader := bufio.NewReader(bytes.NewReader(input))
	jib, err := jibby.NewDecoder(jsonReader)
	if err != nil {
		log.Fatal(err)
	}
	jib.ExtJSON(extJSON)

	start := time.Now()
	for {
		bson = bson[0:0]
		bson, err = jib.Decode(bson)
		if err != nil {
			if err == io.EOF {
				break
			}
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func benchMongoDriverRW(input []byte) time.Duration {
	var err error
	jsonReader := (bytes.NewReader(input))

	vr, err := bson.NewExtJSONValueReader(jsonReader, false)
	if err != nil {
		log.Fatal(err)
	}

	// first, we need to discover what mode we are in.
	// 1. doc mode, where each document is separated by 0 or more whitespace
	// 2. array mode, where each document is an entry in a top-level array
	var ar bson.ArrayReader
	switch vr.Type() {
	case bson.TypeEmbeddedDocument:
	case bson.TypeArray:
		ar, err = vr.ReadArray()
		if err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("JSON format unsupported by Go driver")
	}

	// Driver v2 doesn't export bsonrw.Copier; decoding into bson.Raw
	// performs the same document copy.
	dec := bson.NewDecoder(vr)
	start := time.Now()
	for {
		if ar != nil {
			evr, err := ar.ReadValue()
			if err != nil {
				if err == bson.ErrEOA {
					break
				}
				log.Fatal(err)
			}

			if evr.Type() != bson.TypeEmbeddedDocument {
				log.Fatal("JSON format unsupported by Go driver")
			}
			dec.Reset(evr)
		}

		var doc bson.Raw
		err := dec.Decode(&doc)
		if err != nil {
			if err == io.EOF {
				break
			}
			log.Fatal(err)
		}
	}
	return time.Since(start)
}

func benchNaive(input []byte) time.Duration {
	jsonReader := (bytes.NewReader(input))
	dec := json.NewDecoder(jsonReader)

	start := time.Now()
	for dec.More() {
		var m map[string]interface{}
		err := dec.Decode(&m)
		if err != nil {
			log.Fatal(err)
		}
		buf, err := bson.Marshal(m)
		if err != nil {
			log.Fatal(err)
		}
		_ = buf
	}
	return time.Since(start)
}

func reportResult(label string, size int, elapsed time.Duration) {
	throughput := float64(size) / 1e6 / elapsed.Seconds()
	fmt.Printf("%16s %.2f MB/s\n", label, throughput)
}
