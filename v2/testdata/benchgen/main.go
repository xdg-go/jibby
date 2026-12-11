// Command benchgen writes synthetic JSON datasets for benchmarking jibby.
//
// Usage: go -C v2 run ./testdata/benchgen [outdir]   (default: v2/testdata/bench)
//
// Output is deterministic (fixed seed).  The output directory is gitignored.
package main

import (
	"bufio"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type dataset struct {
	name string
	size int // approximate bytes
	gen  func(w *bufio.Writer, r *rand.Rand, size int)
}

func main() {
	outDir := "testdata/bench"
	if len(os.Args) > 1 {
		outDir = os.Args[1]
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		log.Fatal(err)
	}

	sets := []dataset{
		{"mixed.json", 20 << 20, genMixed},
		{"geo.json", 10 << 20, genGeo},
		{"ints.json", 30 << 20, genInts},
		{"text.json", 20 << 20, genText},
	}
	for _, s := range sets {
		path := filepath.Join(outDir, s.name)
		f, err := os.Create(path)
		if err != nil {
			log.Fatal(err)
		}
		w := bufio.NewWriterSize(f, 1<<20)
		s.gen(w, rand.New(rand.NewSource(42)), s.size)
		if err := w.Flush(); err != nil {
			log.Fatal(err)
		}
		if err := f.Close(); err != nil {
			log.Fatal(err)
		}
		st, _ := os.Stat(path)
		fmt.Printf("%-12s %8.1f MB\n", s.name, float64(st.Size())/(1<<20))
	}
}

// countingWriter tracks bytes written so generators can stop at a target size.
type countingWriter struct {
	w *bufio.Writer
	n int
}

func (c *countingWriter) s(str string) { c.n += len(str); c.w.WriteString(str) }

var words = strings.Fields(`lorem ipsum dolor sit amet consectetur adipiscing elit sed do
eiusmod tempor incididunt ut labore et dolore magna aliqua enim ad minim veniam quis
nostrud exercitation ullamco laboris nisi aliquip ex ea commodo consequat duis aute
irure in reprehenderit voluptate velit esse cillum fugiat nulla pariatur excepteur sint
occaecat cupidatat non proident sunt culpa qui officia deserunt mollit anim id est laborum
café naïve über straße 東京 привет`)

func sentence(r *rand.Rand, n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(words[r.Intn(len(words))])
	}
	return b.String()
}

func hex(r *rand.Rand, n int) string {
	const digits = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = digits[r.Intn(16)]
	}
	return string(b)
}

// genMixed resembles mongoexport output: one document per line with ObjectIDs,
// dates, nested documents, string arrays, ints, floats, bools and nulls.
func genMixed(w *bufio.Writer, r *rand.Rand, size int) {
	c := &countingWriter{w: w}
	for i := 0; c.n < size; i++ {
		c.s(`{"_id":{"$oid":"` + hex(r, 24) + `"},`)
		c.s(`"name":"` + sentence(r, 2) + `",`)
		c.s(`"email":"user` + strconv.Itoa(i) + `@example.com",`)
		c.s(`"age":` + strconv.Itoa(18+r.Intn(70)) + `,`)
		c.s(`"balance":` + strconv.FormatFloat(r.Float64()*10000, 'f', 2, 64) + `,`)
		c.s(`"active":` + strconv.FormatBool(r.Intn(2) == 0) + `,`)
		c.s(`"created":{"$date":"20` + fmt.Sprintf("%02d-%02d-%02dT%02d:%02d:%02d.%03dZ", 10+r.Intn(15), 1+r.Intn(12), 1+r.Intn(28), r.Intn(24), r.Intn(60), r.Intn(60), r.Intn(1000)) + `"},`)
		c.s(`"visits":{"$numberLong":"` + strconv.FormatInt(r.Int63n(1<<40), 10) + `"},`)
		c.s(`"address":{"street":"` + strconv.Itoa(r.Intn(9999)) + ` ` + sentence(r, 2) + ` St","city":"` + sentence(r, 1) + `","zip":"` + strconv.Itoa(10000+r.Intn(89999)) + `","geo":[` + strconv.FormatFloat(r.Float64()*180-90, 'f', 6, 64) + `,` + strconv.FormatFloat(r.Float64()*360-180, 'f', 6, 64) + `]},`)
		c.s(`"tags":[`)
		for j, n := 0, r.Intn(6); j < n; j++ {
			if j > 0 {
				c.s(",")
			}
			c.s(`"` + words[r.Intn(len(words))] + `"`)
		}
		c.s(`],"notes":`)
		if r.Intn(3) == 0 {
			c.s("null")
		} else {
			c.s(`"` + sentence(r, 5+r.Intn(15)) + `"`)
		}
		c.s(`,"scores":[`)
		for j, n := 0, r.Intn(8); j < n; j++ {
			if j > 0 {
				c.s(",")
			}
			c.s(strconv.Itoa(r.Intn(100)))
		}
		c.s("]}\n")
	}
}

// genGeo resembles canada.json: one large document of polygon coordinate
// arrays of floats.
func genGeo(w *bufio.Writer, r *rand.Rand, size int) {
	c := &countingWriter{w: w}
	c.s(`{"type":"FeatureCollection","features":[`)
	for f := 0; c.n < size; f++ {
		if f > 0 {
			c.s(",")
		}
		c.s(`{"type":"Feature","properties":{"name":"region` + strconv.Itoa(f) + `"},"geometry":{"type":"Polygon","coordinates":[[`)
		for p, n := 0, 200+r.Intn(800); p < n; p++ {
			if p > 0 {
				c.s(",")
			}
			c.s("[" + strconv.FormatFloat(-140+r.Float64()*90, 'f', -1, 64) + "," + strconv.FormatFloat(40+r.Float64()*40, 'f', -1, 64) + "]")
		}
		c.s("]]}}")
	}
	c.s("]}\n")
}

// genInts writes small (~130 byte) documents with only integer values.
func genInts(w *bufio.Writer, r *rand.Rand, size int) {
	c := &countingWriter{w: w}
	for i := 0; c.n < size; i++ {
		c.s(`{"id":` + strconv.Itoa(i) +
			`,"a":` + strconv.Itoa(r.Intn(1000)) +
			`,"b":` + strconv.Itoa(r.Intn(1000000)) +
			`,"c":` + strconv.Itoa(-r.Intn(100000)) +
			`,"d":` + strconv.FormatInt(r.Int63(), 10) +
			`,"e":` + strconv.Itoa(r.Intn(10)) +
			`,"f":` + strconv.Itoa(r.Intn(1<<30)) +
			`,"g":` + strconv.Itoa(r.Intn(100)) +
			`,"timestamp":` + strconv.FormatInt(1600000000000+r.Int63n(1e11), 10) + "}\n")
	}
}

// genText writes string-heavy documents with long values, some escapes and
// non-ASCII UTF-8.
func genText(w *bufio.Writer, r *rand.Rand, size int) {
	c := &countingWriter{w: w}
	for i := 0; c.n < size; i++ {
		body := sentence(r, 40+r.Intn(200))
		if r.Intn(4) == 0 {
			body = strings.Replace(body, " ", `\n`, 2)
		}
		if r.Intn(8) == 0 {
			body += ` \"quoted\" é😀`
		}
		c.s(`{"user":"` + sentence(r, 1) + `","title":"` + sentence(r, 6) + `","body":"` + body + `","lang":"en","replies":[`)
		for j, n := 0, r.Intn(4); j < n; j++ {
			if j > 0 {
				c.s(",")
			}
			c.s(`{"by":"` + sentence(r, 1) + `","text":"` + sentence(r, 10+r.Intn(40)) + `"}`)
		}
		c.s("]}\n")
	}
}
