package main

// Stage attribution (2026-12-17): monotonic clock read only at chunk (~1 MiB decompressed) boundaries and sink flushes.
// read/parse/transform/write are sums over hour workers (they overlap in wall time); gold_s is wall time of commit+gold.
import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"time"

	gojson "github.com/goccy/go-json"
)

type stageTimes struct {
	Read  float64 `json:"read_gunzip_s"`
	Parse float64 `json:"parse_s"`
	Trans float64 `json:"transform_validate_s"`
	Write float64 `json:"write_parquet_s"`
}

var jsonParserName = "encoding/json"
var jsonUnmarshal func([]byte, any) error = json.Unmarshal

func initParser() {
	if os.Getenv("BENCH_JSON_PARSER") == "goccy" {
		jsonParserName = "goccy/go-json"
		jsonUnmarshal = gojson.Unmarshal
	}
}

// lineChunks yields complete lines WITH their trailing '\n' (the last line keeps none if the file does not end in '\n'),
// in ~1 MiB chunks, so the clock is read once per chunk instead of once per line. Same lines as bufio.ReadBytes('\n').
type lineChunks struct {
	r   io.Reader
	buf []byte
	eof bool
}

func (c *lineChunks) next() ([][]byte, error) {
	data := c.buf
	tmp := make([]byte, 1<<20)
	size := 0
	for size < 1<<20 {
		n, err := c.r.Read(tmp[:cap(tmp)])
		if n > 0 {
			data = append(data, tmp[:n]...)
			size += n
		}
		if err == io.EOF {
			c.eof = true
			break
		}
		if err != nil {
			return nil, err
		}
	}
	var body []byte
	endsNL := len(data) > 0 && data[len(data)-1] == '\n'
	if c.eof {
		c.buf = nil
		if len(data) == 0 {
			return nil, nil
		}
		body = data
		if endsNL {
			body = body[:len(body)-1]
		}
	} else {
		cut := bytes.LastIndexByte(data, '\n')
		if cut < 0 {
			c.buf = data
			return [][]byte{}, nil
		}
		c.buf = append([]byte(nil), data[cut+1:]...)
		body = data[:cut]
		endsNL = true
	}
	parts := bytes.Split(body, []byte{'\n'})
	out := make([][]byte, 0, len(parts))
	for i, p := range parts {
		if i == len(parts)-1 && !endsNL {
			out = append(out, p)
		} else {
			out = append(out, append(p[:len(p):len(p)], '\n'))
		}
	}
	return out, nil
}

type lapClock struct{ t time.Time }

func newLap() *lapClock { return &lapClock{time.Now()} }
func (c *lapClock) lap() float64 {
	n := time.Now()
	d := n.Sub(c.t).Seconds()
	c.t = n
	return d
}
