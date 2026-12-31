package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

// Format names an input or output encoding.
type Format string

const (
	FormatAuto     Format = "auto"
	FormatCSV      Format = "csv"
	FormatTSV      Format = "tsv"
	FormatJSON     Format = "json"
	FormatNDJSON   Format = "ndjson"
	FormatTable    Format = "table"
	FormatMarkdown Format = "md"
	FormatHTML     Format = "html"
	FormatSQL      Format = "sql"
	FormatZip      Format = "zip"
	FormatXML      Format = "xml"
)

// FormatFromName guesses a format from a file name or URL path.
func FormatFromName(name string) (Format, bool) {
	name = strings.TrimSuffix(strings.TrimSuffix(name, ".gz"), ".zst")
	name = strings.ToLower(strings.TrimSuffix(name, ".gz"))
	switch path.Ext(name) {
	case ".csv":
		return FormatCSV, true
	case ".tsv", ".tab":
		return FormatTSV, true
	case ".json":
		return FormatJSON, true
	case ".ndjson", ".jsonl":
		return FormatNDJSON, true
	case ".xlsx":
		return FormatXLSX, true
	case ".parquet", ".pq":
		return FormatParquet, true
	case ".md":
		return FormatMarkdown, true
	case ".html", ".htm":
		return FormatHTML, true
	case ".sql":
		return FormatSQL, true
	case ".zip":
		return FormatZip, true
	case ".xml":
		return FormatXML, true
	case ".ods":
		return FormatODS, true
	case ".avro":
		return FormatAvro, true
	}
	return "", false
}

// Open returns a buffered reader for a file path, an http(s) URL, or stdin
// ("" or "-"), transparently decompressing gzip, plus the format guessed
// from the name or content when hint is auto.
func Open(ctx context.Context, src string, hint Format) (io.Reader, Format, func() error, error) {
	var r io.Reader
	closeFn := func() error { return nil }
	switch {
	case src == "" || src == "-":
		r = os.Stdin
	case strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://"):
		r = newRemote(ctx, src)
	case IsCloud(src):
		u, sign, err := cloudURL(src)
		if err != nil {
			return nil, "", nil, err
		}
		rm := newRemote(ctx, u)
		rm.sign = sign
		r = rm
	default:
		f, err := os.Open(src)
		if err != nil {
			return nil, "", nil, err
		}
		r, closeFn = f, f.Close
	}
	if l := ledgerFrom(ctx); l != nil {
		if f, ok := r.(*os.File); ok && f != os.Stdin {
			l.file(src)
		} else if src == "" || src == "-" {
			r = l.stream("stdin", r)
		} else {
			r = l.stream(src, r)
		}
	}
	if f, ok := r.(*os.File); ok {
		rf := randomAccessFormat(src, f)
		if rf == FormatZip {
			entry, name, err := zipEntry(f)
			if err != nil {
				closeFn()
				return nil, "", nil, err
			}
			fileClose := closeFn
			r, src, closeFn = entry, name, func() error { entry.Close(); return fileClose() }
			if fm, _ := FormatFromName(name); fm == FormatXLSX || fm == FormatParquet || fm == FormatODS {
				return r, fm, closeFn, nil // these spool the entry to a temporary file themselves
			}
		} else if rf != "" {
			return f, rf, closeFn, nil // xlsx and parquet need the seekable file itself
		}
	}
	br, ra, err := decompress(r, false, parallelism(ctx) > 1)
	if err != nil {
		closeFn()
		return nil, "", nil, err
	}
	if ra != nil {
		stop := context.AfterFunc(ctx, func() { ra.close(ctx.Err()) })
		fileClose := closeFn
		closeFn = func() error {
			stop()
			ra.close(context.Canceled)
			return fileClose()
		}
	}
	f := hint
	if f == "" || f == FormatAuto {
		f = guessFormat(src, br)
	}
	return br, f, closeFn, nil
}

// Decompress returns r with gzip or zstd compression and a UTF-16 byte order
// mark removed, detected from the first bytes. Open and the watch follower
// share it, so a growing .gz file is read the same way as a finished one.
// live is for a reader that never reports EOF: gzip members are then read
// one at a time, so the last rows of a member are delivered as soon as they
// are decoded instead of being held while the reader waits for the next
// member's header to appear.
func Decompress(r io.Reader, live bool) (*bufio.Reader, error) {
	br, _, err := decompress(r, live, false)
	return br, err
}

// decompress with ahead set decodes gzip on its own goroutine; the caller
// must close the returned reader once it stops reading.
func decompress(r io.Reader, live, ahead bool) (*bufio.Reader, *aheadReader, error) {
	br := bufio.NewReaderSize(r, 1<<20)
	var ra *aheadReader
	magic, _ := br.Peek(2)
	switch {
	case len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b:
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, nil, err
		}
		switch {
		case live:
			gz.Multistream(false)
			br = bufio.NewReaderSize(&liveGzip{src: br, gz: gz}, 1<<20)
		case ahead:
			ra = readAhead(gz)
			br = bufio.NewReaderSize(ra, 1<<20)
		default:
			br = bufio.NewReaderSize(gz, 1<<20)
		}
	case len(magic) == 2 && magic[0] == 0x28 && magic[1] == 0xb5: // zstd
		zr, err := zstd.NewReader(br)
		if err != nil {
			return nil, nil, err
		}
		br = bufio.NewReaderSize(zr, 1<<20)
	}
	if bom, _ := br.Peek(2); len(bom) == 2 && (bom[0] == 0xff && bom[1] == 0xfe || bom[0] == 0xfe && bom[1] == 0xff) {
		br.Discard(2)
		br = bufio.NewReaderSize(newUTF16Reader(br, bom[0] == 0xfe), 1<<20)
	}
	return br, ra, nil
}

// aheadReader keeps a few decoded chunks in front of its reader, so
// decompression and parsing run on separate cores.
type aheadReader struct {
	full chan aheadChunk
	free chan []byte
	done chan struct{}
	once sync.Once
	err  error
	cur  aheadChunk
	off  int
}

type aheadChunk struct {
	b   []byte
	err error
}

const aheadChunks = 8

func readAhead(r io.Reader) *aheadReader {
	a := &aheadReader{full: make(chan aheadChunk, aheadChunks), free: make(chan []byte, aheadChunks+1), done: make(chan struct{})}
	for range aheadChunks + 1 {
		a.free <- make([]byte, 256<<10)
	}
	go a.fill(r)
	return a
}

func (a *aheadReader) fill(r io.Reader) {
	for {
		var b []byte
		select {
		case b = <-a.free:
		case <-a.done:
			return
		}
		n, err := r.Read(b)
		select {
		case a.full <- aheadChunk{b[:n], err}:
		case <-a.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (a *aheadReader) Read(p []byte) (int, error) {
	for a.off == len(a.cur.b) {
		if a.cur.err != nil {
			return 0, a.cur.err
		}
		if a.cur.b != nil {
			a.free <- a.cur.b[:cap(a.cur.b)]
		}
		select {
		case a.cur = <-a.full:
			a.off = 0
		case <-a.done:
			return 0, a.err
		}
	}
	n := copy(p, a.cur.b[a.off:])
	a.off += n
	return n, nil
}

func (a *aheadReader) close(err error) {
	a.once.Do(func() {
		a.err = err
		close(a.done)
	})
}

// liveGzip reads a growing gzip file member by member. Go's reader would
// otherwise hold the final decoded bytes of a member while it blocks on the
// next header, which on a followed file may never come.
type liveGzip struct {
	src io.Reader
	gz  *gzip.Reader
}

func (l *liveGzip) Read(p []byte) (int, error) {
	for {
		n, err := l.gz.Read(p)
		if err != io.EOF {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
		if err := l.gz.Reset(l.src); err != nil { // blocks until the next member arrives
			return 0, err
		}
		l.gz.Multistream(false)
	}
}

func guessFormat(name string, br *bufio.Reader) Format {
	f, named := FormatFromName(name)
	if named && f != FormatJSON && f != FormatMarkdown && f != FormatHTML && f != FormatSQL && f != FormatZip {
		return f
	}
	head, _ := br.Peek(4096)
	t := bytes.TrimLeft(head, " \t\r\n\uFEFF")
	switch {
	case len(t) > 0 && t[0] == '{':
		perRow, whole := objectPerRow(t)
		if !whole { // the first object runs past the peek, and only its end tells the two apart
			far, _ := br.Peek(br.Size())
			perRow, _ = objectPerRow(far[len(head)-len(t):])
		}
		if perRow {
			return FormatNDJSON
		}
		return FormatJSON
	case f == FormatJSON:
		return f
	case bytes.HasPrefix(head, avroMagic):
		return FormatAvro
	case len(t) > 0 && t[0] == '<':
		return FormatXML
	case len(t) > 0 && t[0] == '[':
		return FormatJSON
	case bytes.Count(t, []byte("\t")) > bytes.Count(t, []byte(",")):
		return FormatTSV
	}
	return FormatCSV
}

func objectPerRow(head []byte) (perRow, whole bool) {
	dec := json.NewDecoder(bytes.NewReader(head))
	depth, wrapsArray := 0, false
	var last json.Token
	for {
		tok, err := dec.Token()
		if err != nil {
			return !wrapsArray, false
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			wrapsArray = wrapsArray || tok == json.Delim('{') && last == json.Delim('[')
			depth++
		case json.Delim('}'), json.Delim(']'):
			if depth--; depth == 0 {
				return dec.More() || !wrapsArray, true
			}
		}
		last = tok
	}
}

// Read streams rows from r. Cancelling ctx stops the pipeline; errors are
// reported by Table.Err once the Rows channel closes.
func Read(ctx context.Context, r io.Reader, f Format) *Table {
	switch f {
	case FormatCSV:
		br, ok := r.(*bufio.Reader)
		if !ok {
			br = bufio.NewReader(r)
		}
		return readCSV(ctx, br, sniffDelimiter(br))
	case FormatTSV:
		return readCSV(ctx, r, '\t')
	case FormatNDJSON, FormatJSON, "jsonl":
		return readJSON(ctx, r, f == FormatJSON)
	case FormatXLSX:
		return ReadXLSX(ctx, r, "")
	case FormatODS:
		return ReadODS(ctx, r, "")
	case FormatParquet:
		return ReadParquet(ctx, r)
	case FormatXML:
		return ReadXML(ctx, r)
	case FormatAvro:
		return ReadAvro(ctx, r)
	}
	t, ch := newRoot(ctx, nil)
	t.fail(fmt.Errorf("unsupported input format %q", f))
	close(ch)
	return t
}

func readJSON(ctx context.Context, r io.Reader, array bool) *Table {
	if !array && parallelism(ctx) > 1 {
		return readNDJSON(ctx, r)
	}
	dec := json.NewDecoder(r)
	if array {
		for {
			tok, err := dec.Token()
			if err != nil {
				t, ch := newRoot(ctx, nil)
				if err != io.EOF {
					t.fail(fmt.Errorf("json: no array found: %w", err))
				}
				close(ch)
				return t
			}
			if d, ok := tok.(json.Delim); ok && d == '[' {
				break
			}
		}
	}
	var keys []string
	first := map[string]any{}
	err := io.EOF
	if !array || dec.More() {
		keys, first, err = firstObject(dec)
	}
	t, ch := newRoot(ctx, keys)
	if err != nil {
		if err != io.EOF {
			t.fail(fmt.Errorf("read first object: %w", err))
		}
		close(ch)
		return t
	}
	go func() {
		defer close(ch)
		obj := first
		for {
			if !t.send(ch, objToRow(obj, t.Header)) {
				return
			}
			if array && !dec.More() {
				return
			}
			obj = map[string]any{}
			if err := dec.Decode(&obj); err != nil {
				if err != io.EOF {
					t.fail(err)
				}
				return
			}
		}
	}()
	return t
}

func readNDJSON(ctx context.Context, r io.Reader) *Table {
	src := &pieces{r: r, s: &jsonSplit{}}
	var keys []string
	var obj map[string]any
	var dec *json.Decoder
	first, err := src.next(1)
	if err == nil {
		dec = json.NewDecoder(bytes.NewReader(first))
		keys, obj, err = firstObject(dec)
	}
	t, ch := newRoot(ctx, keys)
	if err != nil {
		if err != io.EOF {
			t.fail(fmt.Errorf("read first object: %w", err))
		}
		close(ch)
		return t
	}
	parse := func(ctx context.Context, b []byte) ([]Row, []byte, error) {
		rows, err := decodeObjects(ctx, json.NewDecoder(bytes.NewReader(b)), keys)
		return rows, nil, err
	}
	go func() {
		defer close(ch)
		rest, err := decodeObjects(t.run.ctx, dec, keys)
		if !t.send(ch, objToRow(obj, keys)) || !t.sendAll(ch, rest) {
			return
		}
		if err != nil {
			t.fail(err)
			return
		}
		parsePieces(t, src, parse, t.sender(ch))
	}()
	return t
}

func decodeObjects(ctx context.Context, dec *json.Decoder, header []string) ([]Row, error) {
	var rows []Row
	for {
		obj := map[string]any{}
		if err := dec.Decode(&obj); err != nil {
			if err == io.EOF {
				err = nil
			}
			return rows, err
		}
		if rows = append(rows, objToRow(obj, header)); len(rows)%256 == 0 && ctx.Err() != nil {
			return nil, nil
		}
	}
}

type jsonSplit struct {
	splitPos
	depth    int
	inString bool
	escaped  bool
	started  bool // a value has begun since the last cut
	probedAt int
}

func (s *jsonSplit) scan(b []byte, _ bool) {
	i := s.end
	for i < len(b) {
		if s.inString {
			switch {
			case s.escaped:
				s.escaped = false
			case b[i] == '\\':
				s.escaped = true
			case b[i] == '"':
				s.inString = false
			default:
				j := bytes.IndexAny(b[i:], `"\`)
				if j < 0 {
					j = len(b) - i
				}
				i += j
				continue
			}
			i++
			continue
		}
		switch b[i] {
		case '"':
			s.inString, s.started = true, true
		case '{', '[':
			s.depth++
			s.started = true
		case '}', ']':
			if s.depth--; s.depth <= 0 {
				s.depth, s.started, s.last = 0, false, i+1
			}
		case '\n':
			if s.depth == 0 && s.started {
				s.started, s.last = false, i+1
			}
		case ' ', '\t', '\r':
		default:
			s.started = true
		}
		i++
	}
	s.end = i
	if s.last > 0 {
		s.probedAt = 0
		return
	}
	// A broken line never closes; hand it over so decoding fails before the rest is buffered.
	if len(b) >= max(1<<20, 2*s.probedAt) {
		s.probedAt = len(b)
		var v json.RawMessage
		if err := json.NewDecoder(bytes.NewReader(b)).Decode(&v); err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
			s.last = len(b)
		}
	}
}

// firstObject decodes one object token by token so the column order is
// the order the keys were written in.
func firstObject(dec *json.Decoder) ([]string, map[string]any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, nil, fmt.Errorf("json: expected an object, got %v", tok)
	}
	var keys []string
	m := map[string]any{}
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, nil, err
		}
		name := fmt.Sprint(k)
		if _, dup := m[name]; !dup {
			keys = append(keys, name)
		}
		m[name] = v
	}
	_, err = dec.Token() // closing brace
	return keys, m, err
}

func objToRow(m map[string]any, header []string) Row {
	row := make(Row, len(header))
	for i, k := range header {
		row[i] = scalar(m[k])
	}
	return row
}

func scalar(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// randomAccessFormat recognises a workbook or Parquet file by extension or
// by its signature; these formats cannot be streamed through a pipe.
func randomAccessFormat(name string, f *os.File) Format {
	if fm, _ := FormatFromName(name); fm == FormatXLSX || fm == FormatParquet || fm == FormatZip || fm == FormatODS {
		return fm
	}
	if f == os.Stdin {
		return ""
	}
	var magic [4]byte
	if n, _ := f.ReadAt(magic[:], 0); n == 4 {
		switch string(magic[:]) {
		case "PK\x03\x04": // a spreadsheet package, or a zip archive with a data file inside
			return zipKind(f)
		case "PAR1":
			return FormatParquet
		}
	}
	return ""
}
