package pipeline

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

func readCSV(ctx context.Context, r io.Reader, comma rune) *Table {
	// Trimming a tab delimiter would merge empty cells in TSV.
	trim := comma != '\t'
	src := &pieces{r: r, s: &csvSplit{comma: byte(comma), trim: trim}}
	parse := func(ctx context.Context, b []byte) ([]Row, []byte, error) {
		rows, err := parseCSV(ctx, b, comma, trim)
		return rows, nil, err
	}
	first, err := src.next(1)
	var hdr []string
	var head []Row
	if err == nil {
		head, _, err = parse(ctx, first)
		if len(head) > 0 {
			hdr, head = head[0], head[1:]
			hdr[0] = strings.TrimPrefix(hdr[0], "\uFEFF")
		} else {
			err = io.EOF
		}
	}
	t, ch := newRoot(ctx, hdr)
	if err != nil {
		if err != io.EOF {
			t.fail(fmt.Errorf("read header: %w", err))
		}
		close(ch)
		return t
	}
	go func() {
		defer close(ch)
		if t.sendAll(ch, head) {
			parsePieces(t, src, parse, t.sender(ch))
		}
	}()
	return t
}

func (t *Table) sendAll(ch chan<- Row, rows []Row) bool {
	for _, row := range rows {
		if !t.send(ch, row) {
			return false
		}
	}
	return true
}

func (t *Table) sender(ch chan<- Row) func([]Row) bool {
	return func(rows []Row) bool { return t.sendAll(ch, rows) }
}

// io.EOF from a parser means it has all that is wanted, and what is left of src stays unread
func parsePieces[T any](t *Table, src *pieces, parse func(context.Context, []byte) (T, []byte, error), send func(T) bool) {
	type piece struct {
		b, rest []byte
		out     T
		err     error
		done    chan struct{}
	}
	ctx, stop := context.WithCancel(t.run.ctx)
	workers := parallelism(ctx)
	work := make(chan *piece, workers)
	queue := make(chan *piece, workers*2)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for p := range work {
				var rest []byte
				p.out, rest, p.err = parse(ctx, p.b)
				p.rest = bytes.Clone(rest)
				src.recycle(p.b)
				close(p.done)
			}
		})
	}
	defer wg.Wait()
	defer stop()
	go func() {
		defer close(queue)
		defer close(work)
		for ctx.Err() == nil {
			b, err := src.next(pieceSize)
			p := &piece{b: b, err: err, done: make(chan struct{})}
			if b == nil {
				close(p.done)
				if err != io.EOF {
					offer(ctx, queue, p)
				}
				return
			}
			if !offer(ctx, work, p) || !offer(ctx, queue, p) {
				return
			}
		}
	}()
	for p := range queue {
		<-p.done
		for send(p.out) && p.err == nil && p.rest != nil {
			p.out, p.rest, p.err = parse(ctx, p.rest)
		}
		if ctx.Err() != nil {
			return
		}
		if p.err != nil {
			if p.err != io.EOF {
				t.fail(p.err)
			}
			return
		}
	}
}

// parseCSV gives up early once ctx is done; the rows are dropped then anyway.
func parseCSV(ctx context.Context, b []byte, comma rune, trim bool) ([]Row, error) {
	// every rule here is encoding/csv's with LazyQuotes and, when trim is set, TrimLeadingSpace
	c := byte(comma)
	s := csvScratch.Get().(*csvBuf)
	buf, ends, recs := s.buf[:0], s.ends[:0], s.recs[:0]
	defer func() {
		s.buf, s.ends, s.recs = buf, ends, recs
		csvScratch.Put(s)
	}()
	eol := -1
	for i := 0; i < len(b); {
		if n, ok := lineEnd(b, i); ok {
			i += n
			continue
		}
		for more := true; more; {
			if trim {
				for i < len(b) && b[i] != '\n' {
					r, n := rune(b[i]), 1
					if r >= utf8.RuneSelf {
						r, n = utf8.DecodeRune(b[i:])
					}
					if !unicode.IsSpace(r) {
						break
					}
					i += n
				}
			}
			if i == len(b) || b[i] != '"' {
				if eol < i {
					if eol = bytes.IndexByte(b[i:], '\n') + i; eol < i {
						eol = len(b)
					}
				}
				if k := bytes.IndexByte(b[i:eol], c); k >= 0 {
					buf = append(buf, b[i:i+k]...)
					i += k + 1
				} else {
					end := eol
					if end > i && b[end-1] == '\r' {
						end--
					}
					buf = append(buf, b[i:end]...)
					i, more = min(eol+1, len(b)), false
				}
			} else {
				for i++; ; {
					q := bytes.IndexByte(b[i:], '"')
					if q < 0 {
						buf = appendLines(buf, bytes.TrimSuffix(b[i:], []byte("\r")))
						i, more = len(b), false
						break
					}
					buf = appendLines(buf, b[i:i+q])
					i += q + 1
					if i < len(b) && b[i] == '"' {
						buf = append(buf, '"')
						i++
					} else if i < len(b) && b[i] == c {
						i++
						break
					} else if n, ok := lineEnd(b, i); ok {
						i, more = i+n, false
						break
					} else {
						buf = append(buf, '"')
					}
				}
			}
			ends = append(ends, len(buf))
		}
		if recs = append(recs, len(ends)); len(recs)%256 == 0 && ctx.Err() != nil {
			return nil, nil
		}
	}
	rows, cells := make([]Row, len(recs)), make([]string, len(ends))
	f, start := 0, 0
	for r, n := range recs {
		rec, first, base := string(buf[start:ends[n-1]]), f, start
		for ; f < n; f++ {
			cells[f], start = rec[start-base:ends[f]-base], ends[f]
		}
		rows[r] = cells[first:n:n]
	}
	return rows, nil
}

type csvBuf struct {
	buf        []byte
	ends, recs []int
}

var csvScratch = sync.Pool{New: func() any { return new(csvBuf) }}

func lineEnd(b []byte, i int) (int, bool) {
	switch {
	case i == len(b):
		return 0, true
	case b[i] == '\n' || b[i] == '\r' && i+1 == len(b): // encoding/csv drops a \r that ends the input
		return 1, true
	case b[i] == '\r' && b[i+1] == '\n':
		return 2, true
	}
	return 0, false
}

// encoding/csv turns \r\n into \n inside quoted fields as well
func appendLines(buf, s []byte) []byte {
	for {
		k := bytes.Index(s, []byte("\r\n"))
		if k < 0 {
			return append(buf, s...)
		}
		buf, s = append(buf, s[:k]...), s[k+1:]
	}
}

// pieceSize is roughly how many bytes each parser gets at a time.
const pieceSize = 64 << 10

// pieces cuts its input into runs of whole records.
type pieces struct {
	r    io.Reader
	s    splitter
	buf  []byte
	err  error
	pool sync.Pool
}

type splitter interface {
	scan(b []byte, eof bool)
	pos() *splitPos
}

type splitPos struct {
	end  int // bytes scanned so far
	last int // offset just past the last complete record
}

func (p *splitPos) pos() *splitPos { return p }

// next returns at least want bytes of whole records, or fewer when the input
// pauses, so a live feed is not held back. At the end it returns the rest,
// complete or not, as encoding/csv would; after a read error the unfinished
// record is dropped and the error comes back on the following call.
func (c *pieces) next(want int) ([]byte, error) {
	pos := c.s.pos()
	for c.err == nil && pos.last < want {
		if len(c.buf) == cap(c.buf) {
			nb := c.get(max(2*cap(c.buf), pieceSize+pieceSize/2))
			c.buf = append(nb, c.buf...)
		}
		room := cap(c.buf) - len(c.buf)
		n, err := c.r.Read(c.buf[len(c.buf):cap(c.buf)])
		c.buf = c.buf[:len(c.buf)+n]
		c.err = err
		c.s.scan(c.buf, err != nil)
		if n < room && pos.last > 0 {
			break
		}
	}
	end := pos.last
	if c.err == io.EOF {
		end = len(c.buf)
	}
	if end == 0 {
		return nil, c.err
	}
	out := c.buf[:end]
	c.buf = append(c.get(cap(c.buf)), c.buf[end:]...)
	pos.end -= end
	pos.last = 0
	return out, nil
}

// unread puts back the tail of the piece next returned last.
func (c *pieces) unread(tail []byte) {
	c.buf = append(append(c.get(len(tail)+cap(c.buf)), tail...), c.buf...)
	pos := c.s.pos()
	pos.end += len(tail)
	pos.last += len(tail)
}

func (c *pieces) get(n int) []byte {
	if b, ok := c.pool.Get().(*[]byte); ok && cap(*b) >= n {
		return (*b)[:0]
	}
	return make([]byte, 0, n)
}

func (c *pieces) recycle(b []byte) {
	b = b[:0]
	c.pool.Put(&b)
}

// csvSplit tracks where records end under the rules encoding/csv applies
// with LazyQuotes: a quote opens a quoted field only at the start of a
// field (after leading space when trimming), "" inside one is a literal
// quote, and a closing quote counts only before a delimiter or line end.
type csvSplit struct {
	splitPos
	comma byte
	trim  bool
	state uint8
}

const (
	csvStart  = iota // at the start of a field
	csvPlain         // inside an unquoted field
	csvQuoted        // inside a quoted field
	csvQuote         // just after a quote inside a quoted field
)

// scan advances over b from where it stopped. It pauses before bytes it
// cannot judge without more input unless eof is set.
func (s *csvSplit) scan(b []byte, eof bool) {
	i, slow := s.end, 0
	for i < len(b) {
		if i >= slow && s.state <= csvPlain {
			// a line with no quote in it ends a record wherever it started
			nl := bytes.IndexByte(b[i:], '\n')
			if nl >= 0 && bytes.IndexByte(b[i:i+nl], '"') < 0 {
				i += nl + 1
				s.last, s.state = i, csvStart
				continue
			}
			if slow = i + nl + 1; nl < 0 {
				slow = len(b)
			}
		}
		c := b[i]
		switch s.state {
		case csvStart:
			switch {
			case c == '\n':
				s.last = i + 1
			case c == '"':
				s.state = csvQuoted
			case c == s.comma:
			case s.trim && (c == ' ' || c == '\t' || c == '\r' || c == '\v' || c == '\f'):
			case s.trim && c >= utf8.RuneSelf:
				if !eof && !utf8.FullRune(b[i:]) {
					s.end = i
					return
				}
				r, n := utf8.DecodeRune(b[i:])
				if !unicode.IsSpace(r) {
					s.state = csvPlain
				}
				i += n
				continue
			default:
				s.state = csvPlain
			}
		case csvPlain:
			for i < len(b) && b[i] != s.comma && b[i] != '\n' {
				i++
			}
			if i == len(b) {
				continue
			}
			if b[i] == '\n' {
				s.last = i + 1
			}
			s.state = csvStart
		case csvQuoted:
			j := bytes.IndexByte(b[i:], '"')
			if j < 0 {
				i = len(b)
				continue
			}
			i += j
			s.state = csvQuote
		case csvQuote:
			switch {
			case c == '"':
				s.state = csvQuoted
			case c == s.comma:
				s.state = csvStart
			case c == '\n':
				s.last = i + 1
				s.state = csvStart
			case c == '\r' && i+1 == len(b) && !eof:
				s.end = i
				return
			case c == '\r' && i+1 < len(b) && b[i+1] == '\n':
				s.last = i + 2
				s.state = csvStart
				i++
			default:
				s.state = csvQuoted
				continue
			}
		}
		i++
	}
	s.end = i
}
