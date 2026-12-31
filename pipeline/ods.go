package pipeline

import (
	"archive/zip"
	"bufio"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/klauspost/compress/flate"
)

// FormatODS is an OpenDocument spreadsheet, what LibreOffice Calc saves.
const FormatODS Format = "ods"

// ReadODS streams one sheet of an OpenDocument spreadsheet: the sheet
// named or numbered (from 1) by sheet, or the first when sheet is "". The
// first row is the header. Typed cells give their value, not their display
// text, so 1,250.00 shown in the sheet is read as 1250.
func ReadODS(ctx context.Context, r io.Reader, sheet string) *Table {
	t, ch := newRoot(ctx, nil)
	f, size, cleanup, err := seekable(r)
	if err != nil {
		t.fail(err)
		close(ch)
		return t
	}
	zr, err := zip.NewReader(f, size)
	var content *zip.File
	if err == nil {
		for _, e := range zr.File {
			if e.Name == "content.xml" {
				content = e
			}
		}
		if content == nil {
			err = fmt.Errorf("not an OpenDocument spreadsheet: no content.xml")
		}
	}
	if err != nil {
		cleanup()
		t.fail(err)
		close(ch)
		return t
	}
	zr.RegisterDecompressor(zip.Deflate, flate.NewReader)
	rc, err := content.Open()
	if err != nil {
		cleanup()
		t.fail(err)
		close(ch)
		return t
	}
	src := &pieces{r: rc, s: &xmlSplit{name: "table-row"}}
	head, err := odsHead(ctx, src, sheet)
	if len(head) > 0 {
		t.Header, head[0].cells = head[0].cells, slices.Clone(head[0].cells)
		head[0].n--
	}
	send := func(rows []odsRow) bool {
		for _, r := range rows {
			for ; r.n > 0; r.n-- {
				row := r.cells
				if r.n > 1 {
					row = slices.Clone(row) // stages change a row's cells in place
				}
				if !t.send(ch, row) {
					return false
				}
			}
		}
		return true
	}
	go func() {
		defer close(ch)
		defer cleanup()
		defer rc.Close()
		if !send(head) {
			return
		}
		if err == nil {
			parsePieces(t, src, odsRows, send)
		} else if err != io.EOF {
			t.fail(err)
		}
	}()
	return t
}

type odsRow struct {
	cells Row
	n     int // table:number-rows-repeated
}

// odsHead finds the wanted sheet and returns its first rows; io.EOF says the sheet ended with them
func odsHead(ctx context.Context, src *pieces, sheet string) ([]odsRow, error) {
	want, _ := strconv.Atoi(sheet)
	var names []string
	found := false
	for {
		b, err := src.next(1)
		if b == nil {
			if err == io.EOF && len(names) == 0 {
				err = errors.New("not an OpenDocument spreadsheet: content.xml holds no sheet")
			} else if err == io.EOF && !found {
				err = fmt.Errorf("sheet %q not found (spreadsheet has %d sheets: %s)", sheet, len(names), strings.Join(names, ", "))
			}
			return nil, err
		}
		if err := checkUTF8(b); err != nil {
			return nil, err
		}
		for i := 0; !found; {
			_, kind, name, attrs, next := xmlNext(b, i)
			if i = next; kind == xmlDone {
				if i < len(b) {
					return nil, errCutXML
				}
				break
			}
			if kind != xmlOpen && kind != xmlEmpty || string(name) != "table" {
				continue
			}
			var title []byte
			xmlAttrs(attrs, func(k, v []byte) {
				if title == nil && string(k) == "name" {
					title = v
				}
			})
			names = append(names, string(title))
			n := len(names)
			if found = sheet == "" && n == 1 || want > 0 && n == want || want == 0 && sheet != "" && strings.EqualFold(string(title), sheet); found {
				if kind == xmlEmpty {
					return nil, io.EOF
				}
				b = b[i:]
			}
		}
		if found {
			rows, rest, err := odsRows(ctx, b)
			if rest != nil {
				src.unread(rest)
			}
			if len(rows) > 0 || err != nil {
				return rows, err
			}
		}
	}
}

// odsRows returns io.EOF with the rows when the sheet ends inside b.
func odsRows(ctx context.Context, b []byte) ([]odsRow, []byte, error) {
	var rows []odsRow
	var cells []string
	var text, kind, value, date, clock, truth, repeat []byte
	start, width, gap, copies, built := 0, 0, 0, 1, 0
	inRow, depth, hidden, paragraphs := false, 0, 0, 0
	first := func(dst *[]byte, v []byte) {
		if *dst == nil {
			*dst = v
		}
	}
	for i := 0; ; {
		chars, tok, name, attrs, next := xmlNext(b, i)
		if depth > 0 && hidden == 0 {
			text = appendXMLText(text, chars, false)
		}
		if i = next; tok == xmlDone {
			if i < len(b) || inRow {
				return rows, nil, errCutXML
			}
			return rows, nil, nil
		}
		opens, closes := tok == xmlOpen || tok == xmlEmpty, tok == xmlClose || tok == xmlEmpty
		switch {
		case tok == xmlCDATA:
			if depth > 0 && hidden == 0 {
				text = appendXMLText(text, name, true)
			}
		case tok == xmlOther:
		case opens && string(name) == "table":
			return rows, nil, errNestedTable
		case closes && string(name) == "table-row":
			if n := len(cells); inRow && n > start {
				width = n - start
				if rows = append(rows, odsRow{cells[start:n:n], copies}); len(rows)%256 == 0 && ctx.Err() != nil {
					return nil, nil, nil
				}
				if built += width; built > cellBudget {
					return rows, b[i:], nil
				}
			}
			inRow, depth = false, 0 // a piece ends here, so nothing may carry past it
		case depth > 0:
			if opens {
				if depth++; hidden == 0 {
					switch string(name) {
					case "p":
						if paragraphs > 0 {
							text = append(text, '\n')
						}
						paragraphs++
					case "s":
						var count []byte
						xmlAttrs(attrs, func(k, v []byte) {
							if string(k) == "c" {
								first(&count, v)
							}
						})
						for range min(odsCount(count), maxCellText) {
							text = append(text, ' ')
						}
					case "tab":
						text = append(text, '\t')
					case "line-break":
						text = append(text, '\n')
					case "annotation", "ruby-text": // a comment and a reading aid, neither the cell's own text
						hidden = depth
					}
				}
			}
			if closes {
				if depth--; depth < hidden {
					hidden = 0
				}
				if depth == 0 {
					cells, gap = odsCell(cells, start, gap, kind, value, date, clock, truth, text, repeat)
				}
			}
		case !inRow:
			if tok == xmlOpen && string(name) == "table-row" {
				repeat = nil
				xmlAttrs(attrs, func(k, v []byte) {
					if string(k) == "number-rows-repeated" {
						first(&repeat, v)
					}
				})
				if cap(cells)-len(cells) < width {
					cells = make([]string, 0, min(64*width, cellBudget+width))
				}
				inRow, start, gap, copies = true, len(cells), 0, min(odsCount(repeat), 100000)
			} else if tok == xmlClose && string(name) == "table" {
				return rows, nil, io.EOF
			}
		case opens && (string(name) == "table-cell" || string(name) == "covered-table-cell"):
			text, kind, value, date, clock, truth, repeat = text[:0], nil, nil, nil, nil, nil, nil
			xmlAttrs(attrs, func(k, v []byte) {
				switch string(k) {
				case "value-type":
					first(&kind, v)
				case "value":
					first(&value, v)
				case "date-value":
					first(&date, v)
				case "time-value":
					first(&clock, v)
				case "boolean-value":
					first(&truth, v)
				case "number-columns-repeated":
					first(&repeat, v)
				}
			})
			if depth, hidden, paragraphs = 1, 0, 0; tok == xmlEmpty {
				depth = 0
				cells, gap = odsCell(cells, start, gap, kind, value, date, clock, truth, text, repeat)
			}
		}
	}
}

// pieces are cut at every row end, a nested table's too, so a sheet that holds one cannot be put together
var errNestedTable = errors.New("ods: a table nested inside the sheet cannot be read")

// 32767 characters is the most Excel keeps in a cell
const maxCellText = 32767

// empty cells wait in gap until a value follows, so the padding LibreOffice ends a row with is never built
func odsCell(cells []string, start, gap int, kind, value, date, clock, truth, text, repeat []byte) ([]string, int) {
	v := text
	switch string(kind) {
	case "float", "percentage", "currency":
		v = value
	case "date":
		v = date
	case "time":
		v = clock
	case "boolean":
		v = truth
	}
	if len(v) == 0 {
		v = text
	}
	n := min(odsCount(repeat), maxColumns-(len(cells)-start)-gap)
	if len(v) == 0 {
		return cells, gap + n
	}
	for ; gap > 0 && n > 0; gap-- {
		cells = append(cells, "")
	}
	s := string(v)
	for ; n > 0; n-- {
		cells = append(cells, s)
	}
	return cells, gap
}

func odsCount(v []byte) int {
	if n, err := strconv.Atoi(string(v)); err == nil && n > 1 {
		return n
	}
	return 1
}

// writeODS writes a one-sheet OpenDocument spreadsheet. Canonical numbers
// and dates become typed cells so Calc sees numbers, not text.
func writeODS(w io.Writer, t *Table) (int, error) {
	zw := zip.NewWriter(w)
	// The mimetype entry must come first, stored, with its size and checksum
	// in the local header and no data descriptor, or Calc will not open it.
	mt := []byte("application/vnd.oasis.opendocument.spreadsheet")
	mime, err := zw.CreateRaw(&zip.FileHeader{Name: "mimetype", Method: zip.Store, CRC32: crc32.ChecksumIEEE(mt),
		CompressedSize64: uint64(len(mt)), UncompressedSize64: uint64(len(mt))})
	if err != nil {
		return 0, err
	}
	mime.Write(mt)
	manifest, err := zw.Create("META-INF/manifest.xml")
	if err != nil {
		return 0, err
	}
	io.WriteString(manifest, `<?xml version="1.0" encoding="UTF-8"?>
<manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.2">
 <manifest:file-entry manifest:full-path="/" manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/>
 <manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/>
</manifest:manifest>
`)
	content, err := zw.Create("content.xml")
	if err != nil {
		return 0, err
	}
	bw := bufio.NewWriterSize(content, 1<<20)
	bw.WriteString(`<?xml version="1.0" encoding="UTF-8"?>
<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" xmlns:style="urn:oasis:names:tc:opendocument:xmlns:style:1.0" xmlns:number="urn:oasis:names:tc:opendocument:xmlns:datastyle:1.0" office:version="1.2">
<office:automatic-styles>
<number:date-style style:name="N1"><number:year number:style="long"/><number:text>-</number:text><number:month number:style="long"/><number:text>-</number:text><number:day number:style="long"/></number:date-style>
<number:date-style style:name="N2"><number:year number:style="long"/><number:text>-</number:text><number:month number:style="long"/><number:text>-</number:text><number:day number:style="long"/><number:text> </number:text><number:hours number:style="long"/><number:text>:</number:text><number:minutes number:style="long"/><number:text>:</number:text><number:seconds number:style="long"/></number:date-style>
<style:style style:name="ce1" style:family="table-cell" style:data-style-name="N1"/>
<style:style style:name="ce2" style:family="table-cell" style:data-style-name="N2"/>
</office:automatic-styles>
<office:body><office:spreadsheet><table:table table:name="data">
`)
	writeRow := func(r Row, header bool) {
		bw.WriteString("<table:table-row>")
		for i := range t.Header {
			bw.WriteString(odsCellXML(r.Get(i), header))
		}
		bw.WriteString("</table:table-row>\n")
	}
	writeRow(Row(t.Header), true)
	n := 0
	for r := range t.Rows {
		writeRow(r, false)
		n++
	}
	bw.WriteString("</table:table></office:spreadsheet></office:body></office:document-content>\n")
	if err := bw.Flush(); err != nil {
		return n, err
	}
	return n, zw.Close()
}

func odsCellXML(v string, forceText bool) string {
	if v == "" {
		return "<table:table-cell/>"
	}
	var b strings.Builder
	xml.EscapeText(&b, []byte(v))
	text := b.String()
	if !forceText {
		if _, err := strconv.ParseFloat(v, 64); err == nil && !isCode(v) && plainNumber(v, KindFloat) {
			return `<table:table-cell office:value-type="float" office:value="` + text + `"><text:p>` + text + `</text:p></table:table-cell>`
		}
		if d, ok := ParseDate(v); ok {
			iso, style := d.Format("2006-01-02"), "ce1"
			if d.Hour()+d.Minute()+d.Second() > 0 {
				iso, style = d.Format("2006-01-02T15:04:05"), "ce2"
			}
			return `<table:table-cell table:style-name="` + style + `" office:value-type="date" office:date-value="` + iso + `"><text:p>` + text + `</text:p></table:table-cell>`
		}
	}
	return `<table:table-cell office:value-type="string"><text:p>` + text + `</text:p></table:table-cell>`
}
