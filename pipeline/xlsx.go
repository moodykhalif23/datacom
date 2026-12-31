package pipeline

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/flate"
)

// FormatXLSX is an Excel workbook; reading takes one sheet, writing makes one.
const FormatXLSX Format = "xlsx"

// ReadXLSX streams one sheet of a workbook: by name, by 1-based index, or
// the first sheet when sheet is "".
func ReadXLSX(ctx context.Context, r io.Reader, sheet string) *Table {
	t, ch := newRoot(ctx, nil)
	f, size, cleanup, err := seekable(r)
	if err != nil {
		t.fail(err)
		close(ch)
		return t
	}
	var wb *workbook
	var rc io.ReadCloser
	zr, err := zip.NewReader(f, size)
	if err != nil {
		err = fmt.Errorf("not an xlsx file: %w", err)
	} else {
		zr.RegisterDecompressor(zip.Deflate, flate.NewReader)
		if wb, err = loadWorkbook(zr, sheet); err == nil {
			rc, err = wb.sheet.Open()
		}
	}
	if err != nil {
		cleanup()
		t.fail(err)
		close(ch)
		return t
	}
	src := &pieces{r: rc, s: &xmlSplit{name: "row"}}
	var head []Row
	for err == nil && len(head) == 0 {
		var b []byte
		if b, err = src.next(1); b != nil {
			if head, b, err = wb.rows(ctx, b); b != nil {
				src.unread(b)
			}
		}
	}
	if len(head) > 0 {
		t.Header = head[0]
	}
	go func() {
		defer close(ch)
		defer cleanup()
		defer rc.Close()
		if len(head) > 0 && !t.sendAll(ch, head[1:]) {
			return
		}
		if err == nil {
			parsePieces(t, src, wb.rows, t.sender(ch))
		} else if err != io.EOF {
			t.fail(err)
		}
	}()
	return t
}

type workbook struct {
	sheet   *zip.File
	strings []string
	isDate  []bool // indexed by cell style
}

func loadWorkbook(zr *zip.Reader, sheet string) (*workbook, error) {
	files := map[string]*zip.File{}
	for _, f := range zr.File {
		files[f.Name] = f
	}
	var wbx struct {
		Sheets []struct {
			Name string `xml:"name,attr"`
			ID   string `xml:"http://schemas.openxmlformats.org/officeDocument/2006/relationships id,attr"`
		} `xml:"sheets>sheet"`
	}
	var rels struct {
		R []struct {
			ID     string `xml:"Id,attr"`
			Target string `xml:"Target,attr"`
		} `xml:"Relationship"`
	}
	if err := decodeXML(files["xl/workbook.xml"], &wbx); err != nil {
		return nil, err
	}
	if err := decodeXML(files["xl/_rels/workbook.xml.rels"], &rels); err != nil {
		return nil, err
	}
	idx := 0
	if n, err := strconv.Atoi(sheet); err == nil && n > 0 {
		idx = n - 1
	} else if sheet != "" {
		idx = -1
		for i, s := range wbx.Sheets {
			if strings.EqualFold(s.Name, sheet) {
				idx = i
			}
		}
	}
	if idx < 0 || idx >= len(wbx.Sheets) {
		return nil, fmt.Errorf("sheet %q not found (workbook has %d sheets)", sheet, len(wbx.Sheets))
	}
	wb := &workbook{}
	for _, r := range rels.R {
		if r.ID == wbx.Sheets[idx].ID {
			wb.sheet = files["xl/"+strings.TrimPrefix(r.Target, "/xl/")]
		}
	}
	if wb.sheet == nil {
		return nil, fmt.Errorf("sheet %q has no data part", wbx.Sheets[idx].Name)
	}
	if f := files["xl/sharedStrings.xml"]; f != nil {
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		wb.strings, err = sharedStrings(rc)
		rc.Close()
		if err != nil {
			return nil, err
		}
	}
	var sty struct {
		Fmts []struct {
			ID   int    `xml:"numFmtId,attr"`
			Code string `xml:"formatCode,attr"`
		} `xml:"numFmts>numFmt"`
		Xfs []struct {
			ID int `xml:"numFmtId,attr"`
		} `xml:"cellXfs>xf"`
	}
	if f := files["xl/styles.xml"]; f != nil {
		if err := decodeXML(f, &sty); err != nil {
			return nil, err
		}
		custom := map[int]bool{}
		for _, nf := range sty.Fmts {
			code := strings.ToLower(nf.Code)
			custom[nf.ID] = strings.ContainsAny(code, "ymdh") && !strings.Contains(code, "#")
		}
		wb.isDate = make([]bool, len(sty.Xfs))
		for i, xf := range sty.Xfs {
			wb.isDate[i] = xf.ID >= 14 && xf.ID <= 22 || xf.ID >= 45 && xf.ID <= 47 || custom[xf.ID]
		}
	}
	return wb, nil
}

func decodeXML(f *zip.File, v any) error {
	if f == nil {
		return fmt.Errorf("xlsx: missing part")
	}
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer rc.Close()
	return xml.NewDecoder(rc).Decode(v)
}

var errCutXML = errors.New("the spreadsheet is cut short or is not well-formed XML")

func sharedStrings(r io.Reader) ([]string, error) {
	src := &pieces{r: r, s: &xmlSplit{name: "si"}}
	var out []string
	var val []byte
	inText, phonetic := false, false
	for {
		b, err := src.next(pieceSize)
		if b == nil {
			if err == io.EOF {
				err = nil
			}
			return out, err
		}
		if err := checkUTF8(b); err != nil {
			return nil, err
		}
		for i := 0; ; {
			text, kind, name, _, next := xmlNext(b, i)
			if inText {
				val = appendXMLText(val, text, false)
			}
			switch i = next; {
			case kind == xmlCDATA:
				if inText {
					val = appendXMLText(val, name, true)
				}
			case string(name) == "rPh":
				phonetic = kind == xmlOpen
			case string(name) == "t":
				inText = kind == xmlOpen && !phonetic
			case string(name) == "si" && kind == xmlOpen:
				val, inText, phonetic = val[:0], false, false
			case string(name) == "si":
				if kind == xmlEmpty {
					val = val[:0]
				}
				out = append(out, string(val))
			}
			if kind == xmlDone {
				if i < len(b) {
					return nil, errCutXML
				}
				break
			}
		}
		src.recycle(b)
	}
}

// the scanner takes bytes as UTF-8, so encoding/xml still judges the declaration, as it did for the whole sheet
func checkUTF8(b []byte) error {
	if bytes.HasPrefix(b, []byte("\xff\xfe")) || bytes.HasPrefix(b, []byte("\xfe\xff")) {
		return errors.New("the spreadsheet is UTF-16, and only UTF-8 is read")
	}
	if b = bytes.TrimPrefix(b, []byte("\xef\xbb\xbf")); bytes.HasPrefix(b, []byte("<?xml")) {
		if end := bytes.Index(b, []byte("?>")); end > 0 {
			if _, err := xml.NewDecoder(bytes.NewReader(b[:end+2])).RawToken(); err != nil {
				return fmt.Errorf("the spreadsheet is not UTF-8: %w", err)
			}
		}
	}
	return nil
}

func (wb *workbook) rows(ctx context.Context, b []byte) ([]Row, []byte, error) {
	if err := checkUTF8(b); err != nil {
		return nil, nil, err
	}
	var rows []Row
	var cells []string
	var typ, style, val []byte
	start, col, width, built := 0, -1, 0, 0
	inRow, inVal, phonetic, joined := false, false, false, false
	for i := 0; ; {
		text, kind, name, attrs, next := xmlNext(b, i)
		if inVal {
			val = appendXMLText(val, text, false)
		}
		if i = next; kind == xmlDone {
			if i < len(b) || inRow {
				return rows, nil, errCutXML
			}
			return rows, nil, nil
		}
		if kind == xmlCDATA && inVal {
			val = appendXMLText(val, name, true)
		}
		if kind == xmlOpen || kind == xmlEmpty {
			switch string(name) {
			case "row":
				if cap(cells)-len(cells) < width {
					cells = make([]string, 0, min(64*width, cellBudget+width))
				}
				start, col, inRow, phonetic = len(cells), -1, true, false
			case "c":
				typ, style, joined = nil, nil, false
				col++ // cells without an r= reference are consecutive
				xmlAttrs(attrs, func(k, v []byte) {
					switch string(k) {
					case "r":
						if n := colIndex(v); n >= 0 {
							col = n
						}
					case "t":
						typ = v
					case "s":
						style = v
					}
				})
			case "v", "t":
				inVal, val = inRow && !phonetic, val[:0]
			case "rPh":
				phonetic = true
			}
		}
		if kind == xmlClose || kind == xmlEmpty {
			switch string(name) {
			case "v", "t":
				if inVal = inVal && col >= 0; inVal {
					inVal = false
					for len(cells)-start <= col {
						cells = append(cells, "")
					}
					if v := wb.cell(val, typ, style); joined && name[0] == 't' {
						cells[start+col] += v // the runs of a rich-text cell
					} else {
						cells[start+col] = v
					}
					joined = name[0] == 't'
				}
			case "rPh":
				phonetic = false
			case "row":
				inRow, inVal = false, false // a piece ends here, so nothing may carry past it
				if n := len(cells); n > start {
					width = n - start
					if rows = append(rows, cells[start:n:n]); len(rows)%256 == 0 && ctx.Err() != nil {
						return nil, nil, nil
					}
					if built += width; built > cellBudget {
						return rows, b[i:], nil
					}
				}
			}
		}
	}
}

// cell converts a raw cell to text: shared strings, booleans and dates.
func (wb *workbook) cell(v, typ, style []byte) string {
	switch string(typ) {
	case "s":
		if i, ok := atoi(v); ok && i < len(wb.strings) {
			return wb.strings[i]
		}
	case "b":
		return strconv.FormatBool(string(v) == "1")
	case "":
		if s, ok := atoi(style); ok && s < len(wb.isDate) && wb.isDate[s] {
			if f, err := strconv.ParseFloat(string(v), 64); err == nil {
				d := time.Date(1899, 12, 30, 0, 0, 0, 0, time.UTC).Add(time.Duration(f * 24 * float64(time.Hour)))
				if f == float64(int64(f)) {
					return d.Format("2006-01-02")
				}
				return d.Format("2006-01-02 15:04:05")
			}
		}
	}
	return string(v)
}

func atoi(b []byte) (int, bool) {
	n := 0
	for _, c := range b {
		if c < '0' || c > '9' || n > 1<<40 {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, len(b) > 0
}

// colIndex turns "AB12" into 27.
func colIndex(ref []byte) int {
	n := 0
	for i := 0; i < len(ref) && ref[i] >= 'A' && ref[i] <= 'Z'; i++ {
		if n = n*26 + int(ref[i]-'A'+1); n > maxColumns {
			return -1
		}
	}
	return n - 1
}

// maxColumns is the widest sheet Excel and LibreOffice make, XFD.
const maxColumns = 16384

// a row a few bytes long can be that wide, so a parser stops at this many cells and hands back what it has not read
var cellBudget = 4 * maxColumns

// writeXLSX streams t as a one-sheet workbook. Numbers and booleans keep
// their types, ISO dates become real Excel dates, everything else is text.
func writeXLSX(w io.Writer, t *Table) (int, error) {
	zw := zip.NewWriter(w)
	static := map[string]string{
		"[Content_Types].xml":        `<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>`,
		"_rels/.rels":                `<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>`,
		"xl/workbook.xml":            `<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="data" sheetId="1" r:id="rId1"/></sheets></workbook>`,
		"xl/_rels/workbook.xml.rels": `<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>`,
		"xl/styles.xml":              `<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><fonts count="1"><font/></fonts><fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills><borders count="1"><border/></borders><cellStyleXfs count="1"><xf numFmtId="0"/></cellStyleXfs><cellXfs count="3"><xf numFmtId="0"/><xf numFmtId="14" applyNumberFormat="1"/><xf numFmtId="22" applyNumberFormat="1"/></cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>`,
	}
	for name, body := range static {
		f, err := zw.Create(name)
		if err == nil {
			_, err = io.WriteString(f, body)
		}
		if err != nil {
			return 0, err
		}
	}
	sheet, err := zw.Create("xl/worksheets/sheet1.xml")
	if err != nil {
		return 0, err
	}
	bw := bufio.NewWriterSize(sheet, 1<<20)
	bw.WriteString(`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>`)
	writeRow := func(r Row, header bool) {
		bw.WriteString("<row>")
		for _, v := range r {
			bw.WriteString(xlsxCell(v, header))
		}
		bw.WriteString("</row>")
	}
	writeRow(Row(t.Header), true)
	n := 0
	for r := range t.Rows {
		writeRow(r, false)
		n++
	}
	bw.WriteString("</sheetData></worksheet>")
	if err := bw.Flush(); err != nil {
		return n, err
	}
	return n, zw.Close()
}

// xlsxCell encodes one value; a true forceText keeps header numbers as text.
func xlsxCell(v string, forceText bool) string {
	switch {
	case v == "":
		return "<c/>"
	case forceText:
	case v == "true" || v == "false":
		if v == "true" {
			return `<c t="b"><v>1</v></c>`
		}
		return `<c t="b"><v>0</v></c>`
	case len(v) <= 20 && jsonNumber(v):
		return "<c><v>" + v + "</v></c>"
	case len(v) >= 10 && v[4] == '-' && v[7] == '-':
		if d, ok := ParseDate(v); ok {
			serial := d.Sub(time.Date(1899, 12, 30, 0, 0, 0, 0, time.UTC)).Hours() / 24
			style := "1"
			if serial != float64(int64(serial)) {
				style = "2"
			}
			return `<c s="` + style + `"><v>` + strconv.FormatFloat(serial, 'f', -1, 64) + "</v></c>"
		}
	}
	var b strings.Builder
	xml.EscapeText(&b, []byte(v))
	return `<c t="inlineStr"><is><t xml:space="preserve">` + b.String() + "</t></is></c>"
}

// seekable returns r as a file with random access, spooling stdin or a
// network stream to a temporary file that cleanup removes.
func seekable(r io.Reader) (*os.File, int64, func(), error) {
	f, ok := r.(*os.File)
	cleanup := func() {}
	if !ok {
		tmp, err := os.CreateTemp("", "datacom-*")
		if err != nil {
			return nil, 0, nil, err
		}
		cleanup = func() { tmp.Close(); os.Remove(tmp.Name()) }
		if _, err := io.Copy(tmp, r); err != nil {
			cleanup()
			return nil, 0, nil, err
		}
		f = tmp
	}
	st, err := f.Stat()
	if err != nil {
		cleanup()
		return nil, 0, nil, err
	}
	return f, st.Size(), cleanup, nil
}
