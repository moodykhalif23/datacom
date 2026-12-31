package pipeline

import (
	"archive/zip"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func attr(se xml.StartElement, local string) []byte {
	for _, a := range se.Attr {
		if a.Name.Local == local {
			return []byte(a.Value)
		}
	}
	return nil
}

// tokenODS reads a sheet with encoding/xml under the rules of odsHead and odsRows.
func tokenODS(s, sheet string) (rows []odsRow, found bool, err error) {
	dec := xml.NewDecoder(strings.NewReader(s))
	want, _ := strconv.Atoi(sheet)
	var row []string
	var cell xml.StartElement
	var text []byte
	tables, copies, gap := 0, 1, 0
	inRow, depth, hidden, paragraphs := false, 0, 0, 0
	for {
		tok, err := dec.Token()
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return rows, found, err
		}
		switch el := tok.(type) {
		case xml.StartElement:
			switch name := el.Name.Local; {
			case !found:
				if name == "table" {
					tables++
					found = sheet == "" && tables == 1 || want > 0 && tables == want || want == 0 && sheet != "" && strings.EqualFold(string(attr(el, "name")), sheet)
				}
			case name == "table":
				return rows, true, errNestedTable
			case depth > 0:
				if depth++; hidden == 0 {
					switch name {
					case "p":
						if paragraphs > 0 {
							text = append(text, '\n')
						}
						paragraphs++
					case "s":
						text = append(text, strings.Repeat(" ", min(odsCount(attr(el, "c")), maxCellText))...)
					case "tab":
						text = append(text, '\t')
					case "line-break":
						text = append(text, '\n')
					case "annotation", "ruby-text":
						hidden = depth
					}
				}
			case !inRow:
				if name == "table-row" {
					inRow, row, gap, copies = true, nil, 0, min(odsCount(attr(el, "number-rows-repeated")), 100000)
				}
			case name == "table-cell" || name == "covered-table-cell":
				cell, text, depth, hidden, paragraphs = el, nil, 1, 0, 0
			}
		case xml.CharData:
			if depth > 0 && hidden == 0 {
				text = append(text, el...)
			}
		case xml.EndElement:
			switch name := el.Name.Local; {
			case name == "table-row":
				if found && inRow && len(row) > 0 {
					rows = append(rows, odsRow{row, copies})
				}
				inRow, depth = false, 0
			case depth > 0:
				if depth--; depth < hidden {
					hidden = 0
				}
				if depth == 0 {
					row, gap = odsCell(row, 0, gap, attr(cell, "value-type"), attr(cell, "value"), attr(cell, "date-value"),
						attr(cell, "time-value"), attr(cell, "boolean-value"), text, attr(cell, "number-columns-repeated"))
				}
			case found && !inRow && name == "table":
				return rows, true, nil
			}
		}
	}
}

func pieceODS(s, sheet string, step int) ([]odsRow, error) {
	ctx := context.Background()
	src := &pieces{r: &trickle{s, step}, s: &xmlSplit{name: "table-row"}}
	rows, err := odsHead(ctx, src, sheet)
	for err == nil {
		var b []byte
		if b, err = src.next(1); b == nil {
			break
		}
		for b != nil && err == nil {
			var got []odsRow
			got, b, err = odsRows(ctx, b)
			rows = append(rows, got...)
		}
	}
	if err == io.EOF {
		err = nil
	}
	return rows, err
}

func checkODS(t *testing.T, s, sheet string) {
	t.Helper()
	want, found, wantErr := tokenODS(s, sheet)
	eachBudget(func() {
		for _, step := range []int{1, 2, 3, 7, 64, 1 << 20} {
			got, err := pieceODS(s, sheet, step)
			if wantErr == errNestedTable && err != wantErr {
				t.Fatalf("step %d, sheet %q on %q: a nested table gave %q %v", step, sheet, s, got, err)
			}
			// input that is not well-formed gets no comparison, as encoding/xml gives no rows for it
			if wantErr != nil {
				continue
			}
			if found && (err != nil || !reflect.DeepEqual(got, want)) {
				t.Fatalf("step %d, budget %d, sheet %q on %q:\n got %q %v\nwant %q", step, cellBudget, sheet, s, got, err, want)
			}
			if !found && (err == nil || !strings.Contains(err.Error(), "not found") && !strings.Contains(err.Error(), "no sheet")) {
				t.Fatalf("step %d on %q: sheet %q was found: %q %v", step, s, sheet, got, err)
			}
		}
	})
}

const odsOpen = `<?xml version="1.0" encoding="UTF-8"?><office:document-content xmlns:office="o" xmlns:table="t" xmlns:text="x" xmlns:calcext="c"><office:body><office:spreadsheet>`
const odsClose = `</office:spreadsheet></office:body></office:document-content>`

func odsDoc(sheets ...string) string {
	var b strings.Builder
	b.WriteString(odsOpen)
	for i, body := range sheets {
		b.WriteString(`<table:table table:name="Sheet` + strconv.Itoa(i+1) + `">` + body + `</table:table>`)
	}
	return b.String() + odsClose
}

func odsText(vals ...string) string {
	row := "<table:table-row>"
	for _, v := range vals {
		row += `<table:table-cell office:value-type="string" calcext:value-type="string"><text:p>` + v + `</text:p></table:table-cell>`
	}
	return row + "</table:table-row>"
}

var odsSamples = []string{
	``, `<a/>`, odsDoc(), odsDoc(``), odsDoc(``, odsText("only", "second")+odsText("more")),
	odsDoc(odsText("id", "name")+odsText("1", "A &amp; B &lt;c&gt; &#65;&#x42;")+`<table:table-row table:number-rows-repeated="1048570"><table:table-cell table:number-columns-repeated="16384"/></table:table-row>`,
		odsText("k", "v")+odsText("x", "y")),
	odsDoc(`<table:table-column table:number-columns-repeated="3"/><table:table-row table:style-name="ro1"><table:table-cell office:value-type="string" calcext:value-type="error"><text:p>h1</text:p></table:table-cell><table:table-cell><text:p>h2</text:p></table:table-cell><table:table-cell table:number-columns-repeated="3" office:value-type="string"><text:p>h</text:p></table:table-cell><table:table-cell table:number-columns-repeated="16379"/></table:table-row>` +
		`<table:table-row><table:table-cell office:value-type="float" office:value="1250.5" calcext:value-type="float"><text:p>1,250.50</text:p></table:table-cell><table:table-cell office:value-type="date" office:date-value="2025-01-15"><text:p>15/01/25</text:p></table:table-cell><table:table-cell office:value-type="time" office:time-value="PT09H30M00S"><text:p>09:30</text:p></table:table-cell><table:table-cell office:value-type="boolean" office:boolean-value="true"><text:p>TRUE</text:p></table:table-cell><table:table-cell office:value-type="percentage" office:value="0.25"><text:p>25%</text:p></table:table-cell><table:table-cell office:value-type="currency" office:currency="KES" office:value="3400"><text:p>KES 3,400</text:p></table:table-cell></table:table-row>` +
		`<table:table-row><table:table-cell office:value-type="float" office:value=""><text:p>shown</text:p></table:table-cell><table:table-cell office:value="7"><text:p>untyped</text:p></table:table-cell><table:table-cell calcext:value-type="float" office:value-type="string" office:value="9"><text:p>the first type wins</text:p></table:table-cell><table:covered-table-cell table:number-columns-repeated="2"/><table:table-cell office:value-type="date" office:value="3"><text:p>no date value</text:p></table:table-cell></table:table-row>`),
	odsDoc(`<table:table-row><table:table-cell><office:annotation><dc:creator>Reviewer</dc:creator><text:p>note one</text:p><text:p>note<text:s/>two</text:p></office:annotation><text:p>Kenya Power</text:p><text:p>second<text:line-break/>para</text:p></table:table-cell>` +
		`<table:table-cell><text:p><text:ruby><text:ruby-base>東京</text:ruby-base><text:ruby-text>とうきょう</text:ruby-text></text:ruby> shi</text:p></table:table-cell><table:table-cell><text:p>a<text:s/>b<text:s text:c="3"/>c<text:tab/>d<text:s text:c="0"/>e<text:s text:c="x"/></text:p></table:table-cell>` +
		`<table:table-cell><text:p><text:a xlink:href="https://example.org/?a=1&amp;b=2">link</text:a> and <text:span text:style-name="T1">bold</text:span></text:p></table:table-cell><table:table-cell><office:annotation/><text:p>after an empty note</text:p></table:table-cell></table:table-row>`),
	odsDoc(`<table:table-row table:number-rows-repeated="3"><table:table-cell table:number-columns-repeated="2"><text:p>twice</text:p></table:table-cell><table:table-cell table:number-columns-repeated="2000"/><table:table-cell><text:p>far</text:p></table:table-cell></table:table-row>` +
		`<table:table-row table:number-rows-repeated="2"><table:table-cell table:number-columns-repeated="3"/></table:table-row><table:table-row table:number-rows-repeated="x"><table:table-cell/><table:table-cell><text:p>b</text:p></table:table-cell><table:table-cell/></table:table-row>` +
		`<table:table-row table:number-rows-repeated="2" other:number-rows-repeated="5"><table:table-cell table:number-columns-repeated="20000"><text:p>w</text:p></table:table-cell><table:table-cell><text:p>past the last column</text:p></table:table-cell></table:table-row>` +
		`<table:table-row><table:table-cell table:number-columns-repeated="16383"/><table:table-cell table:number-columns-repeated="5"><text:p>edge</text:p></table:table-cell><table:table-cell><text:p>dropped</text:p></table:table-cell></table:table-row>`),
	odsDoc(`<table:table-header-rows><table:table-row><table:table-cell><text:p>h</text:p></table:table-cell></table:table-row></table:table-header-rows><table:table-row-group><table:table-row><table:table-cell><text:p>1</text:p></table:table-cell></table:table-row></table:table-row-group><table:table-row/><table:table-row></table:table-row>`),
	odsDoc(`<table:table-row><table:table-cell><text:p>outer</text:p><table:table table:is-sub-table="true"><table:table-row><table:table-cell><text:p>inner</text:p></table:table-cell></table:table-row></table:table></table:table-cell><table:table-cell><text:p>lost</text:p></table:table-cell></table:table-row>`+odsText("after"), odsText("next")),
	odsDoc(`<table:table-row><table:table-cell><text:p>a</text:p></table:table-cell><table:table-row/><table:table-cell><text:p>b</text:p></table:table-cell></table:table-row><table:table-row><table:table-row><table:table-cell><text:p>c</text:p></table:table-cell></table:table-row><table:table-cell><text:p>d</text:p></table:table-cell></table:table-row>` +
		`<table:table-row><table:table-cell><text:p>e<table:table-row/>f</text:p></table:table-cell></table:table-row><table:table-row><table:table><table:table-cell><text:p>g</text:p></table:table-cell></table:table><table:table-cell><text:p>h</text:p></table:table-cell></table:table-row>`),
	odsDoc(`<table:table-row><table:table-cell><text:p><![CDATA[1 < 2 &amp; </table:table-row>]]></text:p></table:table-cell><!-- </table:table-row> --><table:table-cell><text:p>x<!-- no -->y</text:p></table:table-cell></table:table-row><?pi </table:table> ?>` + "<table:table-row>\r\n<table:table-cell\toffice:value-type = 'float'\n office:value=\"&#49;2\" ><text:p>line\r\nbreak\rhere&#13;</text:p></table:table-cell >\r\n</table:table-row >"),
	`<doc><table name="One"><table-row><table-cell><p>plain names</p></table-cell></table-row></table><table name="Two"/><table xmlns:name="Three" name="Four"><table-row><table-cell><p>third</p></table-cell></table-row></table></doc>`,
	`<a><table><table-cell><p>no row</p></table-cell><table-row><p>no cell</p><table-cell><p>in</p></table-cell><table-cell><p>cell <table-cell><p>in a cell</p></table-cell> tail</p></table-cell></table-row><p>after</p></table></a>`,
	`<a><table-row><table-cell><p>before any sheet</p></table-cell></table-row><x:table x:name="s"><x:table-row x:number-rows-repeated="2" ><x:table-cell x:value-type="float" x:value="1"/><x:table-cell x:number-columns-repeated="2">t</x:table-cell></x:table-row></x:table></a>`,
	`<!DOCTYPE a [<!ENTITY e "</table-row>"> <!-- > -->]><a><table a=">" b='/'><table-row><table-cell value-type='boolean' boolean-value="false"/><table-cell><p/></table-cell><table-cell><p>q</p><p/><p>r</p></table-cell></table-row></table></a>`,
	`<a><table><table-row><table-cell><p><s c="99999999999999999999"/><s c="40000"/>|</p></table-cell></table-row><table-row number-rows-repeated="99999999999"><table-cell number-columns-repeated="-5"><p>n</p></table-cell></table-row></table></a>`,
	`<a><table><table-row><table-cell><annotation><p>n<annotation><p>nested</p></annotation>still hidden</p></annotation><p>shown</p><ruby-text>rt</ruby-text></table-cell></table-row></table><table><broken`,
	`<?xml version="1.0" encoding="utf-8" standalone="yes"?><a><table><table-row><table-cell><p>1</p></table-cell></table-row></table></a>`,
	"\uFEFF<a><table><table-row><table-cell><p>bom</p></table-cell></table-row></table></a>", `<a><table><table-row><table-cell><p>cut`, `<a><table><table-row><table-cell number-columns-repeated="2`,
	`<a><table name="`, `<a><table/><table><table-row><table-cell><p>second</p></table-cell></table-row></table></a>`, `<a><table><![CDATA[`, `<`, `</`, `<table`, `<a><table><table-row/></table>`,
}

func TestODSRowsMatchEncodingXML(t *testing.T) {
	for _, s := range odsSamples {
		for _, sheet := range []string{"", "2", "sheet2", "Four", "9"} {
			checkODS(t, s, sheet)
		}
	}
	for _, c := range []struct{ doc, sheet, want string }{
		{odsSamples[5], "", "id,name;1,A & B <c> AB"},
		{odsSamples[5], "2", "k,v;x,y"},
		{odsSamples[5], "SHEET2", "k,v;x,y"},
		{odsSamples[6], "", "h1,h2,h,h,h;1250.5,2025-01-15,PT09H30M00S,true,0.25,3400;shown,untyped,9,,,no date value"},
		{odsSamples[7], "", "Kenya Power\nsecond\npara,東京 shi,a b   c\td e ,link and bold,after an empty note"},
		{odsSamples[13], "3", "third"},
		{odsDoc(`<table:table-row><table:table-cell office:value-type="float" office:value="9" calcext:value="8" table:number-columns-repeated="2" calcext:number-columns-repeated="3"/></table:table-row>`), "", "9,9"},
		{odsDoc(`<table:table-row><table:table-cell table:number-columns-repeated="16384"/><table:table-cell><text:p>no room</text:p></table:table-cell></table:table-row>` + odsText("kept")), "", "kept"},
		{odsDoc(`<table:table-row><table:table-cell><text:p>never closed</table:table-row>` + odsText("kept")), "", "kept"},
	} {
		for _, step := range []int{1, 64, 1 << 20} {
			got, err := pieceODS(c.doc, c.sheet, step)
			if joined := strings.Join(odsLines(got), ";"); err != nil || joined != c.want {
				t.Errorf("sheet %q, step %d: got %q %v, want %q", c.sheet, step, joined, err, c.want)
			}
		}
	}
	if _, err := pieceODS(`<a><b c="`, "", 1<<20); err != errCutXML {
		t.Errorf("cut before any sheet: %v", err)
	}
	wide, err := pieceODS(odsSamples[8], "", 7)
	if err != nil || len(wide) != 4 || wide[0].n != 3 || len(wide[0].cells) != 2003 || wide[0].cells[2002] != "far" || strings.Join(wide[1].cells, ",") != ",b" ||
		wide[2].n != 2 || len(wide[2].cells) != maxColumns || len(wide[3].cells) != maxColumns || wide[3].cells[maxColumns-1] != "edge" {
		t.Fatalf("repeats: %d rows, err %v", len(wide), err)
	}
	if _, err := pieceODS(odsSamples[10], "", 1<<20); err != errNestedTable {
		t.Fatalf("a sub-table: %v", err)
	}
	if got, err := pieceODS(odsSamples[10], "3", 64); err != nil || strings.Join(odsLines(got), ";") != "next" {
		t.Fatalf("the sheet after a sub-table: %q %v", got, err)
	}
	for _, bad := range []string{`<a><table><table-row><table-cell><p>cut`, `<a><table><table-row><table-cell><p>1</p></table-cell></table-row><b c="`, `<a><table name="`,
		`<?xml version="1.0" encoding="ISO-8859-1"?><a><table/></a>`, "\xff\xfe<\x00a\x00/\x00>\x00", `<a/>`, "PK\x03\x04 not a sheet"} {
		if _, err := pieceODS(bad, "", 1<<20); err == nil {
			t.Fatalf("%q was read without an error", bad)
		}
	}
}

func odsLines(rows []odsRow) []string {
	var out []string
	for _, r := range rows {
		for range r.n {
			out = append(out, strings.Join(r.cells, ","))
		}
	}
	return out
}

func FuzzODSRows(f *testing.F) {
	for _, s := range odsSamples {
		f.Add(s, "")
	}
	f.Add(odsSamples[5], "2")
	f.Add(odsSamples[13], "four")
	f.Fuzz(func(t *testing.T, s, sheet string) {
		checkODS(t, s, sheet)
	})
}

func odsFile(t *testing.T, content string) string {
	t.Helper()
	return zipFile(t, "book.ods", "content.xml", content)
}

func zipFile(t *testing.T, name string, parts ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	for i := 0; i < len(parts); i += 2 {
		w, _ := zw.Create(parts[i])
		io.WriteString(w, parts[i+1])
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	return p
}

func TestWideRowsThroughBothReaders(t *testing.T) {
	var ods, xlsx strings.Builder
	for i := range 50 {
		fmt.Fprintf(&ods, `<table:table-row><table:table-cell table:number-columns-repeated="16384"><text:p>r%d</text:p></table:table-cell></table:table-row>`, i)
		fmt.Fprintf(&xlsx, `<row><c r="A%d" t="inlineStr"><is><t>r%d</t></is></c><c r="XFD%d" t="inlineStr"><is><t>e%d</t></is></c></row>`, i+1, i, i+1, i)
	}
	for _, c := range []struct {
		path string
		row  func(i int) string
	}{
		{odsFile(t, odsDoc(ods.String())), func(i int) string { return strings.Repeat(fmt.Sprintf("r%d,", i), 16383) + fmt.Sprintf("r%d", i) }},
		{zipFile(t, "book.xlsx",
			"xl/workbook.xml", `<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="s" r:id="rId1"/></sheets></workbook>`,
			"xl/_rels/workbook.xml.rels", `<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>`,
			"xl/worksheets/sheet1.xml", `<worksheet><sheetData>`+xlsx.String()+`</sheetData></worksheet>`),
			func(i int) string { return fmt.Sprintf("r%d", i) + strings.Repeat(",", 16383) + fmt.Sprintf("e%d", i) }},
	} {
		tb, rows := readFile(t, c.path)
		if len(rows) != 49 || strings.Join(tb.Header, ",") != c.row(0) {
			t.Fatalf("%s: %d rows, header starts %.20q", c.path, len(rows), strings.Join(tb.Header, ","))
		}
		for i, got := range rows {
			if got != c.row(i+1) {
				t.Fatalf("%s: row %d starts %.20q and is %d bytes, want %d", c.path, i+1, got, len(got), len(c.row(i+1)))
			}
		}
	}
}

func TestODSSheetsAndRepeats(t *testing.T) {
	var big strings.Builder
	eighth := 0
	for i := range 20000 {
		if i == 2500 {
			eighth = big.Len()
		}
		big.WriteString(odsText(strconv.Itoa(i), "row"))
	}
	p := odsFile(t, odsDoc(odsText("n", "kind")+big.String(), odsText("k", "v")+odsText("x", "y"))+"<not xml")
	if tb, rows := readFile(t, p); len(rows) != 20000 || rows[19999] != "19999,row" || strings.Join(tb.Header, ",") != "n,kind" {
		t.Fatalf("first sheet: %d rows, header %v", len(rows), tb.Header)
	}
	first := odsFile(t, odsDoc(odsText("n", "kind")+big.String()[:eighth], odsText("k", "v")+big.String()))
	if tb, rows := readFile(t, first); len(rows) != 2500 || rows[2499] != "2499,row" || strings.Join(tb.Header, ",") != "n,kind" {
		t.Fatalf("a first sheet with a long one after it: %d rows, header %v", len(rows), tb.Header)
	}
	eachBudget(func() {
		if _, rows := readFile(t, p); len(rows) != 20000 || rows[0] != "0,row" || rows[12345] != "12345,row" || rows[19999] != "19999,row" {
			t.Fatalf("budget %d: %d rows", cellBudget, len(rows))
		}
	})
	for _, sheet := range []string{"2", "sheet2"} {
		f, _ := os.Open(p)
		tb := ReadODS(context.Background(), f, sheet)
		rows := collect(tb)
		f.Close()
		if err := tb.Err(); err != nil || strings.Join(rows, ";") != "x,y" || strings.Join(tb.Header, ",") != "k,v" {
			t.Fatalf("sheet %q: header %v rows %q err %v", sheet, tb.Header, rows, err)
		}
	}
	// stages change cells in place, so every copy of a repeated row needs its own, and so does the header
	rep := odsFile(t, odsDoc(`<table:table-row table:number-rows-repeated="3"><table:table-cell><text:p> Name </text:p></table:table-cell><table:table-cell><text:p> NULL </text:p></table:table-cell></table:table-row>`))
	f, _ := os.Open(rep)
	defer f.Close()
	src := ReadODS(context.Background(), f, "")
	var copies []Row
	for r := range src.Rows {
		copies = append(copies, r)
	}
	if src.Err() != nil || len(copies) != 2 || &copies[0][0] == &copies[1][0] || &copies[0][0] == &src.Header[0] || &copies[1][0] == &src.Header[0] || strings.Join(copies[1], "|") != " Name | NULL " {
		t.Fatalf("repeated header: header %q rows %q err %v", src.Header, copies, src.Err())
	}
	wide := `<table:table-row><table:table-cell table:number-columns-repeated="16384"><text:p>x</text:p></table:table-cell></table:table-row>`
	fifty := []byte(strings.Repeat(wide, 50))
	var built []odsRow
	var rest []byte
	var err error
	if mb := allocatedMB(func() { built, rest, err = odsRows(context.Background(), fifty) }); err != nil || len(built) != cellBudget/16384+1 || len(rest) != 45*len(wide) || mb > 8 {
		t.Fatalf("50 wide rows: %d rows built at once in %d MB, %d bytes handed back, err %v", len(built), mb, len(rest), err)
	}
	// 200 million rows on paper: they are copied only as far as they are read
	bomb := odsFile(t, odsDoc(odsText("h")+strings.Repeat(`<table:table-row table:number-rows-repeated="100000"><table:table-cell table:number-columns-repeated="3"><text:p>x</text:p></table:table-cell></table:table-row>`, 2000)))
	g, _ := os.Open(bomb)
	defer g.Close()
	few := Limit(ReadODS(context.Background(), g, ""), 5)
	var rows []string
	if mb := allocatedMB(func() { rows = collect(few) }); few.Err() != nil || len(rows) != 5 || mb > 64 {
		t.Fatalf("limit over repeated rows: %d rows, %d MB allocated, err %v", len(rows), mb, few.Err())
	}
}

func allocatedMB(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) >> 20
}
