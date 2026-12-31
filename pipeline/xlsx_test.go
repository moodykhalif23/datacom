package pipeline

import (
	"context"
	"encoding/xml"
	"io"
	"reflect"
	"strings"
	"testing"
)

var testBook = &workbook{strings: []string{"zero", "one", "two & three"}, isDate: []bool{false, true, true}}

// tokenRows is the encoding/xml loop that workbook.rows replaced, with the same rules for rich text and phonetic runs.
func tokenRows(wb *workbook, s string) ([]Row, error) {
	dec := xml.NewDecoder(strings.NewReader(s))
	var rows []Row
	var row Row
	var typ, style, val []byte
	col := -1
	var inRow, inVal, phonetic, joined bool
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		switch el := tok.(type) {
		case xml.StartElement:
			switch el.Name.Local {
			case "row":
				row, inRow, col, phonetic = nil, true, -1, false
			case "c":
				typ, style, joined = nil, nil, false
				col++
				for _, a := range el.Attr {
					switch a.Name.Local {
					case "r":
						if n := colIndex([]byte(a.Value)); n >= 0 {
							col = n
						}
					case "t":
						typ = []byte(a.Value)
					case "s":
						style = []byte(a.Value)
					}
				}
			case "v", "t":
				inVal, val = inRow && !phonetic, nil
			case "rPh":
				phonetic = true
			}
		case xml.CharData:
			if inVal {
				val = append(val, el...)
			}
		case xml.EndElement:
			switch name := el.Name.Local; name {
			case "v", "t":
				if inVal = inVal && col >= 0; inVal {
					inVal = false
					for len(row) <= col {
						row = append(row, "")
					}
					if v := wb.cell(val, typ, style); joined && name == "t" {
						row[col] += v
					} else {
						row[col] = v
					}
					joined = name == "t"
				}
			case "rPh":
				phonetic = false
			case "row":
				if inRow, inVal = false, false; len(row) > 0 {
					rows = append(rows, row)
				}
			}
		}
	}
}

func pieceRows(s string, step int) ([]Row, error) {
	src := &pieces{r: &trickle{s, step}, s: &xmlSplit{name: "row"}}
	var rows []Row
	for {
		b, err := src.next(1)
		if b == nil {
			if err == io.EOF {
				err = nil
			}
			return rows, err
		}
		for b != nil {
			var got []Row
			got, b, err = testBook.rows(context.Background(), b)
			if rows = append(rows, got...); err != nil {
				return rows, err
			}
		}
	}
}

// eachBudget runs check as shipped and again with a handover after every row.
func eachBudget(check func()) {
	defer func(n int) { cellBudget = n }(cellBudget)
	check()
	cellBudget = 0
	check()
}

func checkSheet(t *testing.T, s string) {
	t.Helper()
	want, wantErr := tokenRows(testBook, s)
	eachBudget(func() {
		for _, step := range []int{1, 2, 3, 7, 64, 1 << 20} {
			got, err := pieceRows(s, step)
			// input that is not well-formed gets no comparison, as encoding/xml gives no rows for it
			if wantErr == nil && (err != nil || !reflect.DeepEqual(got, want)) {
				t.Fatalf("step %d, budget %d on %q:\n got %q %v\nwant %q", step, cellBudget, s, got, err, want)
			}
		}
	})
}

var sheetSamples = []string{
	``, `<worksheet/>`, `<worksheet><sheetData/></worksheet>`,
	`<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row><c t="inlineStr"><is><t xml:space="preserve">name</t></is></c><c t="inlineStr"><is><t>paid</t></is></c></row><row><c t="inlineStr"><is><t>A &amp; B &lt;c&gt; &#65;&#x42;</t></is></c><c t="b"><v>1</v></c><c/><c><v>12.5</v></c><c s="1"><v>45672</v></c><c s="2"><v>45672.5</v></c></row></sheetData></worksheet>`,
	`<worksheet><dimension ref="A1:C3"/><sheetData><row r="1" spans="1:3"><c r="A1" t="s"><v>0</v></c><c r="C1" t="s"><v>2</v></c></row><row r="2"/><row r="3"><c r="B3" s="0"><v>7</v></c><c r="A3" t="str"><f>A1&amp;"x"</f><v>zerox</v></c></row></sheetData><mergeCells count="1"><mergeCell ref="A1:B1"/></mergeCells></worksheet>`,
	`<x:worksheet xmlns:x="m"><x:sheetData><x:row><x:c x:r="B1" t='s'><x:v>1</x:v></x:c></x:row></x:sheetData></x:worksheet>`,
	`<worksheet><sheetData><row><c t="inlineStr"><is><r><t>rich </t></r><r><rPr><b/></rPr><t>text</t></r><rPh sb="0" eb="1"><t>phonetic</t></rPh></is></c></row></sheetData></worksheet>`,
	`<a><row><c><v><![CDATA[1 < 2 &amp; </row>]]></v></c><!-- </row> --><c><v>x<!-- no -->y</v></c></row><?pi </row> ?></a>`,
	"<a><row>\r\n<c\tr = \"A1\"\n t=\"inlineStr\" ><is><t>line\r\nbreak\rhere&#13;</t></is></c >\r\n</row ></a>",
	`<a><row><c r="1"><v>no letters</v></c><c r="ZZZZZZZZ9"><v>too far</v></c><c r=""><v>empty</v></c></row><row><v>no cell</v></row></a>`,
	`<a><row><c t="s"><v>9</v></c><c t="s"><v>-1</v></c><c t="s"><v>x</v></c><c s="9"><v>1</v></c><c s="1"><v>abc</v></c><c t="b"><v>0</v></c></row></a>`,
	`<!DOCTYPE a [<!ENTITY e "</row>"> <!-- > -->]><a><row><c a=">" b='/'><v>q</v></c><c><v/></c></row></a>`,
	`<a><c><v>outside</v></c><row><c><v>in</v></c></row><t>after</t></a>`,
	`<a><row><c t="inlineStr"><is><t>a</t><t>b</t></is><v>c</v></c><x:y:z/></row></a>`,
	`<a><row><:c><v>1</v></:c><c:><v>2</v></c:><c><v>3</v></c></row></a>`,
	`<a><row><c t=">" r="B1"><v>&apos;q&quot;</v></c><c r="&#68;1"><v>d</v></c><c :r="F1"><v>e</v></c><c t:="s"><v>1</v></c></row></a>`,
	`<a><rPh><row><c><v>1</v></c></row><row><c><v>2</v></c></row></rPh></a>`,
	`<a><row><c><v>a<row/><c/>b</v></c></row><row><c><v>c</v></c></row></a>`,
	`<row><c><v><!">0</v></c></row>`, `<a><!x "<>" <i <!-- > --> > '>' ><row><c><v>1</v></c></row></a>`,
	`<?xml version="1.0" encoding="utf-8" standalone="yes"?><a><row><c><v>1</v></c></row></a>`,
	`<?xml 0encoding="0?>`, `<?xml encoding="x encoding='latin1'?><a/>`, `<?xmlish encoding="latin1"?><a/>`, `<row/><?xml encoding="latin1"?>`,
	"\uFEFF<a><row><c><v>bom</v></c></row></a>", `<a><row><c><v>cut`, `<a><row><c r="A1`, `<a><![CDATA[`, `<`, `</`, `<a b="`,
}

func TestSheetRowsMatchEncodingXML(t *testing.T) {
	for _, s := range sheetSamples {
		checkSheet(t, s)
	}
	got, _, err := testBook.rows(context.Background(), []byte(sheetSamples[3]))
	want := []Row{{"name", "paid"}, {"A & B <c> AB", "true", "", "12.5", "2025-01-15", "2025-01-15 12:00:00"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q %v, want %q", got, err, want)
	}
	for _, bad := range []string{`<a><row><c><v>cut`, `<a><row><c><v>1</v></c></row><b c="`, `<a><row><c><v>1</v></c></row></a`, `<?xml version="1.0" encoding="ISO-8859-1"?><a/>`, "\xff\xfe<\x00a\x00/\x00>\x00"} {
		if _, _, err := testBook.rows(context.Background(), []byte(bad)); err == nil {
			t.Fatalf("%q was read without an error", bad)
		}
	}
}

func FuzzSheetRows(f *testing.F) {
	for _, s := range sheetSamples {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		checkSheet(t, s)
	})
}

func TestWideRowsAreHandedBack(t *testing.T) {
	far := `<row><c r="XFD1"><v>1</v></c></row>`
	fifty := []byte(strings.Repeat(far, 50))
	var rows []Row
	var rest []byte
	var err error
	mb := allocatedMB(func() { rows, rest, err = testBook.rows(context.Background(), fifty) })
	if err != nil || len(rows) != cellBudget/16384+1 || len(rest) != 45*len(far) || len(rows[0]) != 16384 || mb > 8 {
		t.Fatalf("50 wide rows: %d rows built at once in %d MB, %d bytes handed back, err %v", len(rows), mb, len(rest), err)
	}
}

func TestLastEnd(t *testing.T) {
	for _, c := range []struct {
		in, name string
		want     int
	}{
		{`<row><c/></row><row><c>`, "row", 15},
		{`<row><c/></row><row>`, "row", 15},
		{`<t:table-row><t:c/></t:table-row><t:table-row>`, "table-row", 33},
		{`<x:row r="1"></x:row >`, "row", 0},
		{`</row></arrow><row></brow>`, "row", 6},
		{`</row></x:row></y:z:row>`, "row", 14},
		{`<row><row>row></row`, "row", 0},
		{`</row> row>`, "row", 6},
		{`<row><c><v>a row></v></c></row><row><c><v>b row></v>`, "row", 31},
		{`row>`, "row", 0},
		{``, "row", 0},
	} {
		if got := lastEnd([]byte(c.in), c.name); got != c.want {
			t.Errorf("lastEnd(%q, %q) = %d, want %d", c.in, c.name, got, c.want)
		}
	}
}

func TestSharedStrings(t *testing.T) {
	s := "<?xml version=\"1.0\"?>\r\n<sst count=\"9\"><si><t>plain</t></si><si/><si><t/></si><si><r><t>two </t></r><r><rPr/><t xml:space=\"preserve\">runs</t></r></si>" +
		"<si><t>kanji</t><rPh><t>kana</t></rPh><phoneticPr/></si><si><t>A &amp; B&#10;&#x41;</t></si><si><t><![CDATA[<raw>]]></t></si><![CDATA[si]]><!-- <si/> --><x:si><x:t>prefixed</x:t></x:si></sst>"
	want := []string{"plain", "", "", "two runs", "kanji", "A & B\nA", "<raw>", "prefixed"}
	for _, step := range []int{1, 2, 3, 7, 64, 1 << 20} {
		got, err := sharedStrings(&trickle{s, step})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("step %d: got %q %v, want %q", step, got, err, want)
		}
	}
	if _, err := sharedStrings(strings.NewReader(`<sst><si><t>cut</t></si><si`)); err == nil {
		t.Fatal("a string table that stops inside a tag was read without an error")
	}
}
