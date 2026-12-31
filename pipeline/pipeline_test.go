package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func table(t *testing.T, csvText string) *Table {
	t.Helper()
	tb := Read(context.Background(), strings.NewReader(csvText), FormatCSV)
	if err := tb.Err(); err != nil {
		t.Fatal(err)
	}
	return tb
}

func collect(tb *Table) []string {
	var out []string
	for r := range tb.Rows {
		out = append(out, strings.Join(r, ","))
	}
	return out
}

func TestInferAndNormalize(t *testing.T) {
	cases := []struct {
		in   string
		kind Kind
		norm string
	}{
		{"1,250.00", KindFloat, "1250"},
		{"1.250,00", KindFloat, "1250"},
		{"3,50", KindFloat, "3.5"},
		{"12,5%", KindFloat, "12.5"},
		{"(1.250,00)", KindFloat, "-1250"},
		{"1,250", KindInt, "1250"},
		{"6667.93", KindFloat, "6667.93"},
		{"6667.90", KindFloat, "6667.9"},
		{"-0.5", KindFloat, "-0.5"},
		{"42", KindInt, "42"},
		{"042", KindText, "042"},
		{"1234567890123456", KindText, "1234567890123456"},
		{"$3,400", KindInt, "3400"},
		{"KES 3,400.50", KindFloat, "3400.5"},
		{"1200 USD", KindInt, "1200"},
		{"Room 101", KindText, "Room 101"},
		{"(500)", KindInt, "-500"},
		{"007", KindText, "007"},
		{"+254712345678", KindPhone, "+254712345678"},
		{"0712 345 678", KindPhone, "0712345678"},
		{"254 728 137 074", KindPhone, "254728137074"},
		{"(020) 221-4000", KindPhone, "0202214000"},
		{"00254712345678", KindPhone, "+254712345678"},
		{"712345678", KindInt, "712345678"},
		{"1 250", KindInt, "1250"},
		{"+5", KindInt, "5"},
		{"15/02/2025", KindDate, "2025-02-15"},
		{"2024-08-17", KindDate, "2024-08-17"},
		{"2024-02-30", KindText, "2024-02-30"},
		{"2024-13-01", KindText, "2024-13-01"},
		{"2025-06-01T10:05:00Z", KindDate, "2025-06-01T10:05:00Z"},
		{"Yes", KindBool, "true"},
		{"N/A", KindEmpty, ""},
		{"  Acme   Ltd ", KindText, "Acme Ltd"},
	}
	for _, c := range cases {
		if k := Infer(c.in); k != c.kind {
			t.Errorf("Infer(%q) = %v, want %v", c.in, k, c.kind)
		}
		if n := Normalize(c.in, c.kind); n != c.norm {
			t.Errorf("Normalize(%q) = %q, want %q", c.in, n, c.norm)
		}
	}
}

func TestCleanDedupeAndSnake(t *testing.T) {
	tb := table(t, "Total Amount (USD),Name,Name\n\"1,000\",a\n\"1,000\",a\n,\n2,b,c,extra\n")
	out, schema := Clean(tb, CleanOptions{SnakeHeaders: true, Dedupe: true, DropEmpty: true, Types: true})
	rows := collect(out)
	if got := strings.Join(out.Header, ","); got != "total_amount_usd,name,name_2" {
		t.Fatalf("header = %q", got)
	}
	if strings.Join(rows, ";") != "1000,a,;2,b,c" {
		t.Fatalf("rows = %v", rows)
	}
	if schema.Kinds[0] != KindInt {
		t.Fatalf("kind = %v", schema.Kinds[0])
	}
}

// TestCleanKeepsPhonesAndCodes checks that phone numbers are compacted, not
// rounded, and that one straying into a numeric column is kept as written.
func TestCleanKeepsPhonesAndCodes(t *testing.T) {
	tb := table(t, "phone,amount\n+254712345678,10\n0712 345 678,0712345678\n254712345678,30\n")
	out, schema := Clean(tb, CleanOptions{Types: true})
	rows := collect(out)
	if schema.Kinds[0] != KindPhone || schema.Kinds[1] != KindInt {
		t.Fatalf("kinds = %v", schema.Kinds)
	}
	if got := strings.Join(rows, ";"); got != "+254712345678,10;0712345678,0712345678;254712345678,30" {
		t.Fatalf("rows = %q", got)
	}
}

// TestProfileDuplicateCap checks that a capped duplicate scan reports how many
// rows it covered in the struct, the text report and the issues list.
func TestProfileDuplicateCap(t *testing.T) {
	src := "id\n" + strings.Repeat("x\n", 30)
	rep := Profile(table(t, src), nil, 5, 2) // cap: 2*10 = 20 rows checked
	if rep.Rows != 30 || rep.DupChecked != 20 || rep.Duplicate != 19 {
		t.Fatalf("rows %d checked %d dup %d", rep.Rows, rep.DupChecked, rep.Duplicate)
	}
	var out strings.Builder
	rep.WriteText(&out)
	if !strings.Contains(out.String(), "duplicate rows: 19 in the first 20 rows") ||
		!strings.Contains(out.String(), "19 duplicate rows in the first 20 rows") {
		t.Fatalf("text:\n%s", out.String())
	}
	rep = Profile(table(t, src), nil, 5, 0)
	if rep.DupChecked != 30 || rep.Duplicate != 29 || strings.Contains(rep.Issues[len(rep.Issues)-1], "first") {
		t.Fatalf("full scan: checked %d dup %d issues %v", rep.DupChecked, rep.Duplicate, rep.Issues)
	}
}

func TestFilterAggregateSort(t *testing.T) {
	tb := table(t, "region,amount\nA,10\nB,5\nA,20\nB,\nC,1\n")
	c1, err := Compile(tb.Header, "amount >= 5")
	if err != nil {
		t.Fatal(err)
	}
	f := Filter(tb, []Expr{c1})
	aggs, err := ParseAggs(f.Header, "count,sum(amount),avg(amount):mean")
	if err != nil {
		t.Fatal(err)
	}
	g, err := Aggregate(f, []string{"region"}, aggs)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Sort(g, "-sum_amount")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(collect(s), ";"); got != "A,2,30,15;B,1,5,5" {
		t.Fatalf("got %q", got)
	}
}

func TestPhonePrefixAndFoldCase(t *testing.T) {
	for in, want := range map[string]string{
		"0712 345 678": "+254712345678", "712345678": "+254712345678", "254712345678": "+254712345678",
		"+254 712 345 678": "+254712345678", "0044 20 7946 0000": "+442079460000", "call me": "call me",
	} {
		got := in
		if p, ok := NormalizePhone(in, "254"); ok {
			got = p
		}
		if got != want {
			t.Errorf("phone %q = %q, want %q", in, got, want)
		}
	}
	src := "phone,status,name\n0712345678,paid,Ann\n+254 722 000 111,PAID,ann\n722000111,Paid,ANN\n0733000222,pending,Bob\n,paid,\n"
	out, schema := Clean(table(t, src), CleanOptions{Types: true, FoldCase: true, PhonePrefix: "254", DropEmpty: true})
	rows := collect(out)
	if schema.Kinds[0] != KindPhone || schema.Kinds[1] != KindText {
		t.Fatalf("kinds %v", schema.Kinds)
	}
	want := []string{"+254712345678,paid,Ann", "+254722000111,paid,Ann", "+254722000111,paid,Ann", "+254733000222,pending,Bob", ",paid,"}
	if strings.Join(rows, ";") != strings.Join(want, ";") {
		t.Fatalf("got %q", rows)
	}
}

func TestSortEmptyLast(t *testing.T) {
	src := "k,v\na,5\nb,\nc,20\nd,x\ne,\n"
	for key, want := range map[string]string{
		"v":  "a,5;c,20;d,x;b,;e,",
		"-v": "d,x;c,20;a,5;b,;e,",
	} {
		s, err := Sort(table(t, src), key)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(collect(s), ";"); got != want {
			t.Fatalf("sort %s: got %q want %q", key, got, want)
		}
	}
}

func TestJSONRoundTrip(t *testing.T) {
	src := `{"data":[{"b":"2","a":"x"},{"a":"y","b":null}]}`
	tb := Read(context.Background(), strings.NewReader(src), FormatJSON)
	var buf bytes.Buffer
	if n, err := Write(&buf, tb, FormatCSV); err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if got := buf.String(); got != "b,a\n2,x\n,y\n" {
		t.Fatalf("got %q", got)
	}
	tb = table(t, "id,ok,name\n1,true,x\n")
	buf.Reset()
	Write(&buf, tb, FormatNDJSON)
	if got := buf.String(); got != `{"id":1,"ok":true,"name":"x"}`+"\n" {
		t.Fatalf("got %q", got)
	}
}

func TestProfile(t *testing.T) {
	tb := table(t, "id,city,amt\n1,Nairobi,10\n2,nairobi,20\n3,Mombasa,\n")
	rep := Profile(tb, nil, 5, 0)
	if rep.Rows != 3 {
		t.Fatalf("rows = %d", rep.Rows)
	}
	amt := rep.Columns[2]
	if amt.Kind != "int" || amt.Nulls != 1 || *amt.Mean != 15 {
		t.Fatalf("amt = %+v", amt)
	}
	if rep.Columns[1].Distinct != 3 || len(rep.Issues) != 1 {
		t.Fatalf("distinct = %d issues = %v", rep.Columns[1].Distinct, rep.Issues)
	}
}

func TestGuessFormat(t *testing.T) {
	long := strings.Repeat("long ", 2000)
	cases := []struct {
		name, in string
		want     Format
	}{
		{"", `[{"a":1}]`, FormatJSON},
		{"", "{\"a\":1}\n{\"a\":2}", FormatNDJSON},
		{"", "a\tb\n1\t2", FormatTSV},
		{"", "a,b\n1,2", FormatCSV},
		{"", `{"a":1}`, FormatNDJSON},
		{"", `{"a":1,"tags":["x"]}`, FormatNDJSON},
		{"", "{\n \"a\": 1\n}\n{\n \"a\": 2\n}", FormatNDJSON},
		{"", `{"a":1,"text":"` + long + `"}` + "\n" + `{"a":2}`, FormatNDJSON},
		{"", `{"a":1,"text":"` + long, FormatNDJSON},
		{"", `{"turns":[{"text":"` + long + `"}]}` + "\n" + `{"turns":[]}`, FormatNDJSON},
		{"", `{"meta":{"n":1},"data":[{"a":1},{"a":2}]}`, FormatJSON},
		{"", "{\n \"data\": [\n  {\"a\": 1}\n ]\n}", FormatJSON},
		{"", `{"data":[{"a":"` + long + `"},{"a":"b"}]}`, FormatJSON},
		{"x.json", "{\"a\":1}\n{\"a\":2}", FormatNDJSON},
		{"x.json", `{"data":[{"a":1}]}`, FormatJSON},
		{"x.json", `[{"a":1}]`, FormatJSON},
		{"x.json", "a,b", FormatJSON},
		{"x.csv", `{"a":1}`, FormatCSV},
	}
	for _, c := range cases {
		if got := guessFormat(c.name, bufio.NewReaderSize(strings.NewReader(c.in), 1<<20)); got != c.want {
			t.Errorf("guessFormat(%q, %.40q) = %v want %v", c.name, c.in, got, c.want)
		}
	}
}

func TestHLL(t *testing.T) {
	h := newHLL()
	for i := 0; i < 500_000; i++ {
		h.add(hash64(hashSeed, "id-"+strconv.Itoa(i)))
	}
	if n := h.count(); n < 490_000 || n > 510_000 {
		t.Fatalf("estimate %d too far from 500000", n)
	}
}

// bigCSV is an endless CSV source for leak and cancellation tests.
type bigCSV struct{ n int }

func (b *bigCSV) Read(p []byte) (int, error) {
	line := "x,1\n"
	n := 0
	for n+len(line) <= len(p) {
		copy(p[n:], line)
		n += len(line)
		b.n++
	}
	return n, nil
}

// TestNoGoroutineLeak checks that Limit and Write errors stop every stage.
func TestNoGoroutineLeak(t *testing.T) {
	base := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		src := &bigCSV{}
		tb := Read(context.Background(), io.MultiReader(strings.NewReader("a,b\n"), src), FormatCSV)
		tb, _ = Clean(tb, CleanOptions{Types: true})
		c, _ := Compile(tb.Header, "b == 1")
		tb = Limit(Filter(tb, []Expr{c}), 100)
		if n, err := Write(io.Discard, tb, FormatCSV); err != nil || n != 100 {
			t.Fatalf("n=%d err=%v", n, err)
		}
	}
	// A writer that fails must also unwind the chain.
	tb := Read(context.Background(), io.MultiReader(strings.NewReader("a,b\n"), &bigCSV{}), FormatCSV)
	if _, err := Write(failWriter{}, tb, FormatNDJSON); err == nil {
		t.Fatal("expected write error")
	}
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if g := runtime.NumGoroutine(); g > base+2 {
		t.Fatalf("goroutines leaked: %d > %d", g, base)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errBroken }

var errBroken = errors.New("broken pipe")

func FuzzReadCSV(f *testing.F) {
	f.Add("a,b\n1,2\n")
	f.Add("\"unterminated,x\n1\n")
	f.Add("\uFEFFh1,,h1\n,\n\"a\nb\",c\n")
	f.Fuzz(func(t *testing.T, s string) {
		tb := Read(context.Background(), strings.NewReader(s), FormatCSV)
		tb, _ = Clean(tb, CleanOptions{Types: true, Dedupe: true, DropEmpty: true, SnakeHeaders: true})
		Profile(tb, nil, 3, 10)
	})
}

func FuzzReadJSON(f *testing.F) {
	f.Add(`[{"a":1},{"a":"x","b":[1,2]}]`)
	f.Add("{\"a\":1}\n{\"a\":2}\n")
	f.Add(`{"data":[`)
	f.Fuzz(func(t *testing.T, s string) {
		for _, fm := range []Format{FormatJSON, FormatNDJSON} {
			tb := Read(context.Background(), strings.NewReader(s), fm)
			Write(io.Discard, tb, FormatCSV)
		}
	})
}

func FuzzValues(f *testing.F) {
	f.Add("KES 1,200.50")
	f.Add("(12)")
	f.Add("2025-13-45")
	f.Fuzz(func(t *testing.T, s string) {
		Normalize(s, Infer(s))
		if e, err := Compile([]string{"c"}, s); err == nil {
			e(Row{s})
		}
	})
}
