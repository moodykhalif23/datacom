package pipeline

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func rowsAndErr(tb *Table) ([]Row, string) {
	rows := []Row{tb.Header}
	for r := range tb.Rows {
		rows = append(rows, r)
	}
	if err := tb.Err(); err != nil {
		return rows, err.Error()
	}
	return rows, ""
}

func serialJSON(s string) ([]Row, string) {
	return rowsAndErr(readJSON(WithParallelism(context.Background(), 1), strings.NewReader(s), false))
}

func checkJSONSplit(t *testing.T, s string) {
	t.Helper()
	want, wantErr := serialJSON(s)
	for _, step := range []int{1, 2, 3, 7, 64, 1 << 20} {
		got, gotErr := rowsAndErr(readNDJSON(context.Background(), &trickle{s, step}))
		if !reflect.DeepEqual(got, want) || gotErr != wantErr {
			t.Fatalf("step %d on %q:\n got %q %q\nwant %q %q", step, s, got, gotErr, want, wantErr)
		}
	}
}

func TestJSONSplit(t *testing.T) {
	for _, s := range []string{
		"", "\n", " \n\n", "{}", "{}\n", "\n\n{\"a\":1}\n\n{\"a\":2}\n",
		"{\"a\":1}\n{\"a\":2}", "{\"a\":1}\r\n{\"a\":2}\r\n", "{\"a\":1}{\"a\":2} {\"a\":3}",
		"{\n  \"a\": 1,\n  \"b\": [1, {\"c\": 2}]\n}\n{\n  \"a\": 3\n}\n",
		"{\"a\":\"}{\\\"]\\\\\"}\n{\"a\":\"line\\nbreak \\u00e9\"}\n",
		"{\"a\":\"\\\\\"}\n{\"a\":\"\\\\\\\"\"}\n", "{\"b\":2,\"a\":1}\n{\"a\":3,\"c\":4}\n",
		"{\"a\":1}\n[1,2]\n{\"a\":2}\n", "{\"a\":1}\n7\n{\"a\":2}\n", "{\"a\":1}\nnull\n{\"a\":2}\n",
		"{\"a\":1}}\n{\"a\":2}\n", "{\"a\":1}\n{\"a\":{\"b\":2}\n{\"a\":3}\n", "{\"a\":1}\n{\"a\":\"open\n{\"a\":3}\n",
		"{\"a\":1}\n{\"a\":2", "{\"a\":1}\ntru\ne\n", "[{\"a\":1}]\n", "7\n", "x", "{\"a\":1,}\n{\"a\":2}\n",
		"{\"a\":\"\xff\"}\n", "\uFEFF{\"a\":1}\n",
	} {
		checkJSONSplit(t, s)
	}
}

func FuzzJSONSplit(f *testing.F) {
	f.Add("{\"a\":1}\n{\"a\":\"x\\\"}\",\"b\":[1,{}]}\n")
	f.Add("{\n\"a\": 1\n}\n\n{\"a\": 2}{\"a\": 3}")
	f.Add("{\"a\":1}\n{\"a\":{\"b\":2}\n{\"a\":3}\n")
	f.Fuzz(func(t *testing.T, s string) {
		checkJSONSplit(t, s)
	})
}

func TestReadNDJSONMatchesSerial(t *testing.T) {
	var b strings.Builder
	for i := range 30000 {
		switch i % 3 {
		case 0:
			b.WriteString("{\"id\":1,\"text\":\"plain\",\"n\":1.5}\n")
		case 1:
			b.WriteString("{\"id\":2,\"text\":\"a \\\"quoted\\\" } brace\\n\\nand a paragraph\",\"tags\":[\"x\",{\"y\":null}]}\r\n")
		default:
			b.WriteString("{\n  \"text\": \"spread over lines\",\n  \"id\": 3\n}\n")
		}
	}
	for name, s := range map[string]string{
		"mixed":       b.String(),
		"long value":  "{\"id\":1}\n{\"id\":2,\"text\":\"" + strings.Repeat("word ", 600000) + "\"}\n{\"id\":3}\n",
		"broken line": "{\"id\":1}\n{\"id\":{\"x\":2}\n" + strings.Repeat("{\"id\":3}\n", 400000),
	} {
		want, wantErr := serialJSON(s)
		got, gotErr := rowsAndErr(readNDJSON(context.Background(), strings.NewReader(s)))
		if !reflect.DeepEqual(got, want) || gotErr != wantErr {
			t.Fatalf("%s: parallel reader gave %d rows and error %q, serial %d rows and %q", name, len(got), gotErr, len(want), wantErr)
		}
		if broken := name == "broken line"; broken != (wantErr != "") || broken && len(got) != 2 {
			t.Fatalf("%s: %d rows, error %q", name, len(got), wantErr)
		}
	}
}

func TestJSONNumber(t *testing.T) {
	for v, want := range map[string]bool{
		"0": true, "-0": true, "7": true, "-12": true, "1.5": true, "0.10": true, "1e5": true, "1E+5": true, "2.5e-3": true,
		"": false, "-": false, "+1": false, "01": false, "1.": false, ".5": false, "1e": false, "1e+": false, "0x1": false,
		"1 ": false, " 1": false, "1,5": false, "--1": false, "1.2.3": false, "NaN": false, "007": false,
	} {
		if got := jsonNumber(v); got != want {
			t.Errorf("jsonNumber(%q) = %v, want %v", v, got, want)
		}
	}
}
