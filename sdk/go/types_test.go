package ostro

import (
	"encoding/json"
	"math"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"
)

type order struct {
	ID     int     `json:"order_id"`
	Day    Date    `json:"day"`
	Amount float64 `json:"amount"`
	Note   *string `json:"note,omitempty"`
	hidden int
	Skip   int `json:"-"`
}

type node2 struct{ Next *node2 }

func text(t *testing.T, value any) string {
	t.Helper()
	data, err := canonical(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// The descriptors are those that the Python compiler writes for the same types.
func TestDescriptorsAreWrittenAsThePythonCompilerWritesThem(t *testing.T) {
	for typ, want := range map[reflect.Type]string{
		reflect.TypeFor[int]():            `{"kind":"int"}`,
		reflect.TypeFor[uint32]():         `{"kind":"int"}`,
		reflect.TypeFor[float64]():        `{"kind":"float"}`,
		reflect.TypeFor[string]():         `{"kind":"str"}`,
		reflect.TypeFor[bool]():           `{"kind":"bool"}`,
		reflect.TypeFor[Date]():           `{"kind":"date"}`,
		reflect.TypeFor[DateTime]():       `{"kind":"datetime"}`,
		reflect.TypeFor[Decimal]():        `{"kind":"decimal"}`,
		reflect.TypeFor[[]int]():          `{"item":{"kind":"int"},"kind":"list"}`,
		reflect.TypeFor[*int]():           `{"kind":"optional","of":{"kind":"int"}}`,
		reflect.TypeFor[map[string]any](): `{"kind":"json"}`,
		reflect.TypeFor[order](): `{"fields":{"amount":{"kind":"float"},"day":{"kind":"date"},` +
			`"note":{"kind":"optional","of":{"kind":"str"}},"order_id":{"kind":"int"}},"kind":"record"}`,
	} {
		got, err := describe(typ, nil)
		if err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		if text(t, got) != want {
			t.Errorf("%s: %s", typ, text(t, got))
		}
	}
}

func TestRefAndTableTravelByReference(t *testing.T) {
	for typ, want := range map[reflect.Type]string{
		reflect.TypeFor[Ref[[]int]]():        `{"item":{"kind":"int"},"kind":"list"} false`,
		reflect.TypeFor[Ref[Table[order]]](): `"kind":"table"} false`,
		reflect.TypeFor[[]int]():             `{"item":{"kind":"int"},"kind":"list"} true`,
	} {
		got, err := typedOf(typ)
		if err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		written := text(t, got.desc) + " " + text(t, got.inline)
		if !strings.HasSuffix(written, want) {
			t.Errorf("%s: %s", typ, written)
		}
	}
}

func TestTypesWithoutADescriptorAreRefused(t *testing.T) {
	for typ, why := range map[reflect.Type]string{
		reflect.TypeFor[[]byte]():          "bytes",
		reflect.TypeFor[uint64]():          "int64",
		reflect.TypeFor[any]():             "not a supported type",
		reflect.TypeFor[chan int]():        "not a supported type",
		reflect.TypeFor[[3]int]():          "not a supported type",
		reflect.TypeFor[map[int]string]():  "keys",
		reflect.TypeFor[time.Time]():       "ostro.DateTime",
		reflect.TypeFor[[]Ref[int]]():      "outermost",
		reflect.TypeFor[Table[order]]():    "declare it ostro.Ref[ostro.Table[order]]",
		reflect.TypeFor[[]Table[order]]():  "outermost",
		reflect.TypeFor[Ref[Table[int]]](): "struct",
		reflect.TypeFor[node2]():           "contains itself",
		reflect.TypeFor[struct{ order }](): "embedded",
		reflect.TypeFor[struct {
			N int `json:"n,omitempty"`
		}](): "omitempty",
		reflect.TypeFor[struct {
			N int `json:"n,string"`
		}](): "string",
		// A tag that takes another field's own name.
		reflect.TypeFor[struct {
			A int `json:"B"`
			B int
		}](): "two fields",
	} {
		_, err := typedOf(typ)
		if err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v, want %q", typ, err, why)
		}
	}
}

func parsed(t *testing.T, text string) map[string]any {
	t.Helper()
	var d map[string]any
	if err := json.Unmarshal([]byte(text), &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// The rules of the Python compiler's edge check, case by case.
func TestAnEdgeIsCheckedByStructure(t *testing.T) {
	const (
		i     = `{"kind":"int"}`
		f     = `{"kind":"float"}`
		s     = `{"kind":"str"}`
		opt   = `{"kind":"optional","of":{"kind":"int"}}`
		anyD  = `{"kind":"json"}`
		ab    = `{"kind":"record","fields":{"a":{"kind":"int"},"b":{"kind":"str"}}}`
		a     = `{"kind":"record","fields":{"a":{"kind":"int"}}}`
		enum  = `{"kind":"enum","values":["x"]}`
		enum2 = `{"kind":"enum","values":["x","y"]}`
	)
	for _, c := range []struct{ reader, writer, why string }{
		{i, i, ""}, {f, i, ""}, {i, f, "expected int, got float"}, {opt, i, ""}, {opt, opt, ""},
		{i, opt, "expected int, got int | None"}, {anyD, ab, ""}, {a, ab, ""},
		{ab, a, "field `b` is missing"}, {s, enum, "expected str, got one of 'x'"},
		{enum2, enum, ""}, {enum, enum2, "value 'y' is not one of the expected values"},
		{`{"kind":"list","item":` + i + `}`, `{"kind":"list","item":` + s + `}`, "list item: expected int, got str"},
		{`{"kind":"table","columns":{"a":` + i + `}}`, `{"kind":"table","columns":{"a":` + s + `}}`,
			"column `a`: expected int, got str"},
		{i, `{}`, "expected int"},
		{ab, `{"kind":"record","fields":7}`, "is missing"},
	} {
		why := mismatch(parsed(t, c.reader), parsed(t, c.writer))
		if c.why == "" && why != "" || c.why != "" && !strings.Contains(why, c.why) {
			t.Errorf("%s <- %s: %q, want %q", c.reader, c.writer, why, c.why)
		}
	}
}

// A value is read as strictly as the Python runner reads it: no null and no missing field where the type has none.
func TestAValueMustFitItsType(t *testing.T) {
	record, err := describe(reflect.TypeFor[order](), nil)
	if err != nil {
		t.Fatal(err)
	}
	var into order
	const good = `{"order_id":1,"day":"2026-01-02","amount":2,"extra":true}`
	if err := decode(record, []byte(good), &into); err != nil {
		t.Fatal(err)
	}
	if into.ID != 1 || into.Day != "2026-01-02" || into.Amount != 2 || into.Note != nil {
		t.Errorf("%+v", into)
	}
	// A key that differs from a field only in case is not that field, though encoding/json takes it for it.
	into = order{}
	if err := decode(record, []byte(`{"order_id":1,"ORDER_ID":9,"day":"2026-01-02","amount":2}`), &into); err != nil {
		t.Fatal(err)
	}
	if into.ID != 1 {
		t.Errorf("%+v", into)
	}
	for data, why := range map[string]string{
		`{"day":"2026-01-02","amount":2}`:                       "field `order_id` is missing",
		`{"order_id":null,"day":"2026-01-02","amount":2}`:       "field `order_id`: expected int, got null",
		`{"order_id":"1","day":"2026-01-02","amount":2}`:        "field `order_id`: expected int, got str",
		`{"order_id":1.5,"day":"2026-01-02","amount":2}`:        "expected int, got float",
		`{"order_id":1,"day":"2 January","amount":2}`:           "field `day`: expected a date as 2026-12-31, got '2 January'",
		`{"order_id":1,"day":"2026-01-02","amount":2,"note":3}`: "field `note`: expected str, got int",
		`null`: "expected record",
		`[1]`:  "expected record",
		`{`:    "not JSON",
		`{} 1`: "not JSON",
	} {
		err := decode(record, []byte(data), &into)
		if err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v, want %q", data, err, why)
		}
	}
	anything := map[string]any{"kind": "json"}
	var m map[string]any
	if err := decode(anything, []byte(`{"a":9223372036854775808}`), &m); err == nil {
		t.Error("an integer over 64 bits signed was read")
	}
	for data, ok := range map[string]bool{
		`"2026-01-02T03:04:05"`: true, `"2026-01-02T03:04:05.000001+00:00"`: true,
		`"2026-01-02T03:04:05+05:30"`: true, `"2026-01-02T03:04:05Z"`: false,
		`"2026-01-02T03:04:05.000000"`: false, `"2026-01-02"`: false, `"2026-13-02T03:04:05"`: false,
		// Offsets and years as isoformat() never writes them, or cannot.
		`"2026-01-02T03:04:05+00:00"`: true, `"2026-01-02T03:04:05-00:00"`: false,
		`"2026-01-02T03:04:05-00:00:30"`: true, `"2026-01-02T03:04:05+05:30:15"`: true,
		`"2026-01-02T03:04:05+05:30:00"`: false, `"2026-01-02T03:04:05-05:30"`: true,
		`"2026-01-02T03:04:05+23:59"`: true, `"2026-01-02T03:04:05+24:00"`: false,
		`"2026-01-02T03:04:05+25:00"`: false, `"2026-01-02T03:04:05+05:75"`: false,
		`"2026-01-02T03:04:05+05:30:60"`: false, `"0000-01-02T03:04:05"`: false, `"0001-01-02T03:04:05"`: true,
	} {
		var into DateTime
		err := decode(map[string]any{"kind": "datetime"}, []byte(data), &into)
		if (err == nil) != ok {
			t.Errorf("%s: %v", data, err)
		}
	}
}

// A nil slice is Go's empty list, and `null` is not one to a Python reader.
func TestANilSliceIsWrittenAsAnEmptyList(t *testing.T) {
	type row struct {
		Tags []string `json:"tags"`
		Note *string  `json:"note"`
	}
	d, err := describe(reflect.TypeFor[[]row](), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		value []row
		want  string
	}{
		{nil, `[]`},
		{[]row{{}}, `[{"tags":[],"note":null}]`},
		{[]row{{Tags: []string{"<é>"}}}, `[{"tags":["<é>"],"note":null}]`},
	} {
		data, err := encodeValue(d, c.value)
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != c.want {
			t.Errorf("%s, want %s", data, c.want)
		}
	}
}

func TestADateTimeIsWrittenAsPythonsIsoformat(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if got := DateTimeOf(at); got != "2026-01-02T03:04:05+00:00" {
		t.Error(got)
	}
	if got := DateTimeOf(at.Add(1500 * time.Nanosecond)); got != "2026-01-02T03:04:05.000001+00:00" {
		t.Error(got)
	}
}

// An optional field that comes only under a name of another case is absent, though encoding/json would take it.
func TestAKeyOfAnotherCaseIsNotTheField(t *testing.T) {
	record, err := describe(reflect.TypeFor[order](), nil)
	if err != nil {
		t.Fatal(err)
	}
	var into order
	if err := decode(record, []byte(`{"order_id":1,"day":"2026-01-02","amount":2,"NOTE":"x"}`), &into); err != nil {
		t.Fatal(err)
	}
	if into.Note != nil {
		t.Error(*into.Note)
	}
}

type line struct {
	N int    `json:"n"`
	S string `json:"s"`
}

// The values of a map are read by their type, as the Python runner reads a dict[str, T].
func TestAMapsValuesAreReadByTheirType(t *testing.T) {
	for _, c := range []struct {
		typ       reflect.Type
		data, why string
	}{
		{reflect.TypeFor[map[string]line](), `{"a":{"n":1,"s":""}}`, ""},
		{reflect.TypeFor[map[string]line](), `{}`, ""},
		{reflect.TypeFor[map[string]line](), `{"a":{}}`, "key `a`: field `n` is missing"},
		{reflect.TypeFor[map[string]line](), `{"a":{"N":4,"s":""}}`, "key `a`: field `n` is missing"},
		{reflect.TypeFor[map[string]line](), `null`, "expected a mapping, got null"},
		{reflect.TypeFor[map[string]line](), `[]`, "expected a mapping, got list"},
		{reflect.TypeFor[map[string]int](), `{"a":"x"}`, "key `a`: expected int, got str"},
		{reflect.TypeFor[map[string]map[string]int](), `{"a":{"b":null}}`, "key `a`: key `b`: expected int, got null"},
		{reflect.TypeFor[*map[string]int](), `null`, ""},
		// Python checks nothing inside a dict[str, Any].
		{reflect.TypeFor[map[string]any](), `{"a":[null,"x",{}]}`, ""},
		{reflect.TypeFor[map[string]any](), `null`, ""},
	} {
		d, err := describe(c.typ, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = decode(d, []byte(c.data), reflect.New(c.typ).Interface())
		if c.why == "" && err != nil || c.why != "" && (err == nil || !strings.Contains(err.Error(), c.why)) {
			t.Errorf("%s %s: %v, want %q", c.typ, c.data, err, c.why)
		}
	}
}

// To the byte what the Python runner stores for the same value.
func TestAValueIsWrittenAsThePythonRunnerWritesIt(t *testing.T) {
	type row struct {
		S     string           `json:"s"`
		F     float64          `json:"f"`
		Small float64          `json:"small"`
		Large float64          `json:"large"`
		Zero  float64          `json:"zero"`
		M     map[string]int   `json:"m"`
		Lists map[string][]int `json:"lists"`
		L     []int            `json:"l"`
	}
	d, err := describe(reflect.TypeFor[row](), nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := encodeValue(d, row{
		S: "Z\u00fcrich \x7f \U0001f600 <>&\u2028\"\\\n\x01", F: 3, Small: 1e-7, Large: 1e16,
		Zero: math.Copysign(0, -1), Lists: map[string][]int{"a": nil},
	})
	want := "{\"s\":\"Z\u00fcrich \x7f \U0001f600 <>&\u2028\\\"\\\\\\n\\u0001\",\"f\":3.0,\"small\":1e-07," +
		"\"large\":1e+16,\"zero\":-0.0,\"m\":{},\"lists\":{\"a\":[]},\"l\":[]}"
	if err != nil || string(data) != want {
		t.Errorf("%v\n%q\n%q", err, data, want)
	}
	if _, err := encodeValue(d, row{F: math.NaN()}); err == nil {
		t.Error("NaN was written")
	}
	// Inside an `any`, a type that writes its own text still does: as a struct it would have no field.
	data, err = marshal(map[string]any{"at": netip.MustParseAddr("10.0.0.1")})
	if err != nil || string(data) != `{"at":"10.0.0.1"}` {
		t.Errorf("%v %s", err, data)
	}
}

// A decimal is text in the one form that Python's Decimal writes back, which is all that its reader takes.
func TestADecimalIsAsPythonWritesIt(t *testing.T) {
	for text, good := range map[string]bool{
		"0": true, "9.50": true, "-0.001": true, "0.000001": true, "1E+3": true, "1.5E-7": true, "Infinity": true,
		"-Infinity": true, "NaN": true,
		"": false, "banana": false, "1e3": false, "+1": false, ".5": false, "1.": false, " 1": false, "007": false,
		"1_0": false, "0.0000001": false,
		// Around where Python takes to an exponent.
		"0.000000": true, "-0.000000": true, "0.0000000": false, "0E-7": true, "0E-6": false, "1E-6": false,
		"1E-7": true, "0E+3": true, "5E+2": true, "1.0E+4": true, "1.5E+1": false, "0.5E+3": false, "10E+3": false,
		"0.5E-7": false, "12.5E-7": false, "1.23E-8": true, "-0": true, "NaN7": true, "NaN007": false, "NaN0": false,
	} {
		var into Decimal
		err := decode(map[string]any{"kind": "decimal"}, []byte(`"`+text+`"`), &into)
		if (err == nil) != good {
			t.Errorf("%q: %v", text, err)
		}
	}
}

// The form that was wanted and what came, in the words of the other SDKs.
func TestATextOfTheWrongFormIsShownWithTheForm(t *testing.T) {
	for kind, want := range map[string]string{
		"date":     "expected a date as 2026-12-31, got '0000-01-01'",
		"datetime": "expected a datetime as 2026-12-31T06:00:00+00:00, got '0000-01-01'",
		"decimal":  "expected a decimal as 9.50, got '0000-01-01'",
	} {
		var into string
		of := map[string]any{"kind": kind}
		if err := decode(of, []byte(`"0000-01-01"`), &into); err == nil || err.Error() != want {
			t.Errorf("%v, want %q", err, want)
		}
		if err := decode(of, []byte(`7`), &into); err == nil || err.Error() != "expected "+kind+", got int" {
			t.Error(err)
		}
	}
	for _, c := range []struct {
		value float64
		want  string
	}{{math.NaN(), "NaN"}, {math.Inf(1), "inf"}, {math.Inf(-1), "-inf"}} {
		if _, err := marshal(c.value); err == nil || err.Error() != c.want+" is not a number that JSON holds" {
			t.Error(err)
		}
	}
}
