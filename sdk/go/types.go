package ostro

// Type descriptors: how a Go type is written into the description, which types may feed which, and how strictly a
// value is read and written. The rules are those of the Python SDK, so that a value may cross between the two.

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// desc is a type descriptor as the description writes it, such as {"kind":"int"}.
type desc = map[string]any

// typed is a value's type as an edge sees it: its descriptor, and whether the value travels inline.
type typed struct {
	desc   desc
	inline bool
}

func (t typed) String() string {
	if t.inline {
		return render(t.desc)
	}
	return "Ref[" + render(t.desc) + "]"
}

// refType is what every Ref[T] is, and tableType what every Table[Row] is.
type (
	refType   interface{ refElem() reflect.Type }
	tableType interface{ rowType() reflect.Type }
)

var (
	ownJSON = []reflect.Type{
		reflect.TypeFor[json.Marshaler](), reflect.TypeFor[json.Unmarshaler](),
		reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[encoding.TextUnmarshaler](),
	}
	textKinds = map[reflect.Type]string{
		reflect.TypeFor[Date](): "date", reflect.TypeFor[DateTime](): "datetime", reflect.TypeFor[Decimal](): "decimal",
	}
)

// typedOf is the type of a task's input or output, or of a flow's parameter: only here may a Ref be, and a Table is
// the type inside one.
func typedOf(t reflect.Type) (typed, error) {
	if t.Kind() == reflect.Struct && t.Implements(reflect.TypeFor[refType]()) {
		elem := reflect.Zero(t).Interface().(refType).refElem()
		if !isTable(elem) {
			d, err := describe(elem, nil)
			return typed{d, false}, err
		}
		row := rowOf(elem)
		if row.Kind() != reflect.Struct {
			return typed{}, fmt.Errorf("`%s`: the rows of a table must be a struct", elem)
		}
		columns, err := describeFields(row, nil)
		return typed{desc{"kind": "table", "columns": columns}, false}, err
	}
	if isTable(t) {
		return typed{}, fmt.Errorf("a table travels only by reference: declare it ostro.Ref[ostro.Table[%s]]",
			cmp.Or(rowOf(t).Name(), "Row"))
	}
	d, err := describe(t, nil)
	return typed{d, true}, err
}

func isTable(t reflect.Type) bool {
	return t.Kind() == reflect.Func && t.Implements(reflect.TypeFor[tableType]())
}

func rowOf(table reflect.Type) reflect.Type {
	return reflect.Zero(table).Interface().(tableType).rowType()
}

// hidden is what this SDK knows of a type and the description does not say: the type of a map's values. The writer
// leaves it out.
type hidden struct{ values desc }

// describe is the descriptor of a type. inside holds the records being described, to refuse one that contains itself.
func describe(t reflect.Type, inside []reflect.Type) (desc, error) {
	if kind, ok := textKinds[t]; ok {
		return desc{"kind": kind}, nil
	}
	if t.Kind() == reflect.Pointer {
		if t.Elem().Kind() == reflect.Pointer {
			return nil, fmt.Errorf("`%s` is not a supported type", t)
		}
		of, err := describe(t.Elem(), inside)
		return desc{"kind": "optional", "of": of}, err
	}
	if t.Implements(reflect.TypeFor[refType]()) || t.Implements(reflect.TypeFor[tableType]()) {
		return nil, fmt.Errorf("`%s` is allowed only outermost: a task's input or output, not a part of one", t)
	}
	for _, own := range ownJSON {
		if t.Implements(own) || reflect.PointerTo(t).Implements(own) {
			return nil, fmt.Errorf("`%s` writes its own JSON, so it cannot be described; for dates, times and "+
				"decimals there are ostro.Date, ostro.DateTime and ostro.Decimal", t)
		}
	}
	switch t.Kind() {
	case reflect.Bool:
		return desc{"kind": "bool"}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return desc{"kind": "int"}, nil
	case reflect.Uint, reflect.Uint64, reflect.Uintptr:
		return nil, fmt.Errorf("`%s` holds more than a value may (64 bits signed): use int64", t)
	case reflect.Float32, reflect.Float64:
		return desc{"kind": "float"}, nil
	case reflect.String:
		return desc{"kind": "str"}, nil
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return nil, fmt.Errorf("`%s`: bytes have no JSON form yet", t)
		}
		item, err := describe(t.Elem(), inside)
		return desc{"kind": "list", "item": item}, err
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("`%s`: JSON keys are strings, so a map's keys must be strings", t)
		}
		// Python reads the values of a dict[str, T] by T, and checks nothing inside a dict[str, Any].
		if e := t.Elem(); e.Kind() != reflect.Interface || e.NumMethod() > 0 {
			values, err := describe(e, inside)
			return desc{"kind": "json", "values": hidden{values}}, err
		}
		return desc{"kind": "json"}, nil
	case reflect.Struct:
		if slices.Contains(inside, t) {
			return nil, fmt.Errorf("record `%s` contains itself", t)
		}
		fields, err := describeFields(t, inside)
		return desc{"kind": "record", "fields": fields}, err
	}
	return nil, fmt.Errorf("`%s` is not a supported type", t)
}

func describeFields(t reflect.Type, inside []reflect.Type) (desc, error) {
	fields, err := fieldsOf(t)
	if err != nil {
		return nil, err
	}
	inside = append(inside, t)
	described := desc{}
	for _, f := range fields {
		if described[f.name], err = describe(f.typ, inside); err != nil {
			return nil, err
		}
	}
	return described, nil
}

type field struct {
	name  string
	index int
	typ   reflect.Type
	omit  bool // when nil
}

// fieldsOf is the fields of a struct under the names encoding/json gives them, in the order they are declared. What
// would make encoding/json write something other than every field under its own name is refused.
func fieldsOf(t reflect.Type) ([]field, error) {
	var fields []field
	seen := map[string]bool{}
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous {
			return nil, fmt.Errorf("`%s`: embedded fields are not supported (`%s`)", t, f.Name)
		}
		tag := f.Tag.Get("json")
		if !f.IsExported() || tag == "-" {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		omit := false
		for option := range strings.SplitSeq(options, ",") {
			omit = omit || option == "omitempty" || option == "omitzero"
			switch {
			case option == "string":
				return nil, fmt.Errorf("`%s`, field `%s`: the json option `string` is not supported", t, f.Name)
			case (option == "omitempty" || option == "omitzero") && f.Type.Kind() != reflect.Pointer:
				return nil, fmt.Errorf("`%s`, field `%s`: %s would leave out a field that the reader needs; "+
					"only a pointer may have it", t, f.Name, option)
			}
		}
		if seen[name] {
			return nil, fmt.Errorf("`%s`: two fields are named `%s`", t, name)
		}
		seen[name] = true
		fields = append(fields, field{name, i, f.Type, omit})
	}
	return fields, nil
}

func kindOf(d desc) string {
	kind, _ := d["kind"].(string)
	return kind
}

func sub(d desc, key string) desc {
	inner, _ := d[key].(map[string]any)
	return inner
}

// mismatch says why a value of type writer may not be passed where reader is expected, or "". Structural: a reader
// needs only what it names. int to float is the one conversion. The writer may come from storage, written by another
// program, so nothing in it is taken on trust.
func mismatch(reader, writer desc) string {
	kind, other := kindOf(reader), kindOf(writer)
	if kind == "optional" {
		if other == "optional" {
			writer = sub(writer, "of")
		}
		return mismatch(sub(reader, "of"), writer)
	}
	if kind == other {
		return mismatchInside(reader, writer)
	}
	if kind == "json" || kind == "float" && other == "int" {
		return ""
	}
	return "expected " + render(reader) + ", got " + render(writer)
}

func mismatchInside(reader, writer desc) string {
	switch kindOf(reader) {
	case "list":
		if why := mismatch(sub(reader, "item"), sub(writer, "item")); why != "" {
			return "list item: " + why
		}
	case "enum":
		wanted, _ := reader["values"].([]any)
		given, _ := writer["values"].([]any)
		for _, value := range given {
			if !slices.ContainsFunc(wanted, func(w any) bool { return reflect.DeepEqual(w, value) }) {
				return "value " + repr(value) + " is not one of the expected values"
			}
		}
	case "record", "table":
		noun, key := "field", "fields"
		if kindOf(reader) == "table" {
			noun, key = "column", "columns"
		}
		wanted, given := sub(reader, key), sub(writer, key)
		for _, name := range slices.Sorted(maps.Keys(wanted)) {
			if _, ok := given[name]; !ok {
				return noun + " `" + name + "` is missing"
			}
			if why := mismatch(sub(wanted, name), sub(given, name)); why != "" {
				return noun + " `" + name + "`: " + why
			}
		}
	}
	return ""
}

// render is a descriptor in the words of an error message.
func render(d desc) string {
	switch kind := kindOf(d); kind {
	case "list":
		return "list[" + render(sub(d, "item")) + "]"
	case "optional":
		return render(sub(d, "of")) + " | None"
	case "enum":
		values, _ := d["values"].([]any)
		shown := make([]string, len(values))
		for i, value := range values {
			shown[i] = repr(value)
		}
		return "one of " + strings.Join(shown, ", ")
	case "record", "table":
		key := "fields"
		if kind == "table" {
			key = "columns"
		}
		columns := sub(d, key)
		var inner []string
		for _, name := range slices.Sorted(maps.Keys(columns)) {
			inner = append(inner, name+": "+render(sub(columns, name)))
		}
		return kind + "(" + strings.Join(inner, ", ") + ")"
	default:
		return kind
	}
}

// repr is a value of an enum as Python shows it in a message.
func repr(value any) string {
	text, isText := value.(string)
	switch {
	case !isText:
		return fmt.Sprint(value)
	case strings.Contains(text, "'") && !strings.Contains(text, `"`):
		return `"` + text + `"`
	}
	return "'" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(text) + "'"
}

// marshal writes a value as the Python runner stores it: compact, text in UTF-8, a float always with a fraction or an
// exponent, and a nil slice or map as an empty one, which is what Go means by it. Keys of a map are sorted.
func marshal(value any) ([]byte, error) { return appendJSON(nil, reflect.ValueOf(value), false, 0) }

// canonical is the same in ASCII, as the compiler writes a description and takes the version from it.
func canonical(value any) ([]byte, error) { return appendJSON(nil, reflect.ValueOf(value), true, 0) }

// appendJSON is encoding/json's work done as Python's json.dumps does it, which differs for floats, for text and for
// what is nil.
func appendJSON(out []byte, v reflect.Value, ascii bool, depth int) ([]byte, error) {
	if !v.IsValid() {
		return append(out, "null"...), nil
	}
	if depth++; depth > 1000 {
		return nil, errors.New("it is nested too deeply, or holds itself")
	}
	switch t := v.Type(); {
	case t == reflect.TypeFor[json.Number]():
		return append(out, v.String()...), nil
	case t.Implements(reflect.TypeFor[json.Marshaler]()) || t.Implements(reflect.TypeFor[encoding.TextMarshaler]()):
		// No described type has a JSON form of its own. A Value inside a constant has one, to refuse it.
		data, err := json.Marshal(v.Interface())
		return append(out, data...), err
	}
	var err error
	switch v.Kind() {
	case reflect.Bool:
		return strconv.AppendBool(out, v.Bool()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.AppendInt(out, v.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.AppendUint(out, v.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			// Named as Rust names them: NaN, inf, -inf.
			named := strings.Replace(strings.TrimPrefix(fmt.Sprint(f), "+"), "Inf", "inf", 1)
			return nil, fmt.Errorf("%s is not a number that JSON holds", named)
		}
		return appendFloat(out, f, v.Type().Bits()), nil
	case reflect.String:
		return appendString(out, v.String(), ascii), nil
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return append(out, "null"...), nil
		}
		return appendJSON(out, v.Elem(), ascii, depth)
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			break // bytes, as Go writes them: no described type holds them
		}
		out = append(out, '[')
		for i := range v.Len() {
			if i > 0 {
				out = append(out, ',')
			}
			if out, err = appendJSON(out, v.Index(i), ascii, depth); err != nil {
				return nil, err
			}
		}
		return append(out, ']'), nil
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			break
		}
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
		out = append(out, '{')
		written := 0
		for _, key := range keys {
			item := v.MapIndex(key)
			if item.Kind() == reflect.Interface && !item.IsNil() && item.Elem().Type() == reflect.TypeFor[hidden]() {
				continue
			}
			if written++; written > 1 {
				out = append(out, ',')
			}
			out = append(appendString(out, key.String(), ascii), ':')
			if out, err = appendJSON(out, item, ascii, depth); err != nil {
				return nil, err
			}
		}
		return append(out, '}'), nil
	case reflect.Struct:
		fields, refused := written(v.Type())
		if refused != nil {
			break // inside an `any`, as Go writes it
		}
		out = append(out, '{')
		written := 0
		for _, f := range fields {
			item := v.Field(f.index)
			if f.omit && item.IsNil() {
				continue
			}
			if written++; written > 1 {
				out = append(out, ',')
			}
			out = append(appendString(out, f.name, ascii), ':')
			if out, err = appendJSON(out, item, ascii, depth); err != nil {
				return nil, err
			}
		}
		return append(out, '}'), nil
	}
	data, err := json.Marshal(v.Interface())
	return append(out, data...), err
}

// written is fieldsOf, kept: a table has a struct to write for every row.
func written(t reflect.Type) ([]field, error) {
	type answer struct {
		fields []field
		err    error
	}
	if known, ok := fieldsKept.Load(t); ok {
		return known.(answer).fields, known.(answer).err
	}
	fields, err := fieldsOf(t)
	fieldsKept.Store(t, answer{fields, err})
	return fields, err
}

var fieldsKept sync.Map // of reflect.Type

// appendFloat writes a float as Python's repr does: 2.0 and not 2, and an exponent only below 1e-4 or from 1e16.
func appendFloat(out []byte, f float64, bits int) []byte {
	short := strconv.AppendFloat(nil, f, 'e', -1, bits)
	if exponent, _ := strconv.Atoi(string(short[bytes.IndexByte(short, 'e')+1:])); exponent < -4 || exponent >= 16 {
		return append(out, short...)
	}
	from := len(out)
	out = strconv.AppendFloat(out, f, 'f', -1, bits)
	if bytes.IndexByte(out[from:], '.') < 0 {
		out = append(out, ".0"...)
	}
	return out
}

// appendString writes a string as Python's json.dumps does: in ASCII for a description, and otherwise with only the
// quote, the backslash and the control characters escaped.
func appendString(out []byte, text string, ascii bool) []byte {
	out = append(out, '"')
	for _, r := range text {
		switch short := strings.IndexRune("\b\f\n\r\t", r); {
		case r == '"' || r == '\\':
			out = append(out, '\\', byte(r))
		case short >= 0:
			out = append(out, '\\', "bfnrt"[short])
		case r >= ' ' && (!ascii || r <= '~'):
			out = utf8.AppendRune(out, r)
		case r > 0xffff:
			high, low := utf16.EncodeRune(r)
			out = fmt.Appendf(out, `\u%04x\u%04x`, high, low)
		default:
			out = fmt.Appendf(out, `\u%04x`, r)
		}
	}
	return append(out, '"')
}

// parse reads one JSON document, keeping its numbers as they are written.
func parse(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("it is not JSON: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("it is not JSON: it holds more than one value")
	}
	return value, nil
}

// decode reads a value of type d into the Go value that into points to. encoding/json alone would read a missing
// field or a null as zero, and would take a key of another case for a field.
func decode(d desc, data []byte, into any) error {
	value, err := parse(data)
	if err != nil {
		return err
	}
	value, changed, err := conform(d, value)
	if err != nil {
		return err
	}
	if changed {
		if data, err = marshal(value); err != nil {
			return err
		}
	}
	return json.Unmarshal(data, into)
}

// encodeValue writes a task's value of type d, and checks what the Go types do not say: the form of what is text to
// Go, and the integers inside an `any`.
func encodeValue(d desc, value any) ([]byte, error) {
	data, err := marshal(value)
	if err != nil || !holds(d, "date", "datetime", "decimal", "json") {
		return data, err
	}
	written, err := parse(data)
	if err != nil {
		return nil, err
	}
	_, _, err = conform(d, written)
	return data, err
}

func holds(d desc, kinds ...string) bool {
	if slices.Contains(kinds, kindOf(d)) {
		return true
	}
	for _, inner := range d {
		if m, ok := inner.(map[string]any); ok && holds(m, kinds...) {
			return true
		}
	}
	return false
}

var (
	isoDateTime = regexp.MustCompile(`^(\d{4}-\d\d-\d\d)T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(\.\d{6})?` +
		`([+-]([01]\d|2[0-3]):[0-5]\d(:(0[1-9]|[1-5]\d))?)?$`)
	decimalText = regexp.MustCompile(`^(-?)(?:(\d+)(?:\.(\d+))?(?:E([+-]\d+))?|Infinity|s?NaN(?:[1-9]\d*)?)$`)
)

// textForms are the types that are text to Go. Python's reader takes such a text only as Python would write it back.
var textForms = map[string]struct {
	holds   func(string) bool
	example string
}{
	"date":     {pythonDate, "2026-12-31"},
	"datetime": {pythonDateTime, "2026-12-31T06:00:00+00:00"},
	"decimal":  {pythonDecimal, "9.50"},
}

// pythonDate says whether text is a date as isoformat() writes it. Python has no year 0.
func pythonDate(text string) bool {
	day, err := time.Parse(time.DateOnly, text)
	return err == nil && day.Year() > 0 && day.Format(time.DateOnly) == text
}

// pythonDateTime says the same of a date and time: microseconds only when there are some, and an offset under a day,
// with seconds only when there are some, and never "-00:00".
func pythonDateTime(text string) bool {
	part := isoDateTime.FindStringSubmatch(text)
	return part != nil && pythonDate(part[1]) && part[3] != ".000000" && !strings.HasSuffix(text, "-00:00")
}

// pythonDecimal says whether text is a decimal as str() of Python's Decimal writes it, which is all that its reader
// takes: the number is taken apart and written again by str()'s rule.
func pythonDecimal(text string) bool {
	part := decimalText.FindStringSubmatch(text)
	if part == nil || part[2] == "" {
		return part != nil // no number, or infinity or not a number
	}
	exponent := 0
	if part[4] != "" {
		var err error
		if exponent, err = strconv.Atoi(part[4]); err != nil {
			return false
		}
	}
	digits := cmp.Or(strings.TrimLeft(part[2]+part[3], "0"), "0")
	exponent -= len(part[3])
	// The point stands among the digits, or after the first one with an exponent.
	left, point := exponent+len(digits), 1
	if exponent <= 0 && left > -6 {
		point = left
	}
	var written string
	switch {
	case point <= 0:
		written = "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		written = digits + strings.Repeat("0", point-len(digits))
	default:
		written = digits[:point] + "." + digits[point:]
	}
	if left != point {
		written += fmt.Sprintf("E%+d", left-point)
	}
	return part[1]+written == text
}

// conform checks a parsed value against a descriptor, and says whether it had to change it: a key that differs from
// a field only in case is taken out.
func conform(d desc, value any) (any, bool, error) {
	kind := kindOf(d)
	values, isMap := d["values"].(hidden)
	if value == nil {
		if kind == "optional" || kind == "json" && !isMap {
			return nil, false, nil
		}
		return nil, false, unfit(d, value)
	}
	ok, changed := false, false
	switch kind {
	case "optional":
		return conform(sub(d, "of"), value)
	case "json":
		if !isMap {
			return value, false, inRange(value)
		}
		if object, isObject := value.(map[string]any); isObject {
			return conformMap(values.values, object)
		}
	case "list":
		items, isList := value.([]any)
		if !isList {
			break
		}
		for i, item := range items {
			fitted, different, err := conform(sub(d, "item"), item)
			if err != nil {
				return nil, false, fmt.Errorf("item %d: %w", i, err)
			}
			if different {
				items[i], changed = fitted, true
			}
		}
		return items, changed, nil
	case "record":
		if object, isObject := value.(map[string]any); isObject {
			return conformRecord(sub(d, "fields"), object)
		}
	case "int":
		if number, isNumber := value.(json.Number); isNumber && !strings.ContainsAny(number.String(), ".eE") {
			return value, false, inRange(value)
		}
	case "float":
		_, ok = value.(json.Number)
	case "str":
		_, ok = value.(string)
	case "date", "datetime", "decimal":
		text, isText := value.(string)
		if form := textForms[kind]; isText && !form.holds(text) {
			return nil, false, fmt.Errorf("expected a %s as %s, got '%s'", kind, form.example, text)
		}
		ok = isText
	case "bool":
		_, ok = value.(bool)
	}
	if !ok {
		return nil, false, unfit(d, value)
	}
	return value, false, nil
}

func conformMap(values desc, object map[string]any) (any, bool, error) {
	changed := false
	for _, key := range slices.Sorted(maps.Keys(object)) {
		fitted, different, err := conform(values, object[key])
		if err != nil {
			return nil, false, fmt.Errorf("key `%s`: %w", key, err)
		}
		if different {
			object[key], changed = fitted, true
		}
	}
	return object, changed, nil
}

func conformRecord(fields desc, object map[string]any) (any, bool, error) {
	changed := false
	names := slices.Sorted(maps.Keys(fields))
	for _, name := range names {
		item, given := object[name]
		if !given {
			if kindOf(sub(fields, name)) == "optional" {
				continue
			}
			return nil, false, fmt.Errorf("field `%s` is missing", name)
		}
		fitted, different, err := conform(sub(fields, name), item)
		if err != nil {
			return nil, false, fmt.Errorf("field `%s`: %w", name, err)
		}
		if different {
			object[name], changed = fitted, true
		}
	}
	for key := range object {
		if _, declared := fields[key]; declared {
			continue
		}
		if slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, key) }) {
			delete(object, key)
			changed = true
		}
	}
	return object, changed, nil
}

// inRange refuses an integer that is not within 64 bits signed, anywhere in the value.
func inRange(value any) error {
	switch v := value.(type) {
	case json.Number:
		if !strings.ContainsAny(v.String(), ".eE") {
			if _, err := strconv.ParseInt(v.String(), 10, 64); err != nil {
				return fmt.Errorf("the integer %s is outside the 64-bit signed range", v)
			}
		}
	case []any:
		for _, item := range v {
			if err := inRange(item); err != nil {
				return err
			}
		}
	case map[string]any:
		for _, item := range v {
			if err := inRange(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// unfit names what was expected and what kind of value came, in the words of the Python SDK.
func unfit(d desc, value any) error {
	got := "null"
	switch v := value.(type) {
	case bool:
		got = "bool"
	case json.Number:
		if got = "int"; strings.ContainsAny(v.String(), ".eE") {
			got = "float"
		}
	case string:
		got = "str"
	case []any:
		got = "list"
	case map[string]any:
		got = "dict"
	}
	want := render(d)
	if _, isMap := d["values"].(hidden); isMap {
		want = "a mapping"
	}
	return fmt.Errorf("expected %s, got %s", want, got)
}
