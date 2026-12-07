package putrows

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// schemaOf reads a schema from the fields of its Iceberg JSON form, the way
// the catalog loads it from table metadata, write-defaults included.
func schemaOf(t testing.TB, fields string) *iceberg.Schema {
	t.Helper()
	var schema iceberg.Schema
	if err := json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[`+fields+`]}`), &schema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	return &schema
}

func validatorOf(t testing.TB, fields string, partition ...iceberg.PartitionField) *Validator {
	t.Helper()
	v, err := NewValidator(schemaOf(t, fields), iceberg.NewPartitionSpec(partition...))
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	return v
}

// read reads payload and releases what it returns, checking that nothing
// stays allocated whether it succeeds or not.
func read(t *testing.T, v *Validator, payload string, limits Limits) ([]Batch, error) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	batches, err := v.Read(strings.NewReader(payload), mem, limits)
	t.Cleanup(func() {
		for _, b := range batches {
			b.Record.Release()
		}
		mem.AssertSize(t, 0)
	})
	return batches, err
}

func wantFormatError(t *testing.T, err error, row int, reason string) {
	t.Helper()
	var fe *FormatError
	if !errors.As(err, &fe) || fe.Row != row || !strings.Contains(fe.Reason, reason) {
		t.Fatalf("error %v, want a format error at row %d about %q", err, row, reason)
	}
}

func wantSchemaError(t *testing.T, err error, row int, column, reason string) {
	t.Helper()
	var se *SchemaError
	if !errors.As(err, &se) || se.Row != row || se.Column != column || !strings.Contains(se.Reason, reason) {
		t.Fatalf("error %v, want a schema error at row %d, column %s about %q", err, row, column, reason)
	}
}

const idColumn = `{"id":1,"name":"id","type":"long","required":false}`

func TestReadFraming(t *testing.T) {
	v := validatorOf(t, idColumn+`,{"id":2,"name":"s","type":"string","required":false}`)
	for name, tc := range map[string]struct {
		payload string
		row     int
		reason  string
	}{
		"empty":                     {"", 0, "no rows"},
		"only a line feed":          {"\n", 1, "blank line"},
		"blank line between rows":   {"{\"id\":1}\n\n{\"id\":2}", 2, "blank line"},
		"two line feeds at the end": {"{\"id\":1}\n\n", 2, "blank line"},
		"carriage return":           {"{\"id\":1}\r\n{\"id\":2}", 1, "carriage return"},
		"lone carriage return":      {"{\"id\":1}\r{\"id\":2}", 1, "carriage return"},
		"byte order mark":           {"\xEF\xBB\xBF{\"id\":1}", 1, "byte order mark"},
		"leading space":             {"{\"id\":1}\n {\"id\":2}", 2, "whitespace"},
		"trailing tab":              {"{\"id\":1}\t", 1, "whitespace"},
		"array":                     {"[1]", 1, "not a JSON object"},
		"scalar":                    {"1", 1, "not a JSON object"},
		"two objects on a line":     {"{\"id\":1}{\"id\":2}", 1, "more than one JSON value"},
		"a brace too many":          {"{\"id\":1}}", 1, "invalid JSON after the row's object"},
		"trailing comma":            {"{\"id\":1,}", 1, "invalid JSON"},
		"single quotes":             {"{'id':1}", 1, "invalid JSON"},
		"comment":                   {"{\"id\":1/*one*/}", 1, "invalid JSON"},
		"bare NaN":                  {"{\"id\":NaN}", 1, "invalid JSON"},
		"leading zero":              {"{\"id\":01}", 1, "invalid JSON"},
		"invalid UTF-8":             {"{\"id\":1}\n{\"s\":\"\xff\"}", 2, "UTF-8"},
		"cut short":                 {"{\"id\":1}\n{\"id\":", 2, "not a JSON object"},
		"no value":                  {"{\"id\":1}\n{\"id\":}", 2, "invalid JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := read(t, v, tc.payload, Limits{})
			wantFormatError(t, err, tc.row, tc.reason)
		})
	}

	for name, payload := range map[string]string{
		"one row":                   `{"id":1}`,
		"one line feed at the end":  "{\"id\":1}\n{\"id\":2}\n",
		"whitespace between tokens": "{ \"id\" :\t1 }",
		"escaped line feed":         `{"id":1,"s":"a\nb"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := read(t, v, payload, Limits{}); err != nil {
				t.Fatalf("read: %v", err)
			}
		})
	}
}

// decodeOne reads {"v": value} for a column v of typ and returns the value
// the converter gives.
func decodeOne(t *testing.T, typ, value string) (any, error) {
	t.Helper()
	v := validatorOf(t, `{"id":1,"name":"v","type":`+typ+`,"required":false}`)
	values, err := v.decodeRow(1, []byte(`{"v":`+value+`}`))
	if err != nil {
		return nil, err
	}
	return values[0], nil
}

func TestReadTypes(t *testing.T) {
	day := func(s string) any { d, _ := parseDate(s); return d }
	ts := func(s string, zone bool) any { v, _ := parseTimestamp(s, zone); return v }
	id := uuid.MustParse("f79c3e09-677c-4bbd-a479-3f349cb785e7")
	for _, tc := range []struct {
		typ, value string
		want       any // an error substring for a string starting with "!"
	}{
		{`"boolean"`, `true`, true},
		{`"boolean"`, `"false"`, false},
		{`"boolean"`, `"TRUE"`, "!expected true"},
		{`"boolean"`, `1`, "!expected true"},

		{`"int"`, `5`, int32(5)},
		{`"int"`, `"-5"`, int32(-5)},
		{`"int"`, `5.0`, int32(5)},
		{`"int"`, `5e2`, int32(500)},
		{`"int"`, `1.5`, "!not a whole number"},
		{`"int"`, `-0`, "!-0"},
		{`"int"`, `"01"`, "!not a JSON number"},
		{`"int"`, `"+5"`, "!not a JSON number"},
		{`"int"`, `" 5"`, "!not a JSON number"},
		{`"int"`, `2147483648`, "!out of range"},
		{`"int"`, `"-2147483648"`, int32(math.MinInt32)},
		{`"int"`, `true`, "!expected an integer"},

		{`"long"`, `9223372036854775807`, int64(math.MaxInt64)},
		{`"long"`, `9223372036854775808`, "!out of range"},
		{`"long"`, `9007199254740993`, int64(9007199254740993)},
		{`"long"`, `9007199254740991.0`, int64(9007199254740991)},
		{`"long"`, `9007199254740993.0`, "!2^53 - 1"},
		{`"long"`, `1e16`, "!2^53 - 1"},
		{`"long"`, `"-0"`, "!-0"},
		{`"long"`, `"-0.0e3"`, "!-0"},
		{`"long"`, `0e500`, int64(0)},
		{`"long"`, `"0e500"`, int64(0)},
		{`"long"`, `"1e++5"`, "!not a JSON number"},
		{`"long"`, `"1e+-5"`, "!not a JSON number"},
		{`"long"`, `1e-99999999999999999999`, "!not a whole number"},
		{`"long"`, `1e99999999999999999999`, "!out of range"},
		{`"long"`, `"1.` + strings.Repeat("0", 1<<20) + `"`, int64(1)},
		{`"long"`, `"12300000000000000000e-17"`, int64(123)},
		{`"long"`, `"12300000000000000000e-18"`, "!not a whole number"},
		{`"long"`, `9223372036854775807e0`, "!2^53 - 1"},

		{`"float"`, `1.5`, float32(1.5)},
		{`"float"`, `"1.5"`, float32(1.5)},
		{`"float"`, `"Infinity"`, float32(math.Inf(1))},
		{`"float"`, `"nan"`, "!not a JSON number"},
		{`"float"`, `1e39`, "!out of range"},
		{`"double"`, `"-Infinity"`, math.Inf(-1)},
		{`"double"`, `-0`, math.Copysign(0, -1)},
		{`"double"`, `1e308`, 1e308},

		{`"decimal(5, 2)"`, `123.45`, decimal128.FromI64(12345)},
		{`"decimal(5, 2)"`, `"-0.5"`, decimal128.FromI64(-50)},
		{`"decimal(5, 2)"`, `1.2300`, decimal128.FromI64(123)},
		{`"decimal(5, 2)"`, `1.2e2`, decimal128.FromI64(12000)},
		{`"decimal(5, 2)"`, `1.234`, "!more than 2 fraction digits"},
		{`"decimal(5, 2)"`, `1234.5`, "!more than 5 digits"},
		{`"decimal(5, 2)"`, `"1,5"`, "!not a JSON number"},
		{`"decimal(5, 2)"`, `0e500`, decimal128.FromI64(0)},
		{`"decimal(5, 2)"`, `"0.` + strings.Repeat("0", 1<<20) + `1"`, "!more than 2 fraction digits"},
		{`"decimal(5, 2)"`, `"1` + strings.Repeat("0", 1<<20) + `"`, "!more than 5 digits"},
		{`"decimal(5, 2)"`, `1e-99999999999999999999`, "!more than 2 fraction digits"},
		{`"decimal(38, 0)"`, `"-99999999999999999999999999999999999999"`, mustDecimal(t, "-99999999999999999999999999999999999999", 38, 0)},

		{`"date"`, `"2024-02-29"`, day("2024-02-29")},
		{`"date"`, `"0000-01-01"`, day("0000-01-01")},
		{`"date"`, `"2023-02-29"`, "!not a day"},
		{`"date"`, `"+2024-01-01"`, "!YYYY-MM-DD"},
		{`"date"`, `"10000-01-01"`, "!YYYY-MM-DD"},
		{`"date"`, `20240101`, "!expected a date string"},

		{`"time"`, `"12:34:56"`, mustTime(t, "12:34:56")},
		{`"time"`, `"12:34:56.123456"`, mustTime(t, "12:34:56.123456")},
		{`"time"`, `"12:34:56.1234567"`, "!1 to 6 digits"},
		{`"time"`, `"24:00:00"`, "!not a time of day"},
		{`"time"`, `"12:34"`, "!HH:MM:SS"},

		{`"timestamp"`, `"2024-01-02T03:04:05.5"`, ts("2024-01-02T03:04:05.5", false)},
		{`"timestamp"`, `"2024-01-02T03:04:05Z"`, "!has a zone"},
		{`"timestamp"`, `"2024-01-02 03:04:05"`, "!<date>T<time>"},
		{`"timestamptz"`, `"2024-01-02T03:04:05Z"`, ts("2024-01-02T03:04:05Z", true)},
		{`"timestamptz"`, `"2024-01-02T05:34:05+02:30"`, ts("2024-01-02T03:04:05Z", true)},
		{`"timestamptz"`, `"2024-01-01T23:04:05-04:00"`, ts("2024-01-02T03:04:05Z", true)},
		{`"timestamptz"`, `"2024-01-02T03:04:05"`, "!no zone"},
		{`"timestamptz"`, `"2024-01-02T03:04:05+0200"`, "!no zone"},

		{`"string"`, `"naïve \"quoted\""`, `naïve "quoted"`},
		{`"string"`, `1`, "!expected a string"},

		{`"uuid"`, `"f79c3e09-677c-4bbd-a479-3f349cb785e7"`, id},
		{`"uuid"`, `"F79C3E09-677C-4BBD-A479-3F349CB785E7"`, id},
		{`"uuid"`, `"{f79c3e09-677c-4bbd-a479-3f349cb785e7}"`, "!hyphenated"},
		{`"uuid"`, `"urn:uuid:f79c3e09-677c-4bbd-a479-3f349cb785e7"`, "!hyphenated"},
		{`"uuid"`, `"f79c3e09677c4bbda4793f349cb785e7"`, "!hyphenated"},

		{`"binary"`, `"AQID"`, []byte{1, 2, 3}},
		{`"binary"`, `""`, []byte{}},
		{`"binary"`, `"AQI"`, "!base64"},
		{`"binary"`, `"-_8="`, "!base64"},
		{`"binary"`, `"AQ\nID"`, "!base64"},
		{`"binary"`, `"AQ\r\nID"`, "!base64"},
		{`"fixed[3]"`, `"AQID"`, []byte{1, 2, 3}},
		{`"fixed[3]"`, `"AQ=="`, "!holds 1 bytes"},
	} {
		t.Run(tc.typ+" "+tc.value, func(t *testing.T) {
			got, err := decodeOne(t, tc.typ, tc.value)
			if want, ok := tc.want.(string); ok && strings.HasPrefix(want, "!") {
				var se *SchemaError
				if !errors.As(err, &se) || se.Row != 1 || se.Column != "v" || !strings.Contains(se.Reason, want[1:]) {
					t.Fatalf("got %v, %v; want a schema error about %q", got, err, want[1:])
				}
				return
			}
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if f, ok := tc.want.(float64); ok && math.Signbit(f) != math.Signbit(got.(float64)) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
		})
	}

	got, err := decodeOne(t, `"double"`, `"NaN"`)
	if err != nil || !math.IsNaN(got.(float64)) {
		t.Fatalf("NaN: got %v, %v", got, err)
	}
}

func mustDecimal(t *testing.T, s string, precision, scale int) any {
	v, err := parseDecimal(s, precision, scale)
	if err != nil {
		t.Fatalf("decimal %s: %v", s, err)
	}
	return v
}

// A value is quoted in an error cut short, whatever its length.
func TestValueErrorsQuoteShort(t *testing.T) {
	long := "0." + strings.Repeat("0", 1<<20) + "1"
	_, err := parseDecimal(long, 5, 2)
	if err == nil || len(err.Error()) > 200 {
		t.Fatalf("error of %d bytes, want a short one", len(fmt.Sprint(err)))
	}
	if got := quoteValue(strings.Repeat("é", 40)); !strings.HasSuffix(got, `"...`) || !utf8.ValidString(got) {
		t.Fatalf("quoted %s, want valid UTF-8 cut short", got)
	}
}

func mustTime(t *testing.T, s string) any {
	v, err := parseTime(s)
	if err != nil {
		t.Fatalf("time %s: %v", s, err)
	}
	return v
}

const nestedColumns = `
	{"id":1,"name":"id","type":"long","required":true},
	{"id":2,"name":"info","type":{"type":"struct","fields":[
		{"id":3,"name":"name","type":"string","required":true},
		{"id":4,"name":"tags","type":{"type":"list","element-id":5,"element":"string","element-required":false},"required":false}
	]},"required":false},
	{"id":6,"name":"scores","type":{"type":"map","key-id":7,"key":"string","value-id":8,"value":"int","value-required":true},"required":false},
	{"id":9,"name":"prefs","type":{"type":"map","key-id":10,"key":"double","value-id":11,"value":"boolean","value-required":false},"required":false},
	{"id":12,"name":"a.b","type":"int","required":false},
	{"id":13,"name":"ids","type":{"type":"list","element-id":14,"element":"int","element-required":true},"required":false},
	{"id":15,"name":"by_point","type":{"type":"map","key-id":16,"key":{"type":"struct","fields":[{"id":17,"name":"x","type":"int","required":true}]},"value-id":18,"value":"string","value-required":false},"required":false}`

func TestReadNestedAndNulls(t *testing.T) {
	v := validatorOf(t, nestedColumns)
	for name, tc := range map[string]struct {
		row            string
		column, reason string
	}{
		"required left out":            {`{"info":null}`, "id", "required and the row leaves it out"},
		"required null":                {`{"id":null}`, "id", "required and the row sets it to null"},
		"unknown column":               {`{"id":1,"extra":1}`, "extra", "no such column"},
		"case matters":                 {`{"ID":1}`, "ID", "no such column"},
		"unknown nested column":        {`{"id":1,"info":{"name":"x","nick":"y"}}`, "info.nick", "no such column"},
		"duplicate column":             {`{"id":1,"id":2}`, "id", "more than once"},
		"duplicate nested column":      {`{"id":1,"info":{"name":"x","name":"y"}}`, "info.name", "more than once"},
		"required struct field":        {`{"id":1,"info":{}}`, "info.name", "leaves it out"},
		"struct as array":              {`{"id":1,"info":["x"]}`, "info", "expected an object"},
		"list element type":            {`{"id":1,"info":{"name":"x","tags":["a",1]}}`, "info.tags[1]", "expected a string"},
		"required list element":        {`{"id":1,"ids":[1,null]}`, "ids[1]", "sets it to null"},
		"required map value":           {`{"id":1,"scores":{"a":1,"b":null}}`, `scores["b"]`, "sets it to null"},
		"map key of the wrong type":    {`{"id":1,"prefs":{"x":true}}`, "prefs", `key "x"`},
		"duplicate map key":            {`{"id":1,"scores":{"a":1,"a":2}}`, "scores", "repeats a key"},
		"duplicate map key by value":   {`{"id":1,"prefs":{"1":true,"1.0":false}}`, "prefs", "repeats a key"},
		"map key of a struct, in JSON": {`{"id":1,"by_point":{"x":"y"}}`, "by_point", "does not yet write maps"},
		"nested value for a primitive": {`{"id":{"x":1}}`, "id", "expected an integer"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := read(t, v, `{"id":0}`+"\n"+tc.row, Limits{})
			wantSchemaError(t, err, 2, tc.column, tc.reason)
		})
	}

	batches, err := read(t, v, strings.Join([]string{
		`{"id":1}`,
		`{"id":2,"info":null,"scores":null,"by_point":null}`,
		`{"id":3,"info":{"name":"x","tags":["a",null]},"scores":{"a":1,"b":2},"prefs":{"NaN":true,"-Infinity":null,"0.5":false},"a.b":7,"ids":[]}`,
	}, "\n"), Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(batches) != 1 || len(batches[0].Partition) != 0 || batches[0].Record.NumRows() != 3 {
		t.Fatalf("batches %v, want one unpartitioned batch of 3 rows", batches)
	}
	rec := batches[0].Record
	for i, want := range []string{
		`[1 2 3]`,
		`{[(null) (null) "x"] [(null) (null) ["a" (null)]]}`,
		`[(null) (null) {["a" "b"] [1 2]}]`,
		`[(null) (null) {[NaN -Inf 0.5] [true (null) false]}]`,
		`[(null) (null) 7]`,
		`[(null) (null) []]`,
		`[(null) (null) (null)]`,
	} {
		if got := fmt.Sprint(rec.Column(i)); got != want {
			t.Errorf("column %s is %s, want %s", rec.ColumnName(i), got, want)
		}
	}
	if rec.Column(1).IsValid(0) || rec.Column(1).IsValid(1) || !rec.Column(1).IsValid(2) {
		t.Errorf("info validity %s, want null, null, valid", rec.Column(1))
	}
}

func TestReadWriteDefaults(t *testing.T) {
	v := validatorOf(t, `
		{"id":1,"name":"id","type":"long","required":true},
		{"id":2,"name":"n","type":"int","required":true,"write-default":7},
		{"id":3,"name":"s","type":"string","required":false,"write-default":"none"},
		{"id":4,"name":"d","type":"decimal(5, 2)","required":false,"write-default":"1.50"},
		{"id":5,"name":"day","type":"date","required":false,"write-default":"2024-01-01"},
		{"id":6,"name":"b","type":"binary","required":false,"write-default":"0A0B"},
		{"id":7,"name":"at","type":"timestamptz","required":false,"write-default":"2024-01-01T00:00:00+00:00"},
		{"id":8,"name":"loc","type":{"type":"struct","fields":[
			{"id":9,"name":"country","type":"string","required":true,"write-default":"VN"},
			{"id":10,"name":"city","type":"string","required":false}
		]},"required":true,"write-default":{}}`)

	values, err := v.decodeRow(1, []byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	day, _ := parseDate("2024-01-01")
	at, _ := parseTimestamp("2024-01-01T00:00:00Z", true)
	want := []any{int64(1), int32(7), "none", decimal128.FromI64(150), day, []byte{0x0A, 0x0B}, at, []any{"VN", nil}}
	if !reflect.DeepEqual(values, want) {
		t.Fatalf("got %#v, want %#v", values, want)
	}

	values, err = v.decodeRow(1, []byte(`{"id":1,"s":null,"loc":{"city":"Hue"}}`))
	if err != nil {
		t.Fatalf("explicit null and nested default: %v", err)
	}
	if values[2] != nil || !reflect.DeepEqual(values[7], []any{"VN", "Hue"}) {
		t.Fatalf("got s=%v loc=%v, want s null and loc [VN Hue]", values[2], values[7])
	}

	// a default fills a column left out, never a null the row writes
	_, err = v.decodeRow(1, []byte(`{"id":1,"n":null}`))
	wantSchemaError(t, err, 1, "n", "sets it to null")

	if _, err := read(t, v, `{"id":1}`, Limits{}); err != nil {
		t.Fatalf("read with defaults: %v", err)
	}
}

func TestNewValidatorRefusesTables(t *testing.T) {
	deep := `"int"`
	for i := range maxFieldDepth + 1 {
		deep = fmt.Sprintf(`{"type":"list","element-id":%d,"element":%s,"element-required":false}`, 100+i, deep)
	}
	for name, tc := range map[string]struct {
		fields, reason string
		partition      []iceberg.PartitionField
	}{
		"required unknown":       {`{"id":1,"name":"u","type":"unknown","required":true}`, "no value can fill", nil},
		"unknown in a list":      {`{"id":1,"name":"l","type":{"type":"list","element-id":2,"element":"unknown","element-required":false},"required":false}`, "unknown in a list", nil},
		"unknown in a map value": {`{"id":1,"name":"m","type":{"type":"map","key-id":2,"key":"int","value-id":3,"value":{"type":"struct","fields":[{"id":4,"name":"u","type":"unknown","required":false}]},"value-required":false},"required":false}`, "unknown in a map", nil},
		"variant map key":        {`{"id":1,"name":"m","type":{"type":"map","key-id":2,"key":"variant","value-id":3,"value":"int","value-required":false},"required":false}`, "variant", nil},
		"identity of a geometry": {`{"id":1,"name":"g","type":"geometry","required":false}`, "cannot apply",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "g", Transform: iceberg.IdentityTransform{}}}},
		"fixed(0) map key":           {`{"id":1,"name":"m","type":{"type":"map","key-id":2,"key":"fixed[0]","value-id":3,"value":"int","value-required":false},"required":false}`, "fixed(0)", nil},
		"unknown inside a key":       {`{"id":1,"name":"m","type":{"type":"map","key-id":2,"key":{"type":"struct","fields":[{"id":4,"name":"u","type":"unknown","required":false}]},"value-id":3,"value":"int","value-required":false},"required":false}`, "m.key.u", nil},
		"too deep":                   {`{"id":1,"name":"v","type":` + deep + `,"required":false}`, "deeper than", nil},
		"bad decimal default":        {`{"id":1,"name":"d","type":"decimal(5, 2)","required":false,"write-default":"1.234"}`, "write-default", nil},
		"fixed(0) column":            {`{"id":1,"name":"f","type":"fixed[0]","required":false}`, "holds no bytes", nil},
		"float default out of range": {`{"id":1,"name":"f","type":"float","required":false,"write-default":1e39}`, "out of range for a float", nil},
		"bad fixed default":          {`{"id":1,"name":"f","type":"fixed[2]","required":false,"write-default":"0A"}`, "write-default", nil},
		"list default":               {`{"id":1,"name":"l","type":{"type":"list","element-id":2,"element":"int","element-required":false},"required":false,"write-default":[1]}`, "write-default", nil},
		"identity of a double": {`{"id":1,"name":"x","type":"double","required":false}`, "floating-point",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x", Transform: iceberg.IdentityTransform{}}}},
		"bucket of a double": {`{"id":1,"name":"x","type":"double","required":false}`, "cannot apply",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4}}}},
		"unknown transform": {`{"id":1,"name":"x","type":"int","required":false}`, "does not know",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x_z", Transform: iceberg.UnknownTransform{}}}},
		"no transform": {`{"id":1,"name":"x","type":"int","required":false}`, "no transform",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x"}}},
		"bucket of no buckets": {`{"id":1,"name":"x","type":"int","required":false}`, "no bucket",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x_bucket", Transform: iceberg.BucketTransform{NumBuckets: 0}}}},
		"truncate to no width": {`{"id":1,"name":"x","type":"string","required":false}`, "no width",
			[]iceberg.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "x_trunc", Transform: iceberg.TruncateTransform{Width: 0}}}},
		"no columns": {``, "with columns", nil},
		"source in a list": {`{"id":1,"name":"l","type":{"type":"list","element-id":2,"element":"int","element-required":false},"required":false}`, "inside a list or map",
			[]iceberg.PartitionField{{SourceIDs: []int{2}, FieldID: 1000, Name: "e", Transform: iceberg.IdentityTransform{}}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewValidator(schemaOf(t, tc.fields), iceberg.NewPartitionSpec(tc.partition...))
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("error %v, want one about %q", err, tc.reason)
			}
		})
	}
}

const eventColumns = `
	{"id":1,"name":"id","type":"long","required":true},
	{"id":2,"name":"at","type":"timestamptz","required":false},
	{"id":3,"name":"loc","type":{"type":"struct","fields":[{"id":4,"name":"country","type":"string","required":false}]},"required":false},
	{"id":5,"name":"note","type":"string","required":false}`

var eventPartition = []iceberg.PartitionField{
	{SourceIDs: []int{2}, FieldID: 1000, Name: "at_day", Transform: iceberg.DayTransform{}},
	{SourceIDs: []int{4}, FieldID: 1001, Name: "country", Transform: iceberg.IdentityTransform{}},
	{SourceIDs: []int{1}, FieldID: 1002, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 1}},
	{SourceIDs: []int{5}, FieldID: 1003, Name: "note_void", Transform: iceberg.VoidTransform{}},
}

func TestReadPartitions(t *testing.T) {
	v := validatorOf(t, eventColumns, eventPartition...)
	batches, err := read(t, v, strings.Join([]string{
		`{"id":1,"at":"2024-01-02T23:30:00Z","loc":{"country":"VN"},"note":"a"}`,
		`{"id":2,"at":"2024-01-03T01:00:00+02:00","loc":{"country":"VN"}}`, // 2024-01-02 in UTC
		`{"id":3,"at":"2024-01-03T00:00:00Z","loc":{"country":"VN"}}`,
		`{"id":4,"loc":null}`,
		`{"id":5,"at":"2024-01-02T00:00:00Z","loc":{"country":"VN"}}`,
		`{"id":6,"loc":{}}`,
	}, "\n")+"\n", Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	jan2, _ := parseDate("2024-01-02")
	jan3, _ := parseDate("2024-01-03")
	want := []struct {
		partition map[int]any
		ids       string
	}{
		{map[int]any{1000: iceberg.Date(jan2), 1001: "VN", 1002: int32(0), 1003: nil}, "[1 2 5]"},
		{map[int]any{1000: iceberg.Date(jan3), 1001: "VN", 1002: int32(0), 1003: nil}, "[3]"},
		{map[int]any{1000: nil, 1001: nil, 1002: int32(0), 1003: nil}, "[4 6]"},
	}
	if len(batches) != len(want) {
		t.Fatalf("%d batches, want %d", len(batches), len(want))
	}
	for i, w := range want {
		if !reflect.DeepEqual(batches[i].Partition, w.partition) {
			t.Errorf("batch %d partition %v, want %v", i, batches[i].Partition, w.partition)
		}
		if got := fmt.Sprint(batches[i].Record.Column(0)); got != w.ids {
			t.Errorf("batch %d ids %s, want %s", i, got, w.ids)
		}
	}
}

func TestReadPartitionKeys(t *testing.T) {
	var a, b strings.Builder
	writeKey(&a, "1")
	writeKey(&a, nil)
	writeKey(&b, int32(1))
	writeKey(&b, nil)
	if a.String() == b.String() {
		t.Fatalf("string and int share key %q", a.String())
	}
	a.Reset()
	b.Reset()
	writeKey(&a, "ab")
	writeKey(&a, "c")
	writeKey(&b, "a")
	writeKey(&b, "bc")
	if a.String() == b.String() {
		t.Fatalf("(ab, c) and (a, bc) share key %q", a.String())
	}
}

func TestReadLimits(t *testing.T) {
	v := validatorOf(t, eventColumns, eventPartition...)
	payload := "{\"id\":1,\"loc\":{\"country\":\"VN\"}}\n{\"id\":2,\"loc\":{\"country\":\"VN\"}}\n{\"id\":3,\"loc\":{\"country\":\"US\"}}"

	if _, err := read(t, v, payload, Limits{MaxRows: 3, MaxPartitions: 2}); err != nil {
		t.Fatalf("read at the limits: %v", err)
	}
	var le *LimitError
	if _, err := read(t, v, payload, Limits{MaxRows: 2}); !errors.As(err, &le) || !strings.Contains(le.Reason, "more than 2 rows") {
		t.Fatalf("error %v, want the row limit", err)
	}
	if _, err := read(t, v, payload, Limits{MaxPartitions: 1}); !errors.As(err, &le) || !strings.Contains(le.Reason, "row 3") {
		t.Fatalf("error %v, want the partition limit at row 3", err)
	}
}

func TestErrorMessages(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&FormatError{Reason: "the payload has no rows"}, "the payload has no rows"},
		{&FormatError{Row: 3, Reason: "blank line"}, "row 3: blank line"},
		{&SchemaError{Row: 2, Column: "info.name", Reason: "expected a string, got a number"}, "row 2, column info.name: expected a string, got a number"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}

func FuzzEachRow(f *testing.F) {
	for _, seed := range []string{"", "\n", "{}", "{}\n", "{}\n{}", "{}\r\n{}", " {}", "{}\n\n", "\xEF\xBB\xBF{}", "{\xff}"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, payload string) {
		var rows []string
		err := eachRow(strings.NewReader(payload), func(row int, line []byte) error {
			if row != len(rows)+1 {
				t.Fatalf("row %d after %d rows", row, len(rows))
			}
			rows = append(rows, string(line))
			return nil
		})
		if err != nil {
			var fe *FormatError
			if !errors.As(err, &fe) {
				t.Fatalf("error %v is not a format error", err)
			}
			return
		}
		if len(rows) == 0 {
			t.Fatal("no rows and no error")
		}
		if joined := strings.Join(rows, "\n"); joined != payload && joined+"\n" != payload {
			t.Fatalf("rows %q do not make up %q", rows, payload)
		}
		for _, row := range rows {
			if checkRow([]byte(row)) != nil || strings.ContainsAny(row, "\n\r") {
				t.Fatalf("row %q passed with a framing error", row)
			}
		}
	})
}

func FuzzRead(f *testing.F) {
	for _, seed := range []string{
		`{"id":1}`,
		`{"id":1,"info":{"name":"x","tags":["a",null]},"scores":{"a":1},"prefs":{"NaN":true}}`,
		`{"id":1,"by_point":{"x":"y"},"a.b":"7"}`,
		"{\"id\":1}\n{\"id\":[}",
		`{"id":1,"ids":[1,2,{"x":1}]}`,
	} {
		f.Add(seed)
	}
	v := validatorOf(f, nestedColumns)
	f.Fuzz(func(t *testing.T, payload string) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		batches, err := v.Read(strings.NewReader(payload), mem, Limits{})
		var fe *FormatError
		var se *SchemaError
		switch {
		case err == nil:
			rows := int64(0)
			for _, b := range batches {
				rows += b.Record.NumRows()
				b.Record.Release()
			}
			if want := int64(strings.Count(strings.TrimSuffix(payload, "\n"), "\n") + 1); rows != want {
				t.Fatalf("%d rows, want %d", rows, want)
			}
		case errors.As(err, &fe), errors.As(err, &se):
		default:
			t.Fatalf("error %v is neither a format nor a schema error", err)
		}
		mem.AssertSize(t, 0)
	})
}

func BenchmarkRead(b *testing.B) {
	v := validatorOf(b, nestedColumns)
	var payload strings.Builder
	for i := range 10000 {
		fmt.Fprintf(&payload, `{"id":%d,"info":{"name":"user %d","tags":["a","b"]},"scores":{"x":%d,"y":2},"a.b":%d}`+"\n", i, i, i%100, i)
	}
	body := payload.String()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for range b.N {
		batches, err := v.Read(strings.NewReader(body), memory.DefaultAllocator, Limits{})
		if err != nil {
			b.Fatal(err)
		}
		for _, batch := range batches {
			batch.Record.Release()
		}
	}
}

// Map keys are written as the string form of the key type and compared by the
// value they hold, not by their text.
func TestReadMapKeysByValue(t *testing.T) {
	mapOf := func(key string) string {
		return `{"type":"map","key-id":2,"key":"` + key + `","value-id":3,"value":"int","value-required":false}`
	}
	for _, tc := range []struct {
		key, value string
		duplicate  bool
	}{
		{"double", `{"1":1,"1.0":2}`, true},
		{"double", `{"NaN":1,"NaN":2}`, true},
		{"double", `{"0":1,"-0":2}`, true},
		{"double", `{"1":1,"10e-1":2}`, true},
		{"double", `{"1":1,"2":2,"Infinity":3}`, false},
		{"float", `{"0.5":1,"5e-1":2}`, true},
		{"long", `{"1":1,"1.0":2}`, true},
		{"decimal(4, 2)", `{"1.5":1,"1.50":2}`, true},
		{"uuid", `{"f79c3e09-677c-4bbd-a479-3f349cb785e7":1,"F79C3E09-677C-4BBD-A479-3F349CB785E7":2}`, true},
		{"binary", `{"AQID":1,"AQID":2}`, true},
		{"binary", `{"AQID":1,"AQIE":2}`, false},
		{"timestamptz", `{"2024-01-02T03:04:05Z":1,"2024-01-02T05:04:05+02:00":2}`, true},
		{"boolean", `{"true":1,"false":2}`, false},
		{"date", `{"2024-01-01":1,"2024-01-02":null}`, false},
	} {
		t.Run(tc.key+" "+tc.value, func(t *testing.T) {
			got, err := decodeOne(t, mapOf(tc.key), tc.value)
			if tc.duplicate {
				var se *SchemaError
				if !errors.As(err, &se) || !strings.Contains(se.Reason, "repeats a key") {
					t.Fatalf("got %v, %v; want a duplicate key error", got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
		})
	}
}

// A row refused after rows of several partitions releases what was built for
// all of them; read checks that nothing stays allocated.
func TestReadReleasesOnError(t *testing.T) {
	v := validatorOf(t, eventColumns, eventPartition...)
	_, err := read(t, v, strings.Join([]string{
		`{"id":1,"loc":{"country":"VN"}}`,
		`{"id":2,"loc":{"country":"US"}}`,
		`{"id":3,"loc":{"country":"FR"},"at":"yesterday"}`,
	}, "\n"), Limits{})
	wantSchemaError(t, err, 3, "at", "timestamp")
}

// A default a schema built in code holds as a Go int becomes an int only
// when it fits one.
func TestTypedIntDefaults(t *testing.T) {
	type intCase struct {
		typ  iceberg.Type
		raw  any
		want any
	}
	cases := []intCase{
		{iceberg.PrimitiveTypes.Int32, 7, int32(7)},
		{iceberg.PrimitiveTypes.Int32, math.MinInt32, int32(math.MinInt32)},
		{iceberg.PrimitiveTypes.Int32, int64(7), nil},
	}
	if strconv.IntSize == 64 {
		// an int beyond an int32 exists only where int has 64 bits
		above, below := int64(math.MaxInt32)+1, int64(math.MinInt32)-1
		cases = append(cases,
			intCase{iceberg.PrimitiveTypes.Int32, int(above), nil},
			intCase{iceberg.PrimitiveTypes.Int32, int(below), nil},
			intCase{iceberg.PrimitiveTypes.Int64, int(above), above})
	}
	for _, tc := range cases {
		got, err := typedDefault(tc.typ, tc.raw)
		if tc.want == nil {
			if err == nil {
				t.Errorf("%s default %v: got %v, want a refusal", tc.typ, tc.raw, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s default %v: got %#v, %v; want %#v", tc.typ, tc.raw, got, err, tc.want)
		}
	}
}

// The data decoded from a payload is bounded as the payload itself is.
func TestReadDecodedBytesLimit(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"s","type":"string","required":false}`)
	payload := strings.Repeat(`{"s":"`+strings.Repeat("x", 100)+`"}`+"\n", 10)
	if _, err := read(t, v, payload, Limits{MaxBytes: 2000}); err != nil {
		t.Fatalf("read within the limit: %v", err)
	}
	var le *LimitError
	if _, err := read(t, v, payload, Limits{MaxBytes: 900}); !errors.As(err, &le) || !strings.Contains(le.Reason, "decoded") {
		t.Fatalf("error %v, want the decoded size limit", err)
	}
}

// A default read as a JSON number is a default of a numeric column only.
func TestNumberDefaultsOnlyForNumbers(t *testing.T) {
	if v, err := defaultValue(intConv{bits: 64}, iceberg.PrimitiveTypes.Int64, json.Number("5")); err != nil || v != int64(5) {
		t.Fatalf("long default 5: %v, %v", v, err)
	}
	for _, c := range []struct {
		p primitive
		t iceberg.Type
	}{{stringConv{}, iceberg.PrimitiveTypes.String}, {bytesConv{length: -1}, iceberg.PrimitiveTypes.Binary}, {boolConv{}, iceberg.PrimitiveTypes.Bool}} {
		if v, err := defaultValue(c.p, c.t, json.Number("5")); err == nil {
			t.Errorf("%s default from the number 5: %v, want a refusal", c.t, v)
		}
	}
}

// A field partition evolution voided is always null, and its source may have
// been dropped from the schema since.
func TestReadVoidPartitionOfDroppedColumn(t *testing.T) {
	v := validatorOf(t, eventColumns, append(eventPartition,
		iceberg.PartitionField{SourceIDs: []int{99}, FieldID: 1004, Name: "gone_void", Transform: iceberg.VoidTransform{}})...)
	batches, err := read(t, v, `{"id":1,"loc":{"country":"VN"}}`, Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if value, ok := batches[0].Partition[1004]; !ok || value != nil {
		t.Fatalf("partition %v, want field 1004 null", batches[0].Partition)
	}
}

// A partition value that is a column's write-default is the batch's own.
func TestReadPartitionBytesAreCopies(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"b","type":"binary","required":false,"write-default":"0A0B"}`,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "b", Transform: iceberg.IdentityTransform{}})
	batches, err := read(t, v, "{}\n{}", Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	b := batches[0].Partition[1000].([]byte)
	b[0] = 0xFF
	if v.root.fields[0].def.([]byte)[0] != 0x0A {
		t.Fatal("writing to a batch's partition value changed the column's default")
	}
}

func manyDecimalColumns(n int) string {
	var columns []string
	for i := 1; i <= n; i++ {
		columns = append(columns, fmt.Sprintf(`{"id":%d,"name":"c%d","type":"decimal(38, 0)","required":false}`, i, i))
	}
	return strings.Join(columns, ",")
}

// Rows that fill many columns from few bytes stop at MaxBytes as they come,
// not once they are all held: from an endless body of empty rows, only an
// early stop returns.
func TestReadStopsAtMaxBytesEarly(t *testing.T) {
	v := validatorOf(t, manyDecimalColumns(100))
	endless := io.MultiReader(strings.NewReader(`{}`), endlessReader("\n{}"))
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	var le *LimitError
	if _, err := v.Read(endless, mem, Limits{MaxBytes: 1 << 20}); !errors.As(err, &le) {
		t.Fatalf("got %v, want a limit error", err)
	}
	mem.AssertSize(t, 0)
}

type endlessReader string

func (r endlessReader) Read(p []byte) (int, error) {
	n := 0
	for n+len(r) <= len(p) {
		n += copy(p[n:], r)
	}
	return n, nil
}

// A row stops at maxRowValues as it is read, whatever few bytes stand for
// its values: structs of many fields, a long list. The budget is a row's.
func TestReadBoundsRowValues(t *testing.T) {
	var fields []string
	for i := 1; i <= 100; i++ {
		fields = append(fields, fmt.Sprintf(`{"id":%d,"name":"c%d","type":"boolean","required":false}`, 100+i, i))
	}
	v := validatorOf(t, `{"id":1,"name":"ls","type":{"type":"list","element-id":2,"element":{"type":"struct","fields":[`+strings.Join(fields, ",")+`]},"element-required":false},"required":false},
{"id":3,"name":"li","type":{"type":"list","element-id":4,"element":"int","element-required":false},"required":false},
{"id":5,"name":"m","type":{"type":"map","key-id":6,"key":"int","value-id":7,"value":"int","value-required":false},"required":false}`)
	list := func(item string, n int) string {
		return "[" + strings.TrimSuffix(strings.Repeat(item+",", n), ",") + "]"
	}
	var le *LimitError
	for name, row := range map[string]string{
		// 3 columns, then 101 values an item: the item and its 100 fields
		"structs": `{"ls":` + list("{}", maxRowValues/101+1) + `}`,
		"ints":    `{"li":` + list("0", maxRowValues-2) + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := read(t, v, row, Limits{}); !errors.As(err, &le) || !strings.Contains(le.Reason, "row 1 holds more than") {
				t.Fatalf("got %v, want the row's value limit", err)
			}
		})
	}
	if _, err := read(t, v, `{"li":`+list("0", maxRowValues-3)+`}`, Limits{}); err != nil {
		t.Fatalf("a row at the limit: %v", err)
	}
	var entries strings.Builder
	for i := 0; i < maxRowValues/2; i++ {
		fmt.Fprintf(&entries, `,"%d":0`, i)
	}
	if _, err := read(t, v, `{"m":{`+entries.String()[1:]+`}}`, Limits{}); !errors.As(err, &le) {
		t.Fatalf("map: got %v, want the row's value limit", err)
	}
	half := `{"li":` + list("0", maxRowValues/2) + `}`
	if _, err := read(t, v, half+"\n"+half+"\n"+half, Limits{}); err != nil {
		t.Fatalf("rows each within the limit: %v", err)
	}
}

// Records that outgrow what the caller holds memory for ask it to hold
// more, a step ahead, and stop at its refusal.
func TestReadGrowsTheCharge(t *testing.T) {
	v := validatorOf(t, manyDecimalColumns(100)) // 1,600 bytes a row at least
	rows := strings.TrimSuffix(strings.Repeat("{}\n", 10_000), "\n")
	var asked []int64
	limits := Limits{MaxBytes: 50 << 20, Charged: 1 << 20, Grow: func(size int64) error {
		asked = append(asked, size)
		return nil
	}}
	if _, err := read(t, v, rows, limits); err != nil {
		t.Fatal(err)
	}
	// 16 MB of records: asked once past 1 MiB, then each step, a row in
	held := int64(1 << 20)
	for _, size := range asked {
		if size <= held+GrowStep || size > held+GrowStep+1600 {
			t.Fatalf("asked for %v, holding %d before %d", asked, held, size)
		}
		held = size
	}
	if held < 16_000_000 || held-GrowStep > 16_000_000 {
		t.Fatalf("asked for %v, for 16,000,000 bytes of records", asked)
	}

	refused := errors.New("no room")
	limits.Grow = func(size int64) error { return refused }
	if _, err := read(t, v, rows, limits); !errors.Is(err, refused) {
		t.Fatalf("got %v, want the refusal", err)
	}

	limits = Limits{MaxBytes: 3 << 20, Charged: 1 << 20, Grow: func(size int64) error {
		if size > 3<<20 {
			t.Errorf("asked for %d, past MaxBytes", size)
		}
		return nil
	}}
	var le *LimitError
	if _, err := read(t, v, rows, limits); !errors.As(err, &le) {
		t.Fatalf("got %v, want MaxBytes", err)
	}
}
