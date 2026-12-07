package putrows

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// pointWKB is POINT (1 1) in little-endian WKB.
var pointWKB, _ = hex.DecodeString("0101000000000000000000f03f000000000000f03f")

// variant42 is the variant of the integer 42: empty metadata, an int8 value.
var variant42 = struct{ metadata, value []byte }{[]byte{0x01, 0x00, 0x00}, []byte{0x0c, 0x2a}}

// The JSON forms of the types only format v3 has, as AWS's "Writing rows in
// JSON" page gives them.
func TestReadV3Types(t *testing.T) {
	ns := func(s string, zone bool) any { v, _ := parseTimestampNs(s, zone); return v }
	for _, tc := range []struct {
		typ, value string
		want       any // an error substring for a string starting with "!"
	}{
		{`"timestamp_ns"`, `"2026-01-15T13:45:30.123456789"`, arrow.Timestamp(1768484730123456789)},
		{`"timestamp_ns"`, `"2026-01-15T13:45:30"`, arrow.Timestamp(1768484730000000000)},
		{`"timestamp_ns"`, `"2026-01-15T13:45:30.1234567891"`, "!1 to 9 digits"},
		{`"timestamp_ns"`, `"2026-01-15T13:45:30Z"`, "!has a zone"},
		{`"timestamp_ns"`, `"1677-09-21T00:12:43.145224192"`, arrow.Timestamp(-9223372036854775808)},
		{`"timestamp_ns"`, `"1677-09-21T00:12:43.145224191"`, "!out of the range"},
		{`"timestamp_ns"`, `"2262-04-11T23:47:16.854775807"`, arrow.Timestamp(9223372036854775807)},
		{`"timestamp_ns"`, `"2262-04-11T23:47:16.854775808"`, "!out of the range"},
		{`"timestamptz_ns"`, `"2026-01-15T14:45:30.123456789+01:00"`, ns("2026-01-15T13:45:30.123456789Z", true)},
		{`"timestamptz_ns"`, `"2026-01-15T13:45:30.123456789"`, "!no zone"},

		{`"unknown"`, `1`, "!holds only null"},
		{`"unknown"`, `"x"`, "!holds only null"},

		{`"variant"`, `{"metadata":"AQAA","value":"DCo="}`, mustVariant(t, variant42.metadata, variant42.value)},
		{`"variant"`, `{"value":"DCo=","metadata":"AQAA"}`, mustVariant(t, variant42.metadata, variant42.value)},
		{`"variant"`, `{"metadata":"AQAA"}`, "!both metadata and value"},
		{`"variant"`, `{"metadata":"AQAA","value":"DCo=","typed_value":1}`, "!not \"typed_value\""},
		{`"variant"`, `{"metadata":"AQAA","metadata":"AQAA","value":"DCo="}`, "!more than once"},
		{`"variant"`, `{"metadata":"AQAA","value":"DA=="}`, "!does not decode"},
		{`"variant"`, `{"metadata":"AA==","value":"DCo="}`, "!does not decode"},
		{`"variant"`, `{"metadata":1,"value":"DCo="}`, "!not a base64 string"},
		{`"variant"`, `"DCo="`, "!object of metadata and value"},

		{`"geometry"`, `"0101000000000000000000f03f000000000000f03f"`, pointWKB},
		{`"geometry"`, `"AQEAAAAAAAAAAADwPwAAAAAAAPA/"`, pointWKB},
		{`"geography"`, `"0101000000000000000000f03f000000000000f03f"`, pointWKB},
		{`"geometry"`, `"POINT (1 1)"`, "!well-known text is not accepted"},
		{`"geometry"`, `"0z"`, "!not hex"},
		{`"geometry"`, `1`, "!hex or base64 WKB string"},
	} {
		t.Run(tc.typ+" "+tc.value, func(t *testing.T) {
			got, err := decodeOne(t, tc.typ, tc.value)
			if want, ok := tc.want.(string); ok && strings.HasPrefix(want, "!") {
				var se *SchemaError
				if !errors.As(err, &se) || se.Column != "v" || !strings.Contains(se.Reason, want[1:]) {
					t.Fatalf("got %v, %v; want a schema error about %q", got, err, want[1:])
				}
				return
			}
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if w, ok := tc.want.(variant.Value); ok {
				g := got.(variant.Value)
				if !bytes.Equal(g.Metadata().Bytes(), w.Metadata().Bytes()) || !bytes.Equal(g.Bytes(), w.Bytes()) {
					t.Fatalf("got %v, want %v", g, w)
				}
				return
			}
			if w, ok := tc.want.([]byte); ok {
				if !bytes.Equal(got.([]byte), w) {
					t.Fatalf("got %x, want %x", got, w)
				}
				return
			}
			if got != tc.want {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
		})
	}
}

func mustVariant(t *testing.T, metadata, value []byte) variant.Value {
	v, err := variant.New(metadata, value)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// v3Columns is a table of every type only format v3 has.
const v3Columns = `{"id":1,"name":"id","type":"long","required":true},
{"id":2,"name":"u","type":"unknown","required":false},
{"id":3,"name":"v","type":"variant","required":false},
{"id":4,"name":"g","type":"geometry","required":false},
{"id":5,"name":"gg","type":"geography","required":false},
{"id":6,"name":"tn","type":"timestamp_ns","required":false},
{"id":7,"name":"tzn","type":"timestamptz_ns","required":false},
{"id":8,"name":"st","type":{"type":"struct","fields":[{"id":9,"name":"a","type":"int","required":false},{"id":10,"name":"u2","type":"unknown","required":false}]},"required":false}`

const v3Rows = `{"id":1,"u":null,"v":{"metadata":"AQAA","value":"DCo="},"g":"0101000000000000000000f03f000000000000f03f","gg":"AQEAAAAAAAAAAADwPwAAAAAAAPA/","tn":"2026-01-15T13:45:30.123456789","tzn":"2026-01-15T14:45:30.123456789+01:00","st":{"a":1,"u2":null}}
{"id":2}`

// Rows of every type only format v3 has are written as a data file, Avro's
// as JSON's, the unknown columns left out of it.
func TestV3RowsWriteDataFiles(t *testing.T) {
	meta, err := table.NewMetadata(schemaOf(t, v3Columns), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://warehouse/t", iceberg.Properties{"format-version": "3"})
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		t.Fatal(err)
	}
	batches, err := read(t, v, v3Rows, Limits{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	file, err := s3tables.WriteDataFile(meta, batches[0].Partition, batches[0].Record)
	if err != nil {
		t.Fatalf("write data file: %v", err)
	}
	if file.File.Count() != 2 {
		t.Fatalf("%d rows written, want 2", file.File.Count())
	}

	// the same rows in Avro, by field-id as the catalog assigned them
	ids := map[string]int{}
	for _, f := range meta.CurrentSchema().Fields() {
		ids[f.Name] = f.ID
	}
	schema := `{"type":"record","name":"row","fields":[
		{"name":"id","type":"long"},
		{"name":"u","type":"null"},
		{"name":"v","type":["null",{"type":"record","name":"var","logicalType":"variant","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}]}]},
		{"name":"g","type":["null","bytes"]},
		{"name":"gg","type":["null","bytes"]},
		{"name":"tn","type":["null",{"type":"long","logicalType":"local-timestamp-nanos"}]},
		{"name":"tzn","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
		{"name":"st","type":["null",{"type":"record","name":"s","fields":[{"name":"a","type":["null","int"]},{"name":"u2","type":"null"}]}]}]}`
	bytesOf := func(b []byte) []byte { return cat(encLong(int64(len(b))), b) }
	row1 := cat(encLong(1),
		encLong(1), bytesOf(variant42.metadata), bytesOf(variant42.value),
		encLong(1), bytesOf(pointWKB), encLong(1), bytesOf(pointWKB),
		encLong(1), encLong(1768484730123456789),
		encLong(1), encLong(1768484730123456),
		encLong(1), encLong(1), encLong(1))
	row2 := cat(encLong(2), encLong(0), encLong(0), encLong(0), encLong(0), encLong(0), encLong(0))
	got, err := readAvro(t, v, avroFile(schema, "", avroBlock{2, cat(row1, row2)}), Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// tzn's micros drop the JSON row's last three digits
	want, err := read(t, v, strings.Replace(v3Rows, "14:45:30.123456789+01:00", "13:45:30.123456Z", 1), Limits{})
	if err != nil {
		t.Fatal(err)
	}
	sameBatches(t, got, want)
}

// A map keyed by geometry, or by a struct holding one, can only be null or
// empty.
func TestReadGeoKeyedMaps(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"m","type":{"type":"map","key-id":2,"key":"geometry","value-id":3,"value":"int","value-required":false},"required":false},
{"id":4,"name":"ms","type":{"type":"map","key-id":5,"key":{"type":"struct","fields":[{"id":6,"name":"g","type":"geography","required":false}]},"value-id":7,"value":"int","value-required":false},"required":false}`)
	if _, err := read(t, v, `{"m":{},"ms":null}`, Limits{}); err != nil {
		t.Fatalf("empty and null maps: %v", err)
	}
	_, err := read(t, v, `{"m":{"0101000000000000000000f03f000000000000f03f":1}}`, Limits{})
	wantSchemaError(t, err, 1, "m", "can only be null or empty")

	schema := record(`{"name":"m","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"key","type":"bytes"},{"name":"value","type":"int"}]}}}`)
	if _, err := readAvro(t, v, avroFile(schema, "", avroBlock{1, encLong(0)}), Limits{}, AvroOptions{}); err != nil {
		t.Fatalf("an empty Avro map: %v", err)
	}
	entry := cat(encLong(1), encLong(int64(len(pointWKB))), pointWKB, encLong(1), encLong(0))
	_, err = readAvro(t, v, avroFile(schema, "", avroBlock{1, entry}), Limits{}, AvroOptions{})
	wantSchemaError(t, err, 1, "m", "can only be null or empty")
}

// The Avro forms of the v3 types, as AWS's "Writing rows in Avro" page gives
// them, and what it refuses.
func TestReadAvroV3Types(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"u","type":"unknown","required":false},
{"id":2,"name":"v","type":"variant","required":false},
{"id":3,"name":"g","type":"geometry","required":false},
{"id":4,"name":"tn","type":"timestamp_ns","required":false},
{"id":5,"name":"tzn","type":"timestamptz_ns","required":false}`)
	bytesOf := func(b []byte) []byte { return cat(encLong(int64(len(b))), b) }
	varRecord := func(logical, fields string) string {
		return `{"name":"v","type":{"type":"record","name":"var"` + logical + `,"fields":[` + fields + `]}}`
	}
	two := `{"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}`
	for name, tc := range map[string]struct {
		field string
		value []byte
		json  string // the row JSON reads the same, or "!" and a refusal of the schema
	}{
		"unknown as null":          {`{"name":"u","type":"null"}`, nil, `{}`},
		"unknown as a long":        {`{"name":"u","type":"long"}`, nil, "!does not fill"},
		"unknown as a union":       {`{"name":"u","type":["null","long"]}`, nil, "!does not fill"},
		"variant":                  {varRecord("", two), cat(bytesOf(variant42.metadata), bytesOf(variant42.value)), `{"v":{"metadata":"AQAA","value":"DCo="}}`},
		"variant, logical type":    {varRecord(`,"logicalType":"variant"`, two), cat(bytesOf(variant42.metadata), bytesOf(variant42.value)), `{"v":{"metadata":"AQAA","value":"DCo="}}`},
		"variant, value first":     {varRecord("", `{"name":"value","type":"bytes"},{"name":"metadata","type":"bytes"}`), cat(bytesOf(variant42.value), bytesOf(variant42.metadata)), `{"v":{"metadata":"AQAA","value":"DCo="}}`},
		"variant of three fields":  {varRecord("", two+`,{"name":"typed_value","type":"bytes"}`), nil, "!two bytes fields"},
		"variant of other names":   {varRecord("", `{"name":"m","type":"bytes"},{"name":"value","type":"bytes"}`), nil, "!two bytes fields"},
		"variant field logical":    {varRecord("", `{"name":"metadata","type":{"type":"bytes","logicalType":"decimal","precision":3}},{"name":"value","type":"bytes"}`), nil, "!no logical type"},
		"variant other logical":    {varRecord(`,"logicalType":"map"`, two), nil, "!does not fill"},
		"geometry":                 {`{"name":"g","type":"bytes"}`, bytesOf(pointWKB), `{"g":"0101000000000000000000f03f000000000000f03f"}`},
		"geometry as a string":     {`{"name":"g","type":"string"}`, nil, "!does not fill"},
		"nanos":                    {`{"name":"tn","type":{"type":"long","logicalType":"local-timestamp-nanos"}}`, encLong(1768484730123456789), `{"tn":"2026-01-15T13:45:30.123456789"}`},
		"zone-less micros":         {`{"name":"tn","type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}}`, encLong(1768484730123456), `{"tn":"2026-01-15T13:45:30.123456"}`},
		"millis":                   {`{"name":"tn","type":{"type":"long","logicalType":"local-timestamp-millis"}}`, encLong(1768484730123), `{"tn":"2026-01-15T13:45:30.123"}`},
		"instant nanos":            {`{"name":"tzn","type":{"type":"long","logicalType":"timestamp-nanos"}}`, encLong(1768484730123456789), `{"tzn":"2026-01-15T13:45:30.123456789Z"}`},
		"an instant for zone-less": {`{"name":"tn","type":{"type":"long","logicalType":"timestamp-nanos"}}`, nil, "!has no time zone"},
		"zone-less for an instant": {`{"name":"tzn","type":{"type":"long","logicalType":"local-timestamp-nanos"}}`, nil, "!has a time zone"},
	} {
		t.Run(name, func(t *testing.T) {
			payload := avroFile(record(tc.field), "", avroBlock{1, tc.value})
			got, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
			if strings.HasPrefix(tc.json, "!") {
				wantSchemaError(t, err, 0, "", tc.json[1:])
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want, err := read(t, v, tc.json, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			sameBatches(t, got, want)
		})
	}

	// values a type refuses
	for name, tc := range map[string]struct {
		field  string
		value  []byte
		reason string
	}{
		"millis past 2262":  {`{"name":"tn","type":{"type":"long","logicalType":"local-timestamp-millis"}}`, encLong(9_300_000_000_000), "out of the range of nanoseconds"},
		"a broken variant":  {varRecord("", two), cat(bytesOf(variant42.metadata), bytesOf([]byte{0x0c})), "does not decode"},
		"a broken metadata": {varRecord("", two), cat(bytesOf([]byte{0x00}), bytesOf(variant42.value)), "does not decode"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readAvro(t, v, avroFile(record(tc.field), "", avroBlock{1, tc.value}), Limits{}, AvroOptions{})
			var se *SchemaError
			if !errors.As(err, &se) || se.Row != 1 || !strings.Contains(se.Reason, tc.reason) {
				t.Fatalf("got %v, want a schema error at row 1 about %q", err, tc.reason)
			}
		})
	}
}

// Nanosecond timestamps partition as microsecond ones do.
func TestReadPartitionsByNanoseconds(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"tn","type":"timestamptz_ns","required":false}`,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tn_day", Transform: iceberg.DayTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "tn", Transform: iceberg.IdentityTransform{}})
	batches, err := read(t, v, `{"tn":"2026-01-15T13:45:30.123456789Z"}`, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if day, ok := batches[0].Partition[1000].(iceberg.Date); !ok || day != 20468 {
		t.Fatalf("day %v (%T), want 20468", batches[0].Partition[1000], batches[0].Partition[1000])
	}
	if ts, ok := batches[0].Partition[1001].(iceberg.TimestampNano); !ok || ts != 1768484730123456789 {
		t.Fatalf("identity %v (%T), want the nanoseconds", batches[0].Partition[1001], batches[0].Partition[1001])
	}
}

func FuzzReadAvroV3(f *testing.F) {
	v := validatorOf(f, `{"id":1,"name":"u","type":"unknown","required":false},
{"id":2,"name":"v","type":"variant","required":false},
{"id":3,"name":"g","type":"geometry","required":false},
{"id":4,"name":"tn","type":"timestamp_ns","required":false}`)
	bytesOf := func(b []byte) []byte { return cat(encLong(int64(len(b))), b) }
	schema := record(`{"name":"u","type":"null"},{"name":"v","type":["null",{"type":"record","name":"var","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}]}]},{"name":"g","type":"bytes"},{"name":"tn","type":{"type":"long","logicalType":"local-timestamp-millis"}}`)
	f.Add(avroFile(schema, "", avroBlock{1, cat(encLong(1), bytesOf(variant42.metadata), bytesOf(variant42.value), bytesOf(pointWKB), encLong(1768484730123))}))
	f.Fuzz(func(t *testing.T, payload []byte) {
		batches, err := readAvro(t, v, payload, Limits{MaxRows: 10000, MaxBytes: 1 << 20}, AvroOptions{MaxDecodedBytes: 1 << 20})
		if err == nil && len(batches) == 0 {
			t.Fatal("no error and no rows")
		}
	})
}
