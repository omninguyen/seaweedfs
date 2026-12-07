package putrows

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/golang/snappy"
)

// readAvro reads payload as ReadAvro, releasing what it returns and checking
// that nothing stays allocated whether it succeeds or not.
func readAvro(t testing.TB, v *Validator, payload []byte, limits Limits, opts AvroOptions) ([]Batch, error) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	batches, err := v.ReadAvro(bytes.NewReader(payload), mem, limits, opts)
	t.Cleanup(func() {
		for _, b := range batches {
			b.Record.Release()
		}
		mem.AssertSize(t, 0)
	})
	return batches, err
}

func fixture(t testing.TB, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "avro", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// sameBatches checks that the Avro rows came out as the JSON rows did.
func sameBatches(t *testing.T, got, want []Batch) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d batches, want %d", len(got), len(want))
	}
	for i := range got {
		if !reflect.DeepEqual(got[i].Partition, want[i].Partition) {
			t.Fatalf("batch %d: partition %v, want %v", i, got[i].Partition, want[i].Partition)
		}
		if !array.RecordEqual(got[i].Record, want[i].Record) {
			t.Fatalf("batch %d:\n got %v\nwant %v", i, got[i].Record, want[i].Record)
		}
	}
}

// avroTypesColumns is the table of testdata/avro/types.avro, a column of every
// type, filled from the Avro types PutRows takes for it.
const avroTypesColumns = `{"id":1,"name":"b","type":"boolean","required":false},
{"id":2,"name":"i","type":"int","required":false},
{"id":3,"name":"l","type":"long","required":false},
{"id":4,"name":"l2","type":"long","required":false},
{"id":5,"name":"f","type":"float","required":false},
{"id":6,"name":"d","type":"double","required":false},
{"id":7,"name":"d2","type":"double","required":false},
{"id":8,"name":"dec","type":"decimal(9, 2)","required":false},
{"id":9,"name":"decf","type":"decimal(20, 4)","required":false},
{"id":10,"name":"dt","type":"date","required":false},
{"id":11,"name":"tms","type":"time","required":false},
{"id":12,"name":"tus","type":"time","required":false},
{"id":13,"name":"tsz","type":"timestamptz","required":false},
{"id":14,"name":"tszm","type":"timestamptz","required":false},
{"id":15,"name":"ts","type":"timestamp","required":false},
{"id":16,"name":"ts2","type":"timestamp","required":false},
{"id":17,"name":"s","type":"string","required":false},
{"id":18,"name":"e","type":"string","required":false},
{"id":19,"name":"u","type":"uuid","required":false},
{"id":20,"name":"uf","type":"uuid","required":false},
{"id":21,"name":"bin","type":"binary","required":false},
{"id":22,"name":"fx","type":"fixed[4]","required":false},
{"id":23,"name":"st","type":{"type":"struct","fields":[{"id":24,"name":"x","type":"int","required":true},{"id":25,"name":"y","type":"string","required":false}]},"required":false},
{"id":26,"name":"li","type":{"type":"list","element-id":27,"element":"string","element-required":false},"required":false},
{"id":28,"name":"m","type":{"type":"map","key-id":29,"key":"string","value-id":30,"value":"long","value-required":false},"required":false},
{"id":31,"name":"mi","type":{"type":"map","key-id":32,"key":"int","value-id":33,"value":"string","value-required":false},"required":false},
{"id":34,"name":"req","type":"long","required":true}`

// avroIDColumns is the table of testdata/avro/ids.avro, whose fields name
// their columns by field-id and iceberg-field-name; def is left to its
// write-default.
const avroIDColumns = `{"id":1,"name":"id","type":"long","required":true},
{"id":2,"name":"my-col","type":"string","required":false},
{"id":3,"name":"st","type":{"type":"struct","fields":[{"id":4,"name":"a","type":"int","required":false}]},"required":false},
{"id":5,"name":"def","type":"int","required":false,"write-default":42}`

func TestReadAvroMatchesJSON(t *testing.T) {
	for _, tc := range []struct{ columns, avro, json string }{
		{avroTypesColumns, "types.avro", "types.jsonl"},
		{avroTypesColumns, "types-deflate.avro", "types.jsonl"},
		{avroTypesColumns, "types-snappy.avro", "types.jsonl"},
		{avroTypesColumns, "types-java.avro", "types.jsonl"}, // the Java library, a data block a row
		{avroIDColumns, "ids.avro", "ids.jsonl"},
	} {
		t.Run(tc.avro, func(t *testing.T) {
			v := validatorOf(t, tc.columns)
			want, err := read(t, v, string(fixture(t, tc.json)), Limits{})
			if err != nil {
				t.Fatalf("JSON: %v", err)
			}
			got, err := readAvro(t, v, fixture(t, tc.avro), Limits{}, AvroOptions{})
			if err != nil {
				t.Fatalf("Avro: %v", err)
			}
			sameBatches(t, got, want)
		})
	}
}

func TestReadAvroBlocks(t *testing.T) {
	const columns = `{"id":1,"name":"id","type":"long","required":true},{"id":2,"name":"s","type":"string","required":true}`
	payload := fixture(t, "blocks.avro")

	batches, err := readAvro(t, validatorOf(t, columns), payload, Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rec := batches[0].Record
	ids, s := rec.Column(0).(*array.Int64), rec.Column(1).(*array.String)
	if len(batches) != 1 || rec.NumRows() != 1000 {
		t.Fatalf("got %d batches, %d rows", len(batches), rec.NumRows())
	}
	for i := 0; i < 1000; i++ {
		if ids.Value(i) != int64(i) || s.Value(i) != "row-"+strconv.Itoa(i) {
			t.Fatalf("row %d: %d %q", i+1, ids.Value(i), s.Value(i))
		}
	}

	bucketed := validatorOf(t, columns, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "b", Transform: iceberg.BucketTransform{NumBuckets: 4}})
	batches, err = readAvro(t, bucketed, payload, Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rows := int64(0)
	for _, b := range batches {
		rows += b.Record.NumRows()
	}
	if len(batches) != 4 || rows != 1000 {
		t.Fatalf("got %d partitions, %d rows", len(batches), rows)
	}

	var le *LimitError
	if _, err := readAvro(t, validatorOf(t, columns), payload, Limits{MaxRows: 999}, AvroOptions{}); !errors.As(err, &le) {
		t.Fatalf("999 rows: %v, want a limit error", err)
	}
	if _, err := readAvro(t, validatorOf(t, columns), payload, Limits{}, AvroOptions{MaxDecodedBytes: 5000}); !errors.As(err, &le) {
		t.Fatalf("5000 decoded bytes: %v, want a limit error", err)
	}
	if _, err := readAvro(t, validatorOf(t, columns), payload, Limits{}, AvroOptions{MaxDecodedBytes: 20000}); err != nil {
		t.Fatalf("20000 decoded bytes: %v", err)
	}
}

// avroBlock is a data block of a file avroFile writes: its row count and
// its bytes, as the codec left them.
type avroBlock struct {
	count int64
	data  []byte
}

var testSync = [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

// avroFile writes an object container file with schema and codec, which ""
// leaves out of the header.
func avroFile(schema, codec string, blocks ...avroBlock) []byte {
	out := append([]byte{}, avroMagic...)
	meta := [][2]string{{"avro.schema", schema}}
	if codec != "" {
		meta = append(meta, [2]string{"avro.codec", codec})
	}
	out = binary.AppendVarint(out, int64(len(meta)))
	for _, kv := range meta {
		out = append(out, encString(kv[0])...)
		out = append(out, encString(kv[1])...)
	}
	out = binary.AppendVarint(out, 0)
	out = append(out, testSync[:]...)
	for _, b := range blocks {
		out = binary.AppendVarint(out, b.count)
		out = binary.AppendVarint(out, int64(len(b.data)))
		out = append(out, b.data...)
		out = append(out, testSync[:]...)
	}
	return out
}

// encLong is the zig-zag varint Avro writes an int or a long as; Go's
// varint is the same encoding.
func encLong(v int64) []byte { return binary.AppendVarint(nil, v) }

func encString(s string) []byte { return append(encLong(int64(len(s))), s...) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func record(fields string) string {
	return `{"type":"record","name":"row","fields":[` + fields + `]}`
}

func TestReadAvroRefusesWriterSchemas(t *testing.T) {
	const columns = idColumn + `,
{"id":2,"name":"s","type":"string","required":false},
{"id":3,"name":"dt","type":"date","required":false},
{"id":4,"name":"ts","type":"timestamp","required":false},
{"id":5,"name":"tsz","type":"timestamptz","required":false},
{"id":6,"name":"d","type":"double","required":false},
{"id":7,"name":"dec","type":"decimal(9, 2)","required":false},
{"id":8,"name":"n","type":"int","required":false},
{"id":9,"name":"u","type":"uuid","required":false},
{"id":10,"name":"fx","type":"fixed[12]","required":false},
{"id":11,"name":"mi","type":{"type":"map","key-id":12,"key":"int","value-id":13,"value":"string","value-required":false},"required":false},
{"id":14,"name":"t","type":"time","required":false}`
	v := validatorOf(t, columns)
	for name, tc := range map[string]struct{ schema, reason string }{
		"object null":         {record(`{"name":"id","type":[{"type":"null"},"long"]}`), `union other than "null" and one type`},
		"three branches":      {record(`{"name":"id","type":["null","long","string"]}`), `union other than`},
		"null alone":          {record(`{"name":"id","type":["null"]}`), `union other than`},
		"misspelled logical":  {record(`{"name":"ts","type":{"type":"long","logicalType":"timestamp-milis"}}`), `logical type "timestamp-milis"`},
		"duration":            {record(`{"name":"fx","type":{"type":"fixed","name":"dur","size":12,"logicalType":"duration"}}`), `logical type "duration"`},
		"big-decimal":         {record(`{"name":"dec","type":{"type":"bytes","logicalType":"big-decimal"}}`), `logical type "big-decimal"`},
		"plain int for date":  {record(`{"name":"dt","type":"int"}`), `does not fill from Avro int`},
		"nanos":               {record(`{"name":"tsz","type":{"type":"long","logicalType":"timestamp-nanos"}}`), `lose precision`},
		"local nanos":         {record(`{"name":"ts","type":{"type":"long","logicalType":"local-timestamp-nanos"}}`), `lose precision`},
		"instant zone-less":   {record(`{"name":"ts","type":{"type":"long","logicalType":"timestamp-micros"}}`), `has no time zone`},
		"local for zoned":     {record(`{"name":"tsz","type":{"type":"long","logicalType":"local-timestamp-millis"}}`), `has a time zone`},
		"zone-less for zoned": {record(`{"name":"tsz","type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}}`), `has a time zone`},
		"int timestamp":       {record(`{"name":"tsz","type":{"type":"int","logicalType":"timestamp-millis"}}`), `does not fill`},
		"time as long millis": {record(`{"name":"t","type":{"type":"long","logicalType":"time-millis"}}`), `does not fill`},
		"long for double":     {record(`{"name":"d","type":"long"}`), `does not fill from Avro long`},
		"long for int":        {record(`{"name":"n","type":"long"}`), `does not fill from Avro long`},
		"decimal scale":       {record(`{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":5,"scale":3}}`), `without loss`},
		"decimal digits":      {record(`{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}`), `without loss`},
		"plain bytes decimal": {record(`{"name":"dec","type":"bytes"}`), `does not fill`},
		"enum for int":        {record(`{"name":"n","type":{"type":"enum","name":"e","symbols":["A"]}}`), `does not fill`},
		"plain string uuid":   {record(`{"name":"u","type":"string"}`), `does not fill`},
		"plain fixed uuid":    {record(`{"name":"u","type":{"type":"fixed","name":"f16","size":16}}`), `does not fill`},
		"fixed size":          {record(`{"name":"fx","type":{"type":"fixed","name":"f8","size":8}}`), `does not fill`},
		"avro map int keys":   {record(`{"name":"mi","type":{"type":"map","values":"string"}}`), `use an array of key-value records`},
		"map array no type":   {record(`{"name":"mi","type":{"type":"array","items":{"type":"record","name":"kv","fields":[{"name":"key","type":"int"},{"name":"value","type":"string"}]}}}`), `does not fill`},
		"nullable map key":    {record(`{"name":"mi","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"key","type":["null","int"]},{"name":"value","type":"string"}]}}}`), `keys cannot be nullable`},
		"map entry fields":    {record(`{"name":"mi","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"key","type":"int"}]}}}`), `two fields`},
		"extra field":         {record(`{"name":"id","type":"long"},{"name":"extra","type":"long"}`), `field extra of the writer schema matches no column`},
		"case sensitive":      {record(`{"name":"ID","type":"long"}`), `field ID of the writer schema matches no column`},
		"unknown field-id":    {record(`{"name":"id","field-id":99,"type":"long"}`), `matches no column`},
		"unknown iceberg":     {record(`{"name":"id","iceberg-field-name":"nope","type":"long"}`), `matches no column`},
		"two fields one col":  {record(`{"name":"id","type":"long"},{"name":"x","field-id":1,"type":"long"}`), `column id is matched by more than one field`},
		"map entry logical":   {record(`{"name":"mi","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","logicalType":"bogus","fields":[{"name":"key","type":"int"},{"name":"value","type":"string"}]}}}`), `no logical type`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readAvro(t, v, avroFile(tc.schema, "", avroBlock{1, []byte{0}}), Limits{}, AvroOptions{})
			wantSchemaError(t, err, 0, "", tc.reason)
		})
	}
}

func TestReadAvroRefusesFiles(t *testing.T) {
	v := validatorOf(t, idColumn)
	good := record(`{"name":"id","type":"long"}`)
	for name, tc := range map[string]struct {
		payload []byte
		row     int
		reason  string
	}{
		"empty":            {nil, 0, "no rows"},
		"json":             {[]byte(`{"id":1}`), 0, "not an Avro object container file"},
		"single-object":    {[]byte{0xC3, 0x01, 1, 2, 3, 4, 5, 6, 7, 8, 2}, 0, "single-object encoding"},
		"confluent":        {[]byte{0, 0, 0, 0, 1, 2}, 0, "Confluent wire format"},
		"header only":      {avroFile(good, ""), 0, "no rows"},
		"cut header":       {avroFile(good, "")[:10], 0, "cut short"},
		"no schema":        {avroFile("", ""), 0, "no writer schema"},
		"bad schema json":  {avroFile(`{"type":`, "", avroBlock{1, []byte{2}}), 0, "not JSON"},
		"undefined name":   {avroFile(record(`{"name":"id","type":"thing"}`), "", avroBlock{1, []byte{2}}), 0, `names type "thing"`},
		"not a record":     {avroFile(`"long"`, "", avroBlock{1, []byte{2}}), 0, "not a record"},
		"logical not text": {avroFile(record(`{"name":"id","type":{"type":"long","logicalType":7}}`), "", avroBlock{1, []byte{2}}), 0, "logicalType 7"},
		"fixed of nothing": {avroFile(record(`{"name":"id","type":{"type":"fixed","name":"f0","size":0}}`), "", avroBlock{1, []byte{2}}), 0, "has size 0"},
		"header MinInt64":  {cat(avroMagic, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}), 0, "too many metadata entries"},
		"bzip2":            {avroFile(good, "bzip2", avroBlock{1, []byte{2}}), 0, `codec "bzip2"`},
		"zstandard":        {avroFile(good, "zstandard", avroBlock{1, []byte{2}}), 0, `codec "zstandard"`},
		"empty block":      {avroFile(good, "", avroBlock{1, []byte{2}}, avroBlock{0, nil}), 2, "holds no rows"},
		"negative count":   {avroFile(good, "", avroBlock{-1, []byte{2}}), 1, "claims -1 rows"},
		"cut block":        {avroFile(good, "", avroBlock{2, []byte{2}}), 2, "ends inside a value"},
		"bytes past rows":  {avroFile(good, "", avroBlock{1, []byte{2, 4}}), 1, "1 bytes past its 1 rows"},
		"cut sync":         {avroFile(good, "", avroBlock{1, []byte{2}})[:len(avroFile(good, "", avroBlock{1, []byte{2}}))-3], 1, "sync marker"},
		"two files":        {cat(avroFile(good, "", avroBlock{1, []byte{2}}), avroFile(good, "", avroBlock{1, []byte{4}})), 2, "more than one Avro file"},
		"trailing garbage": {cat(avroFile(good, "", avroBlock{1, []byte{2}}), []byte{2}), 2, "cut short"},
		"long varint":      {avroFile(good, "", avroBlock{1, bytes.Repeat([]byte{0xff}, 11)}), 1, "overflows 64 bits"},
		"varint high bits": {avroFile(good, "", avroBlock{1, cat(bytes.Repeat([]byte{0x80}, 9), []byte{0x02})}), 1, "overflows 64 bits"},
		"header varint":    {cat(avroMagic, bytes.Repeat([]byte{0x80}, 9), []byte{0x02}), 0, "cut short"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readAvro(t, v, tc.payload, Limits{}, AvroOptions{})
			wantFormatError(t, err, tc.row, tc.reason)
		})
	}

	t.Run("wrong sync", func(t *testing.T) {
		payload := avroFile(good, "", avroBlock{1, []byte{2}})
		payload[len(payload)-1] ^= 0xff
		_, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
		wantFormatError(t, err, 1, "sync marker")
	})
}

func deflateBlock(t *testing.T, data []byte) []byte {
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func snappyBlock(data []byte) []byte {
	return binary.BigEndian.AppendUint32(snappy.Encode(nil, data), crc32.ChecksumIEEE(data))
}

func TestReadAvroCodecs(t *testing.T) {
	v := validatorOf(t, idColumn)
	schema := record(`{"name":"id","type":"long"}`)
	rows := cat(encLong(1), encLong(-2), encLong(3))

	for name, block := range map[string][]byte{"null": rows, "deflate": deflateBlock(t, rows), "snappy": snappyBlock(rows)} {
		t.Run(name, func(t *testing.T) {
			batches, err := readAvro(t, v, avroFile(schema, name, avroBlock{3, block}), Limits{}, AvroOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got := batches[0].Record.Column(0).(*array.Int64).Int64Values()
			if !reflect.DeepEqual(got, []int64{1, -2, 3}) {
				t.Fatalf("got %v", got)
			}
		})
	}

	t.Run("no codec is null", func(t *testing.T) {
		if _, err := readAvro(t, v, avroFile(schema, "", avroBlock{3, rows}), Limits{}, AvroOptions{}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("gzip body with codec null", func(t *testing.T) {
		if _, err := readAvro(t, v, avroFile(schema, "null", avroBlock{3, rows}), Limits{}, AvroOptions{Compressed: true}); err != nil {
			t.Fatal(err)
		}
	})
	for _, codec := range []string{"deflate", "snappy"} {
		t.Run("gzip body with "+codec, func(t *testing.T) {
			_, err := readAvro(t, v, avroFile(schema, codec, avroBlock{3, rows}), Limits{}, AvroOptions{Compressed: true})
			wantFormatError(t, err, 0, "compress a payload once")
		})
	}

	t.Run("snappy checksum", func(t *testing.T) {
		block := snappyBlock(rows)
		block[len(block)-1] ^= 1
		_, err := readAvro(t, v, avroFile(schema, "snappy", avroBlock{3, block}), Limits{}, AvroOptions{})
		wantFormatError(t, err, 1, "checksum does not match")
	})
	t.Run("corrupt deflate", func(t *testing.T) {
		_, err := readAvro(t, v, avroFile(schema, "deflate", avroBlock{3, []byte{0xff, 0xff, 0xff}}), Limits{}, AvroOptions{})
		wantFormatError(t, err, 1, "does not decompress")
	})

	// a block that inflates far past its size stops at the limit
	bomb := make([]byte, 1<<20)
	for name, block := range map[string][]byte{"deflate": deflateBlock(t, bomb), "snappy": snappyBlock(bomb)} {
		t.Run(name+" bomb", func(t *testing.T) {
			_, err := readAvro(t, v, avroFile(schema, name, avroBlock{1 << 20, block}), Limits{}, AvroOptions{MaxDecodedBytes: 64 << 10})
			var le *LimitError
			if !errors.As(err, &le) {
				t.Fatalf("got %v, want a limit error", err)
			}
		})
	}
}

func TestReadAvroRefusesValues(t *testing.T) {
	const columns = `{"id":1,"name":"id","type":"long","required":true},
{"id":2,"name":"t","type":"time","required":false},
{"id":3,"name":"dec","type":"decimal(9, 2)","required":false},
{"id":4,"name":"m","type":{"type":"map","key-id":5,"key":"string","value-id":6,"value":"long","value-required":false},"required":false},
{"id":7,"name":"mi","type":{"type":"map","key-id":8,"key":"int","value-id":9,"value":"long","value-required":false},"required":false},
{"id":10,"name":"u","type":"uuid","required":false},
{"id":11,"name":"e","type":"string","required":false},
{"id":12,"name":"b","type":"boolean","required":false},
{"id":13,"name":"tsz","type":"timestamptz","required":false},
{"id":14,"name":"n","type":"int","required":false}`
	v := validatorOf(t, columns)
	id := `{"name":"id","type":["null","long"]}`
	for name, tc := range map[string]struct {
		field  string
		value  []byte // of the second row, after its id
		schema bool   // a schema error at column, else a format error
		column string
		reason string
	}{
		"null required":     {"", nil, true, "id", "required and the row sets it to null"},
		"time-millis day":   {`{"name":"t","type":{"type":"int","logicalType":"time-millis"}}`, encLong(86_400_000), true, "t", "not a time of day"},
		"time-micros neg":   {`{"name":"t","type":{"type":"long","logicalType":"time-micros"}}`, encLong(-1), true, "t", "not a time of day"},
		"decimal digits":    {`{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":7,"scale":2}}`, cat(encLong(5), []byte{0x7f, 0xff, 0xff, 0xff, 0xff}), true, "dec", "more digits"},
		"map key repeats":   {`{"name":"m","type":{"type":"map","values":"long"}}`, cat(encLong(2), encString("a"), encLong(1), encString("a"), encLong(2), encLong(0)), true, "m", "repeats a key"},
		"map key in blocks": {`{"name":"mi","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"k","type":"int"},{"name":"v","type":"long"}]}}}`, cat(encLong(1), encLong(7), encLong(1), encLong(-1), encLong(2), encLong(7), encLong(2), encLong(0)), true, "mi", "repeats a key"},
		"uuid text":         {`{"name":"u","type":{"type":"string","logicalType":"uuid"}}`, encString("f79c3e09677c4bbda4793f349cb785e7"), true, "u", "hyphenated"},
		"millis overflow":   {`{"name":"tsz","type":{"type":"long","logicalType":"timestamp-millis"}}`, encLong(1 << 62), true, "tsz", "out of the range of microseconds"},
		"enum index":        {`{"name":"e","type":{"type":"enum","name":"c","symbols":["A","B"]}}`, encLong(2), false, "", "enum index 2 of 2 symbols"},
		"boolean byte":      {`{"name":"b","type":"boolean"}`, []byte{2}, false, "", "boolean byte 2"},
		"union branch":      {`{"name":"b","type":["null","boolean"]}`, encLong(2), false, "", "union branch 2 of 2"},
		"int range":         {`{"name":"n","type":"int"}`, encLong(1 << 31), false, "", "out of range"},
		"string length":     {`{"name":"e","type":"string"}`, encLong(100), false, "", "ends inside a value"},
		"negative length":   {`{"name":"e","type":"string"}`, encLong(-1), false, "", "ends inside a value"},
	} {
		t.Run(name, func(t *testing.T) {
			fields, first, second := id, cat(encLong(1), encLong(1)), encLong(0)
			if tc.field != "" {
				fields += "," + tc.field
				first, second = cat(encLong(1), encLong(1), firstValue(tc.field)), cat(encLong(1), encLong(2), tc.value)
			}
			payload := avroFile(record(fields), "", avroBlock{2, cat(first, second)})
			_, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
			if tc.schema {
				wantSchemaError(t, err, 2, tc.column, tc.reason)
			} else {
				wantFormatError(t, err, 2, tc.reason)
			}
		})
	}
}

// firstValue is a valid value of field, for the first row of a test.
func firstValue(field string) []byte {
	switch {
	case strings.Contains(field, `"enum"`), strings.Contains(field, `"boolean"]`):
		return encLong(0)
	case strings.Contains(field, `"boolean"`):
		return []byte{1}
	case strings.Contains(field, `"decimal"`):
		return cat(encLong(1), []byte{1})
	case strings.Contains(field, `"uuid"`):
		return encString("f79c3e09-677c-4bbd-a479-3f349cb785e7")
	case strings.Contains(field, `"map"`), strings.Contains(field, `"array"`):
		return encLong(0)
	case strings.Contains(field, `"string"`):
		return encString("x")
	}
	return encLong(1)
}

func TestReadAvroMatching(t *testing.T) {
	const columns = idColumn + `,{"id":2,"name":"s","type":"string","required":false},
{"id":3,"name":"opt","type":"long","required":false},
{"id":4,"name":"def","type":"long","required":false,"write-default":7}`
	v := validatorOf(t, columns)
	check := func(t *testing.T, schema string, block []byte, want string) {
		t.Helper()
		got, err := readAvro(t, v, avroFile(schema, "", avroBlock{1, block}), Limits{}, AvroOptions{})
		if err != nil {
			t.Fatal(err)
		}
		expected, err := read(t, v, want, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		sameBatches(t, got, expected)
	}

	t.Run("field-id wins over name", func(t *testing.T) {
		schema := record(`{"name":"s","field-id":1,"type":"long"},{"name":"id","field-id":2,"type":"string"}`)
		check(t, schema, cat(encLong(5), encString("five")), `{"id":5,"s":"five"}`)
	})
	t.Run("iceberg-field-name wins over name", func(t *testing.T) {
		schema := record(`{"name":"s","iceberg-field-name":"id","type":"long"},{"name":"id","iceberg-field-name":"s","type":"string"}`)
		check(t, schema, cat(encLong(5), encString("five")), `{"id":5,"s":"five"}`)
	})
	t.Run("field order", func(t *testing.T) {
		schema := record(`{"name":"s","type":"string"},{"name":"id","type":"long"}`)
		check(t, schema, cat(encString("x"), encLong(5)), `{"id":5,"s":"x"}`)
	})
	t.Run("null does not take the default", func(t *testing.T) {
		schema := record(`{"name":"def","type":["null","long"]}`)
		check(t, schema, encLong(0), `{"def":null}`)
	})
	t.Run("missing takes the default", func(t *testing.T) {
		check(t, record(`{"name":"id","type":"long"}`), encLong(1), `{"id":1}`)
	})
	t.Run("writer default is ignored", func(t *testing.T) {
		schema := record(`{"name":"id","type":"long"},{"name":"opt","type":["null","long"],"default":null}`)
		check(t, schema, cat(encLong(1), encLong(0)), `{"id":1}`)
	})
	t.Run("value first union", func(t *testing.T) {
		check(t, record(`{"name":"opt","type":["long","null"]}`), encLong(1), `{"opt":null}`)
	})
	t.Run("enum with a logical type", func(t *testing.T) {
		schema := record(`{"name":"s","type":{"type":"enum","name":"c","symbols":["A","B"],"logicalType":"whatever"}}`)
		check(t, schema, encLong(1), `{"s":"B"}`)
	})
	t.Run("named type reused", func(t *testing.T) {
		v := validatorOf(t, `{"id":1,"name":"a","type":"fixed[2]","required":false},{"id":2,"name":"b","type":"fixed[2]","required":false}`)
		schema := `{"type":"record","name":"row","namespace":"x","fields":[{"name":"a","type":{"type":"fixed","name":"two","size":2}},{"name":"b","type":"x.two"}]}`
		if _, err := readAvro(t, v, avroFile(schema, "", avroBlock{1, []byte{1, 2, 3, 4}}), Limits{}, AvroOptions{}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("required nested field missing", func(t *testing.T) {
		v := validatorOf(t, `{"id":1,"name":"st","type":{"type":"struct","fields":[{"id":2,"name":"x","type":"int","required":true}]},"required":false}`)
		schema := record(`{"name":"st","type":{"type":"record","name":"inner","fields":[]}}`)
		_, err := readAvro(t, v, avroFile(schema, "", avroBlock{1, nil}), Limits{}, AvroOptions{})
		wantSchemaError(t, err, 0, "", "column st.x is required and the writer schema leaves it out")
	})
	t.Run("required column missing", func(t *testing.T) {
		v := validatorOf(t, `{"id":1,"name":"id","type":"long","required":true},{"id":2,"name":"s","type":"string","required":false}`)
		_, err := readAvro(t, v, avroFile(record(`{"name":"s","type":"string"}`), "", avroBlock{1, encString("x")}), Limits{}, AvroOptions{})
		wantSchemaError(t, err, 0, "", "column id is required and the writer schema leaves it out")
	})
}

func FuzzReadAvro(f *testing.F) {
	for _, name := range []string{"types.avro", "types-snappy.avro", "blocks.avro"} {
		f.Add(fixture(f, name))
	}
	f.Add(avroFile(record(`{"name":"m","type":{"type":"map","values":"long"}}`), "", avroBlock{1, cat(encLong(-1), encLong(4), encString("a"), encLong(1), encLong(0))}))
	v := validatorOf(f, avroTypesColumns)
	f.Fuzz(func(t *testing.T, payload []byte) {
		batches, err := readAvro(t, v, payload, Limits{MaxRows: 10000, MaxBytes: 1 << 20}, AvroOptions{MaxDecodedBytes: 1 << 20})
		if err == nil && len(batches) == 0 {
			t.Fatal("no error and no rows")
		}
	})
}

func TestReadAvroBoundsItems(t *testing.T) {
	const columns = `{"id":1,"name":"li","type":{"type":"list","element-id":2,"element":"string","element-required":false},"required":false},
{"id":3,"name":"ls","type":{"type":"list","element-id":4,"element":{"type":"struct","fields":[{"id":5,"name":"x","type":"int","required":false}]},"element-required":false},"required":false},
{"id":6,"name":"m","type":{"type":"map","key-id":7,"key":"string","value-id":8,"value":"long","value-required":false},"required":false}`
	v := validatorOf(t, columns)
	empty := `{"type":"array","items":{"type":"record","name":"empty","fields":[]}}`
	for name, tc := range map[string]struct {
		field  string
		blocks []byte
		reason string
	}{
		"strings":     {`{"name":"li","type":{"type":"array","items":"string"}}`, encLong(1 << 40), "claims 1099511627776 items"},
		"map entries": {`{"name":"m","type":{"type":"map","values":"long"}}`, encLong(3), "claims 3 items"},
		"sized block": {`{"name":"li","type":{"type":"array","items":"string"}}`, cat(encLong(-1<<40), encLong(1)), "claims 1099511627776 items"},
		"empty items": {`{"name":"ls","type":` + empty + `}`, encLong(1 << 40), "take no bytes"},
	} {
		t.Run(name, func(t *testing.T) {
			payload := avroFile(record(tc.field), "", avroBlock{1, tc.blocks})
			_, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
			wantFormatError(t, err, 1, tc.reason)
		})
	}

	// empty records stand for a struct's fields each: the row's values run
	// out first
	var le *LimitError
	payload := avroFile(record(`{"name":"ls","type":`+empty+`}`), "", avroBlock{1, cat(bytes.Repeat(encLong(1<<19), 3), encLong(0))})
	if _, err := readAvro(t, v, payload, Limits{}, AvroOptions{}); !errors.As(err, &le) || !strings.Contains(le.Reason, "row 1 holds more than") {
		t.Fatalf("empty records in blocks: got %v, want the row's value limit", err)
	}

	batches, err := readAvro(t, v, avroFile(record(`{"name":"ls","type":`+empty+`}`), "", avroBlock{1, cat(encLong(3), encLong(0))}), Limits{}, AvroOptions{})
	if err != nil {
		t.Fatalf("three empty records: %v", err)
	}
	if got := batches[0].Record.Column(1).(*array.List).ListValues().Len(); got != 3 {
		t.Fatalf("got %d items, want 3", got)
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// How the body fails comes back as it is, wherever it fails: a gzip body
// whose checksum does not match fails once its data is all read.
func TestReadAvroPassesReadErrors(t *testing.T) {
	v := validatorOf(t, idColumn)
	file := avroFile(record(`{"name":"id","type":"long"}`), "", avroBlock{1, encLong(1)}, avroBlock{1, encLong(2)})
	header := len(avroFile(record(`{"name":"id","type":"long"}`), ""))
	broken := errors.New("broken body")
	for name, n := range map[string]int{
		"in the magic":     2,
		"in the header":    header - 5,
		"between blocks":   header + 3 + 16,
		"in a block":       header + 2,
		"in a sync marker": header + 3 + 8,
		"at the end":       len(file),
	} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			body := io.MultiReader(bytes.NewReader(file[:n]), failingReader{broken})
			batches, err := v.ReadAvro(body, mem, Limits{}, AvroOptions{})
			for _, b := range batches {
				b.Record.Release()
			}
			if !errors.Is(err, broken) {
				t.Fatalf("got %v, want the body's error", err)
			}
		})
	}
}

// Avro rows of a byte each that fill many columns stop at MaxBytes as they
// come (see TestReadStopsAtMaxBytesEarly).
func TestReadAvroStopsAtMaxBytesEarly(t *testing.T) {
	v := validatorOf(t, manyDecimalColumns(100))
	rows := bytes.Repeat(encLong(0), 1<<16)
	payload := avroFile(record(`{"name":"c1","type":["null",{"type":"bytes","logicalType":"decimal","precision":38,"scale":0}]}`), "", avroBlock{1 << 16, rows})
	var le *LimitError
	if _, err := readAvro(t, v, payload, Limits{MaxBytes: 1 << 20}, AvroOptions{}); !errors.As(err, &le) {
		t.Fatalf("got %v, want a limit error", err)
	}
}

// The early stop counts no more than the records hold: a payload whose
// records come to exactly MaxBytes is read.
func TestValueBitsIsALowerBound(t *testing.T) {
	for _, tc := range []struct{ columns, json string }{
		{avroTypesColumns, "types.jsonl"},
		{avroIDColumns, "ids.jsonl"},
	} {
		v := validatorOf(t, tc.columns)
		batches, err := read(t, v, string(fixture(t, tc.json)), Limits{})
		if err != nil {
			t.Fatal(err)
		}
		var size int64
		for _, b := range batches {
			size += recordSize(b.Record)
		}
		if _, err := read(t, v, string(fixture(t, tc.json)), Limits{MaxBytes: size}); err != nil {
			t.Fatalf("%s within %d bytes: %v", tc.json, size, err)
		}
	}
}

// A decimal's bytes may extend its sign as far as they like; past what 38
// digits take, they are refused without turning them into a number.
func TestReadAvroDecimalBytes(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"dec","type":"decimal(9, 2)","required":false},{"id":2,"name":"big","type":"decimal(38, 0)","required":false}`)
	dec := `{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":7,"scale":2}}`
	big := `{"name":"big","type":{"type":"bytes","logicalType":"decimal","precision":38,"scale":0}}`
	bytesOf := func(b []byte) []byte { return cat(encLong(int64(len(b))), b) }
	for name, tc := range map[string]struct {
		field string
		value []byte
		want  string // the JSON value, or "!" and an error
	}{
		"sign-extended positive": {dec, bytesOf(append(bytes.Repeat([]byte{0}, 1000), 0x30, 0x39)), `"123.45"`},
		"sign-extended negative": {dec, bytesOf(append(bytes.Repeat([]byte{0xff}, 1000), 0xcf, 0xc7)), `"-123.45"`},
		"38 nines":               {big, bytesOf(mustTwos(t, "99999999999999999999999999999999999999")), `"99999999999999999999999999999999999999"`},
		"39 digits":              {big, bytesOf(mustTwos(t, "100000000000000000000000000000000000000")), "!more digits"},
		"a megabyte long":        {big, bytesOf(append([]byte{0x7f}, make([]byte, 1<<20)...)), "!more digits"},
		"a megabyte negative":    {big, bytesOf(append([]byte{0x80}, make([]byte, 1<<20)...)), "!more digits"},
		"10 digits for 9":        {dec, bytesOf(mustTwos(t, "1000000000")), "!more digits"},
	} {
		t.Run(name, func(t *testing.T) {
			batches, err := readAvro(t, v, avroFile(record(tc.field), "", avroBlock{1, tc.value}), Limits{}, AvroOptions{})
			if strings.HasPrefix(tc.want, "!") {
				column := "dec"
				if tc.field == big {
					column = "big"
				}
				wantSchemaError(t, err, 1, column, tc.want[1:])
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			column := "dec"
			if tc.field == big {
				column = "big"
			}
			want, err := read(t, v, `{"`+column+`":`+tc.want+`}`, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			sameBatches(t, batches, want)
		})
	}
}

func mustTwos(t *testing.T, digits string) []byte {
	n, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		t.Fatalf("not a number: %s", digits)
	}
	return twosComplement(n)
}

// Strings and Avro map keys are UTF-8, as Avro, Iceberg and Parquet hold
// them.
func TestReadAvroRefusesInvalidUTF8(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"s","type":"string","required":false},{"id":2,"name":"m","type":{"type":"map","key-id":3,"key":"string","value-id":4,"value":"long","value-required":false},"required":false}`)
	for name, tc := range map[string]struct {
		field string
		value []byte
	}{
		"string":  {`{"name":"s","type":"string"}`, cat(encLong(2), []byte{0xff, 0xfe})},
		"map key": {`{"name":"m","type":{"type":"map","values":"long"}}`, cat(encLong(1), encLong(2), []byte{0xc3, 0x28}, encLong(1), encLong(0))},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readAvro(t, v, avroFile(record(tc.field), "", avroBlock{1, tc.value}), Limits{}, AvroOptions{})
			wantFormatError(t, err, 1, "not valid UTF-8")
		})
	}
}

// The last block of a compressed file is measured by what it decodes to,
// not by its compressed size against what is left of the budget.
func TestReadAvroCompressedBlockAtTheLimit(t *testing.T) {
	v := validatorOf(t, idColumn)
	schema := record(`{"name":"id","type":"long"}`)
	rows := bytes.Repeat(encLong(0), 1000)
	for _, codec := range []string{"deflate", "snappy"} {
		t.Run(codec, func(t *testing.T) {
			compress := func(b []byte) []byte {
				if codec == "deflate" {
					return deflateBlock(t, b)
				}
				return snappyBlock(b)
			}
			// the first block leaves a byte of the budget, which the second
			// block's one row takes, though it compresses to more
			payload := avroFile(schema, codec, avroBlock{999, compress(rows[:999])}, avroBlock{1, compress(rows[:1])})
			if _, err := readAvro(t, v, payload, Limits{}, AvroOptions{MaxDecodedBytes: 1000}); err != nil {
				t.Fatalf("a payload at the limit: %v", err)
			}
			var le *LimitError
			if _, err := readAvro(t, v, payload, Limits{}, AvroOptions{MaxDecodedBytes: 999}); !errors.As(err, &le) {
				t.Fatalf("a byte over: got %v, want a limit error", err)
			}
		})
	}
}

// A list item and a map value refused for its value name the item.
func TestReadAvroErrorsNameTheItem(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"li","type":{"type":"list","element-id":2,"element":"uuid","element-required":false},"required":false},{"id":3,"name":"m","type":{"type":"map","key-id":4,"key":"string","value-id":5,"value":"uuid","value-required":false},"required":false}`)
	uuidField := `{"type":"string","logicalType":"uuid"}`
	good := encString("f79c3e09-677c-4bbd-a479-3f349cb785e7")
	bad := encString("nope")
	_, err := readAvro(t, v, avroFile(record(`{"name":"li","type":{"type":"array","items":`+uuidField+`}}`), "", avroBlock{1, cat(encLong(2), good, bad, encLong(0))}), Limits{}, AvroOptions{})
	wantSchemaError(t, err, 1, "li[1]", "hyphenated")
	_, err = readAvro(t, v, avroFile(record(`{"name":"m","type":{"type":"map","values":`+uuidField+`}}`), "", avroBlock{1, cat(encLong(1), encString("k"), bad, encLong(0))}), Limits{}, AvroOptions{})
	wantSchemaError(t, err, 1, `m["k"]`, "hyphenated")
}

// A row's values are bounded as it is read, whatever few bytes stand for
// them: a long list of booleans takes a byte an item.
func TestReadAvroBoundsRowValues(t *testing.T) {
	v := validatorOf(t, `{"id":1,"name":"lb","type":{"type":"list","element-id":2,"element":"boolean","element-required":false},"required":false}`)
	n := maxRowValues
	payload := avroFile(record(`{"name":"lb","type":{"type":"array","items":"boolean"}}`), "", avroBlock{1, cat(encLong(int64(n)), make([]byte, n), encLong(0))})
	var le *LimitError
	if _, err := readAvro(t, v, payload, Limits{}, AvroOptions{}); !errors.As(err, &le) || !strings.Contains(le.Reason, "row 1 holds more than") {
		t.Fatalf("got %v, want the row's value limit", err)
	}
	payload = avroFile(record(`{"name":"lb","type":{"type":"array","items":"boolean"}}`), "", avroBlock{2, cat(encLong(int64(n/2)), make([]byte, n/2), encLong(0), encLong(int64(n/2)), make([]byte, n/2), encLong(0))})
	if _, err := readAvro(t, v, payload, Limits{}, AvroOptions{}); err != nil {
		t.Fatalf("rows each within the limit: %v", err)
	}
}
