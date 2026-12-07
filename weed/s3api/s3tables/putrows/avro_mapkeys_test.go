package putrows

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// complexKeyColumns are maps whose keys are a struct, a list and a map,
// which only Avro writes: JSON keys are member names.
const complexKeyColumns = `{"id":1,"name":"ms","type":{"type":"map","key-id":2,"key":{"type":"struct","fields":[{"id":3,"name":"a","type":"int","required":true},{"id":4,"name":"b","type":"string","required":false,"write-default":"z"}]},"value-id":5,"value":"long","value-required":false},"required":false},
{"id":6,"name":"ml","type":{"type":"map","key-id":7,"key":{"type":"list","element-id":8,"element":"double","element-required":false},"value-id":9,"value":"string","value-required":false},"required":false},
{"id":10,"name":"mm","type":{"type":"map","key-id":11,"key":{"type":"map","key-id":12,"key":"string","value-id":13,"value":"int","value-required":true},"value-id":14,"value":"string","value-required":false},"required":false}`

// collectRows is what collect builds from rows of column values, the
// records Read or ReadAvro return for rows that decode to them.
func collectRows(t *testing.T, v *Validator, rows ...[]any) []Batch {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	batches, err := v.collect(mem, Limits{}, func(add func(row int, values []any) error) error {
		for i, values := range rows {
			if err := add(i+1, values); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, b := range batches {
			b.Record.Release()
		}
		mem.AssertSize(t, 0)
	})
	return batches
}

// avroRows is rows as an Avro file whose writer schema matches the table's
// columns by field-id.
func avroRows(v *Validator, rows ...[]any) []byte {
	e := &avroEncoder{root: v.root}
	var block []byte
	for _, values := range rows {
		block = e.row(block, values)
	}
	return avroFile(e.schema(), "null", avroBlock{int64(len(rows)), block})
}

// complexKeyRows are rows of complexKeyColumns; testdata/avro/keys-java.avro
// holds them as the Java library writes them.
var complexKeyRows = [][]any{
	{
		mapValue{keys: []any{[]any{int32(1), "x"}, []any{int32(1), nil}}, values: []any{int64(10), nil}},
		mapValue{keys: []any{[]any{1.5, nil}, []any{}}, values: []any{"a", "empty"}},
		mapValue{keys: []any{mapValue{keys: []any{"p", "q"}, values: []any{int32(1), int32(2)}}, mapValue{}}, values: []any{"pq", nil}},
	},
	{nil, nil, nil},
}

// The Java library writes maps keyed by a struct, a list and a map as
// PutRows reads them: fields matched by name, the key record's every field.
func TestReadAvroJavaComplexKeys(t *testing.T) {
	v := validatorOf(t, complexKeyColumns)
	got, err := readAvro(t, v, fixture(t, "keys-java.avro"), Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sameBatches(t, got, collectRows(t, v, complexKeyRows...))
}

func TestReadAvroComplexMapKeys(t *testing.T) {
	// the table the records are written to below, its field IDs as the
	// catalog assigns them
	meta, err := table.NewMetadata(schemaOf(t, complexKeyColumns), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://warehouse/t", iceberg.Properties{"format-version": "3"}) // write-defaults need v3
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAvro(t, v, avroRows(v, complexKeyRows...), Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sameBatches(t, got, collectRows(t, v, complexKeyRows...))

	keys := got[0].Record.Column(0).(*array.Map).Keys().(*array.Struct)
	if a, b := keys.Field(0).(*array.Int32), keys.Field(1).(*array.String); a.Value(0) != 1 || b.Value(0) != "x" || !b.IsNull(1) {
		t.Fatalf("struct keys %v", keys)
	}

	// the records write as Parquet, a map key of every kind included
	file, err := s3tables.WriteDataFile(meta, got[0].Partition, got[0].Record)
	if err != nil {
		t.Fatalf("write data file: %v", err)
	}
	if file.File.Count() != 2 {
		t.Fatalf("%d rows written, want 2", file.File.Count())
	}
	reader, err := pqfile.NewParquetReader(bytes.NewReader(file.Data))
	if err != nil {
		t.Fatal(err)
	}
	fr, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.NewGoAllocator())
	if err != nil {
		t.Fatal(err)
	}
	back, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer back.Release()
	for i, col := range []string{"ms", "ml", "mm"} {
		written := got[0].Record.Column(i).String()
		read := back.Column(i).Data().Chunk(0).String()
		if written != read {
			t.Fatalf("%s reads back as %s, written %s", col, read, written)
		}
	}
}

func TestReadAvroComplexKeysByValue(t *testing.T) {
	v := validatorOf(t, complexKeyColumns)
	pq := mapValue{keys: []any{"p", "q"}, values: []any{int32(1), int32(2)}}
	qp := mapValue{keys: []any{"q", "p"}, values: []any{int32(2), int32(1)}}
	for name, tc := range map[string]struct {
		column int
		keys   []any
		dup    bool
	}{
		"same struct":              {0, []any{[]any{int32(1), "x"}, []any{int32(1), "x"}}, true},
		"struct with nulls":        {0, []any{[]any{int32(1), nil}, []any{int32(1), nil}}, true},
		"null and empty string":    {0, []any{[]any{int32(1), nil}, []any{int32(1), ""}}, false},
		"NaN lists":                {1, []any{[]any{math.NaN()}, []any{math.NaN()}}, true},
		"zero and negative zero":   {1, []any{[]any{0.0}, []any{math.Copysign(0, -1)}}, true},
		"lists in another order":   {1, []any{[]any{1.0, 2.0}, []any{2.0, 1.0}}, false},
		"empty list and null item": {1, []any{[]any{}, []any{nil}}, false},
		"maps in another order":    {2, []any{pq, qp}, true},
		"maps with another value":  {2, []any{pq, mapValue{keys: []any{"p", "q"}, values: []any{int32(1), int32(3)}}}, false},
		"map and its prefix":       {2, []any{pq, mapValue{keys: []any{"p"}, values: []any{int32(1)}}}, false},
		"empty map twice":          {2, []any{mapValue{}, mapValue{}}, true},
		"list and a longer list":   {1, []any{[]any{1.0}, []any{1.0, nil}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			row := []any{nil, nil, nil}
			values := make([]any, len(tc.keys))
			for i := range values {
				values[i] = "v"
				if tc.column == 0 {
					values[i] = int64(i)
				}
			}
			row[tc.column] = mapValue{keys: tc.keys, values: values}
			_, err := readAvro(t, v, avroRows(v, row), Limits{}, AvroOptions{})
			column := []string{"ms", "ml", "mm"}[tc.column]
			if tc.dup {
				wantSchemaError(t, err, 1, column, "repeats a key")
			} else if err != nil {
				t.Fatalf("distinct keys refused: %v", err)
			}
		})
	}
}

// A record inside a map key has every field of the key's struct, an
// optional one and one with a default too.
func TestReadAvroKeyRecordsHaveEveryField(t *testing.T) {
	v := validatorOf(t, complexKeyColumns)
	for name, ms := range map[string]string{
		"top-level key": `{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"key","type":{"type":"record","name":"k","fields":[{"name":"a","type":"int"}]}},{"name":"value","type":"long"}]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			payload := avroFile(record(`{"name":"ms","type":`+ms+`}`), "", avroBlock{1, encLong(0)})
			_, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
			wantSchemaError(t, err, 0, "", "column ms.key.b is a field of a map key")
		})
	}

	// outside a key the same struct takes the field's default
	v = validatorOf(t, `{"id":1,"name":"st","type":{"type":"struct","fields":[{"id":3,"name":"a","type":"int","required":true},{"id":4,"name":"b","type":"string","required":false,"write-default":"z"}]},"required":false}`)
	payload := avroFile(record(`{"name":"st","type":{"type":"record","name":"k","fields":[{"name":"a","type":"int"}]}}`), "", avroBlock{1, encLong(1)})
	batches, err := readAvro(t, v, payload, Limits{}, AvroOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := batches[0].Record.Column(0).(*array.Struct).Field(1).(*array.String).Value(0); got != "z" {
		t.Fatalf("b is %q, want its default z", got)
	}
}

// JSON keys are member names, so JSON still leaves these maps out.
func TestReadJSONRefusesComplexKeys(t *testing.T) {
	v := validatorOf(t, complexKeyColumns)
	_, err := read(t, v, `{"ms":{}}`, Limits{})
	var se *SchemaError
	if !errors.As(err, &se) {
		t.Fatalf("got %v, want a schema error", err)
	}
	if _, err := read(t, v, `{"ms":null}`, Limits{}); err != nil {
		t.Fatalf("a null map: %v", err)
	}
}

func FuzzReadAvroComplexKeys(f *testing.F) {
	v := validatorOf(f, complexKeyColumns)
	f.Add(avroRows(v, []any{
		mapValue{keys: []any{[]any{int32(1), "x"}}, values: []any{int64(10)}},
		mapValue{keys: []any{[]any{1.5, nil}}, values: []any{"a"}},
		mapValue{keys: []any{mapValue{keys: []any{"p"}, values: []any{int32(1)}}}, values: []any{"p"}},
	}))
	f.Fuzz(func(t *testing.T, payload []byte) {
		batches, err := readAvro(t, v, payload, Limits{MaxRows: 10000, MaxBytes: 1 << 20}, AvroOptions{MaxDecodedBytes: 1 << 20})
		if err == nil && len(batches) == 0 {
			t.Fatal("no error and no rows")
		}
	})
}
