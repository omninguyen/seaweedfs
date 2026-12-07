package s3tables

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
)

const dataFileTestLocation = "s3://bucket/sales/events"

type eventRow struct {
	id     int64
	region *string // nil: null
	ts     time.Time
}

func eventTable(t *testing.T, partitionFields ...iceberg.PartitionField) table.Metadata {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)
	spec := iceberg.NewPartitionSpec(partitionFields...)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, dataFileTestLocation, nil)
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

// eventRecord lays rows out as the table's current schema, the way a PutRows
// batch arrives.
func eventRecord(t *testing.T, meta table.Metadata, rows ...eventRow) arrow.RecordBatch {
	t.Helper()
	schema, err := table.SchemaToArrowSchema(meta.CurrentSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Int64Builder).Append(r.id)
		if r.region == nil {
			b.Field(1).AppendNull()
		} else {
			b.Field(1).(*array.StringBuilder).Append(*r.region)
		}
		b.Field(2).(*array.TimestampBuilder).Append(arrow.Timestamp(r.ts.UnixMicro()))
	}
	record := b.NewRecordBatch()
	t.Cleanup(record.Release)
	return record
}

func fieldIDOf(t *testing.T, meta table.Metadata, name string) int {
	t.Helper()
	field, ok := meta.CurrentSchema().FindFieldByName(name)
	if !ok {
		t.Fatalf("no column %s", name)
	}
	return field.ID
}

func partitionFieldIDOf(t *testing.T, spec iceberg.PartitionSpec, name string) int {
	t.Helper()
	for _, field := range spec.Fields() {
		if field.Name == name {
			return field.FieldID
		}
	}
	t.Fatalf("no partition field %s", name)
	return 0
}

func strPtr(s string) *string { return &s }

func TestWriteDataFileUnpartitioned(t *testing.T) {
	meta := eventTable(t)
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	record := eventRecord(t, meta,
		eventRow{3, strPtr("eu"), ts},
		eventRow{1, nil, ts.Add(time.Hour)},
		eventRow{2, strPtr("us"), ts.Add(2 * time.Hour)},
	)

	written, err := WriteDataFile(meta, map[int]any{}, record)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(written.Path, dataFileTestLocation+"/data/") || strings.Count(written.Path[len(dataFileTestLocation+"/data/"):], "/") != 0 || !strings.HasSuffix(written.Path, ".parquet") {
		t.Errorf("path %s, want a file directly under %s/data", written.Path, dataFileTestLocation)
	}
	df := written.File
	if df.FilePath() != written.Path || df.FileFormat() != iceberg.ParquetFile || df.ContentType() != iceberg.EntryContentData {
		t.Errorf("entry %s %s %v, want a parquet data file at %s", df.FilePath(), df.FileFormat(), df.ContentType(), written.Path)
	}
	if df.Count() != 3 || df.FileSizeBytes() != int64(len(written.Data)) {
		t.Errorf("entry counts %d rows of %d bytes, want 3 rows of %d", df.Count(), df.FileSizeBytes(), len(written.Data))
	}
	spec := meta.PartitionSpec()
	if df.SpecID() != int32(spec.ID()) || len(df.Partition()) != 0 {
		t.Errorf("entry partition %v of spec %d, want none of spec %d", df.Partition(), df.SpecID(), spec.ID())
	}

	id, region := fieldIDOf(t, meta, "id"), fieldIDOf(t, meta, "region")
	lower, upper := df.LowerBoundValues()[id], df.UpperBoundValues()[id]
	if len(lower) != 8 || len(upper) != 8 || binary.LittleEndian.Uint64(lower) != 1 || binary.LittleEndian.Uint64(upper) != 3 {
		t.Errorf("id bounds %x..%x, want 1..3", lower, upper)
	}
	if df.ValueCounts()[region] != 3 || df.NullValueCounts()[region] != 1 {
		t.Errorf("region counts %d values, %d nulls; want 3 and 1", df.ValueCounts()[region], df.NullValueCounts()[region])
	}

	file, err := parquet.OpenFile(bytes.NewReader(written.Data), int64(len(written.Data)))
	if err != nil {
		t.Fatal(err)
	}
	if file.NumRows() != 3 {
		t.Errorf("file holds %d rows, want 3", file.NumRows())
	}
	for _, col := range file.Root().Columns() {
		if want := fieldIDOf(t, meta, col.Name()); col.ID() != want {
			t.Errorf("column %s has field id %d, want %d", col.Name(), col.ID(), want)
		}
	}
	for _, cc := range file.Metadata().RowGroups[0].Columns {
		if codec := cc.MetaData.Codec.String(); codec != "ZSTD" {
			t.Errorf("column %v compressed with %s, want ZSTD", cc.MetaData.PathInSchema, codec)
		}
	}
}

func TestWriteDataFilePartitioned(t *testing.T) {
	meta := eventTable(t,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1001, Name: "ts_day", Transform: iceberg.DayTransform{}},
	)
	spec := meta.PartitionSpec()
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	day := iceberg.DayTransform{}.Apply(iceberg.Optional[iceberg.Literal]{Val: iceberg.NewLiteral(iceberg.Timestamp(ts.UnixMicro())), Valid: true})
	if !day.Valid {
		t.Fatal("day transform gave no value")
	}
	partition := map[int]any{
		partitionFieldIDOf(t, spec, "region"): "eu west",
		partitionFieldIDOf(t, spec, "ts_day"): day.Val.Any(),
	}
	record := eventRecord(t, meta,
		eventRow{1, strPtr("eu west"), ts},
		eventRow{2, strPtr("eu west"), ts.Add(time.Hour)},
	)

	written, err := WriteDataFile(meta, partition, record)
	if err != nil {
		t.Fatal(err)
	}
	if dir := dataFileTestLocation + "/data/region=eu+west/ts_day=2026-12-04/"; !strings.HasPrefix(written.Path, dir) {
		t.Errorf("path %s, want it under %s", written.Path, dir)
	}
	got := written.File.Partition()
	if len(got) != 2 || got[partitionFieldIDOf(t, spec, "region")] != "eu west" || got[partitionFieldIDOf(t, spec, "ts_day")] != day.Val.Any() {
		t.Errorf("entry partition %v, want %v", got, partition)
	}
	if written.File.Count() != 2 {
		t.Errorf("entry counts %d rows, want 2", written.File.Count())
	}
}

func TestWriteDataFileNullPartitionValue(t *testing.T) {
	meta := eventTable(t,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
	)
	record := eventRecord(t, meta, eventRow{1, nil, time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)})

	written, err := WriteDataFile(meta, map[int]any{1000: nil}, record)
	if err != nil {
		t.Fatal(err)
	}
	if dir := dataFileTestLocation + "/data/region=null/"; !strings.HasPrefix(written.Path, dir) {
		t.Errorf("path %s, want it under %s", written.Path, dir)
	}
}

func TestWriteDataFileRefusals(t *testing.T) {
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	partitioned := eventTable(t,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
	)
	unpartitioned := eventTable(t)

	otherSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, otherSchema)
	b.Field(0).(*array.Int64Builder).Append(1)
	foreign := b.NewRecordBatch()
	b.Release()
	defer foreign.Release()

	for _, tc := range []struct {
		name      string
		meta      table.Metadata
		partition map[int]any
		record    arrow.RecordBatch
		want      string
	}{
		{"no rows", unpartitioned, map[int]any{}, eventRecord(t, unpartitioned), "at least one row"},
		{"another schema", unpartitioned, map[int]any{}, foreign, "do not have the columns"},
		{"partition value missing", partitioned, map[int]any{}, eventRecord(t, partitioned, eventRow{1, strPtr("eu"), ts}), "no value for partition field region"},
		{"partition value extra", partitioned, map[int]any{1000: "eu", 1001: "x"}, eventRecord(t, partitioned, eventRow{1, strPtr("eu"), ts}), "partition has 2 values"},
		{"value for an unpartitioned table", unpartitioned, map[int]any{1000: "eu"}, eventRecord(t, unpartitioned, eventRow{1, strPtr("eu"), ts}), "partition has 1 values"},
	} {
		if _, err := WriteDataFile(tc.meta, tc.partition, tc.record); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}

// typesTable has a column of every type WriteDataFile writes, nested ones
// included, all optional so a row can hold nulls.
func typesTable(t *testing.T, version string) table.Metadata {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "b", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 2, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 3, Name: "l", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 4, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 5, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 6, Name: "dec9", Type: iceberg.DecimalTypeOf(9, 2)},
		iceberg.NestedField{ID: 7, Name: "dec18", Type: iceberg.DecimalTypeOf(18, 4)},
		iceberg.NestedField{ID: 8, Name: "dec38", Type: iceberg.DecimalTypeOf(38, 10)},
		iceberg.NestedField{ID: 9, Name: "day", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 10, Name: "tod", Type: iceberg.PrimitiveTypes.Time},
		iceberg.NestedField{ID: 11, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 12, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 13, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 14, Name: "bin", Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 15, Name: "u", Type: iceberg.PrimitiveTypes.UUID},
		iceberg.NestedField{ID: 16, Name: "fx", Type: iceberg.FixedTypeOf(4)},
		iceberg.NestedField{ID: 17, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 18, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
			{ID: 19, Name: "b", Type: iceberg.PrimitiveTypes.String},
		}}},
		iceberg.NestedField{ID: 20, Name: "li", Type: &iceberg.ListType{ElementID: 21, Element: iceberg.PrimitiveTypes.Int32}},
		iceberg.NestedField{ID: 22, Name: "m", Type: &iceberg.MapType{KeyID: 23, KeyType: iceberg.PrimitiveTypes.String, ValueID: 24, ValueType: iceberg.PrimitiveTypes.Int32}},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dataFileTestLocation, iceberg.Properties{"format-version": version})
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

const typesRows = `[
{"b":true,"i":-7,"l":-70000000000,"f":-1.5,"d":-2.25,"dec9":"-1.00","dec18":"-12345.6789","dec38":"1.0000000000","day":"2026-12-04","tod":"09:00:00","ts":"2026-12-04T09:00:00","tstz":"2026-12-04T09:00:00Z","s":"apple","bin":"AQI=","u":"00000000-0000-0000-0000-000000000001","fx":"AQIDBA==","st":{"a":1,"b":"x"},"li":[1,2],"m":[{"key":"k","value":1}]},
{"b":false,"i":9,"l":90000000000,"f":3.5,"d":4.75,"dec9":"2.50","dec18":"6789.1234","dec38":"2.0000000000","day":"2026-12-05","tod":"18:30:00","ts":"2026-12-05T18:30:00","tstz":"2026-12-05T18:30:00Z","s":"pear","bin":"CQk=","u":"ffffffff-0000-0000-0000-000000000002","fx":"CQkJCQ==","st":{"a":2,"b":"y"},"li":[3],"m":[{"key":"q","value":2}]},
{}
]`

func typesRecord(t *testing.T, meta table.Metadata, mem memory.Allocator) arrow.RecordBatch {
	t.Helper()
	schema, err := table.SchemaToArrowSchema(meta.CurrentSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(typesRows))
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// Every Parquet leaf carries the Iceberg id of its field, nested ones
// included; every primitive column outside a list or map gets bounds, a
// decimal of precision up to 18 too, stored as an integer; a decimal of
// precision 38, stored as bytes, gets none.
func TestWriteDataFileTypes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	meta := typesTable(t, "2")
	record := typesRecord(t, meta, mem)
	written, err := WriteDataFile(meta, map[int]any{}, record)
	record.Release()
	if err != nil {
		t.Fatal(err)
	}

	schema := meta.CurrentSchema()
	file, err := parquet.OpenFile(bytes.NewReader(written.Data), int64(len(written.Data)))
	if err != nil {
		t.Fatal(err)
	}
	var walk func(c *parquet.Column, names []string)
	walk = func(c *parquet.Column, names []string) {
		// Parquet's list and map wrappers have no Iceberg field of their own
		if name := c.Name(); name != "list" && name != "key_value" {
			names = append(names, name)
			field, ok := schema.FindFieldByName(strings.Join(names, "."))
			if !ok {
				t.Errorf("column %s has no Iceberg field", strings.Join(names, "."))
			} else if c.ID() != field.ID {
				t.Errorf("column %s has field id %d, want %d", strings.Join(names, "."), c.ID(), field.ID)
			}
		}
		for _, child := range c.Columns() {
			walk(child, names)
		}
	}
	for _, c := range file.Root().Columns() {
		walk(c, nil)
	}

	df := written.File
	for _, name := range []string{"b", "i", "l", "f", "d", "dec9", "dec18", "day", "tod", "ts", "tstz", "s", "bin", "u", "fx", "st.a", "st.b"} {
		id := fieldIDOf(t, meta, name)
		if df.LowerBoundValues()[id] == nil || df.UpperBoundValues()[id] == nil {
			t.Errorf("%s has no bounds", name)
		}
		if df.ValueCounts()[id] != 3 || df.NullValueCounts()[id] != 1 {
			t.Errorf("%s counts %d values, %d nulls; want 3 and 1", name, df.ValueCounts()[id], df.NullValueCounts()[id])
		}
	}
	for _, name := range []string{"dec38", "li.element", "m.key", "m.value"} {
		if id := fieldIDOf(t, meta, name); df.LowerBoundValues()[id] != nil {
			t.Errorf("%s has a lower bound, want none", name)
		}
	}
	lower, err := iceberg.DecimalLiteral(iceberg.Decimal{Val: decimal128.FromI64(-100), Scale: 2}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if got := df.LowerBoundValues()[fieldIDOf(t, meta, "dec9")]; !bytes.Equal(got, lower) {
		t.Errorf("dec9 lower bound %x, want %x (-1.00)", got, lower)
	}
}

// A manifest written with the entry WriteDataFile returns reads back the same
// file: path, counts, partition and statistics, on format v2 and v3.
func TestWriteDataFileManifestRoundTrip(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
			)
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}})
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, dataFileTestLocation, iceberg.Properties{"format-version": version})
			if err != nil {
				t.Fatal(err)
			}
			ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
			written, err := WriteDataFile(meta, map[int]any{1000: "eu"}, eventRecord(t, meta, eventRow{1, strPtr("eu"), ts}, eventRow{2, strPtr("eu"), ts}))
			if err != nil {
				t.Fatal(err)
			}

			snapshotID := int64(7)
			partitionSpec := meta.PartitionSpec()
			var buf bytes.Buffer
			manifest, err := iceberg.WriteManifest(dataFileTestLocation+"/metadata/m0.avro", &buf, meta.Version(), partitionSpec, meta.CurrentSchema(), snapshotID,
				[]iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, written.File)})
			if err != nil {
				t.Fatal(err)
			}
			entries, err := ReadManifest(manifest, buf.Bytes(), true, map[int]iceberg.PartitionSpec{partitionSpec.ID(): partitionSpec}, meta.CurrentSchema())
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 {
				t.Fatalf("manifest holds %d entries, want 1", len(entries))
			}
			got, want := entries[0].DataFile(), written.File
			if got.FilePath() != want.FilePath() || got.Count() != want.Count() || got.FileSizeBytes() != want.FileSizeBytes() || got.Partition()[1000] != "eu" {
				t.Errorf("read back %s, %d rows, %d bytes, partition %v; wrote %s, %d, %d, %v",
					got.FilePath(), got.Count(), got.FileSizeBytes(), got.Partition(), want.FilePath(), want.Count(), want.FileSizeBytes(), want.Partition())
			}
			id := fieldIDOf(t, meta, "id")
			if !bytes.Equal(got.LowerBoundValues()[id], want.LowerBoundValues()[id]) || got.ValueCounts()[id] != want.ValueCounts()[id] {
				t.Errorf("id statistics read back as %x/%d, wrote %x/%d", got.LowerBoundValues()[id], got.ValueCounts()[id], want.LowerBoundValues()[id], want.ValueCounts()[id])
			}
		})
	}
}

// Partition values are checked against their transform before anything is
// written: a bucket, a truncate and a void field take what their transforms
// give, and a value of the wrong Go type, a bucket out of range, a value for a
// void field and an unknown transform are refused.
func TestWriteDataFilePartitionTransforms(t *testing.T) {
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	meta := eventTable(t,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 8}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "region_trunc", Transform: iceberg.TruncateTransform{Width: 2}},
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1002, Name: "ts_void", Transform: iceberg.VoidTransform{}},
	)
	bucket := iceberg.BucketTransform{NumBuckets: 8}.Apply(iceberg.Optional[iceberg.Literal]{Val: iceberg.NewLiteral(int64(42)), Valid: true}).Val.Any()
	record := eventRecord(t, meta, eventRow{42, strPtr("europe"), ts})

	written, err := WriteDataFile(meta, map[int]any{1000: bucket, 1001: "eu", 1002: nil}, record)
	if err != nil {
		t.Fatal(err)
	}
	if dir := fmt.Sprintf("%s/data/id_bucket=%d/region_trunc=eu/ts_void=null/", dataFileTestLocation, bucket); !strings.HasPrefix(written.Path, dir) {
		t.Errorf("path %s, want it under %s", written.Path, dir)
	}

	month := eventTable(t, iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "ts_month", Transform: iceberg.MonthTransform{}})
	for _, tc := range []struct {
		name      string
		meta      table.Metadata
		partition map[int]any
		want      string
	}{
		{"month as int64", month, map[int]any{1000: int64(671)}, "Go type int64"},
		{"bucket as int", meta, map[int]any{1000: 3, 1001: "eu", 1002: nil}, "Go type int"},
		{"bucket out of range", meta, map[int]any{1000: int32(8), 1001: "eu", 1002: nil}, "outside [0, 8)"},
		{"value for a void field", meta, map[int]any{1000: bucket, 1001: "eu", 1002: iceberg.Timestamp(0)}, "is void"},
	} {
		if _, err := WriteDataFile(tc.meta, tc.partition, eventRecord(t, tc.meta, eventRow{42, strPtr("europe"), ts})); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}

	unknown := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region_x", Transform: iceberg.UnknownTransform{}})
	if _, err := partitionTuple(unknown, meta.CurrentSchema(), map[int]any{1000: "eu"}); err == nil || !strings.Contains(err.Error(), "does not know") {
		t.Errorf("unknown transform: error %v, want it refused", err)
	}
}

// Format v1 tables and a codec the writer does not have are refused; the
// codec a table names is the one its files are written with.
func TestWriteDataFileTableRefusalsAndCodec(t *testing.T) {
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		fields []iceberg.NestedField
		props  iceberg.Properties
		want   string
	}{
		{"format v1", []iceberg.NestedField{{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64}}, iceberg.Properties{"format-version": "1"}, "format v1"},
	} {
		meta, err := table.NewMetadata(iceberg.NewSchema(0, tc.fields...), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dataFileTestLocation, tc.props)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		// the check runs before the rows are looked at
		if _, err := WriteDataFile(meta, map[int]any{}, eventRecord(t, eventTable(t), eventRow{1, nil, ts})); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}

	if _, err := WriteDataFile(nil, map[int]any{}, nil); err == nil {
		t.Error("nil metadata and rows were accepted")
	}

	for codec, want := range map[string]string{"snappy": "SNAPPY", "gzip": "GZIP", "uncompressed": "UNCOMPRESSED"} {
		meta := eventTable(t)
		b, err := table.MetadataBuilderFromBase(meta, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := b.SetProperties(iceberg.Properties{parquetCompressionProperty: codec}); err != nil {
			t.Fatal(err)
		}
		if meta, err = b.Build(); err != nil {
			t.Fatal(err)
		}
		written, err := WriteDataFile(meta, map[int]any{}, eventRecord(t, meta, eventRow{1, nil, ts}))
		if err != nil {
			t.Fatalf("%s: %v", codec, err)
		}
		file, err := parquet.OpenFile(bytes.NewReader(written.Data), int64(len(written.Data)))
		if err != nil {
			t.Fatal(err)
		}
		if got := file.Metadata().RowGroups[0].Columns[0].MetaData.Codec.String(); got != want {
			t.Errorf("%s: written with %s", codec, got)
		}
	}
	meta := eventTable(t)
	b, _ := table.MetadataBuilderFromBase(meta, "")
	if err := b.SetProperties(iceberg.Properties{parquetCompressionProperty: "lz4"}); err != nil {
		t.Fatal(err)
	}
	meta, _ = b.Build()
	if _, err := WriteDataFile(meta, map[int]any{}, eventRecord(t, meta, eventRow{1, nil, ts})); err == nil || !strings.Contains(err.Error(), `"lz4" is not supported`) {
		t.Errorf("lz4: error %v, want it refused", err)
	}
}

// The types only format v3 has write as iceberg-go writes them, and columns
// and struct fields of type unknown stay out of the file, as Iceberg keeps
// them: readers fill them with nulls.
func TestWriteDataFileV3Types(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "u", Type: iceberg.UnknownType{}},
		iceberg.NestedField{ID: 3, Name: "v", Type: iceberg.VariantType{}},
		iceberg.NestedField{ID: 4, Name: "g", Type: iceberg.GeometryType{}},
		iceberg.NestedField{ID: 5, Name: "gg", Type: iceberg.GeographyType{}},
		iceberg.NestedField{ID: 6, Name: "tn", Type: iceberg.PrimitiveTypes.TimestampNs},
		iceberg.NestedField{ID: 7, Name: "tzn", Type: iceberg.PrimitiveTypes.TimestampTzNs},
		iceberg.NestedField{ID: 8, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 9, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
			{ID: 10, Name: "u2", Type: iceberg.UnknownType{}},
		}}},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dataFileTestLocation, iceberg.Properties{"format-version": "3"})
	if err != nil {
		t.Fatal(err)
	}
	arrowSchema, err := table.SchemaToArrowSchema(meta.CurrentSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := array.NewRecordBuilder(mem, arrowSchema)
	defer b.Release()
	value, err := variant.New([]byte{0x01, 0x00, 0x00}, []byte{0x0c, 0x2a}) // the integer 42
	if err != nil {
		t.Fatal(err)
	}
	point := []byte{0x01, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f} // POINT (1 1)
	type storage interface{ StorageBuilder() array.Builder }
	for i := 0; i < 3; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).AppendNull()
		b.Field(2).(*extensions.VariantBuilder).Append(value)
		b.Field(3).(storage).StorageBuilder().(*array.BinaryBuilder).Append(point)
		b.Field(4).(storage).StorageBuilder().(*array.BinaryBuilder).Append(point)
		b.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_123_456_789 + int64(i)))
		b.Field(6).(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_123_456_789))
		st := b.Field(7).(*array.StructBuilder)
		st.Append(true)
		st.FieldBuilder(0).(*array.Int32Builder).Append(int32(i))
		st.FieldBuilder(1).AppendNull()
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	file, err := WriteDataFile(meta, map[int]any{}, rec)
	if err != nil {
		t.Fatalf("write data file: %v", err)
	}
	reader, err := pqfile.NewParquetReader(bytes.NewReader(file.Data))
	if err != nil {
		t.Fatal(err)
	}
	columns := map[string]string{}
	for i := 0; i < reader.MetaData().Schema.NumColumns(); i++ {
		c := reader.MetaData().Schema.Column(i)
		columns[c.Path()] = c.LogicalType().String()
	}
	for path := range columns {
		if path == "u" || path == "st.u2" {
			t.Errorf("unknown column %s is in the file", path)
		}
	}
	for _, path := range []string{"id", "v.metadata", "v.value", "g", "gg", "tn", "tzn", "st.a"} {
		if _, ok := columns[path]; !ok {
			t.Errorf("column %s is not in the file: %v", path, columns)
		}
	}
	if !strings.Contains(columns["tn"], "nanoseconds") || !strings.Contains(columns["tzn"], "isAdjustedToUTC=true") {
		t.Errorf("timestamps are %s and %s, want nanoseconds", columns["tn"], columns["tzn"])
	}
	if group := reader.MetaData().Schema.Root().Field(reader.MetaData().Schema.Root().FieldIndexByName("v")); group.LogicalType().String() != "Variant" {
		t.Errorf("variant column has logical type %s", group.LogicalType())
	}
	if file.File.Count() != 3 || file.File.LowerBoundValues()[6] == nil {
		t.Errorf("%d rows, bounds %v; want 3 rows and bounds of tn", file.File.Count(), file.File.LowerBoundValues())
	}

	// a struct of only unknown fields leaves Parquet nothing to write
	onlyUnknown := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
		{ID: 2, Name: "u", Type: iceberg.UnknownType{}}}}})
	meta, err = table.NewMetadata(onlyUnknown, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dataFileTestLocation, iceberg.Properties{"format-version": "3"})
	if err != nil {
		t.Fatal(err)
	}
	arrowSchema, err = table.SchemaToArrowSchema(meta.CurrentSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	b2 := array.NewRecordBuilder(mem, arrowSchema)
	defer b2.Release()
	b2.Field(0).(*array.StructBuilder).Append(true)
	b2.Field(0).(*array.StructBuilder).FieldBuilder(0).AppendNull()
	rec2 := b2.NewRecordBatch()
	defer rec2.Release()
	if _, err := WriteDataFile(meta, map[int]any{}, rec2); !errors.Is(err, ErrUnsupportedTable) || !strings.Contains(err.Error(), "only fields of type unknown") {
		t.Fatalf("got %v, want the struct refused", err)
	}
}
