package s3tables

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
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
