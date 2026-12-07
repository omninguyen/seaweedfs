package s3tables

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

// parquetCompressionProperty is the table property Iceberg writers take the
// data files' Parquet codec from.
const parquetCompressionProperty = "write.parquet.compression-codec"

// ErrUnsupportedTable marks a refusal of the table itself, not of the rows or
// the call: a format version, a column type or a property this package does
// not write. Asking again does not help.
var ErrUnsupportedTable = errors.New("the table is not supported")

// PendingDataFile is a Parquet data file written for a table but not yet
// stored or committed: the bytes to save at Path, and the entry a manifest
// adds them with.
type PendingDataFile struct {
	Path string // the file's location as the manifest records it
	Data []byte
	File iceberg.DataFile
}

// WriteDataFile writes the rows of record as one Parquet data file of the
// table meta describes. record has the table's current schema as
// table.SchemaToArrowSchema lays it out, field ids included, and all its rows
// share partition: the values the default partition spec's transforms give
// them, by partition field id (nil for a null), with the Go types iceberg-go
// literals carry (int32 for a bucket, iceberg.Date for a day, and so on).
//
// The file is compressed with the table's write.parquet.compression-codec
// (zstd by default), carries the Iceberg field ids so engines resolve columns
// by id, stores decimals of precision up to 18 as integers so they get bounds,
// and its entry holds the column statistics engines skip files on. It goes
// under the table's data directory, in the partition's directory as Spark
// names it: <location>/data/<field>=<value>/.../<uuid>.parquet.
//
// Format v1 tables are refused, as are columns of the types only format v3
// has (unknown, variant, geometry, geography): their Parquet layout and
// statistics need more than this writer does.
func WriteDataFile(meta table.Metadata, partition map[int]any, record arrow.RecordBatch) (*PendingDataFile, error) {
	if meta == nil || record == nil {
		return nil, errors.New("a data file needs table metadata and rows")
	}
	if meta.Version() < 2 {
		return nil, fmt.Errorf("%w: writing to a format v%d table is not supported", ErrUnsupportedTable, meta.Version())
	}
	location := strings.TrimRight(meta.Location(), "/")
	if location == "" {
		return nil, errors.New("the table has no location")
	}
	if record.NumRows() == 0 {
		return nil, errors.New("a data file needs at least one row")
	}
	schema := meta.CurrentSchema()
	if schema == nil {
		return nil, errors.New("the table has no current schema")
	}
	if err := refuseV3OnlyTypes(schema); err != nil {
		return nil, err
	}
	want, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		return nil, err
	}
	if !record.Schema().Equal(want) {
		return nil, fmt.Errorf("rows do not have the columns of schema %d", schema.ID)
	}
	spec := meta.PartitionSpec()
	values, err := partitionTuple(spec, schema, partition)
	if err != nil {
		return nil, err
	}
	codec, err := parquetCodec(meta.Properties())
	if err != nil {
		return nil, err
	}

	data, err := writeParquet(record, codec)
	if err != nil {
		return nil, fmt.Errorf("write parquet: %w", err)
	}
	name := uuid.NewString() + ".parquet"
	location = location + "/" + path.Join("data", spec.PartitionToPath(values, schema), name)

	builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, location, iceberg.ParquetFile,
		partition, nil, nil, record.NumRows(), int64(len(data)))
	if err != nil {
		return nil, err
	}
	stats, err := CollectColumnStats(data, schema)
	if err != nil {
		return nil, fmt.Errorf("column statistics: %w", err)
	}
	stats.ApplyTo(builder)
	return &PendingDataFile{Path: location, Data: data, File: builder.Build()}, nil
}

// refuseV3OnlyTypes refuses a schema with a column, at any depth, of a type
// only format v3 has.
func refuseV3OnlyTypes(schema *iceberg.Schema) error {
	fields, err := iceberg.IndexByID(schema)
	if err != nil {
		return err
	}
	for _, field := range fields {
		switch field.Type.(type) {
		case iceberg.UnknownType, iceberg.VariantType, iceberg.GeometryType, iceberg.GeographyType:
			return fmt.Errorf("%w: column %s has type %s, which is not supported yet", ErrUnsupportedTable, field.Name, field.Type)
		}
	}
	return nil
}

// partitionTuple orders a file's partition values as the spec's fields, the
// order PartitionToPath reads them in, after checking each against its field:
// a value of the Go type the transform's result type has (a bucket within
// range, a fixed of its length), nil for a void transform, and no unknown
// transform, which the spec forbids writing under. Every field needs a value,
// and nothing else may be given.
func partitionTuple(spec iceberg.PartitionSpec, schema *iceberg.Schema, partition map[int]any) (partitionValues, error) {
	values := make(partitionValues, 0, spec.NumFields())
	for _, field := range spec.Fields() {
		value, ok := partition[field.FieldID]
		if !ok {
			return nil, fmt.Errorf("no value for partition field %s", field.Name)
		}
		switch transform := field.Transform.(type) {
		case iceberg.UnknownTransform:
			return nil, fmt.Errorf("partition field %s has a transform this writer does not know", field.Name)
		case iceberg.VoidTransform:
			if value != nil {
				return nil, fmt.Errorf("partition field %s is void, its value must be null", field.Name)
			}
		case iceberg.BucketTransform:
			if b, ok := value.(int32); ok && (b < 0 || int(b) >= transform.NumBuckets) {
				return nil, fmt.Errorf("partition field %s has bucket %d, outside [0, %d)", field.Name, b, transform.NumBuckets)
			}
		}
		if value != nil {
			source, ok := schema.FindTypeByID(field.SourceID())
			if !ok {
				return nil, fmt.Errorf("partition field %s has no source column", field.Name)
			}
			if resultType := field.Transform.ResultType(source); !partitionValueHasType(value, resultType) {
				return nil, fmt.Errorf("partition field %s has a value of Go type %T, not one of type %s", field.Name, value, resultType)
			}
		}
		values = append(values, value)
	}
	if len(partition) != len(values) {
		return nil, fmt.Errorf("partition has %d values, spec %d has %d fields", len(partition), spec.ID(), len(values))
	}
	return values, nil
}

// partitionValueHasType reports whether v has the Go type iceberg-go literals
// of t carry, which is what the manifest writer encodes.
func partitionValueHasType(v any, t iceberg.Type) bool {
	switch t := t.(type) {
	case iceberg.BooleanType:
		_, ok := v.(bool)
		return ok
	case iceberg.Int32Type:
		_, ok := v.(int32)
		return ok
	case iceberg.Int64Type:
		_, ok := v.(int64)
		return ok
	case iceberg.Float32Type:
		_, ok := v.(float32)
		return ok
	case iceberg.Float64Type:
		_, ok := v.(float64)
		return ok
	case iceberg.DateType:
		_, ok := v.(iceberg.Date)
		return ok
	case iceberg.TimeType:
		_, ok := v.(iceberg.Time)
		return ok
	case iceberg.TimestampType, iceberg.TimestampTzType:
		_, ok := v.(iceberg.Timestamp)
		return ok
	case iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		_, ok := v.(iceberg.TimestampNano)
		return ok
	case iceberg.StringType:
		_, ok := v.(string)
		return ok
	case iceberg.BinaryType:
		_, ok := v.([]byte)
		return ok
	case iceberg.FixedType:
		b, ok := v.([]byte)
		return ok && len(b) == t.Len()
	case iceberg.UUIDType:
		_, ok := v.(uuid.UUID)
		return ok
	case iceberg.DecimalType:
		d, ok := v.(iceberg.Decimal)
		return ok && d.Scale == t.Scale()
	}
	return false
}

// partitionValues is a file's partition tuple, in the spec's field order.
type partitionValues []any

func (p partitionValues) Size() int          { return len(p) }
func (p partitionValues) Get(pos int) any    { return p[pos] }
func (p partitionValues) Set(pos int, v any) { p[pos] = v }

// parquetCodec is the codec the table's properties ask its data files to be
// written with, zstd when they do not say.
func parquetCodec(props iceberg.Properties) (compress.Compression, error) {
	switch name := strings.ToLower(props.Get(parquetCompressionProperty, "zstd")); name {
	case "zstd":
		return compress.Codecs.Zstd, nil
	case "snappy":
		return compress.Codecs.Snappy, nil
	case "gzip":
		return compress.Codecs.Gzip, nil
	case "uncompressed", "none":
		return compress.Codecs.Uncompressed, nil
	default:
		return compress.Codecs.Uncompressed, fmt.Errorf("%w: %s %q is not supported", ErrUnsupportedTable, parquetCompressionProperty, name)
	}
}

func writeParquet(record arrow.RecordBatch, codec compress.Compression) ([]byte, error) {
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(record.Schema(), &buf,
		parquet.NewWriterProperties(parquet.WithCompression(codec), parquet.WithStats(true), parquet.WithStoreDecimalAsInteger(true)),
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	if err := writer.Write(record); err != nil {
		writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
