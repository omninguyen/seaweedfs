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
// them, by partition field id (nil for a null).
//
// The file is compressed with zstd, carries the Iceberg field ids so engines
// resolve columns by id, and its entry holds the column statistics engines
// skip files on. It goes under the table's data directory, in the partition's
// directory as Spark names it: <location>/data/<field>=<value>/.../<uuid>.parquet.
func WriteDataFile(meta table.Metadata, partition map[int]any, record arrow.RecordBatch) (*PendingDataFile, error) {
	if record.NumRows() == 0 {
		return nil, errors.New("a data file needs at least one row")
	}
	schema := meta.CurrentSchema()
	want, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		return nil, err
	}
	if !record.Schema().Equal(want) {
		return nil, fmt.Errorf("rows do not have the columns of schema %d", schema.ID)
	}
	spec := meta.PartitionSpec()
	values, err := partitionTuple(spec, partition)
	if err != nil {
		return nil, err
	}

	data, err := writeParquet(record)
	if err != nil {
		return nil, fmt.Errorf("write parquet: %w", err)
	}
	name := uuid.NewString() + ".parquet"
	location := strings.TrimSuffix(meta.Location(), "/") + "/" + path.Join("data", spec.PartitionToPath(values, schema), name)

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

// partitionTuple orders a file's partition values as the spec's fields, the
// order PartitionToPath reads them in. Every field needs a value, and nothing
// else may be given.
func partitionTuple(spec iceberg.PartitionSpec, partition map[int]any) (partitionValues, error) {
	values := make(partitionValues, 0, spec.NumFields())
	for _, field := range spec.Fields() {
		value, ok := partition[field.FieldID]
		if !ok {
			return nil, fmt.Errorf("no value for partition field %s", field.Name)
		}
		values = append(values, value)
	}
	if len(partition) != len(values) {
		return nil, fmt.Errorf("partition has %d values, spec %d has %d fields", len(partition), spec.ID(), len(values))
	}
	return values, nil
}

// partitionValues is a file's partition tuple, in the spec's field order.
type partitionValues []any

func (p partitionValues) Size() int          { return len(p) }
func (p partitionValues) Get(pos int) any    { return p[pos] }
func (p partitionValues) Set(pos int, v any) { p[pos] = v }

func writeParquet(record arrow.RecordBatch) ([]byte, error) {
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(record.Schema(), &buf,
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithStats(true)),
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
