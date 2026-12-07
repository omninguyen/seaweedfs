// Package putrows reads the JSON rows of a PutRows request against an Iceberg
// table's schema and partition spec, the way AWS defines the payload, into
// Arrow records of the table's columns, one per partition.
package putrows

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// FormatError is a payload that is not rows of JSON objects as PutRows takes
// them: its framing, encoding or JSON syntax. Row is 0 when the error is not
// in one row.
type FormatError struct {
	Row    int
	Reason string
}

func (e *FormatError) Error() string {
	if e.Row == 0 {
		return e.Reason
	}
	return fmt.Sprintf("row %d: %s", e.Row, e.Reason)
}

// SchemaError is a row that is valid JSON or Avro but does not fit the
// table's schema: an unknown column, a value of the wrong type, a required
// column left out or null. Row is 0 for an Avro file's writer schema that
// does not fit, which refuses every row.
type SchemaError struct {
	Row    int
	Column string
	Reason string
}

func (e *SchemaError) Error() string {
	switch {
	case e.Row == 0 && e.Column == "": // the payload's own schema, an Avro file's
		return e.Reason
	case e.Row == 0:
		return fmt.Sprintf("column %s: %s", e.Column, e.Reason)
	}
	return fmt.Sprintf("row %d, column %s: %s", e.Row, e.Column, e.Reason)
}

// LimitError is a payload beyond a limit the caller set.
type LimitError struct{ Reason string }

func (e *LimitError) Error() string { return e.Reason }

// Limits bound what one payload may hold; 0 is no limit.
type Limits struct {
	MaxRows       int
	MaxPartitions int   // distinct partitions the rows fall in
	MaxBytes      int64 // the data decoded from the rows: the records' buffers

	// Grow, when set, is told each size the records reach past Charged, the
	// size the caller already holds memory for, a step of GrowStep ahead
	// and at most MaxBytes: few bytes of payload can fill many columns. Its
	// error, a refusal to hold more, stops the read and comes back as it is.
	Charged int64
	Grow    func(size int64) error
}

// GrowStep is how far ahead of the records Limits.Grow is asked to hold.
const GrowStep = 4 << 20

// Batch is the rows of one partition, in the order the payload holds them.
// Partition has the values of the partition spec's fields by field id, nil
// for a null, as s3tables.WriteDataFile takes them.
type Batch struct {
	Partition map[int]any
	Record    arrow.RecordBatch
}

// Validator reads PutRows payloads for one schema and partition spec. It holds
// no state between payloads and may be shared.
type Validator struct {
	root        *structConv
	arrowSchema *arrow.Schema
	partition   []partitionSource
}

// partitionSource is how a partition field gets its value from a row.
type partitionSource struct {
	fieldID   int
	path      []int // field positions from the row down to the source column
	conv      primitive
	transform iceberg.Transform
}

// NewValidator compiles the reading of rows for schema and spec. It refuses a
// table PutRows cannot write: a column of a type it does not write yet, a map
// keyed by a type no value of can be written, a write-default it cannot read,
// or a partition field it cannot compute.
func NewValidator(schema *iceberg.Schema, spec iceberg.PartitionSpec) (*Validator, error) {
	if schema == nil || schema.NumFields() == 0 {
		return nil, errors.New("rows need a schema with columns")
	}
	root, err := compileStruct(schema.Fields(), 0, "")
	if err != nil {
		return nil, err
	}
	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		return nil, err
	}
	v := &Validator{root: root, arrowSchema: arrowSchema}
	for _, f := range spec.Fields() {
		source, err := compilePartitionSource(schema, root, f)
		if err != nil {
			return nil, err
		}
		v.partition = append(v.partition, source)
	}
	return v, nil
}

func compilePartitionSource(schema *iceberg.Schema, root *structConv, f iceberg.PartitionField) (partitionSource, error) {
	switch transform := f.Transform.(type) {
	case nil:
		return partitionSource{}, fmt.Errorf("partition field %s has no transform", f.Name)
	case iceberg.VoidTransform:
		// always null, and the source of a field partition evolution voided
		// may have been dropped from the schema since
		return partitionSource{fieldID: f.FieldID, transform: transform}, nil
	case iceberg.BucketTransform:
		if transform.NumBuckets <= 0 {
			return partitionSource{}, fmt.Errorf("partition field %s has %s, which has no bucket to put a row in", f.Name, transform)
		}
	case iceberg.TruncateTransform:
		if transform.Width <= 0 {
			return partitionSource{}, fmt.Errorf("partition field %s has %s, which truncates to no width", f.Name, transform)
		}
	}
	if len(f.SourceIDs) > 1 {
		return partitionSource{}, fmt.Errorf("partition field %s has %d source columns, which PutRows does not write", f.Name, len(f.SourceIDs))
	}
	if _, ok := f.Transform.(iceberg.UnknownTransform); ok {
		return partitionSource{}, fmt.Errorf("partition field %s has transform %s, which PutRows does not know", f.Name, f.Transform)
	}
	sourceType, ok := schema.FindTypeByID(f.SourceID())
	if !ok {
		return partitionSource{}, fmt.Errorf("partition field %s has no source column", f.Name)
	}
	if !f.Transform.CanTransform(sourceType) {
		return partitionSource{}, fmt.Errorf("partition field %s cannot apply %s to a column of type %s", f.Name, f.Transform, sourceType)
	}
	if _, ok := f.Transform.(iceberg.IdentityTransform); ok {
		switch sourceType.(type) {
		case iceberg.Float32Type, iceberg.Float64Type:
			return partitionSource{}, fmt.Errorf("partition field %s is an identity of a floating-point column, which PutRows does not write", f.Name)
		}
	}
	source := partitionSource{fieldID: f.FieldID, transform: f.Transform}
	conv := converter(root)
	for fields := schema.Fields(); ; {
		i := indexOfField(fields, f.SourceID())
		if i < 0 {
			return partitionSource{}, fmt.Errorf("partition field %s takes a column inside a list or map", f.Name)
		}
		source.path = append(source.path, i)
		conv = conv.(*structConv).fields[i].conv
		if fields[i].ID == f.SourceID() {
			break
		}
		fields = fields[i].Type.(*iceberg.StructType).FieldList
	}
	p, ok := conv.(primitive)
	if !ok {
		return partitionSource{}, fmt.Errorf("partition field %s takes a column of nested type %s", f.Name, sourceType)
	}
	source.conv = p
	return source, nil
}

// indexOfField is the position of the field among fields that is the column
// id or the struct holding it, -1 if neither is.
func indexOfField(fields []iceberg.NestedField, id int) int {
	for i, f := range fields {
		if f.ID == id {
			return i
		}
		if st, ok := f.Type.(*iceberg.StructType); ok && indexOfField(st.FieldList, id) >= 0 {
			return i
		}
	}
	return -1
}

// Read reads every row of body and returns them as Arrow records of the
// table's columns, one per partition, in the order the payload first reaches
// each partition. The whole payload is read or none of it: a payload at fault
// gets a *FormatError, *SchemaError or *LimitError naming the first row at
// fault, an error reading body comes back as it is, and either way no records
// are returned. The caller releases the records. A row is read whole, so the
// caller bounds body, as an HTTP handler bounds a request's.
func (v *Validator) Read(body io.Reader, mem memory.Allocator, limits Limits) ([]Batch, error) {
	return v.collect(mem, limits, func(add func(row int, values []any) error) error {
		return eachRow(body, func(row int, line []byte) error {
			values, err := v.decodeRow(row, line)
			if err != nil {
				return err
			}
			return add(row, values)
		})
	})
}

// collect gathers the rows rows hands it, the values of the table's columns
// by position, into a record per partition, under limits.
func (v *Validator) collect(mem memory.Allocator, limits Limits, rows func(add func(row int, values []any) error) error) ([]Batch, error) {
	if mem == nil {
		mem = memory.DefaultAllocator
	}
	type pending struct {
		partition map[int]any
		builder   *array.RecordBuilder
	}
	var batches []*pending
	byKey := map[string]*pending{}
	// the bits the rows add to the records at least, to stop rows whose
	// records outgrow MaxBytes, or what the caller holds memory for, before
	// they are all held: a few bytes of payload can fill many columns with
	// nulls or defaults
	var bits int64
	charged := limits.Charged
	release := func() {
		for _, b := range batches {
			b.builder.Release()
		}
	}

	err := rows(func(row int, values []any) error {
		if limits.MaxRows > 0 && row > limits.MaxRows {
			return &LimitError{Reason: fmt.Sprintf("the payload has more than %d rows", limits.MaxRows)}
		}
		if limits.MaxBytes > 0 || limits.Grow != nil {
			bits += valueBits(v.root, values)
		}
		if limits.MaxBytes > 0 && bits/8 > limits.MaxBytes {
			return &LimitError{Reason: fmt.Sprintf("the data decoded from the payload is larger than %d bytes", limits.MaxBytes)}
		}
		if limits.Grow != nil && bits/8 > charged {
			next := bits/8 + GrowStep
			if limits.MaxBytes > 0 {
				next = min(next, limits.MaxBytes)
			}
			if err := limits.Grow(next); err != nil {
				return err
			}
			charged = next
		}
		partition, key := v.partitionOf(values)
		b := byKey[key]
		if b == nil {
			if limits.MaxPartitions > 0 && len(batches) == limits.MaxPartitions {
				return &LimitError{Reason: fmt.Sprintf("row %d: the rows fall in more than %d partitions", row, limits.MaxPartitions)}
			}
			b = &pending{partition: partition, builder: array.NewRecordBuilder(mem, v.arrowSchema)}
			batches = append(batches, b)
			byKey[key] = b
		}
		for i, value := range values {
			appendValue(v.root.fields[i].conv, b.builder.Field(i), value)
		}
		return nil
	})
	if err != nil {
		release()
		return nil, err
	}
	out := make([]Batch, len(batches))
	var size int64
	for i, b := range batches {
		out[i] = Batch{Partition: b.partition, Record: b.builder.NewRecordBatch()}
		b.builder.Release()
		size += recordSize(out[i].Record)
	}
	if limits.MaxBytes > 0 && size > limits.MaxBytes {
		for _, b := range out {
			b.Record.Release()
		}
		return nil, &LimitError{Reason: fmt.Sprintf("the data decoded from the payload is larger than %d bytes", limits.MaxBytes)}
	}
	return out, nil
}

// valueBits is at least the bits appending v with conv adds to the Arrow
// buffers, recordSize's measure: the type's width, the offset and data of a
// string, a binary, a list or a map, and every field of a struct, a null
// one's included, as Arrow fills a null struct's fields with nulls. Validity
// bits, which a column without nulls may not keep, are left out.
func valueBits(conv converter, v any) int64 {
	switch c := conv.(type) {
	case *structConv:
		values, _ := v.([]any)
		var bits int64
		for i, f := range c.fields {
			var fv any
			if i < len(values) {
				fv = values[i]
			}
			bits += valueBits(f.conv, fv)
		}
		return bits
	case *listConv:
		bits := int64(32)
		items, _ := v.([]any)
		for _, item := range items {
			bits += valueBits(c.element, item)
		}
		return bits
	case *mapConv:
		bits := int64(32)
		mv, _ := v.(mapValue)
		for i := range mv.keys {
			bits += valueBits(c.key, mv.keys[i]) + valueBits(c.value, mv.values[i])
		}
		return bits
	case boolConv:
		return 1
	case intConv:
		return int64(c.bits)
	case floatConv:
		return int64(c.bits)
	case dateConv:
		return 32
	case timeConv, timestampConv, timestampNsConv:
		return 64
	case variantConv:
		v, _ := v.(variant.Value)
		return 64 + 8*int64(len(v.Metadata().Bytes())+len(v.Bytes()))
	case geoConv:
		b, _ := v.([]byte)
		return 32 + 8*int64(len(b))
	case decimalConv, uuidConv:
		return 128
	case stringConv:
		s, _ := v.(string)
		return 32 + 8*int64(len(s))
	case bytesConv:
		if c.length >= 0 {
			return 8 * int64(c.length)
		}
		b, _ := v.([]byte)
		return 32 + 8*int64(len(b))
	}
	return 0
}

// recordSize is the bytes the buffers of rec hold.
func recordSize(rec arrow.RecordBatch) int64 {
	var size int64
	for _, col := range rec.Columns() {
		size += dataSize(col.Data())
	}
	return size
}

func dataSize(d arrow.ArrayData) int64 {
	var size int64
	for _, buf := range d.Buffers() {
		if buf != nil {
			size += int64(buf.Len())
		}
	}
	for _, child := range d.Children() {
		size += dataSize(child)
	}
	return size
}

// decodeRow reads one row, a JSON object, into the values of the table's
// columns by position.
func (v *Validator) decodeRow(row int, line []byte) ([]any, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	r := &rowReader{dec: dec, row: row}
	tok, err := r.token()
	if err != nil {
		return nil, err
	}
	values, err := v.root.decode(r, tok, "")
	if err != nil {
		return nil, err
	}
	switch _, err := dec.Token(); {
	case errors.Is(err, io.EOF):
	case err != nil:
		return nil, &FormatError{Row: row, Reason: "invalid JSON after the row's object: " + err.Error()}
	default:
		return nil, &FormatError{Row: row, Reason: "the row holds more than one JSON value"}
	}
	return values.([]any), nil
}

// partitionOf is the partition a row falls in, by partition field id, and a
// key that is the same for two rows exactly when their partitions are.
func (v *Validator) partitionOf(values []any) (map[int]any, string) {
	if len(v.partition) == 0 {
		return map[int]any{}, ""
	}
	partition := make(map[int]any, len(v.partition))
	var key strings.Builder
	for _, source := range v.partition {
		var value any // a void field's stays null
		if source.conv != nil {
			if src := sourceValue(values, source.path); src != nil {
				if out := source.transform.Apply(iceberg.Optional[iceberg.Literal]{Val: source.conv.literal(src), Valid: true}); out.Valid {
					value = out.Val.Any()
				}
			}
		}
		if b, ok := value.([]byte); ok {
			// the row's value may be a column's write-default, which every
			// row shares
			value = bytes.Clone(b)
		}
		partition[source.fieldID] = value
		writeKey(&key, value)
	}
	return partition, key.String()
}

// sourceValue follows path through the structs of a row; a null struct on
// the way makes the value null.
func sourceValue(values []any, path []int) any {
	for _, i := range path[:len(path)-1] {
		child, _ := values[i].([]any)
		if child == nil {
			return nil
		}
		values = child
	}
	return values[path[len(path)-1]]
}

// writeKey appends a partition value to a partition key, tagged with its Go
// type and length-prefixed so that no two tuples share a key.
func writeKey(key *strings.Builder, value any) {
	if value == nil {
		key.WriteString("n;")
		return
	}
	text := fmt.Sprint(value)
	if b, ok := value.([]byte); ok {
		text = string(b)
	}
	typ := fmt.Sprintf("%T", value)
	key.WriteString(strconv.Itoa(len(typ)))
	key.WriteByte(':')
	key.WriteString(typ)
	key.WriteString(strconv.Itoa(len(text)))
	key.WriteByte(':')
	key.WriteString(text)
}

// rowReader reads the tokens of one row.
type rowReader struct {
	dec *json.Decoder
	row int
	valueBudget
}

// maxRowValues bounds the values one row holds while it is read, before it
// is appended to the records and MaxBytes counts it: a few bytes of payload
// can stand for many values, a long list of booleans or structs of many
// fields, and each is a slot of 16 bytes or more until the row is appended.
const maxRowValues = 1 << 21

// valueBudget counts the values of the row being read against maxRowValues:
// a struct its fields, a list its items, a map two an entry.
type valueBudget struct{ values int }

// hold takes n values of row from the budget.
func (b *valueBudget) hold(row, n int) error {
	if b.values += n; b.values > maxRowValues {
		return &LimitError{Reason: fmt.Sprintf("row %d holds more than %d values", row, maxRowValues)}
	}
	return nil
}

// token reads the next token; malformed JSON is a *FormatError.
func (r *rowReader) token() (json.Token, error) {
	tok, err := r.dec.Token()
	if err == nil {
		return tok, nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, &FormatError{Row: r.row, Reason: "the row ends inside a JSON value"}
	}
	var syntax *json.SyntaxError
	if errors.As(err, &syntax) {
		return nil, &FormatError{Row: r.row, Reason: "invalid JSON: " + syntax.Error()}
	}
	return nil, &FormatError{Row: r.row, Reason: "invalid JSON: " + err.Error()}
}

// value reads the value of column: nil for a JSON null, which a required
// column refuses, or what conv decodes.
func (r *rowReader) value(conv converter, column string, required bool) (any, error) {
	tok, err := r.token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		if required {
			return nil, r.schemaError(column, "the column is required and the row sets it to null")
		}
		return nil, nil
	}
	return conv.decode(r, tok, column)
}

func (r *rowReader) schemaError(column, format string, args ...any) error {
	return &SchemaError{Row: r.row, Column: column, Reason: fmt.Sprintf(format, args...)}
}
