package putrows

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// avroLogicalTypes are the logical types PutRows reads; any other is refused,
// except on an enum, where a logical type is ignored.
var avroLogicalTypes = map[string]bool{
	"decimal": true, "uuid": true, "date": true, "time-millis": true, "time-micros": true,
	"timestamp-millis": true, "timestamp-micros": true, "timestamp-nanos": true,
	"local-timestamp-millis": true, "local-timestamp-micros": true, "local-timestamp-nanos": true,
	"map": true, "variant": true,
}

// avroReader reads the binary values of one data block. row is the row being
// read, for errors; free is what is left, for the whole file, of the array
// and map items that take no bytes (see claim).
type avroReader struct {
	buf  []byte
	pos  int
	row  int
	free *int64
	valueBudget
}

// maxFreeAvroItems bounds the array and map items of a file whose values take
// no bytes, records with no fields, which a block could otherwise claim by
// the billion in a few bytes.
const maxFreeAvroItems = 1 << 20

var errAvroTruncated = errors.New("the data block ends inside a value")

func (r *avroReader) formatError(err error) error {
	return &FormatError{Row: r.row, Reason: "invalid Avro data: " + err.Error()}
}

func (r *avroReader) schemaError(column, format string, args ...any) error {
	return &SchemaError{Row: r.row, Column: column, Reason: fmt.Sprintf(format, args...)}
}

// long reads a zig-zag varint.
func (r *avroReader) long() (int64, error) {
	var u uint64
	for shift := uint(0); shift < 64; shift += 7 {
		if r.pos >= len(r.buf) {
			return 0, r.formatError(errAvroTruncated)
		}
		b := r.buf[r.pos]
		r.pos++
		if shift == 63 && b > 1 {
			return 0, r.formatError(errors.New("a varint overflows 64 bits"))
		}
		u |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return int64(u>>1) ^ -int64(u&1), nil
		}
	}
	return 0, r.formatError(errors.New("a varint runs past 10 bytes"))
}

func (r *avroReader) int() (int32, error) {
	v, err := r.long()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, r.formatError(fmt.Errorf("int %d is out of range", v))
	}
	return int32(v), nil
}

func (r *avroReader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.buf)-r.pos {
		return nil, r.formatError(errAvroTruncated)
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b, nil
}

// bytes reads a length-prefixed byte string; the result aliases the block.
func (r *avroReader) bytes() ([]byte, error) {
	n, err := r.long()
	if err != nil {
		return nil, err
	}
	if n < 0 || n > int64(len(r.buf)-r.pos) {
		return nil, r.formatError(errAvroTruncated)
	}
	return r.take(int(n))
}

// text reads a string, which Avro, Iceberg and Parquet hold in UTF-8.
func (r *avroReader) text() (any, error) {
	b, err := r.bytes()
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(b) {
		return nil, r.formatError(errors.New("a string is not valid UTF-8"))
	}
	return string(b), nil
}

// blockCount reads the item count of the next block of an array or a map, a
// negative count being followed by the block's size in bytes.
func (r *avroReader) blockCount() (int64, error) {
	n, err := r.long()
	if err != nil || n >= 0 {
		return n, err
	}
	if n == math.MinInt64 {
		return 0, r.formatError(errors.New("a block count is out of range"))
	}
	if _, err := r.long(); err != nil {
		return 0, err
	}
	return -n, nil
}

// claim checks that the block can hold n more items of an array or a map,
// each taking at least minSize bytes; items that take no bytes come out of
// the file's allowance of them.
func (r *avroReader) claim(n int64, minSize int) error {
	if minSize > 0 {
		if n > int64(len(r.buf)-r.pos)/int64(minSize) {
			return r.formatError(fmt.Errorf("a block claims %d items, more than the data block's bytes hold", n))
		}
		return nil
	}
	if r.free == nil || n > *r.free {
		return r.formatError(fmt.Errorf("the file has more than %d array or map items that take no bytes", maxFreeAvroItems))
	}
	*r.free -= n
	return nil
}

// avroMinSize is the fewest bytes a value of ws takes. A record that holds
// itself counts nothing for its own, inner copy.
func avroMinSize(ws *avroSchema, visiting map[*avroSchema]bool) int {
	switch ws.kind {
	case avroNull:
		return 0
	case avroFloat:
		return 4
	case avroDouble:
		return 8
	case avroFixed:
		return ws.size
	case avroRecord:
		if visiting[ws] {
			return 0
		}
		visiting[ws] = true
		defer delete(visiting, ws)
		n := 0
		for _, f := range ws.fields {
			n = min(n+avroMinSize(f.typ, visiting), 1<<30)
		}
		return n
	}
	return 1 // a boolean, a varint, a length, a block count or a branch
}

// atItem renames, in a *SchemaError a value read for column reported, the
// column to the item of it the value was, its name built only then.
func atItem(err error, column string, item func() string) error {
	var se *SchemaError
	if errors.As(err, &se) && se.Column == column {
		se.Column = item()
	}
	return err
}

// keyText is a map key as an error quotes it.
func keyText(k any) string {
	return quoteValue(fmt.Sprint(k))
}

// trimSignExtension drops the leading bytes of a big-endian two's
// complement number that only extend its sign.
func trimSignExtension(b []byte) []byte {
	for len(b) > 1 && (b[0] == 0 && b[1]&0x80 == 0 || b[0] == 0xff && b[1]&0x80 != 0) {
		b = b[1:]
	}
	return b
}

// avroDecoder reads the binary value of one writer schema as the value of an
// Iceberg column, in the Go form the converters append (see converter).
type avroDecoder interface {
	decode(r *avroReader, column string) (any, error)
}

type avroFunc func(r *avroReader, column string) (any, error)

func (f avroFunc) decode(r *avroReader, column string) (any, error) { return f(r, column) }

// avroRecordDecoder reads a record into the values of a struct's fields by
// position: the writer's fields in order, the struct's other fields from
// their defaults.
type avroRecordDecoder struct {
	fields   []avroFieldDecoder
	defaults []any // by struct position, for the fields the writer leaves out
}

type avroFieldDecoder struct {
	index  int // the struct field it fills
	column string
	dec    avroDecoder
}

func (d *avroRecordDecoder) decode(r *avroReader, _ string) (any, error) {
	if err := r.hold(r.row, len(d.defaults)); err != nil {
		return nil, err
	}
	values := make([]any, len(d.defaults))
	copy(values, d.defaults)
	for _, f := range d.fields {
		v, err := f.dec.decode(r, f.column)
		if err != nil {
			return nil, err
		}
		values[f.index] = v
	}
	return values, nil
}

// compileAvroRecord matches the fields of a writer record to the fields of a
// struct: by field-id, else by iceberg-field-name, else by name. A field that
// matches no column is refused; a column no field fills takes its
// write-default, or null, and a required one with neither refuses the file.
// A record inside a map key (inKey) has a field for every field of its
// struct, an optional one too, as a key takes no defaults.
func compileAvroRecord(ws *avroSchema, target *structConv, path string, depth int, inKey bool) (*avroRecordDecoder, error) {
	if depth > maxFieldDepth {
		return nil, fmt.Errorf("column %s is nested deeper than %d levels", path, maxFieldDepth)
	}
	join := func(name string) string {
		if path == "" {
			return name
		}
		return path + "." + name
	}
	d := &avroRecordDecoder{defaults: make([]any, len(target.fields))}
	filled := make([]bool, len(target.fields))
	for _, wf := range ws.fields {
		index := -1
		switch {
		case wf.fieldID != nil:
			for i, f := range target.fields {
				if f.nested.ID == *wf.fieldID {
					index = i
				}
			}
		case wf.icebergName != "":
			index = byName(target, wf.icebergName)
		default:
			index = byName(target, wf.name)
		}
		if index < 0 {
			return nil, fmt.Errorf("field %s of the writer schema matches no column", join(wf.name))
		}
		f := target.fields[index]
		column := join(f.nested.Name)
		if filled[index] {
			return nil, fmt.Errorf("column %s is matched by more than one field of the writer schema", column)
		}
		filled[index] = true
		dec, err := compileAvroValue(wf.typ, f.nested.Type, f.conv, f.nested.Required, column, depth+1, inKey)
		if err != nil {
			return nil, err
		}
		d.fields = append(d.fields, avroFieldDecoder{index: index, column: column, dec: dec})
	}
	for i, f := range target.fields {
		switch {
		case filled[i]:
		case inKey:
			return nil, fmt.Errorf("column %s is a field of a map key, which the writer schema must give every field of its struct, and it leaves this one out", join(f.nested.Name))
		case f.hasDefault:
			d.defaults[i] = f.def
		case f.nested.Required:
			return nil, fmt.Errorf("column %s is required and the writer schema leaves it out", join(f.nested.Name))
		}
	}
	return d, nil
}

func byName(target *structConv, name string) int {
	if i, ok := target.byName[name]; ok {
		return i
	}
	return -1
}

// compileAvroValue is the decoder of the values of writer schema ws for a
// column of type t, whose converter is conv.
func compileAvroValue(ws *avroSchema, t iceberg.Type, conv converter, required bool, column string, depth int, inKey bool) (avroDecoder, error) {
	if ws.kind == avroUnion {
		return compileAvroUnion(ws, t, conv, required, column, depth, inKey)
	}
	if ws.logical != "" && ws.kind != avroEnum && !avroLogicalTypes[ws.logical] {
		return nil, fmt.Errorf("column %s: the writer schema has logical type %q, which PutRows does not take", column, ws.logical)
	}
	mismatch := func() error {
		return fmt.Errorf("column %s has type %s, which PutRows does not fill from Avro %s", column, t, ws)
	}
	plain := ws.logical == "" // on an enum the logical type does not count
	switch t := t.(type) {
	case iceberg.BooleanType:
		if ws.kind == avroBoolean && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.take(1)
				if err != nil {
					return nil, err
				}
				if b[0] > 1 {
					return nil, r.formatError(fmt.Errorf("boolean byte %d", b[0]))
				}
				return b[0] == 1, nil
			}), nil
		}
	case iceberg.Int32Type:
		if ws.kind == avroInt && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) { return r.int() }), nil
		}
	case iceberg.Int64Type:
		if ws.kind == avroInt && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				v, err := r.int()
				return int64(v), err
			}), nil
		}
		if ws.kind == avroLong && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) { return r.long() }), nil
		}
	case iceberg.Float32Type:
		if ws.kind == avroFloat && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.take(4)
				if err != nil {
					return nil, err
				}
				return math.Float32frombits(binary.LittleEndian.Uint32(b)), nil
			}), nil
		}
	case iceberg.Float64Type:
		if ws.kind == avroFloat && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.take(4)
				if err != nil {
					return nil, err
				}
				return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), nil
			}), nil
		}
		if ws.kind == avroDouble && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.take(8)
				if err != nil {
					return nil, err
				}
				return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
			}), nil
		}
	case iceberg.DecimalType:
		if ws.logical == "decimal" && (ws.kind == avroBytes || ws.kind == avroFixed) {
			return compileAvroDecimal(ws, t, column)
		}
	case iceberg.DateType:
		if ws.kind == avroInt && ws.logical == "date" {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				v, err := r.int()
				return arrow.Date32(v), err
			}), nil
		}
	case iceberg.TimeType:
		switch {
		case ws.kind == avroInt && ws.logical == "time-millis":
			return avroTime(func(r *avroReader) (int64, error) {
				v, err := r.int()
				return int64(v) * 1000, err
			}), nil
		case ws.kind == avroLong && ws.logical == "time-micros":
			return avroTime(func(r *avroReader) (int64, error) { return r.long() }), nil
		}
	case iceberg.TimestampType, iceberg.TimestampTzType, iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		return compileAvroTimestamp(ws, t, column, mismatch)
	case iceberg.UnknownType:
		if ws.kind == avroNull {
			return avroFunc(func(*avroReader, string) (any, error) { return nil, nil }), nil
		}
	case iceberg.VariantType:
		return compileAvroVariant(ws, column, mismatch)
	case iceberg.GeometryType, iceberg.GeographyType:
		if ws.kind == avroBytes && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.bytes()
				return append([]byte{}, b...), err
			}), nil
		}
	case iceberg.StringType:
		if ws.kind == avroString && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) { return r.text() }), nil
		}
		if ws.kind == avroEnum {
			symbols := ws.symbols
			return avroFunc(func(r *avroReader, column string) (any, error) {
				i, err := r.int()
				if err != nil {
					return nil, err
				}
				if i < 0 || int(i) >= len(symbols) {
					return nil, r.formatError(fmt.Errorf("enum index %d of %d symbols", i, len(symbols)))
				}
				return symbols[i], nil
			}), nil
		}
	case iceberg.UUIDType:
		if ws.logical == "uuid" {
			return compileAvroUUID(ws, column, mismatch)
		}
	case iceberg.BinaryType:
		if ws.kind == avroBytes && plain {
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.bytes()
				return append([]byte{}, b...), err
			}), nil
		}
	case iceberg.FixedType:
		if ws.kind == avroFixed && ws.size == t.Len() && (plain || ws.logical == "uuid" && t.Len() == 16) {
			size := ws.size
			return avroFunc(func(r *avroReader, _ string) (any, error) {
				b, err := r.take(size)
				return append([]byte{}, b...), err
			}), nil
		}
	case *iceberg.StructType:
		if ws.kind == avroRecord && plain {
			sc, ok := conv.(*structConv)
			if !ok {
				return nil, mismatch()
			}
			return compileAvroRecord(ws, sc, column, depth, inKey)
		}
	case *iceberg.ListType:
		if ws.kind == avroArray && plain {
			lc := conv.(*listConv)
			items, err := compileAvroValue(ws.items, t.Element, lc.element, t.ElementRequired, column+".element", depth+1, inKey)
			if err != nil {
				return nil, err
			}
			itemSize := avroMinSize(ws.items, map[*avroSchema]bool{})
			return avroFunc(func(r *avroReader, column string) (any, error) {
				var values []any
				for {
					n, err := r.blockCount()
					if err != nil {
						return nil, err
					}
					if n == 0 {
						return values, nil
					}
					if err := r.claim(n, itemSize); err != nil {
						return nil, err
					}
					if err := r.hold(r.row, int(n)); err != nil {
						return nil, err
					}
					for ; n > 0; n-- {
						v, err := items.decode(r, column)
						if err != nil {
							return nil, atItem(err, column, func() string { return column + "[" + strconv.Itoa(len(values)) + "]" })
						}
						values = append(values, v)
					}
				}
			}), nil
		}
	case *iceberg.MapType:
		return compileAvroMap(ws, t, conv.(*mapConv), column, depth, inKey, mismatch)
	}
	return nil, mismatch()
}

// compileAvroUnion takes a union of "null", as that string, and one other
// type, in either order.
func compileAvroUnion(ws *avroSchema, t iceberg.Type, conv converter, required bool, column string, depth int, inKey bool) (avroDecoder, error) {
	nullIndex, valueIndex := -1, -1
	for i, b := range ws.branches {
		switch {
		case b.kind == avroNull && b.nullString:
			nullIndex = i
		case b.kind != avroNull && b.kind != avroUnion:
			valueIndex = i
		}
	}
	if len(ws.branches) != 2 || nullIndex < 0 || valueIndex < 0 {
		return nil, fmt.Errorf(`column %s: the writer schema has a union other than "null" and one type, with "null" written as that string`, column)
	}
	inner, err := compileAvroValue(ws.branches[valueIndex], t, conv, required, column, depth, inKey)
	if err != nil {
		return nil, err
	}
	return avroFunc(func(r *avroReader, column string) (any, error) {
		branch, err := r.long()
		if err != nil {
			return nil, err
		}
		switch branch {
		case int64(nullIndex):
			if required {
				return nil, r.schemaError(column, "the column is required and the row sets it to null")
			}
			return nil, nil
		case int64(valueIndex):
			return inner.decode(r, column)
		}
		return nil, r.formatError(fmt.Errorf("union branch %d of 2", branch))
	}), nil
}

// avroTime reads a time of day in microseconds.
func avroTime(read func(r *avroReader) (int64, error)) avroDecoder {
	return avroFunc(func(r *avroReader, column string) (any, error) {
		us, err := read(r)
		if err != nil {
			return nil, err
		}
		if us < 0 || us >= 86_400_000_000 {
			return nil, r.schemaError(column, "%d microseconds is not a time of day", us)
		}
		return arrow.Time64(us), nil
	})
}

// compileAvroTimestamp reads an instant into a column with a time zone and a
// zone-less value into one without, converting milliseconds to the column's
// microseconds; nanoseconds would lose precision and are refused.
func compileAvroTimestamp(ws *avroSchema, t iceberg.Type, column string, mismatch func() error) (avroDecoder, error) {
	if ws.kind != avroLong {
		return nil, mismatch()
	}
	unit, instant := "", true
	switch ws.logical {
	case "timestamp-millis", "timestamp-micros", "timestamp-nanos":
		unit = strings.TrimPrefix(ws.logical, "timestamp-")
		instant = ws.adjustToUTC == nil || *ws.adjustToUTC
	case "local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		unit, instant = strings.TrimPrefix(ws.logical, "local-timestamp-"), false
	default:
		return nil, mismatch()
	}
	var zoned, nanos bool
	switch t.(type) {
	case iceberg.TimestampTzType:
		zoned = true
	case iceberg.TimestampNsType:
		nanos = true
	case iceberg.TimestampTzNsType:
		zoned, nanos = true, true
	}
	switch {
	case unit == "nanos" && !nanos:
		return nil, fmt.Errorf("column %s holds microseconds, and nanosecond values would lose precision", column)
	case instant && !zoned:
		return nil, fmt.Errorf("column %s has no time zone, and the writer schema has an instant (%s): use a zone-less timestamp", column, ws)
	case !instant && zoned:
		return nil, fmt.Errorf("column %s has a time zone, and the writer schema has a zone-less timestamp (%s): use an instant", column, ws)
	}
	// the factor from the writer's unit to the column's
	factor, columnUnit := int64(1), "microseconds"
	switch {
	case nanos && unit == "millis":
		factor = 1_000_000
	case nanos && unit == "micros", !nanos && unit == "millis":
		factor = 1000
	}
	if nanos {
		columnUnit = "nanoseconds, 1677-09-21 to 2262-04-11"
	}
	return avroFunc(func(r *avroReader, column string) (any, error) {
		v, err := r.long()
		if err != nil {
			return nil, err
		}
		if factor > 1 {
			if v > math.MaxInt64/factor || v < math.MinInt64/factor {
				return nil, r.schemaError(column, "%d %s is out of the range of %s", v, unit, columnUnit)
			}
			v *= factor
		}
		return arrow.Timestamp(v), nil
	}), nil
}

// compileAvroDecimal reads a decimal whose scale is at most the column's and
// whose integer digits fit the column's, rescaled to the column's scale.
func compileAvroDecimal(ws *avroSchema, t iceberg.DecimalType, column string) (avroDecoder, error) {
	if ws.scale > t.Scale() || ws.precision-ws.scale > t.Precision()-t.Scale() {
		return nil, fmt.Errorf("column %s is %s, which does not hold every Avro decimal(%d, %d) without loss", column, t, ws.precision, ws.scale)
	}
	factor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(t.Scale()-ws.scale)), nil)
	bound := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(t.Precision())), nil) // the first value too long
	fixed, size := ws.kind == avroFixed, ws.size
	return avroFunc(func(r *avroReader, column string) (any, error) {
		var b []byte
		var err error
		if fixed {
			b, err = r.take(size)
		} else {
			b, err = r.bytes()
		}
		if err != nil {
			return nil, err
		}
		// a decimal of at most 38 digits is below 2^127: 16 bytes of two's
		// complement once the bytes that only extend its sign are dropped
		b = trimSignExtension(b)
		if len(b) > 16 {
			return nil, r.schemaError(column, "the value has more digits than %s holds", t)
		}
		n := new(big.Int).SetBytes(b)
		if len(b) > 0 && b[0]&0x80 != 0 { // two's complement
			n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(b))*8))
		}
		n.Mul(n, factor)
		if n.CmpAbs(bound) >= 0 {
			return nil, r.schemaError(column, "the value has more digits than %s holds", t)
		}
		return decimal128.FromBigInt(n), nil
	}), nil
}

// compileAvroUUID reads a uuid from a fixed(16) or a hyphenated string.
func compileAvroUUID(ws *avroSchema, column string, mismatch func() error) (avroDecoder, error) {
	switch {
	case ws.kind == avroFixed && ws.size == 16:
		return avroFunc(func(r *avroReader, _ string) (any, error) {
			b, err := r.take(16)
			if err != nil {
				return nil, err
			}
			return uuid.UUID(b), nil
		}), nil
	case ws.kind == avroString:
		return avroFunc(func(r *avroReader, column string) (any, error) {
			b, err := r.bytes()
			if err != nil {
				return nil, err
			}
			u, err := parseUUID(string(b))
			if err != nil {
				return nil, r.schemaError(column, "%v", err)
			}
			return u, nil
		}), nil
	}
	return nil, mismatch()
}

// compileAvroMap reads a map: an Avro map for string keys, or for keys of any
// type, a struct, a list or a map too, an array of records, with
// "logicalType": "map", whose first field is the key and second the value.
// Keys cannot be null, and two keys of the same value are refused, a map
// key's entries compared in any order (comparableKey).
func compileAvroMap(ws *avroSchema, t *iceberg.MapType, mc *mapConv, column string, depth int, inKey bool, mismatch func() error) (avroDecoder, error) {
	value, err := compileAvroValue(mapValuesOf(ws), t.ValueType, mc.value, t.ValueRequired, column+".value", depth+1, inKey)
	if ws.kind == avroMap && ws.logical == "" {
		if _, ok := t.KeyType.(iceberg.StringType); !ok {
			return nil, fmt.Errorf("column %s has %s keys, which an Avro map's string keys are not: use an array of key-value records with \"logicalType\": \"map\"", column, t.KeyType)
		}
		if err != nil {
			return nil, err
		}
		return avroMapDecoder(nil, value, 1+avroMinSize(ws.values, map[*avroSchema]bool{}), false), nil
	}
	if ws.kind != avroArray || ws.logical != "map" {
		return nil, mismatch()
	}
	entry := ws.items
	if entry.kind != avroRecord || len(entry.fields) != 2 || entry.logical != "" {
		return nil, fmt.Errorf("column %s: the items of a map array are records of two fields, the key and the value, with no logical type", column)
	}
	if entry.fields[0].typ.kind == avroUnion {
		return nil, fmt.Errorf("column %s: map keys cannot be nullable", column)
	}
	key, err2 := compileAvroValue(entry.fields[0].typ, t.KeyType, mc.key, true, column+".key", depth+1, true)
	if err2 != nil {
		return nil, err2
	}
	if err != nil {
		return nil, err
	}
	return avroMapDecoder(key, value, avroMinSize(entry, map[*avroSchema]bool{}), mc.geoKey), nil
}

func mapValuesOf(ws *avroSchema) *avroSchema {
	if ws.kind == avroMap {
		return ws.values
	}
	if ws.kind == avroArray && ws.items != nil && ws.items.kind == avroRecord && len(ws.items.fields) == 2 {
		return ws.items.fields[1].typ
	}
	return &avroSchema{kind: avroNull}
}

// avroMapDecoder reads map blocks, whose entries take at least entrySize
// bytes; a nil key decoder reads Avro map keys, the strings that start each
// entry.
func avroMapDecoder(key, value avroDecoder, entrySize int, geoKey bool) avroDecoder {
	return avroFunc(func(r *avroReader, column string) (any, error) {
		var mv mapValue
		seen := map[any]bool{}
		for {
			n, err := r.blockCount()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				return mv, nil
			}
			if geoKey {
				return nil, r.schemaError(column, errGeoKeyedMap)
			}
			if err := r.claim(n, entrySize); err != nil {
				return nil, err
			}
			if err := r.hold(r.row, 2*int(n)); err != nil {
				return nil, err
			}
			for ; n > 0; n-- {
				var k any
				if key == nil {
					if k, err = r.text(); err != nil {
						return nil, err
					}
				} else if k, err = key.decode(r, column); err != nil {
					return nil, atItem(err, column, func() string { return column + ".key" })
				}
				canonical := comparableKey(k)
				if seen[canonical] {
					return nil, r.schemaError(column, "key %s repeats a key of the same value", keyText(k))
				}
				seen[canonical] = true
				v, err := value.decode(r, column)
				if err != nil {
					return nil, atItem(err, column, func() string { return column + "[" + keyText(k) + "]" })
				}
				mv.keys, mv.values = append(mv.keys, k), append(mv.values, v)
			}
		}
	})
}

// compileAvroVariant reads a variant from a record of two bytes fields,
// metadata and value, neither with a logical type: the unshredded Parquet
// variant encoding. The record may carry "logicalType": "variant".
func compileAvroVariant(ws *avroSchema, column string, mismatch func() error) (avroDecoder, error) {
	if ws.kind != avroRecord || ws.logical != "" && ws.logical != "variant" {
		return nil, mismatch()
	}
	metadataAt, valueAt := -1, -1
	for i, f := range ws.fields {
		if f.typ.kind != avroBytes || f.typ.logical != "" {
			return nil, fmt.Errorf("column %s: the fields of a variant record are bytes with no logical type, and %s is %s", column, f.name, f.typ)
		}
		switch f.name {
		case "metadata":
			metadataAt = i
		case "value":
			valueAt = i
		}
	}
	if len(ws.fields) != 2 || metadataAt < 0 || valueAt < 0 {
		return nil, fmt.Errorf("column %s: a variant record has two bytes fields, metadata and value", column)
	}
	return avroFunc(func(r *avroReader, column string) (any, error) {
		var parts [2][]byte
		for i := range parts {
			b, err := r.bytes()
			if err != nil {
				return nil, err
			}
			parts[i] = b
		}
		v, err := newVariant(parts[metadataAt], parts[valueAt])
		if err != nil {
			return nil, r.schemaError(column, "%v", err)
		}
		return v, nil
	}), nil
}
