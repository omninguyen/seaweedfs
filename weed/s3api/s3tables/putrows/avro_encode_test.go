package putrows

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// avroEncoder writes the rows of a table, the values Read decodes, as Avro: a
// writer schema of the table's columns, matched to them by field-id, and the
// rows' binary values.
type avroEncoder struct {
	root  *structConv
	names int
}

func (e *avroEncoder) name() string {
	e.names++
	return fmt.Sprintf("t%d", e.names)
}

// schema is the writer schema of the table's rows.
func (e *avroEncoder) schema() string {
	b, err := json.Marshal(e.base(e.root, nil))
	if err != nil {
		panic(err)
	}
	return string(b)
}

func (e *avroEncoder) field(conv converter, t iceberg.Type, required bool) any {
	if required {
		return e.base(conv, t)
	}
	return []any{"null", e.base(conv, t)}
}

func (e *avroEncoder) base(conv converter, t iceberg.Type) any {
	switch c := conv.(type) {
	case *structConv:
		fields := []any{}
		for _, f := range c.fields {
			fields = append(fields, map[string]any{
				"name": fmt.Sprintf("f%d", f.nested.ID), "field-id": f.nested.ID,
				"type": e.field(f.conv, f.nested.Type, f.nested.Required),
			})
		}
		return map[string]any{"type": "record", "name": e.name(), "fields": fields}
	case *listConv:
		lt := t.(*iceberg.ListType)
		return map[string]any{"type": "array", "items": e.field(c.element, lt.Element, lt.ElementRequired)}
	case *mapConv:
		mt := t.(*iceberg.MapType)
		if _, ok := mt.KeyType.(iceberg.StringType); ok {
			return map[string]any{"type": "map", "values": e.field(c.value, mt.ValueType, mt.ValueRequired)}
		}
		return map[string]any{"type": "array", "logicalType": "map", "items": map[string]any{
			"type": "record", "name": e.name(), "fields": []any{
				map[string]any{"name": "key", "type": e.base(c.key, mt.KeyType)},
				map[string]any{"name": "value", "type": e.field(c.value, mt.ValueType, mt.ValueRequired)},
			}}}
	}
	switch t := t.(type) {
	case iceberg.BooleanType:
		return "boolean"
	case iceberg.Int32Type:
		return "int"
	case iceberg.Int64Type:
		return "long"
	case iceberg.Float32Type:
		return "float"
	case iceberg.Float64Type:
		return "double"
	case iceberg.DecimalType:
		return map[string]any{"type": "bytes", "logicalType": "decimal", "precision": t.Precision(), "scale": t.Scale()}
	case iceberg.DateType:
		return map[string]any{"type": "int", "logicalType": "date"}
	case iceberg.TimeType:
		return map[string]any{"type": "long", "logicalType": "time-micros"}
	case iceberg.TimestampType:
		return map[string]any{"type": "long", "logicalType": "local-timestamp-micros"}
	case iceberg.TimestampTzType:
		return map[string]any{"type": "long", "logicalType": "timestamp-micros"}
	case iceberg.StringType:
		return "string"
	case iceberg.UUIDType:
		return map[string]any{"type": "fixed", "name": e.name(), "size": 16, "logicalType": "uuid"}
	case iceberg.BinaryType:
		return "bytes"
	case iceberg.FixedType:
		return map[string]any{"type": "fixed", "name": e.name(), "size": t.Len()}
	}
	panic(fmt.Sprintf("no Avro type for %s", t))
}

// row appends the binary value of a row.
func (e *avroEncoder) row(b []byte, values []any) []byte {
	return e.value(b, e.root, nil, true, values)
}

func (e *avroEncoder) value(b []byte, conv converter, t iceberg.Type, required bool, v any) []byte {
	if !required {
		if v == nil {
			return binary.AppendVarint(b, 0)
		}
		b = binary.AppendVarint(b, 1)
	}
	switch c := conv.(type) {
	case *structConv:
		values := v.([]any)
		for i, f := range c.fields {
			b = e.value(b, f.conv, f.nested.Type, f.nested.Required, values[i])
		}
		return b
	case *listConv:
		lt := t.(*iceberg.ListType)
		items := v.([]any)
		if len(items) > 0 {
			b = binary.AppendVarint(b, int64(len(items)))
			for _, item := range items {
				b = e.value(b, c.element, lt.Element, lt.ElementRequired, item)
			}
		}
		return binary.AppendVarint(b, 0)
	case *mapConv:
		mt := t.(*iceberg.MapType)
		mv := v.(mapValue)
		if len(mv.keys) > 0 {
			b = binary.AppendVarint(b, int64(len(mv.keys)))
			for i := range mv.keys {
				b = e.value(b, c.key, mt.KeyType, true, mv.keys[i])
				b = e.value(b, c.value, mt.ValueType, mt.ValueRequired, mv.values[i])
			}
		}
		return binary.AppendVarint(b, 0)
	}
	switch v := v.(type) {
	case bool:
		if v {
			return append(b, 1)
		}
		return append(b, 0)
	case int32:
		return binary.AppendVarint(b, int64(v))
	case int64:
		return binary.AppendVarint(b, v)
	case float32:
		return binary.LittleEndian.AppendUint32(b, math.Float32bits(v))
	case float64:
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
	case decimal128.Num:
		raw := twosComplement(v.BigInt())
		return append(binary.AppendVarint(b, int64(len(raw))), raw...)
	case arrow.Date32:
		return binary.AppendVarint(b, int64(v))
	case arrow.Time64:
		return binary.AppendVarint(b, int64(v))
	case arrow.Timestamp:
		return binary.AppendVarint(b, int64(v))
	case string:
		return append(binary.AppendVarint(b, int64(len(v))), v...)
	case uuid.UUID:
		return append(b, v[:]...)
	case []byte:
		if c, ok := conv.(bytesConv); ok && c.length >= 0 {
			return append(b, v...)
		}
		return append(binary.AppendVarint(b, int64(len(v))), v...)
	}
	panic(fmt.Sprintf("no Avro value for %T", v))
}

// twosComplement is n in the fewest big-endian two's complement bytes.
func twosComplement(n *big.Int) []byte {
	if n.Sign() >= 0 {
		b := n.Bytes()
		if len(b) == 0 || b[0]&0x80 != 0 {
			b = append([]byte{0}, b...)
		}
		return b
	}
	// -n-1 holds the bits below the sign bit
	size := (new(big.Int).Not(n).BitLen() + 8) / 8
	b := new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), uint(size*8))).Bytes()
	for len(b) < size {
		b = append([]byte{0xff}, b...)
	}
	return b
}

// jsonToAvro is the rows of a JSON payload as an Avro file with codec null,
// in blocks of blockRows rows, up to size bytes of rows when size is
// positive.
func jsonToAvro(t testing.TB, v *Validator, payload string, blockRows, size int) []byte {
	t.Helper()
	e := &avroEncoder{root: v.root}
	var blocks []avroBlock
	var block []byte
	count, total := int64(0), 0
	for i, line := range strings.Split(strings.TrimSuffix(payload, "\n"), "\n") {
		values, err := v.decodeRow(i+1, []byte(line))
		if err != nil {
			t.Fatalf("row %d: %v", i+1, err)
		}
		before := len(block)
		block = e.row(block, values)
		total += len(block) - before
		if count++; count == int64(blockRows) {
			blocks, block, count = append(blocks, avroBlock{count, block}), nil, 0
		}
		if size > 0 && total >= size {
			break
		}
	}
	if count > 0 {
		blocks = append(blocks, avroBlock{count, block})
	}
	return avroFile(e.schema(), "null", blocks...)
}

// Every payload shape reads the same from Avro as from JSON.
func TestReadAvroRoundTrip(t *testing.T) {
	shapes := append([]memoryShape{}, memoryShapes...)
	shapes = append(shapes, memoryShape{name: "types", columns: avroTypesColumns})
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			v := validatorOf(t, shape.columns, shape.spec...)
			payload := string(fixture(t, "types.jsonl"))
			if shape.row != nil {
				payload = payloadOf(shape, 64<<10)
			}
			want, err := read(t, v, payload, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := readAvro(t, v, jsonToAvro(t, v, payload, 37, 0), Limits{}, AvroOptions{})
			if err != nil {
				t.Fatal(err)
			}
			sameBatches(t, got, want)
		})
	}
}

func TestTwosComplement(t *testing.T) {
	for _, tc := range []struct {
		n    int64
		want []byte
	}{
		{0, []byte{0}}, {1, []byte{1}}, {127, []byte{0x7f}}, {128, []byte{0, 0x80}},
		{-1, []byte{0xff}}, {-128, []byte{0x80}}, {-129, []byte{0xff, 0x7f}}, {-256, []byte{0xff, 0x00}},
	} {
		if got := twosComplement(big.NewInt(tc.n)); !bytes.Equal(got, tc.want) {
			t.Errorf("%d: got %x, want %x", tc.n, got, tc.want)
		}
	}
}
