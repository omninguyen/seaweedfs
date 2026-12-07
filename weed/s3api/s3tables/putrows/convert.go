package putrows

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// maxFieldDepth is the deepest nesting of fields PutRows writes.
const maxFieldDepth = 32

// A converter reads the JSON values of one Iceberg type and appends them to
// the Arrow builder of that type. Values in between are Go values: the
// primitives' own (bool, int32, int64, float32, float64, decimal128.Num,
// arrow.Date32, arrow.Time64, arrow.Timestamp, string, []byte, uuid.UUID),
// []any for a struct (by field position) and a list, mapValue for a map, nil
// for a null.
type converter interface {
	// decode reads a value, not null, whose first token is tok.
	decode(r *rowReader, tok json.Token, column string) (any, error)
	append(b array.Builder, v any)
}

// primitive is a converter of a type a map key and a partition source can
// have.
type primitive interface {
	converter
	// key reads a map key, the member name of a JSON object, written in the
	// form of a string value of the type.
	key(s string) (any, error)
	literal(v any) iceberg.Literal
}

type mapValue struct{ keys, values []any }

// field is a column of a struct, the row included.
type field struct {
	nested     iceberg.NestedField
	conv       converter
	hasDefault bool
	def        any
}

func compile(t iceberg.Type, depth int, column string) (converter, error) {
	if depth > maxFieldDepth {
		return nil, fmt.Errorf("column %s is nested deeper than %d levels", column, maxFieldDepth)
	}
	switch t := t.(type) {
	case *iceberg.StructType:
		return compileStruct(t.FieldList, depth, column)
	case *iceberg.ListType:
		if containsType(t.Element, isUnknown) {
			return nil, fmt.Errorf("column %s holds unknown in a list, which PutRows does not write", column)
		}
		element, err := compile(t.Element, depth+1, column+".element")
		if err != nil {
			return nil, err
		}
		return &listConv{element: element, required: t.ElementRequired}, nil
	case *iceberg.MapType:
		if containsType(t.ValueType, isUnknown) {
			return nil, fmt.Errorf("column %s holds unknown in a map, which PutRows does not write", column)
		}
		value, err := compile(t.ValueType, depth+1, column+".value")
		if err != nil {
			return nil, err
		}
		if err := refuseUnwritableKey(t.KeyType, column+".key"); err != nil {
			return nil, err
		}
		key, err := compile(t.KeyType, depth+1, column+".key")
		if err != nil {
			return nil, err
		}
		m := &mapConv{key: key, value: value, valueRequired: t.ValueRequired, geoKey: containsType(t.KeyType, isGeo)}
		m.keyPrimitive, _ = key.(primitive)
		return m, nil
	case iceberg.UnknownType:
		return unknownConv{}, nil
	case iceberg.VariantType:
		return variantConv{}, nil
	case iceberg.GeometryType, iceberg.GeographyType:
		return geoConv{}, nil
	}
	return compilePrimitive(t, column)
}

func compileStruct(fields []iceberg.NestedField, depth int, column string) (*structConv, error) {
	s := &structConv{byName: map[string]int{}}
	for i, f := range fields {
		name := f.Name
		if column != "" {
			name = column + "." + f.Name
		}
		conv, err := compile(f.Type, depth+1, name)
		if err != nil {
			return nil, err
		}
		if _, ok := f.Type.(iceberg.UnknownType); ok && f.Required {
			return nil, fmt.Errorf("column %s has type unknown and is required, which no value can fill", name)
		}
		col := field{nested: f, conv: conv}
		if f.WriteDefault != nil {
			def, err := fieldDefault(conv, f.Type, f.WriteDefault)
			if err != nil {
				return nil, fmt.Errorf("column %s has a write-default PutRows cannot read: %w", name, err)
			}
			col.hasDefault, col.def = true, def
		}
		s.fields = append(s.fields, col)
		s.byName[f.Name] = i
	}
	return s, nil
}

// refuseUnwritableKey refuses a map key of a type, at any depth, that no
// value of can be written: variant, fixed(0) and unknown.
func refuseUnwritableKey(t iceberg.Type, column string) error {
	switch t := t.(type) {
	case iceberg.VariantType, iceberg.UnknownType:
		return fmt.Errorf("map key %s has type %s, which PutRows does not write", column, t)
	case iceberg.FixedType:
		if t.Len() == 0 {
			return fmt.Errorf("map key %s has type fixed(0), which PutRows does not write", column)
		}
	case *iceberg.StructType:
		for _, f := range t.FieldList {
			if err := refuseUnwritableKey(f.Type, column+"."+f.Name); err != nil {
				return err
			}
		}
	case *iceberg.ListType:
		return refuseUnwritableKey(t.Element, column+".element")
	case *iceberg.MapType:
		if err := refuseUnwritableKey(t.KeyType, column+".key"); err != nil {
			return err
		}
		return refuseUnwritableKey(t.ValueType, column+".value")
	}
	return nil
}

// ---------------------------------------------------------------- nested types

type structConv struct {
	fields []field
	byName map[string]int
}

func (s *structConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	if tok != json.Delim('{') {
		return nil, r.schemaError(column, "expected an object, got %s", describe(tok))
	}
	if err := r.hold(r.row, len(s.fields)); err != nil {
		return nil, err
	}
	values := make([]any, len(s.fields))
	set := make([]bool, len(s.fields))
	for r.dec.More() {
		keyTok, err := r.token()
		if err != nil {
			return nil, err
		}
		key := keyTok.(string)
		name := key
		if column != "" {
			name = column + "." + key
		}
		i, ok := s.byName[key]
		if !ok {
			return nil, r.schemaError(name, "the table has no such column")
		}
		if set[i] {
			return nil, r.schemaError(name, "the column is set more than once")
		}
		set[i] = true
		if values[i], err = r.value(s.fields[i].conv, name, s.fields[i].nested.Required); err != nil {
			return nil, err
		}
	}
	if _, err := r.token(); err != nil { // the closing brace
		return nil, err
	}
	for i, f := range s.fields {
		if set[i] {
			continue
		}
		name := f.nested.Name
		if column != "" {
			name = column + "." + name
		}
		switch {
		case f.hasDefault:
			values[i] = f.def
		case f.nested.Required:
			return nil, r.schemaError(name, "the column is required and the row leaves it out")
		}
	}
	return values, nil
}

func (s *structConv) append(b array.Builder, v any) {
	sb := b.(*array.StructBuilder)
	sb.Append(true)
	for i, child := range v.([]any) {
		appendValue(s.fields[i].conv, sb.FieldBuilder(i), child)
	}
}

type listConv struct {
	element  converter
	required bool
}

func (l *listConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	if tok != json.Delim('[') {
		return nil, r.schemaError(column, "expected an array, got %s", describe(tok))
	}
	var values []any
	for i := 0; r.dec.More(); i++ {
		if err := r.hold(r.row, 1); err != nil {
			return nil, err
		}
		v, err := r.value(l.element, fmt.Sprintf("%s[%d]", column, i), l.required)
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	if _, err := r.token(); err != nil {
		return nil, err
	}
	return values, nil
}

func (l *listConv) append(b array.Builder, v any) {
	lb := b.(*array.ListBuilder)
	lb.Append(true)
	for _, element := range v.([]any) {
		appendValue(l.element, lb.ValueBuilder(), element)
	}
}

type mapConv struct {
	key, value    converter
	keyPrimitive  primitive // nil for a struct, list or map key
	valueRequired bool
	geoKey        bool // a key that is or holds geometry or geography: only empty maps
}

func (m *mapConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	if tok != json.Delim('{') {
		return nil, r.schemaError(column, "expected an object, got %s", describe(tok))
	}
	if m.geoKey {
		if r.dec.More() {
			return nil, r.schemaError(column, errGeoKeyedMap)
		}
		if _, err := r.token(); err != nil {
			return nil, err
		}
		return mapValue{}, nil
	}
	if m.keyPrimitive == nil {
		return nil, r.schemaError(column, "PutRows does not yet write maps whose keys are structs, lists or maps in JSON")
	}
	var mv mapValue
	seen := map[any]bool{}
	for r.dec.More() {
		if err := r.hold(r.row, 2); err != nil {
			return nil, err
		}
		keyTok, err := r.token()
		if err != nil {
			return nil, err
		}
		text := keyTok.(string)
		key, err := m.keyPrimitive.key(text)
		if err != nil {
			return nil, r.schemaError(column, "key %s: %v", quoteValue(text), err)
		}
		canonical := comparableKey(key)
		if seen[canonical] {
			return nil, r.schemaError(column, "key %s repeats a key of the same value", quoteValue(text))
		}
		seen[canonical] = true
		value, err := r.value(m.value, fmt.Sprintf("%s[%s]", column, quoteValue(text)), m.valueRequired)
		if err != nil {
			return nil, err
		}
		mv.keys, mv.values = append(mv.keys, key), append(mv.values, value)
	}
	if _, err := r.token(); err != nil {
		return nil, err
	}
	return mv, nil
}

// comparableKey is a map key as a value Go compares by the key's value: the
// bytes of a binary or fixed as a string, every NaN as one value, and a
// struct, list or map key as the text of its canonical form (keyForm).
func comparableKey(key any) any {
	switch k := key.(type) {
	case []any, mapValue:
		var b strings.Builder
		writeKeyForm(&b, k)
		return compositeKey(b.String())
	case []byte:
		return string(k)
	case float32:
		if k != k {
			return nanKey{}
		}
	case float64:
		if math.IsNaN(k) {
			return nanKey{}
		}
	}
	return key
}

type nanKey struct{}

// compositeKey is the canonical form of a struct, list or map key.
type compositeKey string

// writeKeyForm writes a canonical form of a map key's value: two values
// equal as keys, as comparableKey compares primitives, have the same form.
// Every part is tagged with its kind and a nested part carries its length,
// so no two values share a form; a map's entries are in the order of their
// keys' forms, as a map has no order of its own.
func writeKeyForm(b *strings.Builder, v any) {
	nested := func(tag byte, parts []string) {
		b.WriteByte(tag)
		for _, p := range parts {
			b.WriteString(strconv.Itoa(len(p)))
			b.WriteByte(':')
			b.WriteString(p)
		}
		b.WriteByte(';')
	}
	form := func(v any) string {
		var inner strings.Builder
		writeKeyForm(&inner, v)
		return inner.String()
	}
	switch v := v.(type) {
	case nil:
		b.WriteByte('n')
	case []any: // a struct or a list
		parts := make([]string, len(v))
		for i, item := range v {
			parts[i] = form(item)
		}
		nested('[', parts)
	case mapValue:
		entries := make([][2]string, len(v.keys))
		for i := range v.keys {
			entries[i] = [2]string{form(v.keys[i]), form(v.values[i])}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i][0] < entries[j][0] })
		parts := make([]string, 0, 2*len(entries))
		for _, e := range entries {
			parts = append(parts, e[0], e[1])
		}
		nested('{', parts)
	case bool:
		if v {
			b.WriteString("B1")
		} else {
			b.WriteString("B0")
		}
	case int32:
		b.WriteByte('i')
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int64:
		b.WriteByte('l')
		b.WriteString(strconv.FormatInt(v, 10))
	case float32:
		writeFloatForm(b, 'f', float64(v))
	case float64:
		writeFloatForm(b, 'd', v)
	case decimal128.Num:
		b.WriteByte('m')
		b.WriteString(v.BigInt().String())
	case arrow.Date32:
		b.WriteByte('D')
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case arrow.Time64:
		b.WriteByte('T')
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case arrow.Timestamp:
		b.WriteByte('S')
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case string:
		nested('s', []string{v})
	case []byte:
		nested('b', []string{string(v)})
	case uuid.UUID:
		b.WriteByte('u')
		b.WriteString(hex.EncodeToString(v[:]))
	default:
		nested('?', []string{fmt.Sprintf("%T %v", v, v)})
	}
}

// writeFloatForm writes a float as its bits, every NaN as one and -0 as 0,
// as Go compares them.
func writeFloatForm(b *strings.Builder, tag byte, f float64) {
	b.WriteByte(tag)
	switch {
	case math.IsNaN(f):
		b.WriteString("NaN")
	case f == 0:
		b.WriteByte('0')
	default:
		b.WriteString(strconv.FormatUint(math.Float64bits(f), 16))
	}
}

func (m *mapConv) append(b array.Builder, v any) {
	mb := b.(*array.MapBuilder)
	mb.Append(true)
	mv := v.(mapValue)
	for i := range mv.keys {
		m.key.append(mb.KeyBuilder(), mv.keys[i])
		appendValue(m.value, mb.ItemBuilder(), mv.values[i])
	}
}

func appendValue(c converter, b array.Builder, v any) {
	if v == nil {
		b.AppendNull()
		return
	}
	c.append(b, v)
}

// ---------------------------------------------------------------- primitives

func compilePrimitive(t iceberg.Type, column string) (primitive, error) {
	switch t := t.(type) {
	case iceberg.BooleanType:
		return boolConv{}, nil
	case iceberg.Int32Type:
		return intConv{bits: 32}, nil
	case iceberg.Int64Type:
		return intConv{bits: 64}, nil
	case iceberg.Float32Type:
		return floatConv{bits: 32}, nil
	case iceberg.Float64Type:
		return floatConv{bits: 64}, nil
	case iceberg.DecimalType:
		return decimalConv{precision: t.Precision(), scale: t.Scale()}, nil
	case iceberg.DateType:
		return dateConv{}, nil
	case iceberg.TimeType:
		return timeConv{}, nil
	case iceberg.TimestampType:
		return timestampConv{}, nil
	case iceberg.TimestampTzType:
		return timestampConv{zone: true}, nil
	case iceberg.TimestampNsType:
		return timestampNsConv{}, nil
	case iceberg.TimestampTzNsType:
		return timestampNsConv{zone: true}, nil
	case iceberg.StringType:
		return stringConv{}, nil
	case iceberg.UUIDType:
		return uuidConv{}, nil
	case iceberg.BinaryType:
		return bytesConv{length: -1}, nil
	case iceberg.FixedType:
		if t.Len() <= 0 {
			return nil, fmt.Errorf("column %s has type %s, which holds no bytes and Parquet cannot write", column, t)
		}
		return bytesConv{length: t.Len()}, nil
	}
	return nil, fmt.Errorf("column %s has type %s, which PutRows does not write yet", column, t)
}

// textOf is the text of a JSON number or string token, and whether it was a
// string.
func textOf(tok json.Token) (string, bool, bool) {
	switch v := tok.(type) {
	case json.Number:
		return string(v), false, true
	case string:
		return v, true, true
	}
	return "", false, false
}

func describe(tok json.Token) string {
	switch v := tok.(type) {
	case json.Delim:
		if v == '{' {
			return "an object"
		}
		return "an array"
	case json.Number:
		return "a number"
	case string:
		return "a string"
	case bool:
		return "a boolean"
	}
	return fmt.Sprintf("%v", tok)
}

type boolConv struct{}

func (boolConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	switch v := tok.(type) {
	case bool:
		return v, nil
	case string:
		if b, err := (boolConv{}).key(v); err == nil {
			return b, nil
		}
	}
	return nil, r.schemaError(column, "expected true, false, \"true\" or \"false\", got %s", describe(tok))
}

func (boolConv) key(s string) (any, error) {
	switch s {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return nil, fmt.Errorf("%q is not true or false", s)
}

func (boolConv) append(b array.Builder, v any) { b.(*array.BooleanBuilder).Append(v.(bool)) }
func (boolConv) literal(v any) iceberg.Literal { return iceberg.BoolLiteral(v.(bool)) }

type intConv struct{ bits int }

func (c intConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	text, _, ok := textOf(tok)
	if !ok {
		return nil, r.schemaError(column, "expected an integer, got %s", describe(tok))
	}
	v, err := c.key(text)
	if err != nil {
		return nil, r.schemaError(column, "%v", err)
	}
	return v, nil
}

func (c intConv) key(s string) (any, error) {
	v, err := parseInteger(s, c.bits)
	if err != nil {
		return nil, err
	}
	if c.bits == 32 {
		// parseInteger checked the range already; checking it again where the
		// value narrows keeps the conversion safe on its own
		if v < math.MinInt32 || v > math.MaxInt32 {
			return nil, fmt.Errorf("%s is out of range for an int", s)
		}
		return int32(v), nil
	}
	return v, nil
}

func (c intConv) append(b array.Builder, v any) {
	if c.bits == 32 {
		b.(*array.Int32Builder).Append(v.(int32))
		return
	}
	b.(*array.Int64Builder).Append(v.(int64))
}

func (c intConv) literal(v any) iceberg.Literal {
	if c.bits == 32 {
		return iceberg.Int32Literal(v.(int32))
	}
	return iceberg.Int64Literal(v.(int64))
}

type floatConv struct{ bits int }

func (c floatConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	text, fromString, ok := textOf(tok)
	if !ok {
		return nil, r.schemaError(column, "expected a number, got %s", describe(tok))
	}
	f, err := parseFloat(text, c.bits, fromString)
	if err != nil {
		return nil, r.schemaError(column, "%v", err)
	}
	return c.typed(f), nil
}

func (c floatConv) key(s string) (any, error) {
	f, err := parseFloat(s, c.bits, true)
	if err != nil {
		return nil, err
	}
	return c.typed(f), nil
}

func (c floatConv) typed(f float64) any {
	if c.bits == 32 {
		return float32(f)
	}
	return f
}

func (c floatConv) append(b array.Builder, v any) {
	if c.bits == 32 {
		b.(*array.Float32Builder).Append(v.(float32))
		return
	}
	b.(*array.Float64Builder).Append(v.(float64))
}

func (c floatConv) literal(v any) iceberg.Literal {
	if c.bits == 32 {
		return iceberg.Float32Literal(v.(float32))
	}
	return iceberg.Float64Literal(v.(float64))
}

type decimalConv struct{ precision, scale int }

func (c decimalConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	text, _, ok := textOf(tok)
	if !ok {
		return nil, r.schemaError(column, "expected a decimal, got %s", describe(tok))
	}
	v, err := c.key(text)
	if err != nil {
		return nil, r.schemaError(column, "%v", err)
	}
	return v, nil
}

func (c decimalConv) key(s string) (any, error) { return parseDecimal(s, c.precision, c.scale) }
func (c decimalConv) append(b array.Builder, v any) {
	b.(*array.Decimal128Builder).Append(v.(decimal128.Num))
}
func (c decimalConv) literal(v any) iceberg.Literal {
	return iceberg.DecimalLiteral(iceberg.Decimal{Val: v.(decimal128.Num), Scale: c.scale})
}

// stringTyped is a primitive whose JSON values are strings only.
func stringTyped(r *rowReader, tok json.Token, column, what string, parse func(string) (any, error)) (any, error) {
	s, ok := tok.(string)
	if !ok {
		return nil, r.schemaError(column, "expected %s, got %s", what, describe(tok))
	}
	v, err := parse(s)
	if err != nil {
		return nil, r.schemaError(column, "%v", err)
	}
	return v, nil
}

type dateConv struct{}

func (c dateConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a date string", c.key)
}
func (dateConv) key(s string) (any, error)     { return parseDate(s) }
func (dateConv) append(b array.Builder, v any) { b.(*array.Date32Builder).Append(v.(arrow.Date32)) }
func (dateConv) literal(v any) iceberg.Literal {
	return iceberg.DateLiteral(iceberg.Date(v.(arrow.Date32)))
}

type timeConv struct{}

func (c timeConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a time string", c.key)
}
func (timeConv) key(s string) (any, error)     { return parseTime(s) }
func (timeConv) append(b array.Builder, v any) { b.(*array.Time64Builder).Append(v.(arrow.Time64)) }
func (timeConv) literal(v any) iceberg.Literal {
	return iceberg.TimeLiteral(iceberg.Time(v.(arrow.Time64)))
}

type timestampConv struct{ zone bool }

func (c timestampConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a timestamp string", c.key)
}
func (c timestampConv) key(s string) (any, error) { return parseTimestamp(s, c.zone) }
func (timestampConv) append(b array.Builder, v any) {
	b.(*array.TimestampBuilder).Append(v.(arrow.Timestamp))
}
func (timestampConv) literal(v any) iceberg.Literal {
	return iceberg.TimestampLiteral(iceberg.Timestamp(v.(arrow.Timestamp)))
}

type stringConv struct{}

func (stringConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	if s, ok := tok.(string); ok {
		return s, nil
	}
	return nil, r.schemaError(column, "expected a string, got %s", describe(tok))
}
func (stringConv) key(s string) (any, error)     { return s, nil }
func (stringConv) append(b array.Builder, v any) { b.(*array.StringBuilder).Append(v.(string)) }
func (stringConv) literal(v any) iceberg.Literal { return iceberg.StringLiteral(v.(string)) }

type uuidConv struct{}

func (c uuidConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a UUID string", c.key)
}
func (uuidConv) key(s string) (any, error) { return parseUUID(s) }
func (uuidConv) append(b array.Builder, v any) {
	b.(*extensions.UUIDBuilder).Append(v.(uuid.UUID))
}
func (uuidConv) literal(v any) iceberg.Literal { return iceberg.UUIDLiteral(v.(uuid.UUID)) }

// bytesConv is binary (length -1) or fixed(length).
type bytesConv struct{ length int }

func (c bytesConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a base64 string", c.key)
}
func (c bytesConv) key(s string) (any, error) { return parseBase64(s, c.length) }
func (c bytesConv) append(b array.Builder, v any) {
	if c.length < 0 {
		b.(*array.BinaryBuilder).Append(v.([]byte))
		return
	}
	b.(*array.FixedSizeBinaryBuilder).Append(v.([]byte))
}
func (c bytesConv) literal(v any) iceberg.Literal {
	if c.length < 0 {
		return iceberg.BinaryLiteral(v.([]byte))
	}
	return iceberg.FixedLiteral(v.([]byte))
}

// ---------------------------------------------------------------- defaults

// fieldDefault is the value a row that leaves a column out gets from the
// column's write-default. A struct's default is {}, a struct of its fields'
// defaults; lists and maps have none.
func fieldDefault(conv converter, t iceberg.Type, raw any) (any, error) {
	switch c := conv.(type) {
	case *structConv:
		if m, ok := raw.(map[string]any); !ok || len(m) != 0 {
			return nil, fmt.Errorf("%v is not {}, the only default a struct takes", raw)
		}
		values := make([]any, len(c.fields))
		for i, f := range c.fields {
			switch {
			case f.hasDefault:
				values[i] = f.def
			case f.nested.Required:
				return nil, fmt.Errorf("its field %s is required and has no write-default", f.nested.Name)
			}
		}
		return values, nil
	case primitive:
		return defaultValue(c, t, raw)
	}
	return nil, fmt.Errorf("a default of type %s, which PutRows does not write", t)
}

// defaultValue converts a primitive's write-default, as iceberg-go holds it, to
// the value its converter produces. Read from table metadata, a default is in
// Iceberg's JSON single-value serialization: a boolean, a number, a string for
// decimals, dates, times, timestamps and UUIDs, and hex for binary and fixed.
// A schema built in code may hold the Go value of the type instead.
func defaultValue(p primitive, t iceberg.Type, raw any) (any, error) {
	switch v := raw.(type) {
	case string:
		if c, ok := p.(bytesConv); ok {
			b, err := hex.DecodeString(v)
			if err != nil || (c.length >= 0 && len(b) != c.length) {
				return nil, fmt.Errorf("%q is not hex of the column's bytes", v)
			}
			return b, nil
		}
		return p.key(v)
	case float64:
		switch c := p.(type) {
		case floatConv:
			if c.bits == 32 && !math.IsInf(v, 0) && math.Abs(v) > math.MaxFloat32 {
				return nil, fmt.Errorf("%v is out of range for a float", v)
			}
			return c.typed(v), nil
		case intConv, decimalConv:
			return p.key(strconv.FormatFloat(v, 'f', -1, 64))
		}
	case json.Number:
		switch p.(type) {
		case intConv, floatConv, decimalConv:
			return p.key(string(v))
		}
	case bool:
		if _, ok := p.(boolConv); ok {
			return v, nil
		}
	}
	return typedDefault(t, raw)
}

// typedDefault takes a default a schema built in code holds as a Go value.
func typedDefault(t iceberg.Type, raw any) (any, error) {
	ok, v := false, raw
	switch x := raw.(type) {
	case int32:
		_, ok = t.(iceberg.Int32Type)
	case int64:
		_, ok = t.(iceberg.Int64Type)
	case int:
		switch t.(type) {
		case iceberg.Int32Type:
			if x >= math.MinInt32 && x <= math.MaxInt32 {
				ok, v = true, int32(x)
			}
		case iceberg.Int64Type:
			ok, v = true, int64(x)
		}
	case float32:
		_, ok = t.(iceberg.Float32Type)
	case iceberg.Date:
		_, ok = t.(iceberg.DateType)
		v = arrow.Date32(x)
	case iceberg.Time:
		_, ok = t.(iceberg.TimeType)
		v = arrow.Time64(x)
	case iceberg.Timestamp:
		switch t.(type) {
		case iceberg.TimestampType, iceberg.TimestampTzType:
			ok = true
		}
		v = arrow.Timestamp(x)
	case iceberg.Decimal:
		if d, isDecimal := t.(iceberg.DecimalType); isDecimal && d.Scale() == x.Scale {
			ok = len(new(big.Int).Abs(x.Val.BigInt()).String()) <= d.Precision()
		}
		v = x.Val
	case uuid.UUID:
		_, ok = t.(iceberg.UUIDType)
	case []byte:
		switch t := t.(type) {
		case iceberg.BinaryType:
			ok = true
		case iceberg.FixedType:
			ok = len(x) == t.Len()
		}
	}
	if !ok {
		return nil, fmt.Errorf("%v (%T) is not a value of type %s", raw, raw, t)
	}
	return v, nil
}
