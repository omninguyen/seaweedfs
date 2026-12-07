package putrows

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
)

// The types only format v3 has: nanosecond timestamps, unknown, variant,
// geometry and geography, read as AWS's "Writing rows in JSON" and "Writing
// rows in Avro" pages describe.

// timestampNsConv is timestamp_ns, or with zone timestamptz_ns: nanoseconds
// since the epoch, the years 1677 to 2262.
type timestampNsConv struct{ zone bool }

func (c timestampNsConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a timestamp string", c.key)
}
func (c timestampNsConv) key(s string) (any, error) { return parseTimestampNs(s, c.zone) }
func (timestampNsConv) append(b array.Builder, v any) {
	b.(*array.TimestampBuilder).Append(v.(arrow.Timestamp))
}
func (timestampNsConv) literal(v any) iceberg.Literal {
	return iceberg.TimestampNsLiteral(iceberg.TimestampNano(v.(arrow.Timestamp)))
}

// unknownConv is unknown, which holds only nulls: a row sets it to null or
// leaves it out.
type unknownConv struct{}

func (unknownConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return nil, r.schemaError(column, "the column has type unknown, which holds only null, got %s", describe(tok))
}
func (unknownConv) append(b array.Builder, _ any) { b.AppendNull() }

// variantConv is variant: the unshredded Parquet variant encoding, its
// metadata and value, as an object of the two in base64.
type variantConv struct{}

func (variantConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	if tok != json.Delim('{') {
		return nil, r.schemaError(column, "expected an object of metadata and value, got %s", describe(tok))
	}
	parts := map[string][]byte{}
	for r.dec.More() {
		keyTok, err := r.token()
		if err != nil {
			return nil, err
		}
		key := keyTok.(string)
		if key != "metadata" && key != "value" {
			return nil, r.schemaError(column, "a variant has the keys metadata and value, not %s", quoteValue(key))
		}
		if _, seen := parts[key]; seen {
			return nil, r.schemaError(column, "the variant's %s is set more than once", key)
		}
		tok, err := r.token()
		if err != nil {
			return nil, err
		}
		text, ok := tok.(string)
		if !ok {
			return nil, r.schemaError(column, "the variant's %s is %s, not a base64 string", key, describe(tok))
		}
		if parts[key], err = parseBase64(text, -1); err != nil {
			return nil, r.schemaError(column, "the variant's %s: %v", key, err)
		}
	}
	if _, err := r.token(); err != nil { // the closing brace
		return nil, err
	}
	if len(parts) != 2 {
		return nil, r.schemaError(column, "a variant has both metadata and value")
	}
	v, err := newVariant(parts["metadata"], parts["value"])
	if err != nil {
		return nil, r.schemaError(column, "%v", err)
	}
	return v, nil
}
func (variantConv) append(b array.Builder, v any) {
	b.(*extensions.VariantBuilder).Append(v.(variant.Value))
}

// newVariant checks a variant's encoding, metadata and value alike, and holds
// copies of its bytes.
func newVariant(metadata, value []byte) (variant.Value, error) {
	v, err := variant.New(append([]byte{}, metadata...), append([]byte{}, value...))
	if err != nil {
		return variant.Value{}, fmt.Errorf("the variant does not decode: %v", err)
	}
	return v, nil
}

// geoConv is geometry or geography: well-known binary, sent as hex or base64,
// which PutRows writes as sent.
type geoConv struct{}

func (c geoConv) decode(r *rowReader, tok json.Token, column string) (any, error) {
	return stringTyped(r, tok, column, "a hex or base64 WKB string", parseWKBText)
}
func (geoConv) append(b array.Builder, v any) {
	b.(interface{ StorageBuilder() array.Builder }).StorageBuilder().(*array.BinaryBuilder).Append(v.([]byte))
}

// parseWKBText reads WKB as hex, which starts with 0 as the byte order byte
// does, or base64, which then starts with A.
func parseWKBText(s string) (any, error) {
	switch {
	case strings.HasPrefix(s, "0"):
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("%s is not hex", quoteValue(s))
		}
		return b, nil
	case strings.HasPrefix(s, "A"):
		return parseBase64(s, -1)
	}
	return nil, fmt.Errorf("%s is not WKB in hex or base64: well-known text is not accepted", quoteValue(s))
}

// containsType reports whether t is, or holds at any depth, a type is says
// yes to.
func containsType(t iceberg.Type, is func(iceberg.Type) bool) bool {
	if is(t) {
		return true
	}
	switch t := t.(type) {
	case *iceberg.StructType:
		for _, f := range t.FieldList {
			if containsType(f.Type, is) {
				return true
			}
		}
	case *iceberg.ListType:
		return containsType(t.Element, is)
	case *iceberg.MapType:
		return containsType(t.KeyType, is) || containsType(t.ValueType, is)
	}
	return false
}

func isGeo(t iceberg.Type) bool {
	switch t.(type) {
	case iceberg.GeometryType, iceberg.GeographyType:
		return true
	}
	return false
}

func isUnknown(t iceberg.Type) bool {
	_, ok := t.(iceberg.UnknownType)
	return ok
}

// errGeoKeyedMap is a row's entry in a map keyed by geometry or geography.
const errGeoKeyedMap = "a map whose key is or holds geometry or geography can only be null or empty"
