package putrows

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// avroKind is the kind of an Avro schema.
type avroKind int

const (
	avroNull avroKind = iota
	avroBoolean
	avroInt
	avroLong
	avroFloat
	avroDouble
	avroBytes
	avroString
	avroRecord
	avroEnum
	avroArray
	avroMap
	avroFixed
	avroUnion
)

var avroPrimitives = map[string]avroKind{
	"null": avroNull, "boolean": avroBoolean, "int": avroInt, "long": avroLong,
	"float": avroFloat, "double": avroDouble, "bytes": avroBytes, "string": avroString,
}

func (k avroKind) String() string {
	for name, kind := range avroPrimitives {
		if kind == k {
			return name
		}
	}
	return map[avroKind]string{avroRecord: "record", avroEnum: "enum", avroArray: "array", avroMap: "map", avroFixed: "fixed", avroUnion: "union"}[k]
}

// avroSchema is a parsed Avro schema, as much of it as PutRows reads.
type avroSchema struct {
	kind    avroKind
	name    string // a named type's full name
	logical string // logicalType, "" for none
	// nullString is a null schema written as the string "null", the only
	// form PutRows takes for the null branch of a union.
	nullString bool

	precision, scale int   // decimal
	adjustToUTC      *bool // timestamp-*: false makes it zone-less

	fields   []avroField   // record
	symbols  []string      // enum
	items    *avroSchema   // array
	values   *avroSchema   // map
	size     int           // fixed
	branches []*avroSchema // union
}

// avroField is a field of a record.
type avroField struct {
	name        string
	typ         *avroSchema
	fieldID     *int   // the field-id property
	icebergName string // the iceberg-field-name property
}

func (s *avroSchema) String() string {
	switch {
	case s.logical != "":
		return s.kind.String() + " with logical type " + s.logical
	case s.name != "":
		return s.kind.String() + " " + s.name
	}
	return s.kind.String()
}

// parseAvroSchema parses the writer schema of a file.
func parseAvroSchema(data []byte) (*avroSchema, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("the writer schema is not JSON: %w", err)
	}
	p := &avroParser{names: map[string]*avroSchema{}}
	return p.parse(raw, "", 0)
}

type avroParser struct {
	names map[string]*avroSchema
}

// maxAvroSchemaDepth bounds how deep a writer schema nests.
const maxAvroSchemaDepth = 64

func (p *avroParser) parse(raw any, namespace string, depth int) (*avroSchema, error) {
	if depth > maxAvroSchemaDepth {
		return nil, fmt.Errorf("the writer schema nests deeper than %d levels", maxAvroSchemaDepth)
	}
	switch v := raw.(type) {
	case string:
		if kind, ok := avroPrimitives[v]; ok {
			return &avroSchema{kind: kind, nullString: kind == avroNull}, nil
		}
		if named := p.lookup(v, namespace); named != nil {
			return named, nil
		}
		return nil, fmt.Errorf("the writer schema names type %q, which it does not define", v)
	case []any:
		union := &avroSchema{kind: avroUnion}
		for _, branch := range v {
			s, err := p.parse(branch, namespace, depth+1)
			if err != nil {
				return nil, err
			}
			union.branches = append(union.branches, s)
		}
		return union, nil
	case map[string]any:
		return p.parseObject(v, namespace, depth)
	}
	return nil, fmt.Errorf("the writer schema holds %v, which is not a schema", raw)
}

func (p *avroParser) lookup(name, namespace string) *avroSchema {
	if !strings.Contains(name, ".") && namespace != "" {
		if s := p.names[namespace+"."+name]; s != nil {
			return s
		}
	}
	return p.names[name]
}

// fullName is a named type's full name, and the namespace its own names
// resolve in.
func fullName(obj map[string]any, namespace string) (string, string, error) {
	name, _ := obj["name"].(string)
	if name == "" {
		return "", "", fmt.Errorf("a named type has no name")
	}
	if i := strings.LastIndex(name, "."); i >= 0 {
		return name, name[:i], nil
	}
	if ns, ok := obj["namespace"].(string); ok {
		namespace = ns
	}
	if namespace == "" {
		return name, "", nil
	}
	return namespace + "." + name, namespace, nil
}

func (p *avroParser) define(s *avroSchema) error {
	if _, taken := p.names[s.name]; taken {
		return fmt.Errorf("the writer schema defines type %s twice", s.name)
	}
	p.names[s.name] = s
	return nil
}

func (p *avroParser) parseObject(obj map[string]any, namespace string, depth int) (*avroSchema, error) {
	logical, ok := obj["logicalType"].(string)
	if raw, present := obj["logicalType"]; present && !ok {
		return nil, fmt.Errorf("a schema has logicalType %v, which is not a name", raw)
	}
	typ, ok := obj["type"].(string)
	if !ok {
		// {"type": {...}} or {"type": [...]}: the inner schema, which carries
		// its own attributes
		inner, present := obj["type"]
		if !present {
			return nil, fmt.Errorf("a schema object has no type")
		}
		return p.parse(inner, namespace, depth+1)
	}
	if kind, ok := avroPrimitives[typ]; ok {
		s := &avroSchema{kind: kind, logical: logical}
		return s, p.readLogicalAttributes(s, obj)
	}
	switch typ {
	case "record":
		name, ns, err := fullName(obj, namespace)
		if err != nil {
			return nil, err
		}
		s := &avroSchema{kind: avroRecord, name: name, logical: logical}
		if err := p.define(s); err != nil {
			return nil, err
		}
		rawFields, ok := obj["fields"].([]any)
		if !ok {
			return nil, fmt.Errorf("record %s has no fields", name)
		}
		seen := map[string]bool{}
		for _, rf := range rawFields {
			fo, ok := rf.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("record %s has a field that is not an object", name)
			}
			f := avroField{}
			if f.name, _ = fo["name"].(string); f.name == "" {
				return nil, fmt.Errorf("record %s has a field with no name", name)
			}
			if seen[f.name] {
				return nil, fmt.Errorf("record %s has field %s twice", name, f.name)
			}
			seen[f.name] = true
			ft, present := fo["type"]
			if !present {
				return nil, fmt.Errorf("field %s of record %s has no type", f.name, name)
			}
			var err error
			if f.typ, err = p.parse(ft, ns, depth+1); err != nil {
				return nil, err
			}
			if id, present := fo["field-id"]; present {
				n, ok := id.(json.Number)
				v, err := n.Int64()
				if !ok || err != nil || v < 0 || v > 1<<31-1 {
					return nil, fmt.Errorf("field %s of record %s has field-id %v, which is not a field id", f.name, name, id)
				}
				fieldID := int(v)
				f.fieldID = &fieldID
			}
			if icebergName, present := fo["iceberg-field-name"]; present {
				if f.icebergName, ok = icebergName.(string); !ok || f.icebergName == "" {
					return nil, fmt.Errorf("field %s of record %s has iceberg-field-name %v, which is not a name", f.name, name, icebergName)
				}
			}
			s.fields = append(s.fields, f)
		}
		return s, nil
	case "enum":
		name, _, err := fullName(obj, namespace)
		if err != nil {
			return nil, err
		}
		s := &avroSchema{kind: avroEnum, name: name, logical: logical}
		if err := p.define(s); err != nil {
			return nil, err
		}
		symbols, ok := obj["symbols"].([]any)
		if !ok || len(symbols) == 0 {
			return nil, fmt.Errorf("enum %s has no symbols", name)
		}
		for _, sym := range symbols {
			text, ok := sym.(string)
			if !ok {
				return nil, fmt.Errorf("enum %s has a symbol that is not a string", name)
			}
			s.symbols = append(s.symbols, text)
		}
		return s, nil
	case "fixed":
		name, _, err := fullName(obj, namespace)
		if err != nil {
			return nil, err
		}
		size, ok := obj["size"].(json.Number)
		n, err := size.Int64()
		if !ok || err != nil || n <= 0 || n > 1<<20 {
			return nil, fmt.Errorf("fixed %s has size %v, which is not a size", name, obj["size"])
		}
		s := &avroSchema{kind: avroFixed, name: name, size: int(n), logical: logical}
		if err := p.define(s); err != nil {
			return nil, err
		}
		return s, p.readLogicalAttributes(s, obj)
	case "array":
		items, present := obj["items"]
		if !present {
			return nil, fmt.Errorf("an array has no items")
		}
		s := &avroSchema{kind: avroArray, logical: logical}
		var err error
		s.items, err = p.parse(items, namespace, depth+1)
		return s, err
	case "map":
		values, present := obj["values"]
		if !present {
			return nil, fmt.Errorf("a map has no values")
		}
		s := &avroSchema{kind: avroMap, logical: logical}
		var err error
		s.values, err = p.parse(values, namespace, depth+1)
		return s, err
	}
	if named := p.lookup(typ, namespace); named != nil {
		return named, nil
	}
	return nil, fmt.Errorf("the writer schema has type %q, which Avro does not define", typ)
}

// readLogicalAttributes reads the attributes of the logical types PutRows
// takes: a decimal's precision and scale, a timestamp's adjust-to-utc.
func (p *avroParser) readLogicalAttributes(s *avroSchema, obj map[string]any) error {
	switch s.logical {
	case "decimal":
		precision, err := attributeInt(obj, "precision", -1)
		if err != nil {
			return err
		}
		scale, err := attributeInt(obj, "scale", 0)
		if err != nil {
			return err
		}
		if precision <= 0 || scale < 0 || scale > precision {
			return fmt.Errorf("a decimal has precision %d and scale %d", precision, scale)
		}
		s.precision, s.scale = precision, scale
	case "timestamp-millis", "timestamp-micros", "timestamp-nanos":
		if v, present := obj["adjust-to-utc"]; present {
			b, ok := v.(bool)
			if !ok {
				return fmt.Errorf("a timestamp has adjust-to-utc %v, which is not true or false", v)
			}
			s.adjustToUTC = &b
		}
	}
	return nil
}

func attributeInt(obj map[string]any, key string, missing int) (int, error) {
	v, present := obj[key]
	if !present {
		return missing, nil
	}
	n, ok := v.(json.Number)
	i, err := n.Int64()
	if !ok || err != nil || i < 0 || i > 1<<16 {
		return 0, fmt.Errorf("%s %v is not a small non-negative integer", key, v)
	}
	return int(i), nil
}
