package processor

import (
	"fmt"
	"strings"
	"time"

	"github.com/redpanda-data/benthos/v4/public/schema"

	"github.com/siyka-au/twincat-analytics-go/layout"
	"github.com/siyka-au/twincat-analytics-go/parser"
)

// layoutToCommonSchema converts a decoded TwinCAT Layout into a benthos
// common schema Object record, adding a leading "ts" timestamp field
// (epoch millis) for a consistent per-sample timestamp convention. The
// root record's Name is left empty deliberately: schema_registry_encode
// derives it from the subject when unset, so the plugin doesn't need to
// invent its own record-naming scheme.
func layoutToCommonSchema(l *layout.Layout) (*schema.Common, error) {
	children := make([]schema.Common, 0, len(l.Fields)+1)
	children = append(children, schema.Common{
		Name: "ts",
		Type: schema.Timestamp,
		Logical: &schema.LogicalParams{
			Timestamp: &schema.TimestampParams{Unit: schema.TimeUnitMillis, AdjustToUTC: true},
		},
	})
	for i := range l.Fields {
		f := &l.Fields[i]
		child, err := fieldToCommon(sanitizeAvroFieldName(f.Name), f.TypeName, f.DataType, l)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", f.Name, err)
		}
		children = append(children, child)
	}
	c := &schema.Common{Type: schema.Object, Children: children}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("layout %s: %w", l.GUID.String(), err)
	}
	return c, nil
}

// fieldToCommon maps one TwinCAT field (top-level or nested) to a
// schema.Common node, recursing into arrays/structs/enums exactly as
// layout.Layout.decodeValue does (via the same ParseArrayTypeName/
// TypeDefinitions/EnumDefinitions lookups), so the schema always matches the
// shape ParseSample will actually produce.
func fieldToCommon(name, typeName string, dataType parser.AdsDataType, l *layout.Layout) (schema.Common, error) {
	if _, elemTypeName, ok := layout.ParseArrayTypeName(typeName); ok {
		elem, err := fieldToCommon("", elemTypeName, dataType, l)
		if err != nil {
			return schema.Common{}, fmt.Errorf("array element: %w", err)
		}
		return schema.Common{Name: name, Type: schema.Array, Children: []schema.Common{elem}}, nil
	}
	if def, ok := l.TypeDefinitions()[typeName]; ok && len(def.Members) > 0 {
		return structToCommon(name, def, l)
	}
	if _, ok := l.EnumDefinitions()[typeName]; ok {
		return enumToCommon(name), nil
	}
	return primitiveToCommon(name, typeName, dataType), nil
}

func structToCommon(name string, def parser.TypeDefinition, l *layout.Layout) (schema.Common, error) {
	children := make([]schema.Common, 0, len(def.Members))
	for i := range def.Members {
		m := &def.Members[i]
		child, err := fieldToCommon(sanitizeAvroFieldName(m.Name), m.TypeName, m.DataType, l)
		if err != nil {
			return schema.Common{}, fmt.Errorf("member %q: %w", m.Name, err)
		}
		children = append(children, child)
	}
	return schema.Common{Name: name, Type: schema.Object, Children: children}, nil
}

// enumToCommon mirrors layout.Layout.decodeEnum's output shape exactly:
// {"value": <int64>, "name": <string, omitted when no enum value matches>}.
// The numeric value is always int64 regardless of the enum's underlying
// storage width — decodeEnum itself normalizes to int64 via asInt64 before
// this plugin ever sees it. The "type" key decodeEnum also emits is a
// per-layout constant, not sample-varying data, so it's dropped here rather
// than encoded into every sample.
func enumToCommon(name string) schema.Common {
	return schema.Common{
		Name: name,
		Type: schema.Object,
		Children: []schema.Common{
			{Name: "value", Type: schema.Int64},
			{Name: "name", Type: schema.String, Optional: true},
		},
	}
}

// primitiveToCommon maps a scalar AdsDataType/TypeName pair, mirroring
// decodePrimitiveValue's switch. Avro has no unsigned integer type, so
// Uint32/Uint64 are widened (Uint64 is a documented lossy widening above
// math.MaxInt64, acceptable for PLC counters/timers).
func primitiveToCommon(name, typeName string, dataType parser.AdsDataType) schema.Common {
	switch dataType {
	case parser.AdsDataTypeBit:
		return schema.Common{Name: name, Type: schema.Boolean}
	case parser.AdsDataTypeInt8, parser.AdsDataTypeUint8, parser.AdsDataTypeInt16, parser.AdsDataTypeUint16, parser.AdsDataTypeInt32:
		return schema.Common{Name: name, Type: schema.Int32}
	case parser.AdsDataTypeUint32:
		switch typeName {
		case "DATE", "DATE_AND_TIME", "DT":
			return schema.Common{
				Name: name, Type: schema.Timestamp,
				Logical: &schema.LogicalParams{Timestamp: &schema.TimestampParams{Unit: schema.TimeUnitMillis, AdjustToUTC: true}},
			}
		case "TIME", "TIME_OF_DAY", "TOD":
			// decodePrimitiveValue collapses all three into a time.Duration of
			// milliseconds, not a true time-of-day — a plain millis Int32 is
			// the honest mapping rather than overclaiming a TimeOfDay logical
			// type the decoder doesn't actually guarantee.
			return schema.Common{Name: name, Type: schema.Int32}
		default:
			return schema.Common{Name: name, Type: schema.Int64}
		}
	case parser.AdsDataTypeInt64:
		// Covers both plain LINT and LTIME (raw nanoseconds, same reasoning
		// as TIME/TOD above: no duration logical type to map to).
		return schema.Common{Name: name, Type: schema.Int64}
	case parser.AdsDataTypeUint64:
		return schema.Common{Name: name, Type: schema.Int64}
	case parser.AdsDataTypeReal32:
		return schema.Common{Name: name, Type: schema.Float32}
	case parser.AdsDataTypeReal64:
		return schema.Common{Name: name, Type: schema.Float64}
	case parser.AdsDataTypeString, parser.AdsDataTypeWString:
		return schema.Common{Name: name, Type: schema.String}
	default:
		// BigType / unresolved complex types the decoder falls back to a raw
		// byte copy for.
		return schema.Common{Name: name, Type: schema.ByteArray}
	}
}

// sampleToMap builds the JSON-friendly sample body matching the schema
// layoutToCommonSchema declares: a leading "ts" epoch-ms field (matching
// this repo's existing Avro convention) plus one normalized entry per
// decoded field.
func sampleToMap(l *layout.Layout, tsMillis int64, values []layout.FieldValue) map[string]any {
	m := make(map[string]any, len(values)+1)
	m["ts"] = tsMillis
	for _, fv := range values {
		m[sanitizeAvroFieldName(fv.Field.Name)] = normalizeValue(l, fv.Field.TypeName, fv.Value)
	}
	return m
}

// normalizeValue converts one decoded layout.FieldValue.Value into the
// shape fieldToCommon declared for it, walking the exact same
// array/struct/enum classification (ParseArrayTypeName/TypeDefinitions/
// EnumDefinitions) so the sample body always matches the schema — rather
// than guessing the classification back from the runtime Go value's shape,
// which would be ambiguous for enum vs. plain struct maps.
func normalizeValue(l *layout.Layout, typeName string, v any) any {
	if _, elemTypeName, ok := layout.ParseArrayTypeName(typeName); ok {
		arr, ok := v.([]any)
		if !ok {
			return v // decoder fell back to a raw copy (stride mismatch)
		}
		out := make([]any, len(arr))
		for i, e := range arr {
			out[i] = normalizeValue(l, elemTypeName, e)
		}
		return out
	}
	if def, ok := l.TypeDefinitions()[typeName]; ok && len(def.Members) > 0 {
		m, ok := v.(map[string]any)
		if !ok {
			return v
		}
		out := make(map[string]any, len(def.Members))
		for i := range def.Members {
			member := &def.Members[i]
			mv, present := m[member.Name]
			if !present {
				continue // truncated sample; ParseSample already skipped it
			}
			out[sanitizeAvroFieldName(member.Name)] = normalizeValue(l, member.TypeName, mv)
		}
		return out
	}
	if _, ok := l.EnumDefinitions()[typeName]; ok {
		m, _ := v.(map[string]any)
		out := map[string]any{"value": m["value"], "name": nil}
		if name, present := m["name"]; present {
			out["name"] = name
		}
		return out
	}
	return normalizePrimitive(typeName, v)
}

// normalizePrimitive undoes decodePrimitiveValue's Go-type choices to match
// the widened/logical types primitiveToCommon declared: int8/16 and
// uint8/16 widen to int32, uint32/uint64 widen to int64, time.Time becomes
// epoch millis, and time.Duration becomes either millis (TIME/TOD) or raw
// nanoseconds (LTIME) depending on typeName — the one case genuinely
// ambiguous from the Go value's type alone.
func normalizePrimitive(typeName string, v any) any {
	switch x := v.(type) {
	case int8:
		return int32(x)
	case uint8:
		return int32(x)
	case int16:
		return int32(x)
	case uint16:
		return int32(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case time.Time:
		return x.UnixMilli()
	case time.Duration:
		if typeName == "LTIME" {
			return int64(x)
		}
		return int64(x / time.Millisecond)
	default:
		return v
	}
}

// sanitizeAvroFieldName derives a valid Avro field name from an arbitrary
// TwinCAT symbol/member name. Avro names must match [A-Za-z_][A-Za-z0-9_]*;
// ADS symbol names commonly contain dots (e.g. "Main.var_bool"), which are
// not valid there. Mirrors redpanda-data/connect's own sanitizeAvroName
// (internal/impl/confluent/common_to_avro.go) so the convention is
// consistent with how it sanitizes the root record name from the subject.
// Known limitation: distinct TwinCAT names that sanitize to the same string
// (e.g. "Main.var" and "Main_var") collide; not resolved here.
func sanitizeAvroFieldName(name string) string {
	if name == "" {
		return "_"
	}
	var b strings.Builder
	for i, r := range name {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z', r == '_':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			if i == 0 {
				b.WriteRune('_')
			}
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

// sanitizeSubjectComponent derives a lowercase, Schema-Registry-subject-safe
// component from an MQTT base topic, used to build a per-stream Avro
// subject name (see (*tcalyDecodeProcessor).subjectFor).
func sanitizeSubjectComponent(topic string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(topic) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('.')
		}
	}
	return b.String()
}
