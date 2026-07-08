package query

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
)

// Compatibility Mode
type SchemaMode int

const (
	// Full Match of Column Names, Types and Order
	SchemaModeStrict SchemaMode = iota
	// Match of Column Names
	SchemaModeByName
)

// SchemaRegistry stores unified schema for all files and validates compatibility
type SchemaRegistry struct {
	reference *parquet.Schema
	mode      SchemaMode
	fields    map[string]parquet.Field
	rowType   reflect.Type
}

func NewSchemaRegistry(mode SchemaMode) *SchemaRegistry {
	return &SchemaRegistry{
		mode:   mode,
		fields: make(map[string]parquet.Field),
	}
}

// Register registers schema of the first file as the reference one
// and validates sequential schemas for compatibility
func (sr *SchemaRegistry) Register(schema *parquet.Schema) error {
	if sr.reference == nil {
		// First schema is the reference
		sr.reference = schema
		sr.rowType = createRowType(schema)
		for _, field := range schema.Fields() {
			sr.fields[field.Name()] = field
		}
		return nil
	}

	return sr.validateSchema(schema)
}

// validateSchema validates compatibility with the reference schema
func (sr *SchemaRegistry) validateSchema(schema *parquet.Schema) error {
	switch sr.mode {
	case SchemaModeStrict:
		return sr.validateStrict(schema)
	case SchemaModeByName:
		return sr.validateByName(schema)
	default:
		return fmt.Errorf("unknown schema mode: %d", sr.mode)
	}
}

// validateStrict performs strict mode validation
func (sr *SchemaRegistry) validateStrict(schema *parquet.Schema) error {
	refFields := sr.reference.Fields()
	newFields := schema.Fields()

	if len(refFields) != len(newFields) {
		return fmt.Errorf("schema mismatch: expected %d columns, got %d", len(refFields), len(newFields))
	}

	for i := range refFields {
		refField := refFields[i]
		newField := newFields[i]

		if refField.Name() != newField.Name() {
			return fmt.Errorf("schema mismatch at position %d: expected column %q, got %q",
				i, refField.Name(), newField.Name())
		}

		if !sr.typesCompatible(refField, newField) {
			return fmt.Errorf("schema mismatch: column %q has incompatible types: %v vs %v",
				refField.Name(), refField.Type(), newField.Type())
		}
	}

	return nil
}

// validateByName validates by column names match mode
func (sr *SchemaRegistry) validateByName(schema *parquet.Schema) error {
	refFields := sr.reference.Fields()
	newFields := schema.Fields()

	newFieldMap := make(map[string]parquet.Field)
	for _, field := range newFields {
		newFieldMap[field.Name()] = field
	}

	for _, refField := range refFields {
		newField, exists := newFieldMap[refField.Name()]
		if !exists {
			return fmt.Errorf("schema mismatch: missing column %q", refField.Name())
		}

		if !sr.typesCompatible(refField, newField) {
			return fmt.Errorf("schema mismatch: column %q has incompatible types: %v vs %v",
				refField.Name(), refField.Type(), newField.Type())
		}
	}

	return nil
}

// typesCompatible checks if types are compatible
func (sr *SchemaRegistry) typesCompatible(field1, field2 parquet.Field) bool {
	type1 := field1.Type()
	type2 := field2.Type()

	if type1 == nil || type2 == nil {
		return false
	}

	return type1.String() == type2.String()
}

// GetRowType returns unified reflect.Type
func (sr *SchemaRegistry) GetRowType() reflect.Type {
	return sr.rowType
}

// GetReferenceSchema returns reference schema
func (sr *SchemaRegistry) GetReferenceSchema() *parquet.Schema {
	return sr.reference
}

// GetFieldNames returns all fields' names
func (sr *SchemaRegistry) GetFieldNames() []string {
	if sr.reference == nil {
		return nil
	}
	names := make([]string, 0, len(sr.fields))
	for _, field := range sr.reference.Fields() {
		names = append(names, field.Name())
	}
	return names
}

// createRowType creates dynamic Go type based on parquet schema
func createRowType(schema *parquet.Schema) reflect.Type {
	fieldsByName := make(map[string]reflect.StructField)

	for _, field := range schema.Fields() {
		fieldType := getGoTypeForField(field)
		fieldName := makeExportedName(field.Name())

		if _, ok := fieldsByName[fieldName]; !ok {
			increment := 1
			for {
				increment++
				fieldName = fieldName + strconv.Itoa(increment)
				if _, ok := fieldsByName[fieldName]; !ok {
					break
				}
			}
		}

		sf := reflect.StructField{
			Name: fieldName,
			Type: fieldType,
			Tag:  reflect.StructTag(fmt.Sprintf(`parquet:",name=%s"`, field.Name())),
		}

		if !isExported(fieldName) {
			sf.PkgPath = "ru.tbank.parquet/query"
		}

		fieldsByName[fieldName] = sf
	}

	fields := slices.Collect(maps.Values(fieldsByName))

	return reflect.StructOf(fields)
}

// getGoTypeForField transforms parquet field's type to Go type
func getGoTypeForField(field parquet.Field) reflect.Type {
	if field.Type() == nil {
		return reflect.TypeOf(new(interface{})).Elem()
	}

	typeStr := field.Type().String()

	typeUpper := strings.ToUpper(typeStr)

	// STRING
	if strings.Contains(typeUpper, "STRING") {
		return reflect.TypeOf("")
	}

	// TIMESTAMP
	if strings.Contains(typeUpper, "TIMESTAMP") {
		return reflect.TypeOf(int64(0))
	}

	// DATE
	if strings.Contains(typeUpper, "DATE") {
		return reflect.TypeOf(int32(0))
	}

	// TIME
	if strings.Contains(typeUpper, "TIME") && !strings.Contains(typeUpper, "TIMESTAMP") {
		return reflect.TypeOf(int64(0))
	}

	// Basic types
	switch typeStr {
	case "BOOLEAN":
		return reflect.TypeOf(false)
	case "INT32":
		return reflect.TypeOf(int32(0))
	case "INT64":
		return reflect.TypeOf(int64(0))
	case "FLOAT":
		return reflect.TypeOf(float32(0))
	case "DOUBLE":
		return reflect.TypeOf(float64(0))
	case "BYTE_ARRAY":
		return reflect.TypeOf([]byte{})
	case "FIXED_LEN_BYTE_ARRAY":
		return reflect.TypeOf([]byte{})
	default:
		return reflect.TypeOf(new(interface{})).Elem()
	}
}

// makeExportedName creates exported field's name from column's name
func makeExportedName(name string) string {
	if len(name) == 0 {
		return "Field"
	}

	var result strings.Builder
	skipNext := false

	for i, r := range name {
		if r == '_' || r == ' ' || r == '-' || r == '.' {
			skipNext = true
			continue
		}

		if skipNext || i == 0 {
			result.WriteRune(toUpper(r))
			skipNext = false
		} else {
			result.WriteRune(r)
		}
	}

	resultStr := result.String()
	if len(resultStr) == 0 {
		return "Field"
	}

	first := resultStr[0]
	if first >= 'a' && first <= 'z' {
		resultStr = strings.ToUpper(string(first)) + resultStr[1:]
	}

	return resultStr
}

func toUpper(r rune) rune {
	if r >= 'a' && r <= 'z' {
		return r - 'a' + 'A'
	}
	return r
}

// isExported checks if a field name is exported
func isExported(name string) bool {
	if len(name) == 0 {
		return false
	}
	first := name[0]
	return first >= 'A' && first <= 'Z'
}
