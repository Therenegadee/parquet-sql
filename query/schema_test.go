package query

import (
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSchemaRegistry_Register(t *testing.T) {
	// Создаём тестовую схему
	type TestRecord struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	schema := parquet.SchemaOf(TestRecord{})

	t.Run("first registration succeeds", func(t *testing.T) {
		registry := NewSchemaRegistry(SchemaModeStrict)
		err := registry.Register(schema)
		require.NoError(t, err)
		assert.NotNil(t, registry.GetReferenceSchema())
		assert.NotNil(t, registry.GetRowType())
	})

	t.Run("same schema registration succeeds", func(t *testing.T) {
		registry := NewSchemaRegistry(SchemaModeStrict)
		err := registry.Register(schema)
		require.NoError(t, err)

		// Регистрируем ту же схему снова
		err = registry.Register(schema)
		assert.NoError(t, err)
	})
}

func TestSchemaRegistry_ValidateStrict(t *testing.T) {
	type Record1 struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	type Record2 struct {
		ID     int64  `parquet:"id"`
		Name   string `parquet:"name"`
		Email  string `parquet:"email"`
	}

	schema1 := parquet.SchemaOf(Record1{})
	schema2 := parquet.SchemaOf(Record2{})

	t.Run("different column count fails", func(t *testing.T) {
		registry := NewSchemaRegistry(SchemaModeStrict)
		require.NoError(t, registry.Register(schema1))

		err := registry.Register(schema2)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "schema mismatch")
	})
}

func TestSchemaRegistry_ValidateByName(t *testing.T) {
	// Схемы с одинаковыми колонками, но разным порядком
	type Record1 struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	type Record2 struct {
		Name string `parquet:"name"`
		ID   int64  `parquet:"id"`
	}

	schema1 := parquet.SchemaOf(Record1{})
	schema2 := parquet.SchemaOf(Record2{})

	t.Run("same columns different order succeeds", func(t *testing.T) {
		registry := NewSchemaRegistry(SchemaModeByName)
		require.NoError(t, registry.Register(schema1))

		err := registry.Register(schema2)
		assert.NoError(t, err)
	})

	t.Run("missing column fails", func(t *testing.T) {
		type Record3 struct {
			ID int64 `parquet:"id"`
		}
		schema3 := parquet.SchemaOf(Record3{})

		registry := NewSchemaRegistry(SchemaModeByName)
		require.NoError(t, registry.Register(schema1))

		err := registry.Register(schema3)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "missing column")
	})
}

func TestSchemaRegistry_GetFieldNames(t *testing.T) {
	type TestRecord struct {
		ID       int64  `parquet:"id"`
		Name     string `parquet:"name"`
		Email    string `parquet:"email"`
		IsActive bool   `parquet:"is_active"`
	}

	schema := parquet.SchemaOf(TestRecord{})
	registry := NewSchemaRegistry(SchemaModeStrict)
	require.NoError(t, registry.Register(schema))

	names := registry.GetFieldNames()
	assert.Len(t, names, 4)
	assert.Contains(t, names, "id")
	assert.Contains(t, names, "name")
	assert.Contains(t, names, "email")
	assert.Contains(t, names, "is_active")
}

func TestMakeExportedName(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"simple", "id", "Id"},
		{"already exported", "Id", "Id"},
		{"underscore", "user_id", "UserId"},
		{"multiple underscores", "user_first_name", "UserFirstName"},
		{"double underscore", "__topic__", "Topic"},
		{"spaces", "user name", "UserName"},
		{"dashes", "user-name", "UserName"},
		{"dots", "user.name", "UserName"},
		{"empty", "", "Field"},
		{"only underscores", "___", "Field"},
		{"mixed", "created_at_utc", "CreatedAtUtc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := makeExportedName(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsExported(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected bool
	}{
		{"lowercase", "id", false},
		{"uppercase", "Id", true},
		{"all caps", "ID", true},
		{"underscore prefix", "_id", false},
		{"empty", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isExported(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestGetGoTypeForField(t *testing.T) {
	tests := []struct {
		name     string
		goType   interface{}
		expected string // ожидаемое имя типа
	}{
		{"boolean", false, "bool"},
		// parquet-go использует INT(32,true) и INT(64,true) для int32/int64
		// getGoTypeForField возвращает interface{} для этих типов
		{"int32", int32(0), "interface {}"},
		{"int64", int64(0), "interface {}"},
		{"float32", float32(0), "float32"},
		{"float64", float64(0), "float64"},
		{"string", "", "string"},
		{"byte slice", []byte{}, "[]uint8"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Создаём схему с нужным типом
			var record interface{}
			switch tt.goType.(type) {
			case bool:
				record = struct{ Field bool }{}
			case int32:
				record = struct{ Field int32 }{}
			case int64:
				record = struct{ Field int64 }{}
			case float32:
				record = struct{ Field float32 }{}
			case float64:
				record = struct{ Field float64 }{}
			case string:
				record = struct{ Field string }{}
			case []byte:
				record = struct{ Field []byte }{}
			}

			schema := parquet.SchemaOf(record)
			fields := schema.Fields()
			require.NotEmpty(t, fields)

			fieldType := getGoTypeForField(fields[0])
			assert.Equal(t, tt.expected, fieldType.String())
		})
	}
}

func TestCreateRowType(t *testing.T) {
	type TestRecord struct {
		ID       int64  `parquet:"id"`
		Name     string `parquet:"name"`
		IsActive bool   `parquet:"is_active"`
	}

	schema := parquet.SchemaOf(TestRecord{})
	rowType := createRowType(schema)

	require.NotNil(t, rowType)
	assert.Equal(t, reflect.Struct, rowType.Kind())
	assert.Equal(t, 3, rowType.NumField())

	// Проверяем, что поля экспортируемые
	for i := 0; i < rowType.NumField(); i++ {
		field := rowType.Field(i)
		assert.True(t, field.IsExported(), "Field %s should be exported", field.Name)
	}
}

func TestSchemaRegistry_TypesCompatible(t *testing.T) {
	type Record1 struct {
		ID int64 `parquet:"id"`
	}

	type Record2 struct {
		ID string `parquet:"id"` // Другой тип
	}

	schema1 := parquet.SchemaOf(Record1{})
	schema2 := parquet.SchemaOf(Record2{})

	registry := NewSchemaRegistry(SchemaModeByName)
	require.NoError(t, registry.Register(schema1))

	err := registry.Register(schema2)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "incompatible types")
}
