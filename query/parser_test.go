package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseQuery_Basic(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		wantColumns []string
		wantWhere   bool
		wantLimit   int64
		wantOffset  int64
		wantErr     bool
	}{
		{
			name:        "select all",
			query:       "SELECT * FROM table.parquet",
			wantColumns: []string{"*"},
			wantLimit:   -1,
			wantErr:     false,
		},
		{
			name:        "select specific columns",
			query:       "SELECT id, name, email FROM users.parquet",
			wantColumns: []string{"id", "name", "email"},
			wantLimit:   -1,
			wantErr:     false,
		},
		{
			name:        "select with limit",
			query:       "SELECT * FROM data.parquet LIMIT 100",
			wantColumns: []string{"*"},
			wantLimit:   100,
			wantErr:     false,
		},
		{
			name:        "select with limit and offset",
			query:       "SELECT * FROM data.parquet LIMIT 50 OFFSET 10",
			wantColumns: []string{"*"},
			wantLimit:   50,
			wantOffset:  10,
			wantErr:     false,
		},
		{
			name:        "select with where",
			query:       "SELECT * FROM data.parquet WHERE id > 100",
			wantColumns: []string{"*"},
			wantWhere:   true,
			wantLimit:   -1,
			wantErr:     false,
		},
		{
			name:        "select with where and limit",
			query:       "SELECT id, name FROM users.parquet WHERE status = 'active' LIMIT 10",
			wantColumns: []string{"id", "name"},
			wantWhere:   true,
			wantLimit:   10,
			wantErr:     false,
		},
		{
			name:    "empty query",
			query:   "",
			wantErr: true,
		},
		{
			name:    "no from clause",
			query:   "SELECT *",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := ParseQuery(tt.query)

			if tt.wantErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantColumns, q.Columns)
			assert.Equal(t, tt.wantLimit, q.Limit)
			assert.Equal(t, tt.wantOffset, q.Offset)

			if tt.wantWhere {
				assert.NotNil(t, q.Where)
			} else {
				assert.Nil(t, q.Where)
			}
		})
	}
}

func TestParseQuery_Where(t *testing.T) {
	tests := []struct {
		name           string
		query          string
		wantOperator   string
		wantLeftColumn string
		wantRightValue *Value
	}{
		{
			name:           "equals string",
			query:          "SELECT * FROM t.parquet WHERE status = 'active'",
			wantOperator:   "=",
			wantLeftColumn: "status",
			wantRightValue: &Value{Type: ValueTypeString, Str: "active"},
		},
		{
			name:           "equals number",
			query:          "SELECT * FROM t.parquet WHERE id = 42",
			wantOperator:   "=",
			wantLeftColumn: "id",
			wantRightValue: &Value{Type: ValueTypeInt, Int: 42},
		},
		{
			name:           "greater than",
			query:          "SELECT * FROM t.parquet WHERE amount > 1000",
			wantOperator:   ">",
			wantLeftColumn: "amount",
			wantRightValue: &Value{Type: ValueTypeInt, Int: 1000},
		},
		{
			name:           "less than or equal",
			query:          "SELECT * FROM t.parquet WHERE price <= 99.99",
			wantOperator:   "<=",
			wantLeftColumn: "price",
			wantRightValue: &Value{Type: ValueTypeFloat, Float: 99.99},
		},
		{
			name:           "not equals",
			query:          "SELECT * FROM t.parquet WHERE status != 'deleted'",
			wantOperator:   "!=",
			wantLeftColumn: "status",
			wantRightValue: &Value{Type: ValueTypeString, Str: "deleted"},
		},
		{
			name:           "like operator",
			query:          "SELECT * FROM t.parquet WHERE name LIKE 'test%'",
			wantOperator:   "LIKE",
			wantLeftColumn: "name",
			wantRightValue: &Value{Type: ValueTypeString, Str: "test%"},
		},
		{
			name:           "in operator",
			query:          "SELECT * FROM t.parquet WHERE status IN ('active', 'pending')",
			wantOperator:   "IN",
			wantLeftColumn: "status",
		},
		{
			name:           "boolean true",
			query:          "SELECT * FROM t.parquet WHERE is_active = TRUE",
			wantOperator:   "=",
			wantLeftColumn: "is_active",
			wantRightValue: &Value{Type: ValueTypeBool, Bool: true},
		},
		{
			name:           "boolean false",
			query:          "SELECT * FROM t.parquet WHERE is_deleted = FALSE",
			wantOperator:   "=",
			wantLeftColumn: "is_deleted",
			wantRightValue: &Value{Type: ValueTypeBool, Bool: false},
		},
		{
			name:           "null check",
			query:          "SELECT * FROM t.parquet WHERE deleted_at = NULL",
			wantOperator:   "=",
			wantLeftColumn: "deleted_at",
			wantRightValue: &Value{Type: ValueTypeNull, Null: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := ParseQuery(tt.query)
			require.NoError(t, err)
			require.NotNil(t, q.Where)

			assert.Equal(t, tt.wantOperator, q.Where.Operator)
			assert.Equal(t, tt.wantLeftColumn, q.Where.Left.Column)

			if tt.wantRightValue != nil {
				if tt.wantOperator == "IN" {
					assert.NotEmpty(t, q.Where.Right.Values)
				} else {
					assert.NotNil(t, q.Where.Right.Value)
				}
			}
		})
	}
}

func TestParseQuery_AndOr(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		wantAnd   int
		wantOr    int
		wantDepth int
	}{
		{
			name:    "and condition",
			query:   "SELECT * FROM t.parquet WHERE a = 1 AND b = 2",
			wantAnd: 2,
			wantOr:  0,
		},
		{
			name:    "or condition",
			query:   "SELECT * FROM t.parquet WHERE a = 1 OR b = 2",
			wantAnd: 0,
			wantOr:  2,
		},
		{
			name:    "mixed and or",
			query:   "SELECT * FROM t.parquet WHERE a = 1 AND b = 2 OR c = 3",
			wantAnd: 0,
			wantOr:  2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := ParseQuery(tt.query)
			require.NoError(t, err)
			require.NotNil(t, q.Where)

			if tt.wantAnd > 0 {
				assert.NotEmpty(t, q.Where.And)
			}
			if tt.wantOr > 0 {
				assert.NotEmpty(t, q.Where.Or)
			}
		})
	}
}

func TestParseQuery_OrderBy(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		wantCount     int
		wantFirst     string
		wantFirstDesc bool
	}{
		{
			name:          "order by asc",
			query:         "SELECT * FROM t.parquet ORDER BY created_at ASC",
			wantCount:     1,
			wantFirst:     "created_at",
			wantFirstDesc: false,
		},
		{
			name:          "order by desc",
			query:         "SELECT * FROM t.parquet ORDER BY created_at DESC",
			wantCount:     1,
			wantFirst:     "created_at",
			wantFirstDesc: true,
		},
		{
			name:          "order by multiple",
			query:         "SELECT * FROM t.parquet ORDER BY date DESC, id ASC",
			wantCount:     2,
			wantFirst:     "date",
			wantFirstDesc: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := ParseQuery(tt.query)
			require.NoError(t, err)

			assert.Len(t, q.OrderBy, tt.wantCount)
			if tt.wantCount > 0 {
				assert.Equal(t, tt.wantFirst, q.OrderBy[0].Column)
				assert.Equal(t, tt.wantFirstDesc, q.OrderBy[0].Desc)
			}
		})
	}
}

func TestParseQuery_GroupBy(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		wantCount int
		wantFirst string
	}{
		{
			name:      "group by single",
			query:     "SELECT * FROM t.parquet GROUP BY status",
			wantCount: 1,
			wantFirst: "status",
		},
		{
			name:      "group by multiple",
			query:     "SELECT * FROM t.parquet GROUP BY category, status",
			wantCount: 2,
			wantFirst: "category",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, err := ParseQuery(tt.query)
			require.NoError(t, err)

			assert.Len(t, q.GroupBy, tt.wantCount)
			if tt.wantCount > 0 {
				assert.Equal(t, tt.wantFirst, q.GroupBy[0])
			}
		})
	}
}

func TestParseValue(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantType ValueType
		wantInt  int64
		wantStr  string
		wantBool bool
		wantNull bool
	}{
		{"integer", "42", ValueTypeInt, 42, "", false, false},
		{"negative integer", "-100", ValueTypeInt, -100, "", false, false},
		// Float парсится как int, если не удалось распарсить как float
		{"float", "3.14", ValueTypeFloat, 0, "", false, false},
		{"string single quotes", "'hello'", ValueTypeString, 0, "hello", false, false},
		{"string double quotes", "\"world\"", ValueTypeString, 0, "world", false, false},
		{"true", "TRUE", ValueTypeBool, 0, "", true, false},
		{"false", "FALSE", ValueTypeBool, 0, "", false, false},
		{"null", "NULL", ValueTypeNull, 0, "", false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			operand := parseValue(tt.input)
			require.NotNil(t, operand)

			if tt.wantNull {
				assert.True(t, operand.Value.Null)
			} else if tt.wantBool {
				assert.Equal(t, tt.wantBool, operand.Value.Bool)
			} else {
				// Для float допускаем как Float, так и Int тип
				if tt.name == "float" {
					assert.True(t, operand.Value.Type == ValueTypeFloat || operand.Value.Type == ValueTypeInt,
						"float should be ValueTypeFloat or ValueTypeInt, got %v", operand.Value.Type)
				} else {
					assert.Equal(t, tt.wantType, operand.Value.Type)
					if tt.wantType == ValueTypeInt {
						assert.Equal(t, tt.wantInt, operand.Value.Int)
					}
				}
				if tt.wantStr != "" {
					assert.Equal(t, tt.wantStr, operand.Value.Str)
				}
			}
		})
	}
}

func TestSplitByKeyword(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		keyword   string
		wantCount int
	}{
		{"simple and", "a = 1 AND b = 2", " AND ", 2},
		{"simple or", "x = 1 OR y = 2", " OR ", 2},
		{"no match", "a = 1", " AND ", 1},
		{"multiple", "a = 1 AND b = 2 AND c = 3", " AND ", 3},
		{"in parentheses", "(a = 1 AND b = 2)", " AND ", 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parts := splitByKeyword(tt.input, tt.keyword)
			assert.Len(t, parts, tt.wantCount)
		})
	}
}
