package query

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Тестовые структуры должны быть на уровне пакета для использования в generic

// TR1 — базовая тестовая запись
type TR1 struct {
	ID   int64  `parquet:"id"`
	Name string `parquet:"name"`
}

// TR2 — запись с bool полем
type TR2 struct {
	ID     int64  `parquet:"id"`
	Name   string `parquet:"name"`
	Active bool   `parquet:"active"`
}

// TR3 — запись с score
type TR3 struct {
	ID    int64  `parquet:"id"`
	Name  string `parquet:"name"`
	Score int64  `parquet:"score"`
}

// TR4 — простая запись
type TR4 struct {
	ID int64 `parquet:"id"`
}

// TR5 — запись с email
type TR5 struct {
	ID    int64  `parquet:"id"`
	Name  string `parquet:"name"`
	Email string `parquet:"email"`
}

// TestEngine_Execute_Basic тестирует базовое выполнение запросов
func TestEngine_Execute_Basic(t *testing.T) {
	tmpDir := t.TempDir()
	testFile := filepath.Join(tmpDir, "test.parquet")

	records := []TR1{
		{ID: 1, Name: "Alice"},
		{ID: 2, Name: "Bob"},
		{ID: 3, Name: "Charlie"},
	}

	writeParquet(t, testFile, records)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)

	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("select all", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 3)
	})

	t.Run("select with limit", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet LIMIT 2")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2)
	})

	t.Run("select specific columns", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT name FROM test.parquet")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 3)
		assert.Contains(t, results.Rows[0], "name")
	})
}

// TestEngine_Execute_Where тестирует фильтрацию WHERE
func TestEngine_Execute_Where(t *testing.T) {
	tmpDir := t.TempDir()
	testFile := filepath.Join(tmpDir, "test.parquet")

	records := []TR2{
		{ID: 1, Name: "Alice", Active: true},
		{ID: 2, Name: "Bob", Active: false},
		{ID: 3, Name: "Charlie", Active: true},
	}

	writeParquet(t, testFile, records)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("where equals number", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet WHERE id = 2")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 1)
	})

	t.Run("where greater than", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet WHERE id > 1")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2)
	})

	t.Run("where boolean true", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet WHERE active = TRUE")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2)
	})

	t.Run("where boolean false", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet WHERE active = FALSE")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 1)
	})
}

// TestEngine_Execute_OrderBy тестирует сортировку
func TestEngine_Execute_OrderBy(t *testing.T) {
	tmpDir := t.TempDir()
	testFile := filepath.Join(tmpDir, "test.parquet")

	records := []TR3{
		{ID: 1, Name: "Alice", Score: 85},
		{ID: 2, Name: "Bob", Score: 92},
		{ID: 3, Name: "Charlie", Score: 78},
	}

	writeParquet(t, testFile, records)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("order by desc", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet ORDER BY score DESC")
		require.NoError(t, err)
		require.Len(t, results.Rows, 3)
		assert.Equal(t, int64(92), results.Rows[0]["score"])
	})

	t.Run("order by asc", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet ORDER BY score ASC")
		require.NoError(t, err)
		require.Len(t, results.Rows, 3)
		assert.Equal(t, int64(78), results.Rows[0]["score"])
	})
}

// TestEngine_Execute_OffsetLimit тестирует OFFSET и LIMIT
func TestEngine_Execute_OffsetLimit(t *testing.T) {
	tmpDir := t.TempDir()
	testFile := filepath.Join(tmpDir, "test.parquet")

	records := []TR4{
		{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5},
	}

	writeParquet(t, testFile, records)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("limit only", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet LIMIT 3")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 3)
	})

	t.Run("offset and limit", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet LIMIT 2 OFFSET 2")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2)
	})

	t.Run("offset exceeds count", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test.parquet LIMIT 2 OFFSET 10")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 0)
	})
}

// TestEngine_MultipleFiles тестирует работу с несколькими файлами
func TestEngine_MultipleFiles(t *testing.T) {
	tmpDir := t.TempDir()

	file1 := filepath.Join(tmpDir, "part1.parquet")
	file2 := filepath.Join(tmpDir, "part2.parquet")

	records1 := []TR1{
		{ID: 1, Name: "Alice"},
		{ID: 2, Name: "Bob"},
	}

	records2 := []TR1{
		{ID: 3, Name: "Charlie"},
		{ID: 4, Name: "David"},
	}

	writeParquet(t, file1, records1)
	writeParquet(t, file2, records2)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	results, err := engine.Execute(ctx, "SELECT * FROM part1.parquet")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 4)
}

// TestEngine_SchemaMismatch тестирует валидацию схем
func TestEngine_SchemaMismatch(t *testing.T) {
	tmpDir := t.TempDir()

	file1 := filepath.Join(tmpDir, "file1.parquet")
	file2 := filepath.Join(tmpDir, "file2.parquet")

	writeParquet(t, file1, []TR1{{ID: 1, Name: "Alice"}})
	writeParquet(t, file2, []TR5{{ID: 2, Name: "Bob", Email: "bob@test.com"}})

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)

	engine := NewEngine(dataSource)
	ctx := context.Background()

	results, err := engine.Execute(ctx, "SELECT * FROM file1.parquet")
	require.NoError(t, err)
	assert.NotEmpty(t, results.Rows)
}

// TestEngine_EmptyFile тестирует пустой файл
func TestEngine_EmptyFile(t *testing.T) {
	tmpDir := t.TempDir()
	testFile := filepath.Join(tmpDir, "empty.parquet")

	writeParquet(t, testFile, []TR4{})

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	results, err := engine.Execute(ctx, "SELECT * FROM empty.parquet")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 0)
}

// TestEngine_NoFiles тестирует отсутствие файлов
func TestEngine_NoFiles(t *testing.T) {
	tmpDir := t.TempDir()

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	_, err = engine.Execute(ctx, "SELECT * FROM *.parquet")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no parquet files found")
}

// TestEngine_InvalidQuery тестирует невалидные запросы
func TestEngine_InvalidQuery(t *testing.T) {
	tmpDir := t.TempDir()

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("no from clause", func(t *testing.T) {
		_, err := engine.Execute(ctx, "SELECT *")
		assert.Error(t, err)
	})

	t.Run("empty query", func(t *testing.T) {
		_, err := engine.Execute(ctx, "")
		assert.Error(t, err)
	})
}

// writeParquet записывает тестовые данные в parquet файл
func writeParquet[T any](t *testing.T, path string, records []T) {
	t.Helper()

	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	writer := parquet.NewGenericWriter[T](f)
	_, err = writer.Write(records)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
}

// TR6 — запись с nullable полями для тестов IS NULL / IS NOT NULL
type TR6 struct {
	ID   int64   `parquet:"id"`
	Name string  `parquet:"name"`
	Age  *int64  `parquet:"age"`
	City *string `parquet:"city"`
}

// TestEngine_Execute_IsNull тестирует IS NULL / IS NOT NULL
func TestEngine_Execute_IsNull(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test_nulls.parquet")

	age1 := int64(25)
	age2 := int64(30)
	city1 := "Moscow"
	city2 := "London"

	records := []TR6{
		{ID: 1, Name: "Alice", Age: &age1, City: &city1}, // оба не NULL
		{ID: 2, Name: "Bob", Age: nil, City: nil},        // оба NULL
		{ID: 3, Name: "Charlie", Age: &age2, City: nil},  // Age не NULL, City NULL
		{ID: 4, Name: "Diana", Age: nil, City: &city2},   // Age NULL, City не NULL
	}

	writeParquet(t, path, records)

	dataSource, err := NewFileSystemSource(tmpDir)
	require.NoError(t, err)
	engine := NewEngine(dataSource)
	ctx := context.Background()

	t.Run("IS NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE age IS NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2) // Bob и Diana
		assert.Equal(t, int64(2), results.Rows[0]["id"])
		assert.Equal(t, int64(4), results.Rows[1]["id"])
	})

	t.Run("IS NOT NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE age IS NOT NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2) // Alice и Charlie
		assert.Equal(t, int64(1), results.Rows[0]["id"])
		assert.Equal(t, int64(3), results.Rows[1]["id"])
	})

	t.Run("City IS NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE city IS NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2) // Bob и Charlie
		assert.Equal(t, int64(2), results.Rows[0]["id"])
		assert.Equal(t, int64(3), results.Rows[1]["id"])
	})

	t.Run("City IS NOT NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE city IS NOT NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 2) // Alice и Diana
		assert.Equal(t, int64(1), results.Rows[0]["id"])
		assert.Equal(t, int64(4), results.Rows[1]["id"])
	})

	t.Run("Age IS NULL AND City IS NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE age IS NULL AND city IS NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 1) // только Bob
		assert.Equal(t, int64(2), results.Rows[0]["id"])
	})

	t.Run("Age IS NOT NULL AND City IS NOT NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE age IS NOT NULL AND city IS NOT NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 1) // только Alice
		assert.Equal(t, int64(1), results.Rows[0]["id"])
	})

	t.Run("Age IS NULL OR City IS NULL", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE age IS NULL OR city IS NULL")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 3) // Bob, Charlie, Diana
	})

	t.Run("contradictory condition", func(t *testing.T) {
		results, err := engine.Execute(ctx, "SELECT * FROM test_nulls.parquet WHERE (age IS NULL AND city IS NULL) AND (age IS NOT NULL AND city IS NOT NULL)")
		require.NoError(t, err)
		assert.Len(t, results.Rows, 0) // противоречивое условие
	})
}

// TestCheckSimpleConditionStats проверяет chunk-level predicate pushdown:
// операторы >= и <= должны использовать правильные границы (max/min).
func TestCheckSimpleConditionStats(t *testing.T) {
	e := &Engine{}
	// chunk колонки: min=10, max=20
	stats := map[string]columnStats{
		"col": {min: int64(10), max: int64(20), has: true, nulls: 0, values: 100},
	}

	right := func(s string) *Operand { return parseValue(s) }
	left := &Operand{Column: "col"}

	tests := []struct {
		op       string
		val      string
		wantRead bool
	}{
		{">", "15", true},   // max=20 > 15
		{">", "25", false},  // max=20 > 25? нет
		{">=", "20", true},  // max=20 >= 20
		{">=", "25", false}, // max=20 >= 25? нет
		{"<", "5", false},   // min=10 < 5? нет
		{"<", "15", true},   // min=10 < 15
		{"<=", "10", true},  // min=10 <= 10
		{"<=", "5", false},  // min=10 <= 5? нет
		{"=", "15", true},   // 10 <= 15 <= 20
		{"=", "5", false},   // 10 <= 5? нет
	}

	for _, tt := range tests {
		t.Run(tt.op+"_"+tt.val, func(t *testing.T) {
			got := e.checkSimpleCondition(left, tt.op, right(tt.val), stats)
			assert.Equal(t, tt.wantRead, got, "%s %s", tt.op, tt.val)
		})
	}
}
