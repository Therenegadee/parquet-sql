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

// aggRecord — record with nullable fields for aggregate tests.
type aggRecord struct {
	ID    int64   `parquet:"id"`
	Name  string  `parquet:"name"`
	Score *int64  `parquet:"score"`
	City  *string `parquet:"city"`
}

// writeAggParquet writes records to a temp parquet file and returns the
// data source rooted at the file's directory.
func writeAggParquet(t *testing.T, records []aggRecord) DataSource {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "data.parquet")

	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	w := parquet.NewGenericWriter[aggRecord](f)
	_, err = w.Write(records)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	src, err := NewFileSystemSource(dir)
	require.NoError(t, err)
	return src
}

// aggRowValues builds a small representative dataset:
//
//	id  name      score  city
//	1   Alice     90     Moscow
//	2   Bob       NULL    Moscow
//	3   Charlie   70     London
//	4   Diana     90     NULL
//	5   Eve       NULL    NULL
func aggRowValues() []aggRecord {
	score90 := int64(90)
	score70 := int64(70)
	moscow := "Moscow"
	london := "London"

	return []aggRecord{
		{ID: 1, Name: "Alice", Score: &score90, City: &moscow},
		{ID: 2, Name: "Bob", Score: nil, City: &moscow},
		{ID: 3, Name: "Charlie", Score: &score70, City: &london},
		{ID: 4, Name: "Diana", Score: &score90, City: nil},
		{ID: 5, Name: "Eve", Score: nil, City: nil},
	}
}

func TestCount_All(t *testing.T) {
	engine := NewEngine(writeAggParquet(t, aggRowValues()))
	ctx := context.Background()

	t.Run("count star all rows", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(5), res.Rows[0]["COUNT(*)"])
	})

	t.Run("count column ignores nulls", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(score) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(3), res.Rows[0]["COUNT(score)"])
	})

	t.Run("count string column ignores nulls", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(city) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(3), res.Rows[0]["COUNT(city)"])
	})

	t.Run("count distinct non-null values", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(DISTINCT score) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(DISTINCT score)"])
	})

	t.Run("count distinct strings", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(DISTINCT city) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(DISTINCT city)"])
	})

	t.Run("count with alias", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(*) AS total FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(5), res.Rows[0]["total"])
		assert.NotContains(t, res.Rows[0], "COUNT(*)")
	})

	t.Run("count case insensitive", func(t *testing.T) {
		res, err := engine.Execute(ctx, "select count(*) from data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(5), res.Rows[0]["COUNT(*)"])
	})
}

func TestCount_Where(t *testing.T) {
	engine := NewEngine(writeAggParquet(t, aggRowValues()))
	ctx := context.Background()

	t.Run("count star with where", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM data.parquet WHERE score > 80")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(*)"])
	})

	t.Run("count column with where", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(score) FROM data.parquet WHERE city = 'Moscow'")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		// Moscow group: Alice(90) and Bob(NULL) → only one non-null score.
		assert.Equal(t, int64(1), res.Rows[0]["COUNT(score)"])
	})

	t.Run("count star with is null", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM data.parquet WHERE score IS NULL")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(*)"])
	})

	t.Run("count with compound where", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT COUNT(*) FROM data.parquet WHERE city IS NOT NULL AND score IS NOT NULL")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		// Alice, Charlie (London) → 2 (Diana has null city).
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(*)"])
	})
}

func TestCount_GroupBy(t *testing.T) {
	engine := NewEngine(writeAggParquet(t, aggRowValues()))
	ctx := context.Background()

	t.Run("count star group by city", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(*) FROM data.parquet GROUP BY city ORDER BY city")
		require.NoError(t, err)
		require.Len(t, res.Rows, 3)
		// Groups: NULL(2), London(1), Moscow(2) — ordered by city string.
		byCity := make(map[string]int64)
		for _, r := range res.Rows {
			city, _ := r["city"].(string)
			byCity[city] = r["COUNT(*)"].(int64)
		}
		assert.Equal(t, int64(1), byCity["London"])
		assert.Equal(t, int64(2), byCity["Moscow"])
		assert.Equal(t, int64(2), byCity[""]) // NULL city
	})

	t.Run("count non-null per group", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(score) FROM data.parquet GROUP BY city ORDER BY city")
		require.NoError(t, err)
		require.Len(t, res.Rows, 3)
		byCity := make(map[string]int64)
		for _, r := range res.Rows {
			city, _ := r["city"].(string)
			byCity[city] = r["COUNT(score)"].(int64)
		}
		// Moscow: Alice(90)+Bob(NULL)=1; London: Charlie=1; NULL city: Diana=1.
		assert.Equal(t, int64(1), byCity["Moscow"])
		assert.Equal(t, int64(1), byCity["London"])
		assert.Equal(t, int64(1), byCity[""])
	})

	t.Run("count group by with alias and limit", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(*) AS n FROM data.parquet GROUP BY city ORDER BY n DESC LIMIT 2")
		require.NoError(t, err)
		require.Len(t, res.Rows, 2)
		// Top-2 by count: Moscow(2) and NULL-city(2) (tie, either order).
		assert.Equal(t, int64(2), res.Rows[0]["n"])
		assert.Equal(t, int64(2), res.Rows[1]["n"])
	})

	t.Run("count group by two columns", func(t *testing.T) {
		// Add a second group column to disambiguate rows with same city.
		// city+score-is-null grouping yields 4 distinct groups here.
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(*) FROM data.parquet GROUP BY city, score")
		require.NoError(t, err)
		// Distinct (city, score) combos: (Moscow,90),(Moscow,NULL),(London,70),(NULL,90),(NULL,NULL) = 5.
		assert.Len(t, res.Rows, 5)
	})
}

func TestCount_EdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("count of empty file", func(t *testing.T) {
		engine := NewEngine(writeAggParquet(t, []aggRecord{}))
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(0), res.Rows[0]["COUNT(*)"])
	})

	t.Run("count column of empty file", func(t *testing.T) {
		engine := NewEngine(writeAggParquet(t, []aggRecord{}))
		res, err := engine.Execute(ctx, "SELECT COUNT(score) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(0), res.Rows[0]["COUNT(score)"])
	})

	t.Run("count distinct on empty file", func(t *testing.T) {
		engine := NewEngine(writeAggParquet(t, []aggRecord{}))
		res, err := engine.Execute(ctx, "SELECT COUNT(DISTINCT score) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(0), res.Rows[0]["COUNT(DISTINCT score)"])
	})

	t.Run("count star of all-null column returns row count", func(t *testing.T) {
		engine := NewEngine(writeAggParquet(t, aggRowValues()))
		// COUNT(*) counts rows even when every value is NULL.
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM data.parquet WHERE score IS NULL")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(*)"])
	})

	t.Run("multiple aggregates in one select", func(t *testing.T) {
		engine := NewEngine(writeAggParquet(t, aggRowValues()))
		res, err := engine.Execute(ctx,
			"SELECT COUNT(*), COUNT(score), COUNT(DISTINCT score) FROM data.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(5), res.Rows[0]["COUNT(*)"])
		assert.Equal(t, int64(3), res.Rows[0]["COUNT(score)"])
		assert.Equal(t, int64(2), res.Rows[0]["COUNT(DISTINCT score)"])
	})
}

func TestCount_MultipleFiles(t *testing.T) {
	dir := t.TempDir()
	records := aggRowValues()

	// Split the same dataset across two files.
	f1 := filepath.Join(dir, "part1.parquet")
	f2 := filepath.Join(dir, "part2.parquet")

	writeAggFile(t, f1, records[:3])
	writeAggFile(t, f2, records[3:])

	src, err := NewFileSystemSource(dir)
	require.NoError(t, err)
	engine := NewEngine(src)
	ctx := context.Background()

	t.Run("count across files", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(*) FROM *.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(5), res.Rows[0]["COUNT(*)"])
	})

	t.Run("count column across files", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT COUNT(score) FROM *.parquet")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.Equal(t, int64(3), res.Rows[0]["COUNT(score)"])
	})

	t.Run("count group by across files", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(*) FROM *.parquet GROUP BY city ORDER BY city")
		require.NoError(t, err)
		require.Len(t, res.Rows, 3)
		byCity := make(map[string]int64)
		for _, r := range res.Rows {
			city, _ := r["city"].(string)
			byCity[city] = r["COUNT(*)"].(int64)
		}
		assert.Equal(t, int64(1), byCity["London"])
		assert.Equal(t, int64(2), byCity["Moscow"])
		assert.Equal(t, int64(2), byCity[""])
	})
}

func writeAggFile(t *testing.T, path string, records []aggRecord) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	w := parquet.NewGenericWriter[aggRecord](f)
	_, err = w.Write(records)
	require.NoError(t, err)
	require.NoError(t, w.Close())
}

func TestCount_ColumnOrder(t *testing.T) {
	engine := NewEngine(writeAggParquet(t, aggRowValues()))
	ctx := context.Background()

	t.Run("aggregate query preserves select order", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT city, COUNT(*) AS n FROM data.parquet GROUP BY city")
		require.NoError(t, err)
		// SELECT lists city before the aggregate; Columns must match.
		assert.Equal(t, []string{"city", "n"}, res.Columns)
	})

	t.Run("aggregate before column keeps select order", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT COUNT(*) AS n, city FROM data.parquet GROUP BY city")
		require.NoError(t, err)
		assert.Equal(t, []string{"n", "city"}, res.Columns)
	})

	t.Run("multiple aggregates order", func(t *testing.T) {
		res, err := engine.Execute(ctx,
			"SELECT COUNT(*) AS a, COUNT(score) AS b, COUNT(DISTINCT city) AS c FROM data.parquet")
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "c"}, res.Columns)
	})

	t.Run("plain select preserves order", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT name, id, city FROM data.parquet")
		require.NoError(t, err)
		assert.Equal(t, []string{"name", "id", "city"}, res.Columns)
	})

	t.Run("select star returns schema order", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT * FROM data.parquet")
		require.NoError(t, err)
		require.NotEmpty(t, res.Columns)
		// Schema order: id, name, score, city (from the aggRecord struct tags).
		assert.Equal(t, []string{"id", "name", "score", "city"}, res.Columns)
	})
}

func TestCount_Validation(t *testing.T) {
	engine := NewEngine(writeAggParquet(t, aggRowValues()))
	ctx := context.Background()

	t.Run("non-group column with aggregate is rejected", func(t *testing.T) {
		_, err := engine.Execute(ctx, "SELECT name, COUNT(*) FROM data.parquet")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must appear in the GROUP BY")
	})

	t.Run("non-group column not in group by is rejected", func(t *testing.T) {
		_, err := engine.Execute(ctx, "SELECT name, COUNT(*) FROM data.parquet GROUP BY city")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must appear in the GROUP BY")
	})

	t.Run("group column alongside aggregate is allowed", func(t *testing.T) {
		res, err := engine.Execute(ctx, "SELECT city, COUNT(*) FROM data.parquet GROUP BY city")
		require.NoError(t, err)
		assert.NotEmpty(t, res.Rows)
	})
}
