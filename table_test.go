package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestPrintTable(t *testing.T) {
	rows := []map[string]interface{}{
		{"id": int64(1), "name": "Alice", "city": "Moscow", "age": int64(25)},
		{"id": int64(2), "name": "Bob", "city": "London", "age": int64(30)},
		{"id": int64(3), "name": "Charlie", "city": nil, "age": nil},
	}
	columns := []string{"id", "name", "city", "age"}

	var buf bytes.Buffer
	printTable(&buf, columns, rows)
	out := buf.String()

	// Header row present with all columns.
	for _, col := range columns {
		if !strings.Contains(out, col) {
			t.Errorf("header missing column %q in output:\n%s", col, out)
		}
	}
	// NULL values render as empty cells (trailing spaces), not "null".
	if strings.Contains(out, "null") {
		t.Errorf("NULL should render as empty cell, got:\n%s", out)
	}
	// Data values present.
	for _, want := range []string{"Alice", "Moscow", "Charlie"} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
}

func TestPrintTable_ColumnOrderPreserved(t *testing.T) {
	// The rendered table must follow the Columns order, not map order.
	rows := []map[string]interface{}{
		{"count": int64(1), "id": "A"},
	}
	columns := []string{"id", "count"}

	var buf bytes.Buffer
	printTable(&buf, columns, rows)
	out := buf.String()

	headerLine := firstLine(out)
	if i, j := strings.Index(headerLine, "id"), strings.Index(headerLine, "count"); i == -1 || j == -1 || i > j {
		t.Errorf("columns not in SELECT order (id before count), header=%q", headerLine)
	}
}

func TestPrintTable_EmptyRows(t *testing.T) {
	var buf bytes.Buffer
	printTable(&buf, []string{"a", "b"}, []map[string]interface{}{})
	out := buf.String()
	// Only the header and separator are rendered for an empty result.
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) != 2 {
		t.Errorf("expected 2 lines (header+separator) for empty result, got %d:\n%s", len(lines), out)
	}
}

func TestPrintTable_WideValues(t *testing.T) {
	rows := []map[string]interface{}{
		{"name": "aVeryLongNameThatExceedsHeaderWidth", "n": int64(1)},
	}
	var buf bytes.Buffer
	printTable(&buf, []string{"name", "n"}, rows)
	// No truncation: the long value must appear intact.
	if !strings.Contains(buf.String(), "aVeryLongNameThatExceedsHeaderWidth") {
		t.Error("long value was truncated")
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i != -1 {
		return s[:i]
	}
	return s
}
