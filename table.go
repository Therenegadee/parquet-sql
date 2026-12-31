package main

import (
	"fmt"
	"io"
	"strings"
)

// printTable renders rows as an aligned text table similar to the psql console
// output: a header row, a separator line, then the data rows. NULL values are
// shown as empty cells.
func printTable(w io.Writer, columns []string, rows []map[string]interface{}) {
	widths := make([]int, len(columns))
	for i, col := range columns {
		widths[i] = len(col)
	}
	for _, row := range rows {
		for i, col := range columns {
			cell := tableCell(row[col])
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}

	// Header
	var header []string
	for i, col := range columns {
		header = append(header, padRight(col, widths[i]))
	}
	fmt.Fprintln(w, " "+strings.Join(header, " | ")+" ")

	// Separator
	var sep []string
	for _, wd := range widths {
		sep = append(sep, strings.Repeat("-", wd))
	}
	fmt.Fprintln(w, "-"+strings.Join(sep, "-+-")+"-")

	// Data rows
	for _, row := range rows {
		var cells []string
		for i, col := range columns {
			cells = append(cells, padRight(tableCell(row[col]), widths[i]))
		}
		fmt.Fprintln(w, " "+strings.Join(cells, " | ")+" ")
	}
}

// tableCell formats a single value for table output. NULL becomes an empty
// string; everything else is formatted as in JSON (so numbers and strings are
// distinguishable).
func tableCell(v interface{}) string {
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}

func padRight(s string, width int) string {
	if len(s) >= width {
		return s
	}
	return s + strings.Repeat(" ", width-len(s))
}
