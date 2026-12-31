package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"sort"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// Engine executes SQL-like queries on Parquet files
type Engine struct {
	schemaRegistry *SchemaRegistry
	dataSource     DataSource
}

// Result is the outcome of a query: the columns in SELECT order plus the
// resulting rows. Columns is what preserves the requested column order,
// which a bare map cannot (Go sorts map keys when marshalling to JSON).
type Result struct {
	Columns []string
	Rows    []map[string]interface{}
}

func NewEngine(dataSource DataSource) *Engine {
	return &Engine{
		schemaRegistry: NewSchemaRegistry(SchemaModeByName),
		dataSource:     dataSource,
	}
}

// Execute runs a query and returns the result set.
// The returned Result carries Columns in SELECT order.
func (e *Engine) Execute(ctx context.Context, queryStr string) (*Result, error) {
	query, err := ParseQuery(queryStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse query: %w", err)
	}

	// List files
	files, err := e.dataSource.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list files: %w", err)
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no parquet files found")
	}

	// Validate files' schema
	for _, file := range files {
		if err := e.schemaRegistry.Register(file.Schema); err != nil {
			return nil, fmt.Errorf("schema validation failed: %w", err)
		}
	}

	// Get unified row type
	rowType := e.schemaRegistry.GetRowType()
	fieldNames := e.schemaRegistry.GetFieldNames()

	if err := validateQueryColumns(query, fieldNames); err != nil {
		return nil, err
	}

	var allRows []map[string]interface{}

	// For aggregate queries we cannot stop reading early: COUNT depends on
	// every row. For plain queries LIMIT+OFFSET lets us stop once enough rows
	// are collected.
	target := int64(-1)
	if len(query.Aggregates) == 0 && query.Limit >= 0 {
		target = query.Limit + query.Offset
	}

	for _, file := range files {
		rows, done, err := e.readFile(ctx, file, query, rowType, fieldNames, target)
		if err != nil {
			return nil, fmt.Errorf("failed to read file %q: %w", file.Path, err)
		}
		allRows = append(allRows, rows...)

		if done || (target >= 0 && int64(len(allRows)) >= target) {
			break
		}
	}

	// Aggregate path: apply GROUP BY + COUNT to the full row set, then
	// ORDER BY / LIMIT / OFFSET on the resulting groups.
	if len(query.Aggregates) > 0 {
		rows, err := e.applyAggregates(allRows, query)
		if err != nil {
			return nil, err
		}
		return &Result{
			Columns: aggregateColumns(query),
			Rows:    rows,
		}, nil
	}

	// OFFSET
	if query.Offset > 0 {
		if int64(len(allRows)) <= query.Offset {
			return &Result{Rows: []map[string]interface{}{}}, nil
		}
		allRows = allRows[query.Offset:]
	}

	// LIMIT
	if query.Limit >= 0 && int64(len(allRows)) > query.Limit {
		allRows = allRows[:query.Limit]
	}

	// ORDER BY
	if len(query.OrderBy) > 0 {
		sortRows(allRows, query.OrderBy)
	}

	// DISTINCT
	if query.Distinct {
		allRows = deduplicateRows(allRows)
	}

	columns := fieldNames
	if len(query.Columns) > 0 && !(len(query.Columns) == 1 && query.Columns[0] == "*") {
		allRows = projectColumns(allRows, query.Columns)
		columns = query.Columns
	}

	return &Result{
		Columns: columns,
		Rows:    allRows,
	}, nil
}

// validateQueryColumns enforces Postgres-compatible column rules:
//   - Every non-aggregate column in a query that mixes aggregates with plain
//     columns must appear in GROUP BY, otherwise it's a compile error.
func validateQueryColumns(query *Query, fieldNames []string) error {
	if len(query.Aggregates) == 0 {
		return nil
	}

	// Aggregate columns are the ones recognized as COUNT(...) expressions.
	// Group-by columns are allowed alongside aggregates; any other plain
	// column is not.
	groupBySet := make(map[string]bool, len(query.GroupBy))
	for _, g := range query.GroupBy {
		groupBySet[g] = true
	}

	for _, col := range query.Columns {
		if col == "*" {
			continue
		}
		if isAggregateColumn(col) {
			continue
		}
		if !groupBySet[col] {
			return fmt.Errorf(
				"column %q must appear in the GROUP BY clause or be used in an aggregate function",
				col)
		}
	}
	return nil
}

// isAggregateColumn reports whether a SELECT item is an aggregate expression.
func isAggregateColumn(col string) bool {
	expr := stripAlias(col)
	upper := strings.ToUpper(strings.TrimSpace(expr))
	return strings.HasPrefix(upper, "COUNT(") && strings.HasSuffix(upper, ")")
}

// stripAlias removes a trailing "AS <name>" from a SELECT item if present.
func stripAlias(col string) string {
	s := strings.TrimSpace(col)
	if idx := strings.Index(strings.ToUpper(s), " AS "); idx != -1 {
		return strings.TrimSpace(s[:idx])
	}
	return s
}

// aggregateColumns returns the output columns for an aggregate query in the
// order they appear in the SELECT list, honouring AS aliases.
func aggregateColumns(query *Query) []string {
	cols := make([]string, 0, len(query.Columns))
	aggIdx := 0
	for _, col := range query.Columns {
		if col == "*" {
			continue
		}
		if isAggregateColumn(col) {
			if aggIdx < len(query.Aggregates) {
				cols = append(cols, aggregateOutputName(query.Aggregates[aggIdx]))
				aggIdx++
			} else {
				cols = append(cols, stripAlias(col))
			}
		} else {
			cols = append(cols, col)
		}
	}
	return cols
}

// applyAggregates computes aggregate functions (COUNT) over allRows.
// When GROUP BY is present the result has one row per group; otherwise a
// single aggregate row is returned. ORDER BY, LIMIT and OFFSET then apply to
// the aggregate rows (mirroring SQL semantics).
func (e *Engine) applyAggregates(rows []map[string]interface{}, query *Query) ([]map[string]interface{}, error) {
	var result []map[string]interface{}

	if len(query.GroupBy) == 0 {
		result = []map[string]interface{}{aggregateRow(rows, query.Aggregates, nil)}
	} else {
		result = groupRows(rows, query.GroupBy, query.Aggregates)
	}

	if len(query.OrderBy) > 0 {
		sortRows(result, query.OrderBy)
	}

	if query.Offset > 0 {
		if int64(len(result)) <= query.Offset {
			return []map[string]interface{}{}, nil
		}
		result = result[query.Offset:]
	}

	if query.Limit >= 0 && int64(len(result)) > query.Limit {
		result = result[:query.Limit]
	}

	return result, nil
}

// groupRows groups rows by the given columns and computes aggregates per group.
// Output rows carry the group column values plus the aggregate values.
func groupRows(rows []map[string]interface{}, groupBy []string, aggs []AggregateSpec) []map[string]interface{} {
	groups := make(map[string][]map[string]interface{})
	var order []string

	for _, row := range rows {
		key := groupKey(row, groupBy)
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], row)
	}

	result := make([]map[string]interface{}, 0, len(order))
	for _, key := range order {
		groupRows := groups[key]
		// Reconstruct the group column values from the first row of the group.
		var groupVals map[string]interface{}
		if len(groupBy) == 1 {
			groupVals = map[string]interface{}{groupBy[0]: groupRows[0][groupBy[0]]}
		} else {
			groupVals = make(map[string]interface{}, len(groupBy))
			for _, col := range groupBy {
				groupVals[col] = groupRows[0][col]
			}
		}
		result = append(result, aggregateRow(groupRows, aggs, groupVals))
	}

	return result
}

// groupKey builds a string key identifying a group from its column values.
func groupKey(row map[string]interface{}, groupBy []string) string {
	var sb strings.Builder
	for i, col := range groupBy {
		if i > 0 {
			sb.WriteByte('\x00')
		}
		sb.WriteString(fmt.Sprintf("%v", row[col]))
	}
	return sb.String()
}

// aggregateRow computes all aggregate functions over rows and merges them with
// an optional set of group column values.
func aggregateRow(rows []map[string]interface{}, aggs []AggregateSpec, groupVals map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(aggs)+len(groupVals))
	for k, v := range groupVals {
		out[k] = v
	}
	for _, agg := range aggs {
		out[aggregateOutputName(agg)] = computeCount(rows, agg)
	}
	return out
}

// aggregateOutputName returns the key under which an aggregate is reported.
// An explicit AS alias wins; otherwise the canonical COUNT(...) form is used.
func aggregateOutputName(agg AggregateSpec) string {
	if agg.Alias != "" {
		return agg.Alias
	}
	s := "COUNT("
	if agg.Distinct {
		s += "DISTINCT "
	}
	s += agg.Column + ")"
	return s
}

// computeCount implements COUNT semantics: COUNT(*) counts all rows;
// COUNT(column) and COUNT(DISTINCT column) count non-NULL (distinct) values.
func computeCount(rows []map[string]interface{}, agg AggregateSpec) int64 {
	if agg.Column == "*" {
		return int64(len(rows))
	}

	seen := make(map[string]struct{})
	var n int64
	for _, row := range rows {
		v, ok := row[agg.Column]
		if !ok || isNilValue(v) {
			continue
		}
		if agg.Distinct {
			key := fmt.Sprintf("%T:%v", v, v)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
		}
		n++
	}
	return n
}

// isNilValue reports whether a decoded parquet value is NULL.
func isNilValue(v interface{}) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// readFile reads a file and applies filtration. It stops early once
// target rows are collected (target < 0 means no limit) and returns done=true.
func (e *Engine) readFile(
	ctx context.Context,
	file FileMeta,
	query *Query,
	rowType reflect.Type,
	fieldNames []string,
	target int64,
) ([]map[string]interface{}, bool, error) {

	// Open file
	rc, err := e.dataSource.Open(ctx, file.Path)
	if err != nil {
		return nil, false, err
	}
	defer rc.Close()

	var pqFile *parquet.File
	if ra, ok := rc.(io.ReaderAt); ok && file.Size > 0 {
		// Local files implement ReaderAt — read only the needed row groups,
		// so predicate pushdown actually saves I/O.
		pqFile, err = parquet.OpenFile(ra, file.Size)
	} else {
		// Fallback (e.g. S3 body): read the whole file into memory.
		var data []byte
		data, err = io.ReadAll(rc)
		if err == nil {
			pqFile, err = parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		}
	}
	if err != nil {
		return nil, false, err
	}

	var rows []map[string]interface{}

	rowGroups := pqFile.RowGroups()
	md := pqFile.Metadata()
	total := int64(0)
	matched := 0
	skipped := 0

	// Read by row groups for predicate pushdown
	for idx, rowGroup := range rowGroups {
		// Check whether we can skip row group (predicate pushdown)
		if query.Where != nil && idx < len(md.RowGroups) &&
			!e.shouldReadRowGroup(md.RowGroups[idx], query.Where, fieldNames) {
			skipped++
			continue
		}
		matched++

		rowReader := rowGroup.Rows()
		buffer := make([]parquet.Row, 1024)

		for {
			n, err := rowReader.ReadRows(buffer)
			if n > 0 {
				for i := 0; i < n; i++ {
					rowMap := e.rowToMap(buffer[i], fieldNames)

					if query.Where != nil && !e.evaluateWhere(query.Where, rowMap) {
						continue
					}

					rows = append(rows, rowMap)
					total++
				}
			}

			if err != nil {
				rowReader.Close()
				if err.Error() == "EOF" {
					// End of this row group — continue to the next one
					break
				}
				return nil, false, err
			}

			if n < len(buffer) {
				rowReader.Close()
				break
			}
		}

		fmt.Fprintf(os.Stderr, "parquet-sql: %s rowGroup %d/%d selected=%d\n",
			file.Path, idx+1, len(rowGroups), total)

		if target >= 0 && total >= target {
			return rows, true, nil
		}
	}

	fmt.Fprintf(os.Stderr, "parquet-sql: %s rowGroups=%d matched=%d skipped=%d selectedRows=%d done\n",
		file.Path, len(rowGroups), matched, skipped, total)
	return rows, false, nil
}

// columnStats holds decoded chunk-level min/max statistics for one column.
type columnStats struct {
	min, max interface{}
	has      bool
	nulls    int64
	values   int64
}

// shouldReadRowGroup checks whether a row group can be skipped using
// chunk-level statistics from the file footer (falls back to reading if
// statistics are unavailable). ColumnIndex may be absent in files written by
// some tools (e.g. Spark), so we use ColumnMetaData.Statistics instead.
func (e *Engine) shouldReadRowGroup(rowGroup format.RowGroup, where *WhereClause, fieldNames []string) bool {
	if where == nil {
		return true
	}

	stats := make(map[string]columnStats, len(rowGroup.Columns))
	for _, chunk := range rowGroup.Columns {
		name := columnNameFromPath(chunk.MetaData.PathInSchema)
		if name == "" {
			continue
		}
		s := chunk.MetaData.Statistics
		min, max := decodeStatsBounds(chunk.MetaData.Type, &s)
		stats[name] = columnStats{
			min:    min,
			max:    max,
			has:    min != nil && max != nil,
			nulls:  s.NullCount,
			values: chunk.MetaData.NumValues,
		}
	}

	if len(stats) == 0 {
		// no stats — read the file
		return true
	}

	res := e.checkConditionAgainstStats(where, stats)
	return res
}

func (e *Engine) checkConditionAgainstStats(where *WhereClause, stats map[string]columnStats) bool {
	if where == nil {
		return true // No condition — read
	}

	// OR
	if len(where.Or) > 0 {
		for _, orClause := range where.Or {
			if e.checkConditionAgainstStats(orClause, stats) {
				return true
			}
		}
		return false
	}

	// AND
	if len(where.And) > 0 {
		for _, andClause := range where.And {
			if !e.checkConditionAgainstStats(andClause, stats) {
				return false
			}
		}
		return true
	}

	res := e.checkSimpleCondition(where.Left, where.Operator, where.Right, stats)
	return res
}

func (e *Engine) checkSimpleCondition(left *Operand, operator string, right *Operand, stats map[string]columnStats) bool {
	if left == nil {
		return true
	}

	// For IS NULL / IS NOT NULL we don't require right.Value
	if operator != "IS NULL" && operator != "IS NOT NULL" {
		if right.Value == nil {
			return true
		}
	}

	s, exists := stats[left.Column]
	if !exists || !s.has {
		// no stats — read the file
		return true
	}

	value := right.Value

	// IS NULL: chunk contains a row only if it has at least one null
	if operator == "IS NULL" {
		return s.nulls > 0
	}
	// IS NOT NULL: chunk contains a row only if it has at least one non-null
	if operator == "IS NOT NULL" {
		return s.values > s.nulls
	}

	if value.Type == ValueTypeNull {
		return s.nulls > 0
	}

	switch operator {
	case "=":
		return e.isValueInRange(value, s.min, s.max)
	case "!=":
		if reflect.DeepEqual(s.min, s.max) && e.compareValues(s.min, value, "=") {
			return false
		}
		return true
	case "<":
		return e.compareValues(s.min, value, "<")
	case ">":
		return e.compareValues(s.max, value, ">")
	case ">=":
		return e.compareValues(s.max, value, ">=")
	case "<=":
		return e.compareValues(s.min, value, "<=")
	case "IN":
		for _, v := range right.Values {
			if e.isValueInRange(v, s.min, s.max) {
				return true
			}
		}
		return false
	case "LIKE":
		// not efficient to check
		return true
	}

	return true
}

// columnNameFromPath returns the leaf column name from the path in schema.
func columnNameFromPath(path []string) string {
	if len(path) == 0 {
		return ""
	}
	return path[len(path)-1]
}

// decodeStatsBounds decodes chunk-level min/max bounds from footer statistics.
// Returns nil for missing bounds.
func decodeStatsBounds(typ format.Type, s *format.Statistics) (min, max interface{}) {
	mb := s.MinValue
	xb := s.MaxValue
	if len(mb) == 0 {
		mb = s.Min
	}
	if len(xb) == 0 {
		xb = s.Max
	}
	if len(mb) == 0 || len(xb) == 0 {
		return nil, nil
	}
	return decodePlainValue(typ, mb), decodePlainValue(typ, xb)
}

// decodePlainValue decodes a PLAIN-encoded statistics value to a Go value.
func decodePlainValue(typ format.Type, b []byte) interface{} {
	switch typ {
	case format.Int64:
		return int64(binary.LittleEndian.Uint64(b))
	case format.Int32:
		return int32(binary.LittleEndian.Uint32(b))
	case format.Float:
		return math.Float32frombits(binary.LittleEndian.Uint32(b))
	case format.Double:
		return math.Float64frombits(binary.LittleEndian.Uint64(b))
	case format.Boolean:
		return len(b) > 0 && b[0] != 0
	case format.ByteArray, format.FixedLenByteArray:
		return string(b)
	default:
		return string(b)
	}
}

func (e *Engine) isValueInRange(right *Value, minVal, maxVal interface{}) bool {
	return e.compareValues(minVal, right, "<=") && e.compareValues(maxVal, right, ">=")
}

// rowToMap transforms parquet.Row to map[string]interface{}
func (e *Engine) rowToMap(row parquet.Row, fieldNames []string) map[string]interface{} {
	result := make(map[string]interface{}, len(fieldNames))

	for i, name := range fieldNames {
		if i >= len(row) {
			result[name] = nil
			continue
		}

		val := row[i]
		result[name] = e.decodeValue(val)
	}

	return result
}

func (e *Engine) decodeValue(val parquet.Value) interface{} {
	if val.IsNull() {
		return nil
	}

	switch val.Kind() {
	case parquet.Boolean:
		return val.Boolean()
	case parquet.Int32:
		return val.Int32()
	case parquet.Int64:
		return val.Int64()
	case parquet.Float:
		return val.Float()
	case parquet.Double:
		return val.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		str := val.String()
		if str != "" {
			return str
		}
		// raw bytes
		return val.Bytes()
	default:
		// Fallback to string or raw bytes
		str := val.String()
		if str != "" {
			return str
		}
		return val.Bytes()
	}
}

// evaluateWhere checks if row satisfies WHERE clause
func (e *Engine) evaluateWhere(where *WhereClause, row map[string]interface{}) bool {
	if where == nil {
		return true
	}

	// OR
	if len(where.Or) > 0 {
		for _, clause := range where.Or {
			if e.evaluateWhere(clause, row) {
				return true
			}
		}
		return false
	}

	// AND
	if len(where.And) > 0 {
		for _, clause := range where.And {
			if !e.evaluateWhere(clause, row) {
				return false
			}
		}
		return true
	}

	// Simple condition
	return e.evaluateCondition(where.Left, where.Operator, where.Right, row)
}

// evaluateCondition checks a simple condition
func (e *Engine) evaluateCondition(left *Operand, operator string, right *Operand, row map[string]interface{}) bool {
	if left == nil {
		return true
	}

	// IS NULL / IS NOT NULL require special handling (before checking right)
	if operator == "IS NULL" || operator == "IS NOT NULL" {
		leftVal, exists := row[left.Column]
		if !exists {
			// Key not in map — treat as NULL
			return operator == "IS NULL"
		}
		// Check for nil in interface{}
		isNil := leftVal == nil || e.isValueNil(leftVal)
		if operator == "IS NULL" {
			return isNil
		}
		return !isNil
	}

	if right == nil {
		return true
	}

	leftVal, ok := row[left.Column]
	if !ok {
		return false
	}

	// IN
	if operator == "IN" {
		for _, v := range right.Values {
			if e.compareValues(leftVal, v, "=") {
				return true
			}
		}
		return false
	}

	if right.Value == nil {
		return false
	}

	return e.compareValues(leftVal, right.Value, operator)
}

// isValueNil checks if value is nil using reflection
func (e *Engine) isValueNil(v interface{}) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// compareValues compares values taking into account an operator
func (e *Engine) compareValues(left interface{}, right *Value, operator string) bool {
	if left == nil {
		return false
	}

	switch v := left.(type) {
	case int32:
		if right.Type == ValueTypeInt {
			return compareInt64(int64(v), right.Int, operator)
		}
	case int64:
		if right.Type == ValueTypeInt {
			return compareInt64(v, right.Int, operator)
		}
	case float32:
		if right.Type == ValueTypeFloat || right.Type == ValueTypeInt {
			return compareFloat64(float64(v), right.asFloat(), operator)
		}
	case float64:
		if right.Type == ValueTypeFloat || right.Type == ValueTypeInt {
			return compareFloat64(v, right.asFloat(), operator)
		}
	case string:
		if right.Type == ValueTypeString {
			return compareStrings(v, right.Str, operator)
		}
	case []byte:
		if right.Type == ValueTypeString {
			return compareStrings(string(v), right.Str, operator)
		}
	case bool:
		if right.Type == ValueTypeBool {
			return compareBool(v, right.Bool, operator)
		}
	}

	return false
}

func compareInt64(left, right int64, operator string) bool {
	switch operator {
	case "=":
		return left == right
	case "!=", "<>":
		return left != right
	case "<":
		return left < right
	case ">":
		return left > right
	case "<=":
		return left <= right
	case ">=":
		return left >= right
	default:
		return false
	}
}

func compareFloat64(left, right float64, operator string) bool {
	switch operator {
	case "=":
		return left == right
	case "!=", "<>":
		return left != right
	case "<":
		return left < right
	case ">":
		return left > right
	case "<=":
		return left <= right
	case ">=":
		return left >= right
	default:
		return false
	}
}

func compareStrings(left, right, operator string) bool {
	switch operator {
	case "=":
		return left == right
	case "!=", "<>":
		return left != right
	case "<":
		return left < right
	case ">":
		return left > right
	case "<=":
		return left <= right
	case ">=":
		return left >= right
	case "LIKE":
		return strings.Contains(left, right)
	default:
		return false
	}
}

func compareBool(left, right bool, operator string) bool {
	// false < true by definition
	switch operator {
	case "=":
		return left == right
	case "!=", "<>":
		return left != right
	case "<":
		return !left && right
	case ">":
		return left && !right
	case "<=":
		return !left || right
	case ">=":
		return left || !right
	default:
		return false
	}
}

// asFloat casts Value to float64
func (v *Value) asFloat() float64 {
	if v.Type == ValueTypeFloat {
		return v.Float
	}
	if v.Type == ValueTypeInt {
		return float64(v.Int)
	}
	return 0
}

// sortRows sorts rows by ORDER BY
func sortRows(rows []map[string]interface{}, orderBy []OrderByClause) {
	sort.SliceStable(rows, func(i, j int) bool {
		for _, clause := range orderBy {
			valI := rows[i][clause.Column]
			valJ := rows[j][clause.Column]

			cmp := compareInterface(valI, valJ)
			if cmp != 0 {
				if clause.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return false
	})
}

func compareInterface(a, b interface{}) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	switch va := a.(type) {
	case int32:
		if vb, ok := b.(int32); ok {
			if va < vb {
				return -1
			}
			if va > vb {
				return 1
			}
		}
	case int64:
		if vb, ok := b.(int64); ok {
			if va < vb {
				return -1
			}
			if va > vb {
				return 1
			}
		}
	case float64:
		if vb, ok := b.(float64); ok {
			if va < vb {
				return -1
			}
			if va > vb {
				return 1
			}
		}
	case string:
		if vb, ok := b.(string); ok {
			return strings.Compare(va, vb)
		}
	}

	return 0
}

func deduplicateRows(rows []map[string]interface{}) []map[string]interface{} {
	seen := make(map[string]bool)
	result := make([]map[string]interface{}, 0, len(rows))

	for _, row := range rows {
		key := rowToKey(row)
		if !seen[key] {
			seen[key] = true
			result = append(result, row)
		}
	}

	return result
}

func rowToKey(row map[string]interface{}) string {
	var sb strings.Builder
	for k, v := range row {
		sb.WriteString(k)
		sb.WriteString("=")
		sb.WriteString(fmt.Sprintf("%v", v))
		sb.WriteString(";")
	}
	return sb.String()
}

func projectColumns(rows []map[string]interface{}, columns []string) []map[string]interface{} {
	result := make([]map[string]interface{}, 0, len(rows))

	for _, row := range rows {
		newRow := make(map[string]interface{}, len(columns))
		for _, col := range columns {
			if val, ok := row[col]; ok {
				newRow[col] = val
			}
		}
		result = append(result, newRow)
	}

	return result
}
