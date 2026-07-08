package query

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"

	"github.com/parquet-go/parquet-go"
)

// Engine executes SQL-like queries on Parquet files
type Engine struct {
	schemaRegistry *SchemaRegistry
	dataSource     DataSource
}

func NewEngine(dataSource DataSource) *Engine {
	return &Engine{
		schemaRegistry: NewSchemaRegistry(SchemaModeByName),
		dataSource:     dataSource,
	}
}

// Execute runs a query and returns the result set
func (e *Engine) Execute(ctx context.Context, queryStr string) ([]map[string]interface{}, error) {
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

	var allRows []map[string]interface{}

	for _, file := range files {
		rows, err := e.readFile(ctx, file, query, rowType, fieldNames)
		if err != nil {
			return nil, fmt.Errorf("failed to read file %q: %w", file.Path, err)
		}
		allRows = append(allRows, rows...)

		if query.Limit >= 0 && int64(len(allRows)) >= query.Limit+query.Offset {
			break
		}
	}

	// OFFSET
	if query.Offset > 0 {
		if int64(len(allRows)) <= query.Offset {
			return []map[string]interface{}{}, nil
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

	if len(query.Columns) > 0 && !(len(query.Columns) == 1 && query.Columns[0] == "*") {
		allRows = projectColumns(allRows, query.Columns)
	}

	return allRows, nil
}

// readFile reads a file and applies filtration
func (e *Engine) readFile(
	ctx context.Context,
	file FileMeta,
	query *Query,
	rowType reflect.Type,
	fieldNames []string,
) ([]map[string]interface{}, error) {

	// Open file
	rc, err := e.dataSource.Open(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	// TODO: optimize mmap
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}

	pqFile, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}

	var rows []map[string]interface{}

	// Read by row groups for predicate pushdown
	for _, rowGroup := range pqFile.RowGroups() {
		// Check whether we can skip row group (predicate pushdown)
		if query.Where != nil && !e.shouldReadRowGroup(rowGroup, query.Where, fieldNames) {
			continue
		}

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
				}
			}

			if err != nil {
				rowReader.Close()
				if err.Error() == "EOF" {
					return rows, nil
				}
				return nil, err
			}

			if n < len(buffer) {
				rowReader.Close()
				break
			}
		}
	}

	return rows, nil
}

// shouldReadRowGroup checks whether row group should be read
func (e *Engine) shouldReadRowGroup(rowGroup parquet.RowGroup, where *WhereClause, fieldNames []string) bool {
	if where == nil {
		return true
	}

	columns := rowGroup.ColumnChunks()

	colIndexMap := make(map[string]parquet.ColumnIndex)
	for i, name := range fieldNames {
		if i >= len(columns) {
			continue
		}

		colIdx, err := columns[i].ColumnIndex()
		if err != nil {
			continue
		}
		colIndexMap[name] = colIdx
	}

	if len(colIndexMap) == 0 {
		// if no stats, we will read file
		return true
	}

	return e.checkConditionAgainstStats(where, colIndexMap)
}

func (e *Engine) checkConditionAgainstStats(where *WhereClause, colIndexMap map[string]parquet.ColumnIndex) bool {
	if where == nil {
		return true // No condition — read
	}

	// OR
	if len(where.Or) > 0 {
		for _, orClause := range where.Or {
			if e.checkConditionAgainstStats(orClause, colIndexMap) {
				return true
			}
		}
		return false
	}

	// AND
	if len(where.And) > 0 {
		for _, andClause := range where.And {
			if !e.checkConditionAgainstStats(andClause, colIndexMap) {
				return false
			}
		}
		return true
	}

	return e.checkSimpleCondition(where.Left, where.Operator, where.Right, colIndexMap)
}

func (e *Engine) checkSimpleCondition(left *Operand, operator string, right *Operand, colIndexMap map[string]parquet.ColumnIndex) bool {
	if left == nil {
		return true
	}

	// For IS NULL / IS NOT NULL we don't require right.Value
	if operator != "IS NULL" && operator != "IS NOT NULL" {
		if right.Value == nil {
			return true
		}
	}

	colIdx, exists := colIndexMap[left.Column]
	if !exists {
		// if no stats, we will read file
		return true
	}

	for i := 0; i < colIdx.NumPages(); i++ {
		if e.pageMayMatch(colIdx, i, operator, right) {
			return true
		}
	}

	return false
}

func (e *Engine) pageMayMatch(colIdx parquet.ColumnIndex, pageIndex int, operator string, right *Operand) bool {
	value := right.Value

	// IS NULL / IS NOT NULL
	if operator == "IS NULL" {
		return colIdx.NullCount(pageIndex) > 0
	}
	if operator == "IS NOT NULL" {
		// Page may contain non-NULL values if it's not fully NULL
		return !colIdx.NullPage(pageIndex)
	}

	if value.Type == ValueTypeNull {
		return colIdx.NullCount(pageIndex) > 0
	}

	minVal := e.decodeValue(colIdx.MinValue(pageIndex))
	maxVal := e.decodeValue(colIdx.MaxValue(pageIndex))

	switch operator {
	case "=":
		return e.isValueInRange(value, minVal, maxVal)
	case "!=":
		if minVal == maxVal && e.compareValues(minVal, value, "=") {
			return false
		}
		return true
	case "<":
		return e.compareValues(minVal, value, "<")
	case ">":
		return e.compareValues(maxVal, value, ">")
	case ">=":
		return e.compareValues(minVal, value, ">=")
	case "<=":
		return e.compareValues(maxVal, value, "<=")
	case "IN":
		for _, v := range right.Values {
			if e.isValueInRange(v, minVal, maxVal) {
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
