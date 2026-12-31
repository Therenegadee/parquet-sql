package query

import (
	"fmt"
	"strings"
)

// Query represents a parsed SQL query
type Query struct {
	Columns    []string // Column names to select (* for all)
	Aggregates []AggregateSpec
	Where      *WhereClause
	Limit      int64
	Offset     int64
	OrderBy    []OrderByClause
	GroupBy    []string
	Distinct   bool
}

// AggregateSpec describes an aggregate function in the SELECT list.
type AggregateSpec struct {
	Function string // COUNT
	Column   string // "*" or column name
	Distinct bool
	Alias    string
	Raw      string // original expression as written (without AS alias)
}

// WHERE Clause
type WhereClause struct {
	Left     *Operand
	Operator string // =, !=, <, >, <=, >=, LIKE, IN, AND, OR
	Right    *Operand
	And      []*WhereClause
	Or       []*WhereClause
}

// Operand
type Operand struct {
	Column   string   // Column Name
	Value    *Value   // Literal
	Values   []*Value // For IN Values
	Function string   // Function (COUNT, SUM, AVG, MIN, MAX)
}

// Value
type Value struct {
	Type  ValueType
	Int   int64
	Float float64
	Str   string
	Bool  bool
	Null  bool
}

// ValueType
type ValueType int

const (
	ValueTypeInt ValueType = iota
	ValueTypeFloat
	ValueTypeString
	ValueTypeBool
	ValueTypeNull
)

// ORDER BY Clause
type OrderByClause struct {
	Column string
	Desc   bool
}

// ParseQuery decomposes SQL-like query
func ParseQuery(sql string) (*Query, error) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return nil, fmt.Errorf("empty query")
	}

	upperSQL := strings.ToUpper(sql)

	query := &Query{
		Limit: -1,
	}

	// Parse SELECT
	if !strings.HasPrefix(upperSQL, "SELECT ") {
		return nil, fmt.Errorf("query must start with SELECT")
	}

	// Parse FROM
	fromIdx := strings.Index(upperSQL, " FROM ")
	if fromIdx == -1 {
		return nil, fmt.Errorf("query must contain FROM clause")
	}

	// Extract SELECT columns
	selectPart := strings.TrimSpace(sql[7:fromIdx])
	query.Columns = parseColumns(selectPart)
	query.Aggregates = parseAggregates(selectPart)

	// Find other query parts
	remaining := sql[fromIdx+6:]
	remainingUpper := upperSQL[fromIdx+6:]

	// Parse WHERE, LIMIT, ORDER BY, GROUP BY
	query.Where, remaining, remainingUpper = parseWhere(remaining, remainingUpper)
	query.GroupBy, remaining, remainingUpper = parseGroupBy(remaining, remainingUpper)
	query.OrderBy, remaining, remainingUpper = parseOrderBy(remaining, remainingUpper)
	query.Limit, query.Offset = parseLimit(remaining, remainingUpper)

	return query, nil
}

// parseColumns parses columns for SELECT
func parseColumns(s string) []string {
	s = strings.TrimSpace(s)
	if s == "*" {
		return []string{"*"}
	}

	parts := strings.Split(s, ",")
	columns := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			columns = append(columns, p)
		}
	}

	return columns
}

// parseAggregates extracts aggregate functions (COUNT) from the SELECT list.
// It recognizes COUNT(*), COUNT(column) and COUNT(DISTINCT column), each with
// an optional AS alias.
func parseAggregates(s string) []AggregateSpec {
	s = strings.TrimSpace(s)
	if s == "" || s == "*" {
		return nil
	}

	var aggs []AggregateSpec
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		upper := strings.ToUpper(part)
		// Alias: <expr> AS <name>
		alias := ""
		expr := part
		if asIdx := strings.Index(upper, " AS "); asIdx != -1 {
			expr = strings.TrimSpace(part[:asIdx])
			alias = strings.TrimSpace(part[asIdx+4:])
			upper = strings.ToUpper(expr)
		}

		// COUNT(...)
		if strings.HasPrefix(upper, "COUNT(") && strings.HasSuffix(upper, ")") {
			inner := strings.TrimSpace(expr[len("COUNT(") : len(expr)-1])
			innerUpper := strings.ToUpper(inner)
			distinct := false
			column := inner
			if strings.HasPrefix(innerUpper, "DISTINCT ") {
				distinct = true
				column = strings.TrimSpace(inner[len("DISTINCT "):])
			}
			if column == "" {
				column = "*"
			}
			aggs = append(aggs, AggregateSpec{
				Function: "COUNT",
				Column:   column,
				Distinct: distinct,
				Alias:    alias,
				Raw:      expr,
			})
		}
	}

	return aggs
}

// parseWhere parses WHERE clause
func parseWhere(sql, upperSQL string) (*WhereClause, string, string) {
	whereIdx := strings.Index(upperSQL, " WHERE ")
	if whereIdx == -1 {
		return nil, sql, upperSQL
	}

	// Find end of WHERE (next keyword or end)
	remaining := sql[whereIdx+7:]
	remainingUpper := upperSQL[whereIdx+7:]

	endIdx := len(remaining)
	keywords := []string{" GROUP BY ", " ORDER BY ", " LIMIT "}
	for _, kw := range keywords {
		idx := strings.Index(remainingUpper, kw)
		if idx != -1 && idx < endIdx {
			endIdx = idx
		}
	}

	wherePart := strings.TrimSpace(remaining[:endIdx])
	remaining = strings.TrimSpace(remaining[endIdx:])
	remainingUpper = strings.TrimSpace(remainingUpper[endIdx:])

	where := parseWhereExpression(wherePart)
	return where, remaining, remainingUpper
}

// parseWhereExpression recursively parses WHERE clause
func parseWhereExpression(expr string) *WhereClause {
	expr = strings.TrimSpace(expr)

	// Remove outer parentheses
	for strings.HasPrefix(expr, "(") && strings.HasSuffix(expr, ")") {
		// Check that these are matching parentheses for the whole expression
		depth := 0
		valid := true
		for i := 0; i < len(expr)-1; i++ {
			if expr[i] == '(' {
				depth++
			} else if expr[i] == ')' {
				depth--
			}
			if depth == 0 {
				// Found closing parenthesis before end of string — not outer parentheses
				valid = false
				break
			}
		}
		if valid {
			expr = expr[1 : len(expr)-1]
		} else {
			break
		}
	}

	// Search OR keyword (lowest priority)
	orParts := splitByKeyword(expr, " OR ")
	if len(orParts) > 1 {
		clause := &WhereClause{}
		for _, p := range orParts {
			clause.Or = append(clause.Or, parseWhereExpression(strings.TrimSpace(p)))
		}
		return clause
	}

	// Search AND keyword
	andParts := splitByKeyword(expr, " AND ")
	if len(andParts) > 1 {
		clause := &WhereClause{}
		for _, p := range andParts {
			clause.And = append(clause.And, parseWhereExpression(strings.TrimSpace(p)))
		}
		return clause
	}

	// Simple query condition
	return parseSimpleCondition(expr)
}

// splitByKeyword splits string by keywords, taking into account parentheses
func splitByKeyword(s, keyword string) []string {
	var parts []string
	parenDepth := 0
	inQuotes := false
	quoteChar := byte(0)

	for i := 0; i < len(s); i++ {
		c := s[i]

		// Track quotes
		if (c == '\'' || c == '"') && (i == 0 || s[i-1] != '\\') {
			if !inQuotes {
				inQuotes = true
				quoteChar = c
			} else if c == quoteChar {
				inQuotes = false
			}
		}

		if !inQuotes {
			if c == '(' {
				parenDepth++
			} else if c == ')' {
				parenDepth--
			}

			// Check keyword (case-insensitive)
			if parenDepth == 0 && i+len(keyword) <= len(s) && strings.EqualFold(s[i:i+len(keyword)], keyword) {
				parts = append(parts, s[:i])
				s = s[i+len(keyword):]
				i = -1
			}
		}
	}

	parts = append(parts, s)
	return parts
}

// parseSimpleCondition parses simple conditions
func parseSimpleCondition(expr string) *WhereClause {
	// IS NULL / IS NOT NULL
	exprTrimmed := strings.TrimSpace(expr)
	exprUpper := strings.ToUpper(exprTrimmed)
	if strings.HasSuffix(exprUpper, " IS NULL") {
		column := strings.TrimSpace(exprTrimmed[:len(exprTrimmed)-8])
		return &WhereClause{
			Left:     &Operand{Column: column},
			Operator: "IS NULL",
			Right:    &Operand{Value: &Value{Type: ValueTypeNull, Null: true}},
		}
	}
	if strings.HasSuffix(exprUpper, " IS NOT NULL") {
		column := strings.TrimSpace(exprTrimmed[:len(exprTrimmed)-12])
		return &WhereClause{
			Left:     &Operand{Column: column},
			Operator: "IS NOT NULL",
			Right:    &Operand{Value: &Value{Type: ValueTypeNull, Null: true}},
		}
	}

	operators := []string{"!=", "<=", ">=", "=", "<", ">", " LIKE ", " IN "}

	for _, op := range operators {
		idx := strings.Index(strings.ToUpper(expr), strings.ToUpper(strings.TrimSpace(op)))
		if idx != -1 {
			left := strings.TrimSpace(expr[:idx])
			right := strings.TrimSpace(expr[idx+len(op):])

			// Remove parentheses for IN
			if strings.ToUpper(strings.TrimSpace(op)) == "IN" {
				right = strings.Trim(right, "()")
			}

			return &WhereClause{
				Left:     &Operand{Column: left},
				Operator: strings.ToUpper(strings.TrimSpace(op)),
				Right:    parseValue(right),
			}
		}
	}

	return nil
}

// parseValue parses value(s)
func parseValue(s string) *Operand {
	s = strings.TrimSpace(s)

	// Check values for IN
	if strings.Contains(s, ",") {
		parts := strings.Split(s, ",")
		values := make([]*Value, 0, len(parts))
		for _, p := range parts {
			values = append(values, parseSingleValue(strings.TrimSpace(p)))
		}
		return &Operand{Values: values}
	}

	return &Operand{Value: parseSingleValue(s)}
}

// parseSingleValue parses a single value
func parseSingleValue(s string) *Value {
	s = strings.TrimSpace(s)

	// NULL
	if strings.ToUpper(s) == "NULL" {
		return &Value{Type: ValueTypeNull, Null: true}
	}

	// Boolean
	if strings.ToUpper(s) == "TRUE" {
		return &Value{Type: ValueTypeBool, Bool: true}
	}
	if strings.ToUpper(s) == "FALSE" {
		return &Value{Type: ValueTypeBool, Bool: false}
	}

	// String within quotes
	if (strings.HasPrefix(s, "'") && strings.HasSuffix(s, "'")) ||
		(strings.HasPrefix(s, "\"") && strings.HasSuffix(s, "\"")) {
		return &Value{Type: ValueTypeString, Str: s[1 : len(s)-1]}
	}

	// Numbers
	var intVal int64
	var floatVal float64
	if _, err := fmt.Sscanf(s, "%d", &intVal); err == nil {
		return &Value{Type: ValueTypeInt, Int: intVal}
	}
	if _, err := fmt.Sscanf(s, "%f", &floatVal); err == nil {
		return &Value{Type: ValueTypeFloat, Float: floatVal}
	}

	// Fallback: string
	return &Value{Type: ValueTypeString, Str: s}
}

// parseGroupBy parses GROUP BY clause
func parseGroupBy(sql, upperSQL string) ([]string, string, string) {
	trimmed := strings.TrimSpace(upperSQL)
	groupIdx := -1
	if strings.HasPrefix(trimmed, "GROUP BY ") {
		groupIdx = len(upperSQL) - len(trimmed)
	} else if idx := strings.Index(upperSQL, " GROUP BY "); idx != -1 {
		groupIdx = idx
	}
	if groupIdx == -1 {
		return nil, sql, upperSQL
	}

	remaining := sql[groupIdx+len("GROUP BY "):]
	remainingUpper := upperSQL[groupIdx+len("GROUP BY "):]

	endIdx := len(remaining)
	keywords := []string{" ORDER BY ", " LIMIT "}
	for _, kw := range keywords {
		idx := strings.Index(remainingUpper, kw)
		if idx != -1 && idx < endIdx {
			endIdx = idx
		}
	}

	groupPart := strings.TrimSpace(remaining[:endIdx])
	remaining = strings.TrimSpace(remaining[endIdx:])
	remainingUpper = strings.TrimSpace(remainingUpper[endIdx:])

	columns := parseColumns(groupPart)
	return columns, remaining, remainingUpper
}

// parseOrderBy parses ORDER BY clause
func parseOrderBy(sql, upperSQL string) ([]OrderByClause, string, string) {
	trimmed := strings.TrimSpace(upperSQL)
	orderIdx := -1
	if strings.HasPrefix(trimmed, "ORDER BY ") {
		orderIdx = len(upperSQL) - len(trimmed)
	} else if idx := strings.Index(upperSQL, " ORDER BY "); idx != -1 {
		orderIdx = idx
	}
	if orderIdx == -1 {
		return nil, sql, upperSQL
	}

	remaining := sql[orderIdx+len("ORDER BY "):]
	remainingUpper := upperSQL[orderIdx+len("ORDER BY "):]

	endIdx := len(remaining)
	if limitIdx := strings.Index(remainingUpper, " LIMIT "); limitIdx != -1 {
		endIdx = limitIdx
	}

	orderPart := strings.TrimSpace(remaining[:endIdx])
	remaining = strings.TrimSpace(remaining[endIdx:])
	remainingUpper = strings.TrimSpace(remainingUpper[endIdx:])

	parts := strings.Split(orderPart, ",")
	clauses := make([]OrderByClause, 0, len(parts))

	for _, p := range parts {
		p = strings.TrimSpace(p)
		upperP := strings.ToUpper(p)

		desc := false
		if strings.HasSuffix(upperP, " DESC") {
			desc = true
			p = strings.TrimSpace(p[:len(p)-5])
		} else if strings.HasSuffix(upperP, " ASC") {
			p = strings.TrimSpace(p[:len(p)-4])
		}

		clauses = append(clauses, OrderByClause{
			Column: p,
			Desc:   desc,
		})
	}

	return clauses, remaining, remainingUpper
}

// parseLimit parses LIMIT and OFFSET clauses
func parseLimit(sql, upperSQL string) (int64, int64) {
	limitIdx := strings.Index(upperSQL, " LIMIT ")
	if limitIdx == -1 {
		trimmed := strings.TrimSpace(upperSQL)
		if strings.HasPrefix(trimmed, "LIMIT ") {
			limitIdx = strings.Index(upperSQL, "LIMIT")
		} else {
			return -1, 0
		}
	}

	remaining := sql[limitIdx+6:]
	offsetIdx := strings.Index(strings.ToUpper(remaining), " OFFSET ")

	var limit, offset int64

	if offsetIdx != -1 {
		limitStr := strings.TrimSpace(remaining[:offsetIdx])
		offsetStr := strings.TrimSpace(remaining[offsetIdx+8:])
		fmt.Sscanf(limitStr, "%d", &limit)
		fmt.Sscanf(offsetStr, "%d", &offset)
	} else {
		fmt.Sscanf(strings.TrimSpace(remaining), "%d", &limit)
	}

	return limit, offset
}
