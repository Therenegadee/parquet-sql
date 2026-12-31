package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"ru.tbank.parquet/query"
)

var (
	version = "dev"
)

func main() {
	helpFlag := flag.Bool("help", false, "Show help message")
	helpShortFlag := flag.Bool("h", false, "Show help message (shorthand)")
	versionFlag := flag.Bool("version", false, "Show version information")
	versionShortFlag := flag.Bool("v", false, "Show version information (shorthand)")
	queryFlag := flag.String("query", "", "SQL query to execute")
	queryShortFlag := flag.String("q", "", "SQL query to execute (shorthand)")
	outputFlag := flag.String("output", "json", "Output mode: json (default), table")
	outputShortFlag := flag.String("o", "json", "Output mode: json (default), table")

	flag.Usage = printHelp
	flag.Parse()

	if *helpFlag || *helpShortFlag {
		printHelp()
		os.Exit(0)
	}

	if *versionFlag || *versionShortFlag {
		printVersion()
		os.Exit(0)
	}

	queryStr := *queryFlag
	if queryStr == "" {
		queryStr = *queryShortFlag
	}

	if queryStr == "" {
		fmt.Println("Error: No query provided")
		fmt.Println()
		printHelp()
		os.Exit(1)
	}

	dataSource, err := createDataSource(queryStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: Failed to create data source: %v\n", err)
		os.Exit(1)
	}

	engine := query.NewEngine(dataSource)

	ctx := context.Background()
	results, err := engine.Execute(ctx, queryStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: Query execution failed: %v\n", err)
		os.Exit(1)
	}

	output := *outputFlag
	if output == "json" && *outputShortFlag != "json" {
		output = *outputShortFlag
	}

	switch output {
	case "table":
		printTable(os.Stdout, results.Columns, results.Rows)
	case "json":
		printJSON(os.Stdout, results.Columns, results.Rows)
	default:
		fmt.Fprintf(os.Stderr, "Error: Unknown output mode %q (expected \"json\" or \"table\")\n", output)
		os.Exit(1)
	}
}

// printJSON writes rows as one JSON object per line, preserving column order.
func printJSON(w io.Writer, columns []string, rows []map[string]interface{}) {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	for _, row := range rows {
		if err := encoder.Encode(newOrderedObject(columns, row)); err != nil {
			fmt.Fprintf(os.Stderr, "Error: Failed to encode result: %v\n", err)
			os.Exit(1)
		}
	}
}

// orderedObject is a JSON object that preserves the requested column order.
// A plain map marshals with alphabetically sorted keys, so we implement
// MarshalJSON to emit keys in the order the query selected them.
type orderedObject struct {
	columns []string
	row     map[string]interface{}
}

func (o orderedObject) MarshalJSON() ([]byte, error) {
	buf := bytes.Buffer{}
	buf.WriteByte('{')
	for i, col := range o.columns {
		if i > 0 {
			buf.WriteByte(',')
		}
		key, err := json.Marshal(col)
		if err != nil {
			return nil, err
		}
		buf.Write(key)
		buf.WriteByte(':')
		val, err := json.Marshal(o.row[col])
		if err != nil {
			return nil, err
		}
		buf.Write(val)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func newOrderedObject(columns []string, row map[string]interface{}) orderedObject {
	return orderedObject{columns: columns, row: row}
}

func createDataSource(queryStr string) (query.DataSource, error) {
	upperQuery := strings.ToUpper(queryStr)
	fromIdx := strings.Index(upperQuery, " FROM ")
	if fromIdx == -1 {
		return nil, fmt.Errorf("query must contain FROM clause")
	}

	remaining := queryStr[fromIdx+6:]
	remainingUpper := upperQuery[fromIdx+6:]

	endIdx := len(remaining)
	keywords := []string{" WHERE ", " ORDER BY ", " GROUP BY ", " LIMIT "}
	for _, kw := range keywords {
		idx := strings.Index(remainingUpper, kw)
		if idx != -1 && idx < endIdx {
			endIdx = idx
		}
	}

	source := strings.TrimSpace(remaining[:endIdx])

	if strings.HasPrefix(source, "s3://") || strings.HasPrefix(source, "S3://") {
		return createS3Source(source)
	}

	return query.NewFileSystemSource(source)
}

func createS3Source(source string) (query.DataSource, error) {
	endpoint := os.Getenv("S3_ENDPOINT")
	region := os.Getenv("S3_REGION")
	accessKey := os.Getenv("S3_ACCESS_KEY_ID")
	secretKey := os.Getenv("S3_SECRET_ACCESS_KEY")

	if endpoint == "" {
		return nil, fmt.Errorf("S3_ENDPOINT environment variable is required")
	}
	if accessKey == "" {
		return nil, fmt.Errorf("S3_ACCESS_KEY_ID environment variable is required")
	}
	if secretKey == "" {
		return nil, fmt.Errorf("S3_SECRET_ACCESS_KEY environment variable is required")
	}

	// Parse s3://bucket/path
	bucket, prefix := parseS3URL(source)

	cfg := query.S3Config{
		Endpoint:        endpoint,
		Region:          region,
		Bucket:          bucket,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		Prefix:          prefix,
	}

	return query.NewS3Source(cfg)
}

func parseS3URL(url string) (bucket, prefix string) {
	url = strings.TrimPrefix(url, "s3://")
	url = strings.TrimPrefix(url, "S3://")

	parts := strings.SplitN(url, "/", 2)
	if len(parts) == 0 {
		return "", ""
	}

	bucket = parts[0]
	if len(parts) > 1 {
		prefix = parts[1]
	}

	return bucket, prefix
}

func printHelp() {
	fmt.Println(`parquet-sql - Execute SQL queries on Parquet files

USAGE:
  parquet-sql [OPTIONS]

OPTIONS:
  -h, --help                 Show this help message
  -v, --version              Show version information
  -q, --query <query>        SQL query to execute
  -o, --output <mode>        Output mode: json (default) or table

EXAMPLES:
  # Query with --query flag
  parquet-sql --query "SELECT * FROM /data/users.parquet WHERE age > 25"

  # Query with shorthand flags
  parquet-sql -q "SELECT name, age FROM /data/users.parquet"

  # Table output (like psql)
  parquet-sql -q "SELECT name, age FROM /data/users.parquet" --output table

  # S3 query
  parquet-sql -q "SELECT * FROM s3://my-bucket/data/users.parquet LIMIT 5"

QUERY SYNTAX:
  SELECT <columns> FROM <path> [WHERE <condition>] [ORDER BY <column>] [LIMIT <count>]

SUPPORTED CLAUSES:
  - SELECT        Specify which columns to retrieve
  - FROM          Specify the parquet file(s) to query
  - WHERE         Filter rows based on conditions
  - ORDER BY      Sort the result set
  - LIMIT         Limit the number of rows returned
  - OFFSET        Skip a number of rows

SUPPORTED OPERATORS:
  - Comparison:   =, !=, <, >, <=, >=
  - String:       LIKE (pattern matching)
  - Set:          IN (check if value in list)

ENVIRONMENT VARIABLES (for S3):
  S3_ENDPOINT          S3 endpoint URL (required for S3)
  S3_REGION            AWS region (optional)
  S3_ACCESS_KEY_ID     AWS access key ID (required)
  S3_SECRET_ACCESS_KEY AWS secret access key (required)

OUTPUT FORMAT:
  Results are output as JSON objects, one per line:
    {"column1": "value1", "column2": 123}
    {"column1": "value2", "column2": 456}

EXIT CODES:
  0 - Success
  1 - Error (invalid query, missing file, etc.)

For more information, visit: https://github.com/Therenegadee/parquet-sql`)
}

func printVersion() {
	fmt.Printf("parquet-sql version %s\n", version)
}
