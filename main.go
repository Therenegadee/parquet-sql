package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"ru.tbank.parquet/query"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: parquet-sql <query>")
		fmt.Println("Example: parquet-sql \"SELECT * FROM /path/to/file.parquet WHERE id > 100 LIMIT 10\"")
		fmt.Println()
		fmt.Println("Supported clauses: SELECT, FROM, WHERE, ORDER BY, GROUP BY, LIMIT, OFFSET")
		fmt.Println("Operators: =, !=, <, >, <=, >=, LIKE, IN")
		os.Exit(1)
	}

	queryStr := strings.Join(os.Args[1:], " ")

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

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	for _, row := range results {
		if err := encoder.Encode(row); err != nil {
			fmt.Fprintf(os.Stderr, "Error: Failed to encode result: %v\n", err)
			os.Exit(1)
		}
	}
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
