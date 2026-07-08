# Integration Tests for parquet-sql

This directory contains integration tests for parquet-sql that require external services.

## Running S3 Integration Tests

The tests use **testcontainers-go** to automatically start a MinIO container for testing. No manual S3 setup is required.

### Prerequisites

- Docker installed and running
- Go 1.21+

### Run Tests

```bash
go test -v -tags integration ./integration-tests/...
```

That's it! The tests will:
1. Start a MinIO container automatically
2. Create a test bucket
3. Upload test parquet files
4. Run queries against the S3 source
5. Clean up (terminate container) after completion

## Test Coverage

The integration tests cover:

- **TestS3Source_BasicQuery** — Basic SELECT * query on S3 parquet file
- **TestS3Source_WhereClause** — WHERE clause filtering (=, >, IS NULL, IS NOT NULL)
- **TestS3Source_OrderBy** — ORDER BY ASC/DESC sorting
- **TestS3Source_LimitOffset** — LIMIT and OFFSET clauses
- **TestS3Source_MultipleFiles** — Reading multiple parquet files from a prefix
- **TestS3Source_ComplexWhere** — Complex WHERE conditions (AND, OR, LIKE)
- **TestS3Source_NoResults** — Queries that return no results

## Notes

- Tests are tagged with `//go:build integration` and are excluded from regular `go test` runs
- Docker must be running for tests to execute
- MinIO container is automatically terminated after each test
- First test run may take longer due to MinIO image download
