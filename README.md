# parquet-sql

A CLI tool for executing SQL-like queries on Parquet files with support for local file systems and S3-compatible storage.

## Features

- **SQL-like syntax**: SELECT, FROM, WHERE, GROUP BY, ORDER BY, LIMIT, OFFSET
- **Aggregations**: `COUNT(*)`, `COUNT(column)`, `COUNT(DISTINCT column)` with `AS` aliases
- **Filter operators**: `=`, `!=`, `<`, `>`, `<=`, `>=`, `LIKE`, `IN`, `IS NULL`, `IS NOT NULL`
- **Data sources**:
  - Local files and directories
  - S3-compatible storage (Yandex Object Storage, AWS S3, MinIO)
- **Schema validation**: Automatic compatibility checking between files
- **Efficient reading**: Predicate pushdown via row group statistics

## Installation

### Homebrew (macOS / Linux)

```bash
brew tap Therenegadee/tap
brew install Therenegadee/tap/parquet-sql
```

### From source

```bash
git clone https://github.com/Therenegadee/parquet-sql.git
cd parquet-sql
go build -o parquet-sql .
```

### Using Go

```bash
go install github.com/Therenegadee/parquet-sql@latest
```

### Pre-built binaries

Download the latest binary for your platform from the [Releases](https://github.com/Therenegadee/parquet-sql/releases) page.

## Usage

### Command line options

```bash
parquet-sql [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-h`, `--help` | Show help message |
| `-v`, `--version` | Show version information |
| `-q`, `--query <query>` | SQL query to execute |
| `-o`, `--output <mode>` | Output mode: `json` (default) or `table` |

### Basic query

```bash
parquet-sql --query "SELECT * FROM /path/to/file.parquet LIMIT 10"
```

### Query with shorthand flags

```bash
parquet-sql -q "SELECT id, name FROM data.parquet WHERE status = 'active' AND id > 100"
```

### Filtering

```bash
parquet-sql --query "SELECT id, name FROM data.parquet WHERE status = 'active' AND id > 100"
```

### Sorting and limits

```bash
parquet-sql -q "SELECT * FROM data.parquet ORDER BY created_at DESC LIMIT 50 OFFSET 10"
```

### Working with a directory of files

All `.parquet` files in the directory will be processed as a single dataset:

```bash
parquet-sql -q "SELECT COUNT(*) FROM /path/to/parquet/dir/ WHERE date >= '2024-01-01'"
```

### S3-compatible storage

Set environment variables for S3 access:

```bash
export S3_ENDPOINT=storage.yandexcloud.net
export S3_REGION=ru-central1
export S3_ACCESS_KEY_ID=your-access-key
export S3_SECRET_ACCESS_KEY=your-secret-key

parquet-sql -q "SELECT * FROM s3://my-bucket/path/to/data.parquet LIMIT 10"
```

### Output format

By default results are output as JSON objects, one per line:

```json
{"column1": "value1", "column2": 123}
{"column1": "value2", "column2": 456}
```

For an aligned text table (like the `psql` console output), pass `--output table`:

```bash
parquet-sql -q "SELECT id, name FROM data.parquet" --output table
```

```
 id | name   
----+--------
 1  | Alice  
 2  | Bob    
 3  | Charlie
```

NULL values render as empty cells in table mode; in JSON they appear as `null`.

## Supported data types

| Parquet type | Go type |
|--------------|---------|
| BOOLEAN | bool |
| INT32 | int32 |
| INT64 | int64 |
| FLOAT | float32 |
| DOUBLE | float64 |
| BYTE_ARRAY | []byte |
| STRING (logical type) | string |
| TIMESTAMP | int64 |
| DATE | int32 |

## Schema validation modes

Default mode is `SchemaModeByName` — column names and types are checked, order does not matter.

For strict mode (full match of column order), change in code:

```go
engine := query.NewEngine(dataSource, query.WithSchemaMode(query.SchemaModeStrict))
```

## Query examples

### Simple selection

```sql
SELECT id, name, email FROM users.parquet
```

### Filtering with multiple conditions

```sql
SELECT * FROM orders.parquet
WHERE status = 'completed' AND amount > 1000 AND created_at >= 1704067200000
```

### IN operator

```sql
SELECT * FROM events.parquet WHERE event_type IN ('click', 'view', 'purchase')
```

### LIKE operator

```sql
SELECT * FROM logs.parquet WHERE message LIKE 'ERROR%'
```

### ORDER BY

```sql
SELECT * FROM metrics.parquet ORDER BY timestamp DESC, value ASC
```

### LIMIT and OFFSET

```sql
SELECT * FROM data.parquet LIMIT 100 OFFSET 50
```

### IS NULL / IS NOT NULL

```sql
SELECT * FROM users.parquet WHERE deleted_at IS NULL
SELECT * FROM users.parquet WHERE email IS NOT NULL
```

### Aggregations (COUNT)

Count all rows:

```sql
SELECT COUNT(*) FROM users.parquet
```

Count non-NULL values in a column:

```sql
SELECT COUNT(email) FROM users.parquet
```

Count distinct non-NULL values:

```sql
SELECT COUNT(DISTINCT city) FROM users.parquet
```

Count with an alias:

```sql
SELECT COUNT(*) AS total FROM users.parquet
```

Count with a WHERE filter:

```sql
SELECT COUNT(*) FROM orders.parquet WHERE status = 'completed'
```

Count grouped by a column:

```sql
SELECT city, COUNT(*) AS users_per_city FROM users.parquet GROUP BY city ORDER BY users_per_city DESC
```

Multiple aggregates in one query:

```sql
SELECT COUNT(*), COUNT(email), COUNT(DISTINCT city) FROM users.parquet
```

## Architecture

```
┌─────────────────────────────────┐
│           main.go               │
│         CLI entry point         │
└─────────────────────────────────┘
                 │
                 ▼
┌─────────────────────────────────┐
│         query.Engine            │
│  • Query parsing                │
│  • Schema validation            │
│  • Query execution              │
└─────────────────────────────────┘
                 │
                 ▼
┌─────────────────────────────────┐
│       query.DataSource          │
│  ┌──────────┐  ┌──────────────┐ │
│  │   FS     │  │      S3      │ │
│  │ Source   │  │    Source    │ │
│  └──────────┘  └──────────────┘ │
└─────────────────────────────────┘
```

## Environment Variables

| Variable | Description | Required for S3 |
|----------|-------------|-----------------|
| `S3_ENDPOINT` | S3 endpoint URL | ✓ |
| `S3_REGION` | AWS region | ✗ |
| `S3_ACCESS_KEY_ID` | AWS access key ID | ✓ |
| `S3_SECRET_ACCESS_KEY` | AWS secret access key | ✓ |

## Limitations

- Aggregates beyond COUNT (SUM, AVG, MIN, MAX) are not implemented yet
- JOIN between files is not supported
- Subqueries are not supported
- HAVING clause is not supported

## Column name case sensitivity

Column names in queries are case-sensitive and must match the schema exactly as defined in the Parquet file.

```bash
# If the schema has lowercase column names:
parquet-sql -q "SELECT * FROM data.parquet WHERE age > 25"    # Correct
parquet-sql -q "SELECT * FROM data.parquet WHERE Age > 25"    # Wrong (column not found)
```

## Exit Codes

| Code | Description |
|------|-------------|
| 0 | Success |
| 1 | Error (invalid query, missing file, etc.) |

**For more information, visit:** [https://github.com/Therenegadee/parquet-sql](https://github.com/Therenegadee/parquet-sql)