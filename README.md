# parquet-sql

A CLI tool for executing SQL-like queries on Parquet files with support for local file systems and S3-compatible storage.

## Features

- **SQL-like syntax**: SELECT, FROM, WHERE, ORDER BY, GROUP BY, LIMIT, OFFSET
- **Filter operators**: `=`, `!=`, `<`, `>`, `<=`, `>=`, `LIKE`, `IN`, `IS NULL`, `IS NOT NULL`
- **Data sources**:
  - Local files and directories
  - S3-compatible storage (Yandex Object Storage, S3, MinIO)
- **Schema validation**: Automatic compatibility checking between files
- **Efficient reading**: Predicate pushdown via row group statistics

## Installation

```bash
go build -o parquet-sql .
```

## Usage

### Basic query

```bash
./parquet-sql "SELECT * FROM /path/to/file.parquet LIMIT 10"
```

### Filtering

```bash
./parquet-sql "SELECT id, name FROM data.parquet WHERE status = 'active' AND id > 100"
```

### Sorting and limits

```bash
./parquet-sql "SELECT * FROM data.parquet ORDER BY created_at DESC LIMIT 50 OFFSET 10"
```

### Working with a directory of files

All `.parquet` files in the directory will be processed as a single dataset:

```bash
./parquet-sql "SELECT COUNT(*) FROM /path/to/parquet/dir/ WHERE date >= '2024-01-01'"
```

### S3-compatible storage

Set environment variables for S3 access:

```bash
export S3_ENDPOINT=storage.yandexcloud.net
export S3_REGION=ru-central1
export S3_ACCESS_KEY_ID=your-access-key
export S3_SECRET_ACCESS_KEY=your-secret-key

./parquet-sql "SELECT * FROM s3://my-bucket/path/to/data.parquet LIMIT 10"
```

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

## Limitations

- GROUP BY is not yet implemented
- Aggregate functions (COUNT, SUM, AVG, MIN, MAX) require additional work
- JOIN between files is not supported
- Subqueries are not supported

## Column name case sensitivity

Column names in queries are case-sensitive and must match the schema exactly as defined in the Parquet file.

```bash
# If the schema has lowercase column names:
./parquet-sql "SELECT * FROM data.parquet WHERE age > 25"    # Correct
./parquet-sql "SELECT * FROM data.parquet WHERE Age > 25"    # Wrong (column not found)
```
