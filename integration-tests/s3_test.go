//go:build integration

package integration_tests

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/minio"
	"ru.tbank.parquet/query"
)

// TestRecord test record with various field types
type TestRecord struct {
	ID        int64   `parquet:"id"`
	Name      string  `parquet:"name"`
	Age       *int64  `parquet:"age"`
	City      *string `parquet:"city"`
	CreatedAt int64   `parquet:"created_at"`
}

// testMinioContainer is shared across all tests
var (
	testMinioContainer *minio.MinioContainer
	testS3Client       *s3.Client
	testBucketName     string
)

// setupTestSuite starts MinIO container once for all tests
func setupTestSuite() error {
	ctx := context.Background()

	// Start MinIO container
	container, err := minio.Run(ctx, "elestio/minio:latest")
	if err != nil {
		return fmt.Errorf("failed to start minio container: %w", err)
	}

	testMinioContainer = container

	// Get connection string
	connString, err := container.ConnectionString(ctx)
	if err != nil {
		return fmt.Errorf("failed to get connection string: %w", err)
	}

	// Get credentials
	accessKey := container.Username
	secretKey := container.Password

	// Create S3 client
	credsProvider := credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithCredentialsProvider(credsProvider),
		config.WithRegion("us-east-1"),
	)
	if err != nil {
		return fmt.Errorf("failed to load aws config: %w", err)
	}

	// Ensure URL has http:// scheme
	endpointURL := connString
	if !bytes.HasPrefix([]byte(connString), []byte("http://")) && !bytes.HasPrefix([]byte(connString), []byte("https://")) {
		endpointURL = "http://" + connString
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpointURL)
		o.UsePathStyle = true
	})

	testS3Client = client

	// Create test bucket
	testBucketName = "test-parquet-sql"
	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(testBucketName),
	})
	if err != nil {
		return fmt.Errorf("failed to create bucket: %w", err)
	}

	return nil
}

// teardownTestSuite cleans up all resources
func teardownTestSuite() {
	if testMinioContainer != nil {
		ctx := context.Background()

		// Cleanup all objects and bucket
		listOut, err := testS3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(testBucketName),
		})
		if err == nil {
			var objects []types.ObjectIdentifier
			for _, obj := range listOut.Contents {
				objects = append(objects, types.ObjectIdentifier{Key: obj.Key})
			}
			if len(objects) > 0 {
				testS3Client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(testBucketName),
					Delete: &types.Delete{Objects: objects},
				})
			}
			testS3Client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(testBucketName)})
		}

		testMinioContainer.Terminate(ctx)
	}
}

// mustCreds retrieves AWS credentials from client
func mustCreds() aws.Credentials {
	creds, err := testS3Client.Options().Credentials.Retrieve(context.Background())
	if err != nil {
		panic(err)
	}
	return creds
}

// uploadTestParquetFile uploads test data to S3
func uploadTestParquetFile(t *testing.T, bucket, key string, records []TestRecord) {
	t.Helper()

	var buf bytes.Buffer
	writer := parquet.NewGenericWriter[TestRecord](&buf)
	_, err := writer.Write(records)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	ctx := context.Background()
	_, err = testS3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(buf.Bytes()),
		ContentType: aws.String("application/parquet"),
	})
	require.NoError(t, err)
}

// TestMain runs setup once before all tests and teardown after
func TestMain(m *testing.M) {
	if err := setupTestSuite(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to setup test suite: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()

	teardownTestSuite()
	os.Exit(code)
}

// TestS3Source_BasicQuery tests basic SELECT query on S3 parquet file
func TestS3Source_BasicQuery(t *testing.T) {
	// Prepare test data
	age1 := int64(25)
	age2 := int64(30)
	city1 := "Moscow"
	city2 := "London"

	records := []TestRecord{
		{ID: 1, Name: "Alice", Age: &age1, City: &city1, CreatedAt: time.Now().Unix()},
		{ID: 2, Name: "Bob", Age: &age2, City: &city2, CreatedAt: time.Now().Unix()},
		{ID: 3, Name: "Charlie", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
	}

	// Upload to S3
	fileKey := "test-basic/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	// Create S3 source
	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-basic/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Test basic SELECT *
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s LIMIT 10", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 3)
}

// TestS3Source_WhereClause tests WHERE clause filtering on S3
func TestS3Source_WhereClause(t *testing.T) {
	age1 := int64(25)
	age2 := int64(30)
	city1 := "Moscow"
	city2 := "London"

	records := []TestRecord{
		{ID: 1, Name: "Alice", Age: &age1, City: &city1, CreatedAt: time.Now().Unix()},
		{ID: 2, Name: "Bob", Age: &age2, City: &city2, CreatedAt: time.Now().Unix()},
		{ID: 3, Name: "Charlie", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
	}

	fileKey := "test-where/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-where/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Test WHERE with equality
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id = 1", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 1)
	assert.Equal(t, int64(1), results.Rows[0]["id"])
	assert.Equal(t, "Alice", results.Rows[0]["name"])

	// Test WHERE with greater than
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id > 1", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 2)

	// Test WHERE with IS NULL
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE age IS NULL", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 1)
	assert.Equal(t, int64(3), results.Rows[0]["id"])

	// Test WHERE with IS NOT NULL
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE age IS NOT NULL", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 2)
}

// TestS3Source_OrderBy tests ORDER BY clause on S3
func TestS3Source_OrderBy(t *testing.T) {
	age1 := int64(25)
	age2 := int64(30)
	age3 := int64(35)

	records := []TestRecord{
		{ID: 1, Name: "Alice", Age: &age1, City: nil, CreatedAt: time.Now().Unix()},
		{ID: 2, Name: "Bob", Age: &age2, City: nil, CreatedAt: time.Now().Unix()},
		{ID: 3, Name: "Charlie", Age: &age3, City: nil, CreatedAt: time.Now().Unix()},
	}

	fileKey := "test-order/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-order/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Test ORDER BY ASC
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s ORDER BY age ASC", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 3)
	assert.Equal(t, int64(1), results.Rows[0]["id"]) // Alice (25)
	assert.Equal(t, int64(2), results.Rows[1]["id"]) // Bob (30)
	assert.Equal(t, int64(3), results.Rows[2]["id"]) // Charlie (35)

	// Test ORDER BY DESC
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s ORDER BY age DESC", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 3)
	assert.Equal(t, int64(3), results.Rows[0]["id"]) // Charlie (35)
	assert.Equal(t, int64(2), results.Rows[1]["id"]) // Bob (30)
	assert.Equal(t, int64(1), results.Rows[2]["id"]) // Alice (25)
}

// TestS3Source_LimitOffset tests LIMIT and OFFSET clauses
func TestS3Source_LimitOffset(t *testing.T) {
	records := make([]TestRecord, 10)
	for i := 0; i < 10; i++ {
		age := int64(20 + i)
		records[i] = TestRecord{
			ID:        int64(i + 1),
			Name:      fmt.Sprintf("User%d", i+1),
			Age:       &age,
			City:      nil,
			CreatedAt: time.Now().Unix(),
		}
	}

	fileKey := "test-limit/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-limit/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Test LIMIT
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s LIMIT 5", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 5)

	// Test OFFSET
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s LIMIT 5 OFFSET 5", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 5)
	assert.Equal(t, int64(6), results.Rows[0]["id"])
	assert.Equal(t, int64(10), results.Rows[4]["id"])
}

// TestS3Source_MultipleFiles tests reading multiple parquet files from S3
func TestS3Source_MultipleFiles(t *testing.T) {
	// Upload two files with same schema
	records1 := []TestRecord{
		{ID: 1, Name: "Alice", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
		{ID: 2, Name: "Bob", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
	}

	records2 := []TestRecord{
		{ID: 3, Name: "Charlie", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
		{ID: 4, Name: "Diana", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
	}

	uploadTestParquetFile(t, testBucketName, "test-multi/part-001.parquet", records1)
	uploadTestParquetFile(t, testBucketName, "test-multi/part-002.parquet", records2)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-multi/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Should read all records from both files
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/test-multi/", testBucketName))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 4)
}

// TestS3Source_ComplexWhere tests complex WHERE conditions on S3
func TestS3Source_ComplexWhere(t *testing.T) {
	age1 := int64(25)
	age2 := int64(30)
	age3 := int64(35)
	city1 := "Moscow"
	city2 := "London"
	city3 := "Paris"

	records := []TestRecord{
		{ID: 1, Name: "Alice", Age: &age1, City: &city1, CreatedAt: time.Now().Unix()},
		{ID: 2, Name: "Bob", Age: &age2, City: &city2, CreatedAt: time.Now().Unix()},
		{ID: 3, Name: "Charlie", Age: &age3, City: &city3, CreatedAt: time.Now().Unix()},
	}

	fileKey := "test-complex/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-complex/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Test AND condition
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id > 1 AND age > 30", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 1)
	assert.Equal(t, int64(3), results.Rows[0]["id"])

	// Test OR condition
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id = 1 OR id = 3", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 2)

	// Test IN condition
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id IN (1, 3)", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 2)
}

// TestS3Source_NoResults tests queries that return no results
func TestS3Source_NoResults(t *testing.T) {
	records := []TestRecord{
		{ID: 1, Name: "Alice", Age: nil, City: nil, CreatedAt: time.Now().Unix()},
	}

	fileKey := "test-noresults/users.parquet"
	uploadTestParquetFile(t, testBucketName, fileKey, records)

	creds := mustCreds()
	source, err := query.NewS3Source(query.S3Config{
		Endpoint:        *testS3Client.Options().BaseEndpoint,
		Region:          "us-east-1",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		Bucket:          testBucketName,
		Prefix:          "test-noresults/",
	})
	require.NoError(t, err)

	engine := query.NewEngine(source)
	ctx := context.Background()

	// Query with contradictory conditions
	results, err := engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE (age IS NULL AND age IS NOT NULL)", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 0)

	// Query with non-matching condition
	results, err = engine.Execute(ctx, fmt.Sprintf("SELECT * FROM s3://%s/%s WHERE id = 999", testBucketName, fileKey))
	require.NoError(t, err)
	assert.Len(t, results.Rows, 0)
}
