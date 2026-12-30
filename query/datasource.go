package query

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/parquet-go/parquet-go"
)

// FileMeta represents Parquet file metadata
type FileMeta struct {
	Path   string
	Schema *parquet.Schema
	Rows   int64
	Size   int64
}

// DataSource is an interface for Parquet file source
type DataSource interface {
	// List returns list of files' metadata
	List(ctx context.Context) ([]FileMeta, error)
	// Open opens file for reading
	Open(ctx context.Context, path string) (io.ReadCloser, error)
}

// FileSystemSource reads files from local FS
type FileSystemSource struct {
	Path string
}

func NewFileSystemSource(path string) (*FileSystemSource, error) {
	if path == "" {
		return nil, fmt.Errorf("path cannot be empty")
	}
	return &FileSystemSource{Path: path}, nil
}

func (fs *FileSystemSource) List(ctx context.Context) ([]FileMeta, error) {
	info, err := os.Stat(fs.Path)
	if err != nil {
		return nil, fmt.Errorf("failed to stat path %q: %w", fs.Path, err)
	}

	if !info.IsDir() {
		// Single file
		meta, err := fs.getFileMeta(fs.Path)
		if err != nil {
			return nil, err
		}
		return []FileMeta{meta}, nil
	}

	// Directory — recursively find .parquet files
	var metas []FileMeta
	err = filepath.Walk(fs.Path, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(strings.ToLower(path), ".parquet") {
			return nil
		}
		meta, err := fs.getFileMeta(path)
		if err != nil {
			return fmt.Errorf("failed to get meta for %q: %w", path, err)
		}
		metas = append(metas, meta)
		return nil
	})

	return metas, err
}

func (fs *FileSystemSource) getFileMeta(path string) (FileMeta, error) {
	f, err := os.Open(path)
	if err != nil {
		return FileMeta{}, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return FileMeta{}, err
	}

	pqFile, err := parquet.OpenFile(f, stat.Size())
	if err != nil {
		return FileMeta{}, fmt.Errorf("failed to open parquet file %q: %w", path, err)
	}

	return FileMeta{
		Path:   path,
		Schema: pqFile.Schema(),
		Rows:   pqFile.NumRows(),
		Size:   stat.Size(),
	}, nil
}

func (fs *FileSystemSource) Open(ctx context.Context, path string) (io.ReadCloser, error) {
	return os.Open(path)
}

// Configuration for S3 Source
type S3Config struct {
	Endpoint        string // S3 endpoint
	Region          string // AWS region
	Bucket          string // Bucket Name
	AccessKeyID     string
	SecretAccessKey string
	Prefix          string // Optional prefix (path inside bucket)
}

// S3Source reads Parquet files from S3-compatible storage
type S3Source struct {
	config S3Config
	client *s3.Client
}

func NewS3Source(cfg S3Config) (*S3Source, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("bucket cannot be empty")
	}

	credsProvider := credentials.NewStaticCredentialsProvider(
		cfg.AccessKeyID,
		cfg.SecretAccessKey,
		"",
	)

	awsCfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(cfg.Region),
		config.WithCredentialsProvider(credsProvider),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	baseURL := cfg.Endpoint
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "https://" + baseURL
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(baseURL)
		o.UsePathStyle = true // For compatibility with some S3 providers
	})

	return &S3Source{
		config: cfg,
		client: client,
	}, nil
}

func (s3s *S3Source) List(ctx context.Context) ([]FileMeta, error) {
	prefix := s3s.config.Prefix
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	var metas []FileMeta
	var continuationToken *string

	for {
		output, err := s3s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(s3s.config.Bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: continuationToken,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to list S3 objects: %w", err)
		}

		for _, obj := range output.Contents {
			key := *obj.Key
			// Skip non-parquet files and directories
			if !strings.HasSuffix(strings.ToLower(key), ".parquet") {
				continue
			}

			// Validating schema
			meta, err := s3s.getFileMeta(ctx, key)
			if err != nil {
				return nil, fmt.Errorf("failed to get meta for %q: %w", key, err)
			}
			metas = append(metas, meta)
		}

		if output.IsTruncated != nil && !*output.IsTruncated {
			break
		}
		continuationToken = output.NextContinuationToken
	}

	return metas, nil
}

func (s3s *S3Source) getFileMeta(ctx context.Context, key string) (FileMeta, error) {
	output, err := s3s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s3s.config.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return FileMeta{}, fmt.Errorf("failed to get object %q: %w", key, err)
	}
	defer output.Body.Close()

	// TODO: range requests
	data, err := io.ReadAll(output.Body)
	if err != nil {
		return FileMeta{}, err
	}

	pqFile, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return FileMeta{}, fmt.Errorf("failed to open parquet file %q: %w", key, err)
	}

	return FileMeta{
		Path:   key,
		Schema: pqFile.Schema(),
		Rows:   pqFile.NumRows(),
		Size:   int64(len(data)),
	}, nil
}

func (s3s *S3Source) Open(ctx context.Context, path string) (io.ReadCloser, error) {
	output, err := s3s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s3s.config.Bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}
	return output.Body, nil
}
