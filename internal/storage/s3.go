package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type S3Engine struct {
	BaseDir string
}

func NewS3Engine(baseDir string) (*S3Engine, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, err
	}
	return &S3Engine{BaseDir: baseDir}, nil
}

func (s *S3Engine) CreateBucket(bucket string) error {
	path := filepath.Join(s.BaseDir, bucket)
	return os.MkdirAll(path, 0755)
}

func (s *S3Engine) PutObject(bucket, key string, reader io.Reader) (string, error) {
	bucketPath := filepath.Join(s.BaseDir, bucket)
	if _, err := os.Stat(bucketPath); os.IsNotExist(err) {
		return "", fmt.Errorf("bucket does not exist")
	}

	targetPath := filepath.Join(bucketPath, key)
	if err := os.MkdirAll(filepath.Dir(targetPath), 0755); err != nil {
		return "", err
	}

	tmpFile := targetPath + ".tmp"
	f, err := os.Create(tmpFile)
	if err != nil {
		return "", err
	}
	defer f.Close()

	hasher := sha256.New()
	writer := io.MultiWriter(f, hasher)

	if _, err := io.Copy(writer, reader); err != nil {
		_ = os.Remove(tmpFile)
		return "", err
	}

	if err := os.Rename(tmpFile, targetPath); err != nil {
		return "", err
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func (s *S3Engine) GetObject(bucket, key string) (*os.File, error) {
	targetPath := filepath.Join(s.BaseDir, bucket, key)
	return os.Open(targetPath)
}

func (s *S3Engine) DeleteObject(bucket, key string) error {
	targetPath := filepath.Join(s.BaseDir, bucket, key)
	return os.Remove(targetPath)
}
