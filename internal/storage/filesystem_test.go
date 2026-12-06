package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/espen/stupid-simple-s3/internal/s3"
)

const testBucket = "test-bucket"

func setupTestStorage(t testing.TB) (*FilesystemStorage, func()) {
	t.Helper()

	tmpDir, err := os.MkdirTemp("", "sss-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	basePath := filepath.Join(tmpDir, "data")
	multipartPath := filepath.Join(tmpDir, "multipart")

	storage, err := NewFilesystemStorage(basePath, multipartPath)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		t.Fatalf("failed to create storage: %v", err)
	}
	// Most tests use small parts; TestCompleteMultipartUploadMinPartSize
	// tests the limit.
	storage.minPartSize = 0

	// Create the test bucket
	if err := storage.CreateBucket(testBucket); err != nil {
		_ = os.RemoveAll(tmpDir)
		t.Fatalf("failed to create test bucket: %v", err)
	}

	cleanup := func() {
		_ = os.RemoveAll(tmpDir)
	}

	return storage, cleanup
}

func TestNewFilesystemStorage(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sss-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	basePath := filepath.Join(tmpDir, "data")
	multipartPath := filepath.Join(tmpDir, "multipart")

	storage, err := NewFilesystemStorage(basePath, multipartPath)
	if err != nil {
		t.Fatalf("NewFilesystemStorage failed: %v", err)
	}

	if storage == nil {
		t.Fatal("storage is nil")
	}

	// Check directories were created
	bucketsPath := filepath.Join(basePath, "buckets")
	if _, err := os.Stat(bucketsPath); os.IsNotExist(err) {
		t.Error("buckets directory was not created")
	}

	if _, err := os.Stat(multipartPath); os.IsNotExist(err) {
		t.Error("multipart directory was not created")
	}
}

func TestValidateBucketName(t *testing.T) {
	tests := []struct {
		name    string
		bucket  string
		wantErr bool
	}{
		// Valid names
		{"simple name", "mybucket", false},
		{"name with hyphens", "my-bucket-name", false},
		{"name with numbers", "bucket123", false},
		{"min length", "abc", false},
		{"max length", strings.Repeat("a", 63), false},

		// Invalid names - length
		{"too short", "ab", true},
		{"too long", strings.Repeat("a", 64), true},
		{"empty", "", true},

		// Invalid names - characters
		{"uppercase", "MyBucket", true},
		{"underscore", "my_bucket", true},
		{"dot", "my.bucket", true},
		{"space", "my bucket", true},

		// Invalid names - start/end with hyphen
		{"starts with hyphen", "-mybucket", true},
		{"ends with hyphen", "mybucket-", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBucketName(tt.bucket)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateBucketName(%q) error = %v, wantErr %v", tt.bucket, err, tt.wantErr)
			}
		})
	}
}

func TestCreateBucket(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sss-bucket-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	basePath := filepath.Join(tmpDir, "data")
	multipartPath := filepath.Join(tmpDir, "multipart")

	storage, err := NewFilesystemStorage(basePath, multipartPath)
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	t.Run("create new bucket", func(t *testing.T) {
		err := storage.CreateBucket("new-bucket")
		if err != nil {
			t.Fatalf("CreateBucket failed: %v", err)
		}

		// Verify bucket directory exists
		bucketPath := filepath.Join(basePath, "buckets", "new-bucket", "objects")
		if _, err := os.Stat(bucketPath); os.IsNotExist(err) {
			t.Error("bucket directory was not created")
		}
	})

	t.Run("create existing bucket returns error", func(t *testing.T) {
		err := storage.CreateBucket("new-bucket")
		if err == nil {
			t.Error("expected error when creating existing bucket")
		}
		if err != ErrBucketAlreadyExists {
			t.Errorf("error = %v, want ErrBucketAlreadyExists", err)
		}
	})

	t.Run("create bucket with invalid name", func(t *testing.T) {
		err := storage.CreateBucket("INVALID")
		if err == nil {
			t.Error("expected error for invalid bucket name")
		}
	})
}

func TestBucketExists(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sss-bucket-exists-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	basePath := filepath.Join(tmpDir, "data")
	multipartPath := filepath.Join(tmpDir, "multipart")

	storage, err := NewFilesystemStorage(basePath, multipartPath)
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	t.Run("non-existing bucket", func(t *testing.T) {
		exists, err := storage.BucketExists("nonexistent")
		if err != nil {
			t.Fatalf("BucketExists failed: %v", err)
		}
		if exists {
			t.Error("expected bucket to not exist")
		}
	})

	t.Run("existing bucket", func(t *testing.T) {
		// Create bucket first
		if err := storage.CreateBucket("existing-bucket"); err != nil {
			t.Fatalf("CreateBucket failed: %v", err)
		}

		exists, err := storage.BucketExists("existing-bucket")
		if err != nil {
			t.Fatalf("BucketExists failed: %v", err)
		}
		if !exists {
			t.Error("expected bucket to exist")
		}
	})

	t.Run("invalid bucket name", func(t *testing.T) {
		_, err := storage.BucketExists("INVALID")
		if err == nil {
			t.Error("expected error for invalid bucket name")
		}
	})
}

func TestDeleteBucket(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sss-delete-bucket-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	basePath := filepath.Join(tmpDir, "data")
	multipartPath := filepath.Join(tmpDir, "multipart")

	storage, err := NewFilesystemStorage(basePath, multipartPath)
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	t.Run("delete empty bucket", func(t *testing.T) {
		// Create bucket first
		if err := storage.CreateBucket("empty-bucket"); err != nil {
			t.Fatalf("CreateBucket failed: %v", err)
		}

		// Delete it
		if err := storage.DeleteBucket("empty-bucket"); err != nil {
			t.Fatalf("DeleteBucket failed: %v", err)
		}

		// Verify it's gone
		exists, err := storage.BucketExists("empty-bucket")
		if err != nil {
			t.Fatalf("BucketExists failed: %v", err)
		}
		if exists {
			t.Error("bucket should not exist after deletion")
		}
	})

	t.Run("delete non-empty bucket", func(t *testing.T) {
		// Create bucket
		if err := storage.CreateBucket("nonempty-bucket"); err != nil {
			t.Fatalf("CreateBucket failed: %v", err)
		}

		// Add an object
		_, err := storage.PutObject("nonempty-bucket", "test-key", "text/plain", nil, bytes.NewReader([]byte("content")))
		if err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}

		// Try to delete - should fail
		err = storage.DeleteBucket("nonempty-bucket")
		if err == nil {
			t.Fatal("expected error when deleting non-empty bucket")
		}
		if err != ErrBucketNotEmpty {
			t.Errorf("expected ErrBucketNotEmpty, got: %v", err)
		}
	})

	t.Run("delete non-existent bucket", func(t *testing.T) {
		err := storage.DeleteBucket("nonexistent-bucket")
		if err == nil {
			t.Fatal("expected error when deleting non-existent bucket")
		}
		if err != ErrBucketNotFound {
			t.Errorf("expected ErrBucketNotFound, got: %v", err)
		}
	})

	t.Run("delete with invalid name", func(t *testing.T) {
		err := storage.DeleteBucket("INVALID")
		if err == nil {
			t.Fatal("expected error for invalid bucket name")
		}
	})
}

func TestPutAndGetObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "test/path/to/file.txt"
	content := []byte("Hello, World!")
	contentType := "text/plain"
	metadata := map[string]string{"author": "test"}

	// Put object
	meta, err := storage.PutObject(testBucket, key, contentType, metadata, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	if meta.Key != key {
		t.Errorf("Key = %q, want %q", meta.Key, key)
	}
	if meta.Size != int64(len(content)) {
		t.Errorf("Size = %d, want %d", meta.Size, len(content))
	}
	if meta.ContentType != contentType {
		t.Errorf("ContentType = %q, want %q", meta.ContentType, contentType)
	}
	if !strings.HasPrefix(meta.ETag, "\"") || !strings.HasSuffix(meta.ETag, "\"") {
		t.Errorf("ETag should be quoted: %q", meta.ETag)
	}

	// Get object
	reader, getMeta, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()

	gotContent, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading object content failed: %v", err)
	}

	if !bytes.Equal(gotContent, content) {
		t.Errorf("content = %q, want %q", gotContent, content)
	}

	if getMeta.ETag != meta.ETag {
		t.Errorf("ETag mismatch: get=%q, put=%q", getMeta.ETag, meta.ETag)
	}

	if getMeta.UserMetadata["author"] != "test" {
		t.Errorf("UserMetadata[author] = %q, want %q", getMeta.UserMetadata["author"], "test")
	}
}

func TestHeadObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "head-test.txt"
	content := []byte("Test content for head")

	// Put object first
	putMeta, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Head object
	headMeta, err := storage.HeadObject(testBucket, key)
	if err != nil {
		t.Fatalf("HeadObject failed: %v", err)
	}

	if headMeta.Key != key {
		t.Errorf("Key = %q, want %q", headMeta.Key, key)
	}
	if headMeta.Size != putMeta.Size {
		t.Errorf("Size = %d, want %d", headMeta.Size, putMeta.Size)
	}
	if headMeta.ETag != putMeta.ETag {
		t.Errorf("ETag = %q, want %q", headMeta.ETag, putMeta.ETag)
	}
}

func TestHeadObjectNotFound(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	_, err := storage.HeadObject(testBucket, "nonexistent-key")
	if err == nil {
		t.Error("expected error for nonexistent object")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("expected 'not found' error, got: %v", err)
	}
}

func TestDeleteObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "delete-test.txt"
	content := []byte("To be deleted")

	// Put object
	_, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Verify it exists
	exists, err := storage.ObjectExists(testBucket, key)
	if err != nil {
		t.Fatalf("ObjectExists failed: %v", err)
	}
	if !exists {
		t.Error("object should exist after put")
	}

	// Delete object
	err = storage.DeleteObject(testBucket, key)
	if err != nil {
		t.Fatalf("DeleteObject failed: %v", err)
	}

	// Verify it's gone
	exists, err = storage.ObjectExists(testBucket, key)
	if err != nil {
		t.Fatalf("ObjectExists failed: %v", err)
	}
	if exists {
		t.Error("object should not exist after delete")
	}
}

func TestDeleteNonexistentObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	// Deleting nonexistent object should not error (S3 behavior)
	err := storage.DeleteObject(testBucket, "nonexistent-key")
	if err != nil {
		t.Errorf("DeleteObject on nonexistent key should not error: %v", err)
	}
}

func TestObjectExists(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "exists-test.txt"

	// Should not exist initially
	exists, err := storage.ObjectExists(testBucket, key)
	if err != nil {
		t.Fatalf("ObjectExists failed: %v", err)
	}
	if exists {
		t.Error("object should not exist initially")
	}

	// Put object
	_, err = storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("test")))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Should exist now
	exists, err = storage.ObjectExists(testBucket, key)
	if err != nil {
		t.Fatalf("ObjectExists failed: %v", err)
	}
	if !exists {
		t.Error("object should exist after put")
	}
}

func TestPutObjectOverwrite(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "overwrite-test.txt"

	// Put initial content
	_, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("initial")))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Overwrite with new content
	newContent := []byte("overwritten content")
	meta, err := storage.PutObject(testBucket, key, "text/html", nil, bytes.NewReader(newContent))
	if err != nil {
		t.Fatalf("PutObject (overwrite) failed: %v", err)
	}

	if meta.ContentType != "text/html" {
		t.Errorf("ContentType = %q, want %q", meta.ContentType, "text/html")
	}

	// Verify new content
	reader, _, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()

	gotContent, _ := io.ReadAll(reader)
	if !bytes.Equal(gotContent, newContent) {
		t.Errorf("content = %q, want %q", gotContent, newContent)
	}
}

// readObject returns the content of an object
func readObject(t *testing.T, storage *FilesystemStorage, key string) string {
	t.Helper()
	reader, _, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject(%q) failed: %v", key, err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading %q: %v", key, err)
	}
	return string(data)
}

// objectDirEntries returns the names of the files in an object's directory
func objectDirEntries(t *testing.T, storage *FilesystemStorage, key string) []string {
	t.Helper()
	objPath, err := storage.keyToPath(testBucket, key)
	if err != nil {
		t.Fatalf("keyToPath failed: %v", err)
	}
	entries, err := os.ReadDir(objPath)
	if err != nil {
		t.Fatalf("reading object directory: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestPutObjectOverwriteRemovesOldData checks that an overwrite leaves only
// the new data file in the object directory
func TestPutObjectOverwriteRemovesOldData(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	for _, content := range []string{"one", "two", "three"} {
		if _, err := storage.PutObject(testBucket, "key", "text/plain", nil, strings.NewReader(content)); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
	}
	if got := readObject(t, storage, "key"); got != "three" {
		t.Errorf("content = %q, want %q", got, "three")
	}
	if names := objectDirEntries(t, storage, "key"); len(names) != 2 {
		t.Errorf("object directory holds %v, want meta.json and one data file", names)
	}
}

// TestFailedOverwriteKeepsObject checks that when the metadata of an
// overwrite cannot be put in place, the object it was replacing is left
// intact
func TestFailedOverwriteKeepsObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	if _, err := storage.PutObject(testBucket, "key", "text/plain", nil, strings.NewReader("old")); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	before := objectDirEntries(t, storage, "key")

	objPath, err := storage.keyToPath(testBucket, "key")
	if err != nil {
		t.Fatalf("keyToPath failed: %v", err)
	}
	tmpFile, tmpPath, metaTmpPath, err := storage.createTempFiles(testBucket)
	if err != nil {
		t.Fatalf("createTempFiles failed: %v", err)
	}
	if _, err := tmpFile.WriteString("new"); err != nil {
		t.Fatalf("writing temp file: %v", err)
	}
	_ = tmpFile.Close()
	// The metadata temp file is never written, so renaming it fails
	meta := &s3.ObjectMetadata{Key: "key", Size: 3, DataFile: newDataFile(tmpPath)}
	if err := storage.commitObject(testBucket, objPath, tmpPath, metaTmpPath, meta, nil); err == nil {
		t.Fatal("commitObject succeeded without a metadata file")
	}

	if got := readObject(t, storage, "key"); got != "old" {
		t.Errorf("content = %q, want %q", got, "old")
	}
	if after := objectDirEntries(t, storage, "key"); !slices.Equal(after, before) {
		t.Errorf("object directory holds %v, want %v", after, before)
	}
}

// TestLegacyDataFile checks that objects stored before data files were
// named per write, with their data in "data", can be read, overwritten and
// deleted
func TestLegacyDataFile(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	objPath, err := storage.keyToPath(testBucket, "key")
	if err != nil {
		t.Fatalf("keyToPath failed: %v", err)
	}
	if err := createObjectDir(objPath); err != nil {
		t.Fatalf("createObjectDir failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(objPath, "data"), []byte("legacy"), 0600); err != nil {
		t.Fatalf("writing data: %v", err)
	}
	meta := &s3.ObjectMetadata{Key: "key", Size: 6, ContentType: "text/plain", LastModified: time.Now().UTC()}
	if err := writeJSONFile(filepath.Join(objPath, "meta.json"), meta); err != nil {
		t.Fatalf("writing meta.json: %v", err)
	}

	if got := readObject(t, storage, "key"); got != "legacy" {
		t.Errorf("content = %q, want %q", got, "legacy")
	}

	if _, err := storage.PutObject(testBucket, "key", "text/plain", nil, strings.NewReader("new")); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	if got := readObject(t, storage, "key"); got != "new" {
		t.Errorf("content = %q, want %q", got, "new")
	}
	names := objectDirEntries(t, storage, "key")
	if len(names) != 2 || slices.Contains(names, "data") {
		t.Errorf("object directory holds %v, want meta.json and the new data file", names)
	}

	if err := storage.DeleteObject(testBucket, "key"); err != nil {
		t.Fatalf("DeleteObject failed: %v", err)
	}
	if _, err := os.Stat(objPath); !os.IsNotExist(err) {
		t.Errorf("object directory still exists after delete: %v", err)
	}
}

func TestKeyWithSpecialCharacters(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	keys := []string{
		"path/with spaces/file.txt",
		"unicode/文件/test.txt",
		"symbols/file@#$.txt",
		"deeply/nested/path/to/some/file.txt",
	}

	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			content := []byte("content for " + key)

			_, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader(content))
			if err != nil {
				t.Fatalf("PutObject failed for key %q: %v", key, err)
			}

			reader, _, err := storage.GetObject(testBucket, key)
			if err != nil {
				t.Fatalf("GetObject failed for key %q: %v", key, err)
			}

			gotContent, _ := io.ReadAll(reader)
			_ = reader.Close()

			if !bytes.Equal(gotContent, content) {
				t.Errorf("content mismatch for key %q", key)
			}
		})
	}
}

func TestEmptyObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "empty.txt"
	content := []byte{}

	meta, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	if meta.Size != 0 {
		t.Errorf("Size = %d, want 0", meta.Size)
	}

	reader, getMeta, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()

	gotContent, _ := io.ReadAll(reader)
	if len(gotContent) != 0 {
		t.Errorf("expected empty content, got %d bytes", len(gotContent))
	}

	if getMeta.Size != 0 {
		t.Errorf("getMeta.Size = %d, want 0", getMeta.Size)
	}
}

func TestLargeObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "large-file.bin"
	size := 10 * 1024 * 1024 // 10MB
	content := make([]byte, size)
	for i := range content {
		content[i] = byte(i % 256)
	}

	meta, err := storage.PutObject(testBucket, key, "application/octet-stream", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	if meta.Size != int64(size) {
		t.Errorf("Size = %d, want %d", meta.Size, size)
	}

	reader, _, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()

	gotContent, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading content failed: %v", err)
	}

	if !bytes.Equal(gotContent, content) {
		t.Error("content mismatch for large object")
	}
}

// Multipart upload tests

func TestMultipartUpload(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "multipart-test.txt"
	contentType := "text/plain"

	// Create multipart upload
	uploadID, err := storage.CreateMultipartUpload(testBucket, key, contentType, nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	if uploadID == "" {
		t.Fatal("uploadID is empty")
	}

	// Upload parts
	part1Content := []byte("Part 1 content. ")
	part2Content := []byte("Part 2 content. ")
	part3Content := []byte("Part 3 content.")

	part1Meta, err := storage.UploadPart(uploadID, 1, bytes.NewReader(part1Content))
	if err != nil {
		t.Fatalf("UploadPart 1 failed: %v", err)
	}

	part2Meta, err := storage.UploadPart(uploadID, 2, bytes.NewReader(part2Content))
	if err != nil {
		t.Fatalf("UploadPart 2 failed: %v", err)
	}

	part3Meta, err := storage.UploadPart(uploadID, 3, bytes.NewReader(part3Content))
	if err != nil {
		t.Fatalf("UploadPart 3 failed: %v", err)
	}

	// Complete upload
	parts := []s3.CompletedPartInput{
		{PartNumber: 1, ETag: part1Meta.ETag},
		{PartNumber: 2, ETag: part2Meta.ETag},
		{PartNumber: 3, ETag: part3Meta.ETag},
	}

	objMeta, err := storage.CompleteMultipartUpload(uploadID, parts)
	if err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}

	expectedSize := int64(len(part1Content) + len(part2Content) + len(part3Content))
	if objMeta.Size != expectedSize {
		t.Errorf("Size = %d, want %d", objMeta.Size, expectedSize)
	}

	// Verify content
	reader, _, err := storage.GetObject(testBucket, key)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()

	expectedContent := append(append(part1Content, part2Content...), part3Content...)
	gotContent, _ := io.ReadAll(reader)

	if !bytes.Equal(gotContent, expectedContent) {
		t.Error("multipart content mismatch")
	}

	// ETag should have multipart format (...-numparts)
	if !strings.HasSuffix(objMeta.ETag, "-3\"") {
		t.Errorf("ETag should indicate 3 parts: %q", objMeta.ETag)
	}

	// Composite checksum: SHA-256 of the concatenated part digests
	if want := compositeChecksum(part1Content, part2Content, part3Content); objMeta.ChecksumSHA256 != want {
		t.Errorf("ChecksumSHA256 = %q, want %q", objMeta.ChecksumSHA256, want)
	}
	if want := sha256Checksum(part1Content); part1Meta.ChecksumSHA256 != want {
		t.Errorf("part 1 ChecksumSHA256 = %q, want %q", part1Meta.ChecksumSHA256, want)
	}
}

func sha256Checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return EncodeChecksum(sum[:])
}

func compositeChecksum(parts ...[]byte) string {
	hash := sha256.New()
	for _, p := range parts {
		sum := sha256.Sum256(p)
		hash.Write(sum[:])
	}
	return fmt.Sprintf("%s-%d", EncodeChecksum(hash.Sum(nil)), len(parts))
}

// Parts uploaded before SHA-256 checksums were introduced have no digest
// stored; completing the upload must hash their data instead.
func TestCompleteMultipartUploadLegacyPart(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	uploadID, err := storage.CreateMultipartUpload(testBucket, "legacy.bin", "application/octet-stream", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	part1Content := []byte("first part")
	part2Content := []byte("second part")
	part1Meta, err := storage.UploadPart(uploadID, 1, bytes.NewReader(part1Content))
	if err != nil {
		t.Fatalf("UploadPart 1 failed: %v", err)
	}
	part2Meta, err := storage.UploadPart(uploadID, 2, bytes.NewReader(part2Content))
	if err != nil {
		t.Fatalf("UploadPart 2 failed: %v", err)
	}

	// Rewrite part 1 as an older version stored it, with its data in
	// part.00001 and no checksum or data file in its metadata
	uploadPath := filepath.Join(storage.multipartPath, uploadID)
	if err := os.Rename(partDataPath(t, storage, uploadID, 1), filepath.Join(uploadPath, "part.00001")); err != nil {
		t.Fatalf("moving part data: %v", err)
	}
	legacy := s3.PartMetadata{PartNumber: 1, ETag: "\"legacy-etag\"", Size: part1Meta.Size}
	data, _ := json.Marshal(legacy)
	if err := os.WriteFile(filepath.Join(uploadPath, "part.00001.meta"), data, 0600); err != nil {
		t.Fatalf("writing legacy part metadata: %v", err)
	}

	objMeta, err := storage.CompleteMultipartUpload(uploadID, []s3.CompletedPartInput{
		{PartNumber: 1, ETag: legacy.ETag},
		{PartNumber: 2, ETag: part2Meta.ETag},
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if want := compositeChecksum(part1Content, part2Content); objMeta.ChecksumSHA256 != want {
		t.Errorf("ChecksumSHA256 = %q, want %q", objMeta.ChecksumSHA256, want)
	}
}

// partDataPath returns the path of the file that holds the data of a part
func partDataPath(t *testing.T, storage *FilesystemStorage, uploadID string, partNumber int) string {
	t.Helper()
	partFilename := fmt.Sprintf("part.%05d", partNumber)
	var meta s3.PartMetadata
	if err := readJSONFile(filepath.Join(storage.uploadDir(uploadID), partFilename+".meta"), &meta); err != nil {
		t.Fatalf("reading part %d metadata: %v", partNumber, err)
	}
	return filepath.Join(storage.uploadDir(uploadID), partDataFile(&meta, partFilename))
}

// TestFailedPartReplacementKeepsPart checks that when the metadata of a
// replacement of a part cannot be put in place, the part it was replacing
// is left intact, so that completing the upload with the part's ETag gives
// the part's data and a checksum of that data. The replacement has the
// same size, so the size check in CompleteMultipartUpload cannot catch a
// mismatch.
func TestFailedPartReplacementKeepsPart(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	uploadID, err := storage.CreateMultipartUpload(testBucket, "replaced.bin", "application/octet-stream", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	oldContent := []byte("old part")
	partMeta, err := storage.UploadPart(uploadID, 1, bytes.NewReader(oldContent))
	if err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}

	// Replace the part with data of the same size, and fail the rename of
	// its metadata by never writing the metadata temp file
	uploadPath := storage.uploadDir(uploadID)
	dataTmpPath := filepath.Join(uploadPath, "part.00001.tmp.replacement")
	if err := os.WriteFile(dataTmpPath, []byte("new part"), 0600); err != nil {
		t.Fatalf("writing replacement: %v", err)
	}
	replacement := &s3.PartMetadata{PartNumber: 1, Size: 8, DataFile: "part.00001.replacement"}
	if err := storage.commitPart(uploadPath, "part.00001", dataTmpPath, filepath.Join(uploadPath, "part.00001.meta.tmp.replacement"), replacement); err == nil {
		t.Fatal("commitPart succeeded without a metadata file")
	}
	if _, err := os.Stat(filepath.Join(uploadPath, replacement.DataFile)); !os.IsNotExist(err) {
		t.Errorf("replacement data file left behind: %v", err)
	}

	objMeta, err := storage.CompleteMultipartUpload(uploadID, []s3.CompletedPartInput{
		{PartNumber: 1, ETag: partMeta.ETag},
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if want := compositeChecksum(oldContent); objMeta.ChecksumSHA256 != want {
		t.Errorf("ChecksumSHA256 = %q, want %q", objMeta.ChecksumSHA256, want)
	}
	reader, _, err := storage.GetObject(testBucket, "replaced.bin")
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	defer func() { _ = reader.Close() }()
	if got, _ := io.ReadAll(reader); !bytes.Equal(got, oldContent) {
		t.Errorf("content = %q, want %q", got, oldContent)
	}
}

// TestPartReplacementRemovesOldData checks that replacing a part leaves
// only the new data file in the upload directory
func TestPartReplacementRemovesOldData(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	uploadID, err := storage.CreateMultipartUpload(testBucket, "key", "application/octet-stream", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	var last *s3.PartMetadata
	for _, content := range []string{"one", "two", "three"} {
		if last, err = storage.UploadPart(uploadID, 1, strings.NewReader(content)); err != nil {
			t.Fatalf("UploadPart failed: %v", err)
		}
	}
	entries, err := os.ReadDir(storage.uploadDir(uploadID))
	if err != nil {
		t.Fatalf("reading upload directory: %v", err)
	}
	var dataFiles []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "part.") && !strings.HasSuffix(e.Name(), ".meta") {
			dataFiles = append(dataFiles, e.Name())
		}
	}
	if !slices.Equal(dataFiles, []string{last.DataFile}) {
		t.Errorf("part data files = %v, want [%s]", dataFiles, last.DataFile)
	}

	parts, err := storage.ListParts(uploadID)
	if err != nil {
		t.Fatalf("ListParts failed: %v", err)
	}
	if len(parts) != 1 || parts[0].ETag != last.ETag || parts[0].LastModified.IsZero() {
		t.Errorf("ListParts = %+v, want part 1 with ETag %s and a LastModified", parts, last.ETag)
	}
}

// TestConditionalPutIfNoneMatch tests that a write that only creates an
// object fails once the object exists
func TestConditionalPutIfNoneMatch(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	ifAbsent := func(current *s3.ObjectMetadata) error {
		if current != nil {
			return ErrPreconditionFailed
		}
		return nil
	}
	if _, err := storage.PutObjectConditional(testBucket, "create-once", "text/plain", nil, bytes.NewReader([]byte("first")), ifAbsent); err != nil {
		t.Fatalf("first create failed: %v", err)
	}
	if _, err := storage.PutObjectConditional(testBucket, "create-once", "text/plain", nil, bytes.NewReader([]byte("second")), ifAbsent); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second create: err = %v, want ErrPreconditionFailed", err)
	}
	if _, err := storage.PutObjectConditional(testBucket, "missing", "text/plain", nil, bytes.NewReader([]byte("x")), ifETag(`"abc"`)); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("If-Match on missing object: err = %v, want ErrObjectNotFound", err)
	}
}

func TestPutObjectMissingBucket(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	_, err := storage.PutObject("missing-bucket", "key", "text/plain", nil, bytes.NewReader([]byte("data")))
	if !errors.Is(err, ErrBucketNotFound) {
		t.Errorf("PutObject err = %v, want ErrBucketNotFound", err)
	}
	if exists, _ := storage.BucketExists("missing-bucket"); exists {
		t.Error("PutObject created the missing bucket")
	}
}

func TestDeleteBucketNotEmpty(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	if _, err := storage.PutObject(testBucket, "key", "text/plain", nil, bytes.NewReader([]byte("data"))); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	if err := storage.DeleteBucket(testBucket); !errors.Is(err, ErrBucketNotEmpty) {
		t.Errorf("DeleteBucket err = %v, want ErrBucketNotEmpty", err)
	}
	if exists, _ := storage.ObjectExists(testBucket, "key"); !exists {
		t.Error("object was removed by a failed DeleteBucket")
	}
}

func TestListObjectsPaginationWithCommonPrefixes(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	for _, key := range []string{"a/1", "a/2", "b/1", "c", "d/1", "d/2", "e", "f/1"} {
		if _, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("x"))); err != nil {
			t.Fatalf("PutObject(%q) failed: %v", key, err)
		}
	}

	// Pages of two entries, where each object and common prefix counts as one
	want := [][]string{{"a/", "b/"}, {"c", "d/"}, {"e", "f/"}}
	token := ""
	for page := 0; ; page++ {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{Delimiter: "/", MaxKeys: 2, ContinuationToken: token})
		if err != nil {
			t.Fatalf("page %d: ListObjects failed: %v", page, err)
		}
		var got []string
		for _, obj := range result.Objects {
			got = append(got, obj.Key)
		}
		got = append(got, result.CommonPrefixes...)
		sort.Strings(got)
		if page >= len(want) || !slices.Equal(got, want[page]) {
			t.Fatalf("page %d = %v, want %v", page, got, want)
		}
		if result.IsTruncated != (page < len(want)-1) {
			t.Fatalf("page %d: IsTruncated = %v", page, result.IsTruncated)
		}
		if !result.IsTruncated {
			break
		}
		// A page of only common prefixes must still continue
		if result.NextContinuationToken == "" {
			t.Fatalf("page %d is truncated but has no continuation token", page)
		}
		token = result.NextContinuationToken
	}

	t.Run("token of a page ending with an object is unchanged", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{MaxKeys: 1})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		if want := base64.URLEncoding.EncodeToString([]byte("a/1")); result.NextContinuationToken != want {
			t.Errorf("NextContinuationToken = %q, want %q", result.NextContinuationToken, want)
		}
	})
}

// TestListObjectsCommonPrefixBeforeStart checks that a delimiter listing
// starting inside, or at, a common prefix does not list that prefix, as in
// S3, which only lists a common prefix that sorts after the start
func TestListObjectsCommonPrefixBeforeStart(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	for _, key := range []string{"a/b", "a/z", "b/x", "c"} {
		put(t, storage, key, "data")
	}

	for _, tc := range []struct {
		start string
		want  []string
	}{
		{"", []string{"a/", "b/", "c"}},
		{"a", []string{"a/", "b/", "c"}},
		{"a/", []string{"b/", "c"}},
		{"a/m", []string{"b/", "c"}},
		{"a/zz", []string{"b/", "c"}},
		{"b", []string{"b/", "c"}},
		{"b/x", []string{"c"}},
	} {
		for _, v1 := range []bool{false, true} {
			opts := ListObjectsOptions{Delimiter: "/", StartAfter: tc.start}
			if v1 {
				opts = ListObjectsOptions{Delimiter: "/", Marker: tc.start}
			}
			result, err := storage.ListObjects(testBucket, opts)
			if err != nil {
				t.Fatalf("ListObjects failed: %v", err)
			}
			got := slices.Clone(result.CommonPrefixes)
			for _, obj := range result.Objects {
				got = append(got, obj.Key)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("listing from %q (v1=%v) = %q, want %q", tc.start, v1, got, tc.want)
			}
		}
	}
}

// TestUploadNotCompletedIntoRecreatedBucket checks that a multipart upload
// created in a bucket that is then deleted and created again is gone: it
// cannot be completed into the new bucket, and is not listed there
func TestUploadNotCompletedIntoRecreatedBucket(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	uploadID, err := storage.CreateMultipartUpload(testBucket, "key", "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	part, err := storage.UploadPart(uploadID, 1, strings.NewReader("old payload"))
	if err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}

	if err := storage.DeleteBucket(testBucket); err != nil {
		t.Fatalf("DeleteBucket failed: %v", err)
	}
	if err := storage.CreateBucket(testBucket); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}

	if _, err := storage.CompleteMultipartUpload(uploadID, []s3.CompletedPartInput{{PartNumber: 1, ETag: part.ETag}}); !errors.Is(err, ErrUploadNotFound) {
		t.Errorf("CompleteMultipartUpload err = %v, want ErrUploadNotFound", err)
	}
	if exists, _ := storage.ObjectExists(testBucket, "key"); exists {
		t.Error("the upload was completed into the new bucket")
	}
	if _, err := storage.GetMultipartUpload(uploadID); !errors.Is(err, ErrUploadNotFound) {
		t.Errorf("GetMultipartUpload err = %v, want ErrUploadNotFound", err)
	}
	if uploads, err := storage.ListMultipartUploads(testBucket, ""); err != nil || len(uploads) != 0 {
		t.Errorf("ListMultipartUploads = %v, %v, want no uploads", uploads, err)
	}
}

// TestUploadInBucketWithoutID checks that a bucket created before buckets
// had IDs, and an upload created in it before uploads recorded them, still
// work together
func TestUploadInBucketWithoutID(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	if err := os.Remove(filepath.Join(storage.basePath, "buckets", testBucket, bucketIDFile)); err != nil {
		t.Fatalf("removing bucket ID: %v", err)
	}
	uploadID, err := storage.CreateMultipartUpload(testBucket, "key", "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	part, err := storage.UploadPart(uploadID, 1, strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}
	// Rewrite the upload's metadata as an older version stored it
	meta, err := storage.GetMultipartUpload(uploadID)
	if err != nil {
		t.Fatalf("GetMultipartUpload failed: %v", err)
	}
	if meta.BucketID != "" {
		t.Errorf("BucketID = %q in a bucket without an ID, want empty", meta.BucketID)
	}
	data, _ := json.Marshal(map[string]any{"upload_id": uploadID, "bucket": testBucket, "key": "key", "created": meta.Created})
	if err := os.WriteFile(filepath.Join(storage.uploadDir(uploadID), "meta.json"), data, 0600); err != nil {
		t.Fatalf("writing upload metadata: %v", err)
	}

	if _, err := storage.CompleteMultipartUpload(uploadID, []s3.CompletedPartInput{{PartNumber: 1, ETag: part.ETag}}); err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if exists, _ := storage.ObjectExists(testBucket, "key"); !exists {
		t.Error("object does not exist after completion")
	}
}

// TestCreateMultipartUploadMissingBucket checks that an upload cannot be
// created in a bucket that does not exist
func TestCreateMultipartUploadMissingBucket(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	if _, err := storage.CreateMultipartUpload("no-such-bucket", "key", "text/plain", nil); !errors.Is(err, ErrBucketNotFound) {
		t.Errorf("err = %v, want ErrBucketNotFound", err)
	}
}

func TestUploadDirStaysInMultipartPath(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	for _, id := range []string{"../../etc", "/etc/passwd", "a/../../b", "..", ""} {
		dir := storage.uploadDir(id)
		if dir != storage.multipartPath && !strings.HasPrefix(dir, storage.multipartPath+string(filepath.Separator)) {
			t.Errorf("uploadDir(%q) = %q, outside %q", id, dir, storage.multipartPath)
		}
	}
}

func TestCompleteMultipartUploadMinPartSize(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()
	storage.minPartSize = MinPartSize

	large := bytes.Repeat([]byte("x"), MinPartSize)
	small := []byte("small")

	upload := func(t *testing.T, contents ...[]byte) error {
		t.Helper()
		uploadID, err := storage.CreateMultipartUpload(testBucket, "min-part-size.bin", "application/octet-stream", nil)
		if err != nil {
			t.Fatalf("CreateMultipartUpload failed: %v", err)
		}
		var parts []s3.CompletedPartInput
		for i, c := range contents {
			meta, err := storage.UploadPart(uploadID, i+1, bytes.NewReader(c))
			if err != nil {
				t.Fatalf("UploadPart %d failed: %v", i+1, err)
			}
			parts = append(parts, s3.CompletedPartInput{PartNumber: i + 1, ETag: meta.ETag})
		}
		_, err = storage.CompleteMultipartUpload(uploadID, parts)
		return err
	}

	t.Run("small part before the last is rejected", func(t *testing.T) {
		if err := upload(t, small, large); !errors.Is(err, ErrEntityTooSmall) {
			t.Errorf("err = %v, want ErrEntityTooSmall", err)
		}
	})
	t.Run("small last part is accepted", func(t *testing.T) {
		if err := upload(t, large, small); err != nil {
			t.Errorf("CompleteMultipartUpload failed: %v", err)
		}
	})
	t.Run("single small part is accepted", func(t *testing.T) {
		if err := upload(t, small); err != nil {
			t.Errorf("CompleteMultipartUpload failed: %v", err)
		}
	})
}

func TestObjectChecksumAndETag(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	content := []byte("same content")
	meta1, err := storage.PutObject(testBucket, "etag.txt", "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	meta2, err := storage.PutObject(testBucket, "etag.txt", "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	meta3, err := storage.PutObject(testBucket, "etag.txt", "text/plain", nil, bytes.NewReader([]byte("other content")))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	if want := sha256Checksum(content); meta1.ChecksumSHA256 != want {
		t.Errorf("ChecksumSHA256 = %q, want %q", meta1.ChecksumSHA256, want)
	}

	sum := sha256.Sum256(content)
	if want := fmt.Sprintf("\"sha256-%x\"", sum); meta1.ETag != want {
		t.Errorf("ETag = %q, want %q", meta1.ETag, want)
	}

	// The ETag depends only on the content
	if meta1.ETag != meta2.ETag {
		t.Errorf("rewriting identical content changed the ETag: %q, %q", meta1.ETag, meta2.ETag)
	}
	if meta1.ETag == meta3.ETag {
		t.Errorf("different content should have a different ETag, got %q twice", meta1.ETag)
	}

	headMeta, err := storage.HeadObject(testBucket, "etag.txt")
	if err != nil {
		t.Fatalf("HeadObject failed: %v", err)
	}
	if headMeta.ChecksumSHA256 != meta3.ChecksumSHA256 {
		t.Errorf("stored ChecksumSHA256 = %q, want %q", headMeta.ChecksumSHA256, meta3.ChecksumSHA256)
	}
}

func TestAbortMultipartUpload(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "abort-test.txt"

	// Create upload
	uploadID, err := storage.CreateMultipartUpload(testBucket, key, "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	// Upload a part
	_, err = storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("part content")))
	if err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}

	// Abort
	err = storage.AbortMultipartUpload(uploadID)
	if err != nil {
		t.Fatalf("AbortMultipartUpload failed: %v", err)
	}

	// Verify upload is gone
	_, err = storage.GetMultipartUpload(uploadID)
	if err == nil {
		t.Error("expected error getting aborted upload")
	}
}

func TestGetMultipartUpload(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "get-upload-test.txt"
	contentType := "application/json"
	metadata := map[string]string{"custom": "value"}

	uploadID, err := storage.CreateMultipartUpload(testBucket, key, contentType, metadata)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	uploadMeta, err := storage.GetMultipartUpload(uploadID)
	if err != nil {
		t.Fatalf("GetMultipartUpload failed: %v", err)
	}

	if uploadMeta.UploadID != uploadID {
		t.Errorf("UploadID = %q, want %q", uploadMeta.UploadID, uploadID)
	}
	if uploadMeta.Key != key {
		t.Errorf("Key = %q, want %q", uploadMeta.Key, key)
	}
	if uploadMeta.ContentType != contentType {
		t.Errorf("ContentType = %q, want %q", uploadMeta.ContentType, contentType)
	}
	if uploadMeta.UserMetadata["custom"] != "value" {
		t.Errorf("UserMetadata[custom] = %q, want %q", uploadMeta.UserMetadata["custom"], "value")
	}
}

func TestGetMultipartUploadNotFound(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	_, err := storage.GetMultipartUpload("nonexistent-upload-id")
	if err == nil {
		t.Error("expected error for nonexistent upload")
	}
}

// TestUploadLocksForgotten checks that the lock of an upload is dropped
// once the upload is completed or aborted, or looked up after that, rather
// than kept until the next cleanup
func TestUploadLocksForgotten(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	var gone []string
	for i := range 10 {
		uploadID, err := storage.CreateMultipartUpload(testBucket, fmt.Sprintf("key-%d", i), "", nil)
		if err != nil {
			t.Fatalf("CreateMultipartUpload failed: %v", err)
		}
		part, err := storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("part")))
		if err != nil {
			t.Fatalf("UploadPart failed: %v", err)
		}
		if i%2 == 0 {
			_, err = storage.CompleteMultipartUpload(uploadID, []s3.CompletedPartInput{{PartNumber: 1, ETag: part.ETag}})
		} else {
			err = storage.AbortMultipartUpload(uploadID)
		}
		if err != nil {
			t.Fatalf("finishing upload %d failed: %v", i, err)
		}
		gone = append(gone, uploadID)
	}
	for _, uploadID := range gone {
		if _, err := storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("late"))); !errors.Is(err, ErrUploadNotFound) {
			t.Errorf("UploadPart on a finished upload: %v", err)
		}
		if _, err := storage.CompleteMultipartUpload(uploadID, nil); !errors.Is(err, ErrUploadNotFound) {
			t.Errorf("CompleteMultipartUpload on a finished upload: %v", err)
		}
		if err := storage.AbortMultipartUpload(uploadID); !errors.Is(err, ErrUploadNotFound) {
			t.Errorf("AbortMultipartUpload on a finished upload: %v", err)
		}
		if _, err := storage.GetMultipartUpload(uploadID); !errors.Is(err, ErrUploadNotFound) {
			t.Errorf("GetMultipartUpload on a finished upload: %v", err)
		}
		if _, err := storage.ListParts(uploadID); !errors.Is(err, ErrUploadNotFound) {
			t.Errorf("ListParts on a finished upload: %v", err)
		}
	}

	n := 0
	storage.uploadLocks.Range(func(_, _ any) bool { n++; return true })
	if n != 0 {
		t.Errorf("%d upload locks left, want 0", n)
	}
}

func TestMultipartUploadRejectsInvalidUploadID(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	maliciousIDs := []string{
		"../etc/passwd",
		"foo/../bar",
		"not-a-uuid",
		"../../multipart/real-dir",
		"ab/cd",
	}

	for _, id := range maliciousIDs {
		if _, err := storage.GetMultipartUpload(id); err == nil {
			t.Errorf("GetMultipartUpload(%q): expected error", id)
		}
		if _, err := storage.UploadPart(id, 1, strings.NewReader("data")); err == nil {
			t.Errorf("UploadPart(%q): expected error", id)
		}
		if _, err := storage.CompleteMultipartUpload(id, nil); err == nil {
			t.Errorf("CompleteMultipartUpload(%q): expected error", id)
		}
		if err := storage.AbortMultipartUpload(id); err == nil {
			t.Errorf("AbortMultipartUpload(%q): expected error", id)
		}
		if _, err := storage.ListParts(id); err == nil {
			t.Errorf("ListParts(%q): expected error", id)
		}
	}
}

func TestCompleteMultipartUploadInvalidPartOrder(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "order-test.txt"

	uploadID, err := storage.CreateMultipartUpload(testBucket, key, "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	part1Meta, _ := storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("part 1")))
	part2Meta, _ := storage.UploadPart(uploadID, 2, bytes.NewReader([]byte("part 2")))

	// Parts in wrong order
	parts := []s3.CompletedPartInput{
		{PartNumber: 2, ETag: part2Meta.ETag},
		{PartNumber: 1, ETag: part1Meta.ETag},
	}

	_, err = storage.CompleteMultipartUpload(uploadID, parts)
	if err == nil {
		t.Error("expected error for parts not in ascending order")
	}
	if !strings.Contains(err.Error(), "order") {
		t.Errorf("expected order error, got: %v", err)
	}
}

func TestCompleteMultipartUploadMissingPart(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "missing-part-test.txt"

	uploadID, err := storage.CreateMultipartUpload(testBucket, key, "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	part1Meta, _ := storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("part 1")))

	// Request part 1 and 2, but only uploaded part 1
	parts := []s3.CompletedPartInput{
		{PartNumber: 1, ETag: part1Meta.ETag},
		{PartNumber: 2, ETag: "\"fakeetag\""},
	}

	_, err = storage.CompleteMultipartUpload(uploadID, parts)
	if err == nil {
		t.Error("expected error for missing part")
	}
}

func TestListParts(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "list-parts-test.txt"

	uploadID, err := storage.CreateMultipartUpload(testBucket, key, "text/plain", nil)
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	// Upload parts out of order
	if _, err := storage.UploadPart(uploadID, 3, bytes.NewReader([]byte("part 3"))); err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}
	if _, err := storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("part 1"))); err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}
	if _, err := storage.UploadPart(uploadID, 2, bytes.NewReader([]byte("part 2"))); err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}

	parts, err := storage.ListParts(uploadID)
	if err != nil {
		t.Fatalf("ListParts failed: %v", err)
	}

	if len(parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(parts))
	}

	// Should be sorted by part number
	for i, part := range parts {
		expectedNum := i + 1
		if part.PartNumber != expectedNum {
			t.Errorf("part[%d].PartNumber = %d, want %d", i, part.PartNumber, expectedNum)
		}
	}
}

// Tests for ListObjects, CopyObject, and GetObjectRange

func TestListObjects(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	// Create test objects
	objects := []string{
		"dir1/file1.txt",
		"dir1/file2.txt",
		"dir1/subdir/file3.txt",
		"dir2/file4.txt",
		"root-file.txt",
	}

	for _, key := range objects {
		if _, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("content"))); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
	}

	t.Run("list all objects", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		if len(result.Objects) != 5 {
			t.Errorf("expected 5 objects, got %d", len(result.Objects))
		}
	})

	t.Run("list with prefix", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{Prefix: "dir1/"})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		if len(result.Objects) != 3 {
			t.Errorf("expected 3 objects with prefix 'dir1/', got %d", len(result.Objects))
		}
	})

	t.Run("list with delimiter", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{Delimiter: "/"})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		// Should have 1 root object and 2 common prefixes (dir1/, dir2/)
		if len(result.Objects) != 1 {
			t.Errorf("expected 1 root object, got %d", len(result.Objects))
		}
		if len(result.CommonPrefixes) != 2 {
			t.Errorf("expected 2 common prefixes, got %d", len(result.CommonPrefixes))
		}
	})

	t.Run("list with prefix and delimiter", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{Prefix: "dir1/", Delimiter: "/"})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		// Should have 2 files and 1 common prefix (dir1/subdir/)
		if len(result.Objects) != 2 {
			t.Errorf("expected 2 objects, got %d", len(result.Objects))
		}
		if len(result.CommonPrefixes) != 1 {
			t.Errorf("expected 1 common prefix, got %d", len(result.CommonPrefixes))
		}
	})

	t.Run("list with max keys", func(t *testing.T) {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{MaxKeys: 2})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		if len(result.Objects) != 2 {
			t.Errorf("expected 2 objects, got %d", len(result.Objects))
		}
		if !result.IsTruncated {
			t.Error("expected IsTruncated to be true")
		}
		if result.NextContinuationToken == "" {
			t.Error("expected NextContinuationToken to be set")
		}
	})

	t.Run("list with continuation token", func(t *testing.T) {
		// Get first page
		result1, _ := storage.ListObjects(testBucket, ListObjectsOptions{MaxKeys: 2})

		// Get second page
		result2, err := storage.ListObjects(testBucket, ListObjectsOptions{
			MaxKeys:           2,
			ContinuationToken: result1.NextContinuationToken,
		})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}

		// Should have different objects
		if len(result2.Objects) == 0 {
			t.Error("expected objects in second page")
		}
		if len(result2.Objects) > 0 && result2.Objects[0].Key == result1.Objects[0].Key {
			t.Error("second page should have different objects")
		}
	})
}

func TestCopyObject(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	srcKey := "source.txt"
	dstKey := "destination.txt"
	content := []byte("content to copy")
	metadata := map[string]string{"author": "test"}

	// Create source object
	srcMeta, err := storage.PutObject(testBucket, srcKey, "text/plain", metadata, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Copy object
	dstMeta, err := storage.CopyObject(testBucket, srcKey, testBucket, dstKey, nil)
	if err != nil {
		t.Fatalf("CopyObject failed: %v", err)
	}

	// Verify destination metadata
	if dstMeta.Size != srcMeta.Size {
		t.Errorf("Size = %d, want %d", dstMeta.Size, srcMeta.Size)
	}
	if dstMeta.ContentType != srcMeta.ContentType {
		t.Errorf("ContentType = %q, want %q", dstMeta.ContentType, srcMeta.ContentType)
	}

	// Verify destination content
	reader, _, err := storage.GetObject(testBucket, dstKey)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	gotContent, _ := io.ReadAll(reader)
	_ = reader.Close()

	if !bytes.Equal(gotContent, content) {
		t.Error("copied content doesn't match original")
	}

	// Verify source still exists
	exists, _ := storage.ObjectExists(testBucket, srcKey)
	if !exists {
		t.Error("source object should still exist after copy")
	}
}

func TestCopyObjectNotFound(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	_, err := storage.CopyObject(testBucket, "nonexistent", testBucket, "destination", nil)
	if err == nil {
		t.Error("expected error when copying nonexistent object")
	}
}

func TestGetObjectRange(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	key := "range-test.txt"
	content := []byte("0123456789ABCDEFGHIJ") // 20 bytes

	_, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader(content))
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	t.Run("full range", func(t *testing.T) {
		reader, _, err := storage.GetObjectRange(testBucket, key, 0, 19)
		if err != nil {
			t.Fatalf("GetObjectRange failed: %v", err)
		}
		got, _ := io.ReadAll(reader)
		_ = reader.Close()

		if !bytes.Equal(got, content) {
			t.Errorf("content = %q, want %q", got, content)
		}
	})

	t.Run("partial range from start", func(t *testing.T) {
		reader, _, err := storage.GetObjectRange(testBucket, key, 0, 9)
		if err != nil {
			t.Fatalf("GetObjectRange failed: %v", err)
		}
		got, _ := io.ReadAll(reader)
		_ = reader.Close()

		expected := []byte("0123456789")
		if !bytes.Equal(got, expected) {
			t.Errorf("content = %q, want %q", got, expected)
		}
	})

	t.Run("partial range from middle", func(t *testing.T) {
		reader, _, err := storage.GetObjectRange(testBucket, key, 5, 14)
		if err != nil {
			t.Fatalf("GetObjectRange failed: %v", err)
		}
		got, _ := io.ReadAll(reader)
		_ = reader.Close()

		expected := []byte("56789ABCDE")
		if !bytes.Equal(got, expected) {
			t.Errorf("content = %q, want %q", got, expected)
		}
	})

	t.Run("range past end", func(t *testing.T) {
		reader, _, err := storage.GetObjectRange(testBucket, key, 15, 100)
		if err != nil {
			t.Fatalf("GetObjectRange failed: %v", err)
		}
		got, _ := io.ReadAll(reader)
		_ = reader.Close()

		expected := []byte("FGHIJ")
		if !bytes.Equal(got, expected) {
			t.Errorf("content = %q, want %q", got, expected)
		}
	})

	t.Run("single byte", func(t *testing.T) {
		reader, _, err := storage.GetObjectRange(testBucket, key, 5, 5)
		if err != nil {
			t.Fatalf("GetObjectRange failed: %v", err)
		}
		got, _ := io.ReadAll(reader)
		_ = reader.Close()

		if len(got) != 1 || got[0] != '5' {
			t.Errorf("content = %q, want %q", got, "5")
		}
	})
}

func TestGetObjectRangeNotFound(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	_, _, err := storage.GetObjectRange(testBucket, "nonexistent", 0, 10)
	if err == nil {
		t.Error("expected error for nonexistent object")
	}
}

func TestValidateKey(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		wantErr bool
	}{
		// Valid keys
		{"simple key", "file.txt", false},
		{"nested path", "path/to/file.txt", false},
		{"with spaces", "path/with spaces/file.txt", false},
		{"unicode", "文件/test.txt", false},
		{"dots in filename", "file.name.txt", false},
		{"single dot path", "./file.txt", false},
		{"hidden file", ".hidden", false},

		// Invalid keys - empty
		{"empty key", "", true},

		// Invalid keys - path traversal
		{"double dot only", "..", true},
		{"double dot at start", "../file.txt", true},
		{"double dot in middle", "path/../file.txt", true},
		{"double dot at end", "path/to/..", true},
		{"multiple traversals", "../../etc/passwd", true},
		{"deep traversal", "a/b/c/../../../etc/passwd", true},

		// Invalid keys - absolute paths
		{"absolute path unix", "/etc/passwd", true},
		{"absolute path with traversal", "/../../etc/passwd", true},

		// Invalid keys - null bytes
		{"null byte", "file\x00.txt", true},
		{"null byte in path", "path/\x00/file.txt", true},

		// Edge cases - backslash (Windows-style)
		{"backslash traversal", "..\\file.txt", true},
		{"backslash in middle", "path\\..\\file.txt", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateKey(tt.key)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateKey(%q) error = %v, wantErr %v", tt.key, err, tt.wantErr)
			}
		})
	}
}

func TestPathTraversalPrevention(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	traversalKeys := []string{
		"../../../etc/passwd",
		"..\\..\\..\\windows\\system32\\config\\sam",
		"/etc/passwd",
		"path/../../../etc/passwd",
		"..",
		"../",
		"a/b/../../..",
	}

	for _, key := range traversalKeys {
		t.Run("PutObject_"+key, func(t *testing.T) {
			_, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("test")))
			if err == nil {
				t.Fatalf("PutObject(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("PutObject(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("GetObject_"+key, func(t *testing.T) {
			_, _, err := storage.GetObject(testBucket, key)
			if err == nil {
				t.Fatalf("GetObject(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("GetObject(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("HeadObject_"+key, func(t *testing.T) {
			_, err := storage.HeadObject(testBucket, key)
			if err == nil {
				t.Fatalf("HeadObject(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("HeadObject(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("DeleteObject_"+key, func(t *testing.T) {
			err := storage.DeleteObject(testBucket, key)
			if err == nil {
				t.Fatalf("DeleteObject(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("DeleteObject(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("ObjectExists_"+key, func(t *testing.T) {
			_, err := storage.ObjectExists(testBucket, key)
			if err == nil {
				t.Fatalf("ObjectExists(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("ObjectExists(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("GetObjectRange_"+key, func(t *testing.T) {
			_, _, err := storage.GetObjectRange(testBucket, key, 0, 10)
			if err == nil {
				t.Fatalf("GetObjectRange(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("GetObjectRange(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("CopyObject_src_"+key, func(t *testing.T) {
			_, err := storage.CopyObject(testBucket, key, testBucket, "valid-dest.txt", nil)
			if err == nil {
				t.Fatalf("CopyObject(%q, dst) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("CopyObject(%q, dst) error = %v, want error containing 'invalid object key'", key, err)
			}
		})

		t.Run("CreateMultipartUpload_"+key, func(t *testing.T) {
			_, err := storage.CreateMultipartUpload(testBucket, key, "text/plain", nil)
			if err == nil {
				t.Fatalf("CreateMultipartUpload(%q) should have failed with path traversal error", key)
			}
			if !strings.Contains(err.Error(), "invalid object key") {
				t.Errorf("CreateMultipartUpload(%q) error = %v, want error containing 'invalid object key'", key, err)
			}
		})
	}
}

func TestCleanupStaleUploads(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	t.Run("no uploads to clean", func(t *testing.T) {
		cleaned, err := storage.CleanupStaleUploads(time.Hour)
		if err != nil {
			t.Fatalf("CleanupStaleUploads failed: %v", err)
		}
		if cleaned != 0 {
			t.Errorf("cleaned = %d, want 0", cleaned)
		}
	})

	t.Run("cleans old uploads", func(t *testing.T) {
		// Create an upload
		uploadID, err := storage.CreateMultipartUpload(testBucket, "cleanup-test.txt", "text/plain", nil)
		if err != nil {
			t.Fatalf("CreateMultipartUpload failed: %v", err)
		}

		// Upload a part
		_, err = storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("test content")))
		if err != nil {
			t.Fatalf("UploadPart failed: %v", err)
		}

		// With a very short maxAge (0), it should clean up immediately
		cleaned, err := storage.CleanupStaleUploads(0)
		if err != nil {
			t.Fatalf("CleanupStaleUploads failed: %v", err)
		}
		if cleaned != 1 {
			t.Errorf("cleaned = %d, want 1", cleaned)
		}

		// Verify upload is gone
		_, err = storage.GetMultipartUpload(uploadID)
		if err == nil {
			t.Error("expected upload to be cleaned up")
		}
	})

	t.Run("keeps recent uploads", func(t *testing.T) {
		// Create an upload
		uploadID, err := storage.CreateMultipartUpload(testBucket, "keep-test.txt", "text/plain", nil)
		if err != nil {
			t.Fatalf("CreateMultipartUpload failed: %v", err)
		}

		// With a long maxAge, it should not clean up
		cleaned, err := storage.CleanupStaleUploads(24 * time.Hour)
		if err != nil {
			t.Fatalf("CleanupStaleUploads failed: %v", err)
		}
		if cleaned != 0 {
			t.Errorf("cleaned = %d, want 0", cleaned)
		}

		// Verify upload still exists
		_, err = storage.GetMultipartUpload(uploadID)
		if err != nil {
			t.Error("upload should still exist")
		}

		// Clean up for next test
		_ = storage.AbortMultipartUpload(uploadID)
	})

	t.Run("handles multiple uploads", func(t *testing.T) {
		// Create multiple uploads
		for i := 0; i < 3; i++ {
			uploadID, err := storage.CreateMultipartUpload(testBucket, "multi-cleanup-"+string(rune('a'+i))+".txt", "text/plain", nil)
			if err != nil {
				t.Fatalf("CreateMultipartUpload failed: %v", err)
			}
			_, _ = storage.UploadPart(uploadID, 1, bytes.NewReader([]byte("content")))
		}

		// Clean all with maxAge 0
		cleaned, err := storage.CleanupStaleUploads(0)
		if err != nil {
			t.Fatalf("CleanupStaleUploads failed: %v", err)
		}
		if cleaned != 3 {
			t.Errorf("cleaned = %d, want 3", cleaned)
		}
	})

	t.Run("handles nonexistent multipart directory", func(t *testing.T) {
		// Create a fresh storage with a path that doesn't exist
		tmpDir, _ := os.MkdirTemp("", "sss-cleanup-test-*")
		defer func() { _ = os.RemoveAll(tmpDir) }()

		basePath := filepath.Join(tmpDir, "data")
		multipartPath := filepath.Join(tmpDir, "nonexistent-multipart")

		// Create storage (creates directories)
		s, _ := NewFilesystemStorage(basePath, multipartPath)

		// Remove the multipart directory
		_ = os.RemoveAll(multipartPath)

		// Should handle gracefully
		cleaned, err := s.CleanupStaleUploads(time.Hour)
		if err != nil {
			t.Fatalf("CleanupStaleUploads should handle missing directory: %v", err)
		}
		if cleaned != 0 {
			t.Errorf("cleaned = %d, want 0", cleaned)
		}
	})
}

// TestDeleteObjectRemovesLeftoverFiles tests that deleting an object also
// removes files other than data and meta.json from its directory, such as
// temp files left there by earlier versions
func TestDeleteObjectRemovesLeftoverFiles(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	if _, err := storage.PutObject(testBucket, "obj", "text/plain", nil, bytes.NewReader([]byte("data"))); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	objPath, err := storage.keyToPath(testBucket, "obj")
	if err != nil {
		t.Fatalf("keyToPath failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(objPath, "data.tmp.leftover"), []byte("x"), 0600); err != nil {
		t.Fatalf("writing leftover file: %v", err)
	}

	if err := storage.DeleteObject(testBucket, "obj"); err != nil {
		t.Fatalf("DeleteObject failed: %v", err)
	}
	if _, err := os.Stat(objPath); !os.IsNotExist(err) {
		t.Errorf("object directory still exists: %v", err)
	}

	// Deleting a key that does not exist succeeds, as in S3
	if err := storage.DeleteObject(testBucket, "missing"); err != nil {
		t.Errorf("DeleteObject of a missing key: %v", err)
	}
}

// TestReadJSONFile tests reading metadata files that fit in the read buffer
// and ones that do not
func TestReadJSONFile(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []int{0, 10, metaBufferSize, 3 * metaBufferSize} {
		want := s3.ObjectMetadata{Key: "key", Size: 42, UserMetadata: map[string]string{"pad": strings.Repeat("x", n)}}
		path := filepath.Join(dir, fmt.Sprintf("meta-%d.json", n))
		if err := writeJSONFile(path, &want); err != nil {
			t.Fatalf("writeJSONFile: %v", err)
		}
		var got s3.ObjectMetadata
		if err := readJSONFile(path, &got); err != nil {
			t.Fatalf("readJSONFile with %d bytes of metadata: %v", n, err)
		}
		if got.Key != want.Key || got.Size != want.Size || got.UserMetadata["pad"] != want.UserMetadata["pad"] {
			t.Errorf("readJSONFile with %d bytes of metadata: got %+v", n, got)
		}
	}

	if err := os.WriteFile(filepath.Join(dir, "bad.json"), []byte(`{"key": "trunc`), 0600); err != nil {
		t.Fatal(err)
	}
	var meta s3.ObjectMetadata
	if err := readJSONFile(filepath.Join(dir, "bad.json"), &meta); err == nil {
		t.Error("readJSONFile of truncated JSON: no error")
	}
	if err := readJSONFile(filepath.Join(dir, "missing.json"), &meta); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("readJSONFile of missing file: err = %v, want os.ErrNotExist", err)
	}
}

// TestListObjectsMarker tests the marker of ListObjects version 1: the
// listing starts after it, and with a delimiter, a marker that is a common
// prefix skips all keys under it
func TestListObjectsMarker(t *testing.T) {
	storage, cleanup := setupTestStorage(t)
	defer cleanup()

	for _, key := range []string{"a", "dir/x", "dir/y", "dirt", "z"} {
		if _, err := storage.PutObject(testBucket, key, "text/plain", nil, bytes.NewReader([]byte("x"))); err != nil {
			t.Fatalf("PutObject failed: %v", err)
		}
	}

	for _, tc := range []struct {
		marker, delimiter string
		wantObjects       []string
		wantPrefixes      []string
	}{
		{"a", "", []string{"dir/x", "dir/y", "dirt", "z"}, nil},
		{"dir/x", "", []string{"dir/y", "dirt", "z"}, nil},
		{"a", "/", []string{"dirt", "z"}, []string{"dir/"}},
		{"dir/", "/", []string{"dirt", "z"}, nil},
		// dir/ sorts before the marker, so it is not listed, though dir/y
		// sorts after it
		{"dir/x", "/", []string{"dirt", "z"}, nil},
	} {
		result, err := storage.ListObjects(testBucket, ListObjectsOptions{Marker: tc.marker, Delimiter: tc.delimiter})
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		var objects []string
		for _, obj := range result.Objects {
			objects = append(objects, obj.Key)
		}
		if !slices.Equal(objects, tc.wantObjects) || !slices.Equal(result.CommonPrefixes, tc.wantPrefixes) {
			t.Errorf("marker %q delimiter %q: objects %v prefixes %v, want %v %v",
				tc.marker, tc.delimiter, objects, result.CommonPrefixes, tc.wantObjects, tc.wantPrefixes)
		}
	}

	// A truncated page reports its last entry as the next marker
	result, err := storage.ListObjects(testBucket, ListObjectsOptions{Delimiter: "/", MaxKeys: 2})
	if err != nil {
		t.Fatalf("ListObjects failed: %v", err)
	}
	if !result.IsTruncated || result.NextMarker != "dir/" {
		t.Errorf("IsTruncated %v NextMarker %q, want true %q", result.IsTruncated, result.NextMarker, "dir/")
	}
}

// TestOpenFile tests the open and create helpers against what os.Open and
// os.Create do
func TestOpenFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")

	f, err := create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteString("hello world"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	// os.Create uses 0666 before the umask
	if want, err := os.Create(filepath.Join(dir, "reference")); err == nil {
		wantInfo, _ := want.Stat()
		_ = want.Close()
		if info.Mode() != wantInfo.Mode() {
			t.Errorf("mode = %v, want %v as with os.Create", info.Mode(), wantInfo.Mode())
		}
	}

	// create truncates an existing file
	f, err = create(path)
	if err != nil {
		t.Fatalf("create existing: %v", err)
	}
	_ = f.Close()
	if info, _ := os.Stat(path); info.Size() != 0 {
		t.Errorf("size after create = %d, want 0", info.Size())
	}
	if err := os.WriteFile(path, []byte("hello world"), 0600); err != nil {
		t.Fatal(err)
	}

	f, err = open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Seek(6, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	data, err := io.ReadAll(f)
	if err != nil || string(data) != "world" {
		t.Errorf("read after seek = %q, %v, want %q", data, err, "world")
	}
	if _, err := f.Write([]byte("x")); err == nil {
		t.Error("write to a file opened for reading succeeded")
	}

	if _, err := open(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) || !os.IsNotExist(err) {
		t.Errorf("open of a missing file: err = %v, want one matching os.ErrNotExist", err)
	}
	if _, err := create(filepath.Join(dir, "missing-dir", "file")); !os.IsNotExist(err) {
		t.Errorf("create in a missing directory: err = %v, want not exist", err)
	}
}

// TestRename tests that rename replaces files and, like os.Rename, does not
// replace a directory
func TestRename(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	for _, f := range []string{src, dst} {
		if err := os.WriteFile(f, []byte(f), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := rename(src, dst); err != nil {
		t.Fatalf("rename over a file: %v", err)
	}
	if data, _ := os.ReadFile(dst); string(data) != src {
		t.Errorf("dst holds %q, want %q", data, src)
	}

	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0700); err != nil {
		t.Fatal(err)
	}
	if err := rename(dst, sub); err == nil {
		t.Error("rename of a file over a directory succeeded")
	}
	if info, err := os.Stat(sub); err != nil || !info.IsDir() {
		t.Errorf("directory replaced: %v", err)
	}
	if err := rename(filepath.Join(dir, "missing"), dst); !os.IsNotExist(err) {
		t.Errorf("rename of a missing file: err = %v, want not exist", err)
	}
}
