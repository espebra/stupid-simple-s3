package api

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/espen/stupid-simple-s3/internal/auth"
	"github.com/espen/stupid-simple-s3/internal/config"
	"github.com/espen/stupid-simple-s3/internal/metrics"
	"github.com/espen/stupid-simple-s3/internal/s3"
	"github.com/espen/stupid-simple-s3/internal/storage"
)

// Maximum allowed value for max-keys parameter
const maxKeysLimit = 1000

// ErrInvalidMetadata is returned when metadata contains invalid characters
var ErrInvalidMetadata = errors.New("invalid metadata")

// maxDrainBytes limits how much of a request body drainRequestBody discards
const maxDrainBytes = 256 * 1024

// drainRequestBody discards the rest of a small request body, so that the
// client can read the error response on the same connection. Should be called
// on error paths where the body may not have been fully consumed. It reads at
// most maxDrainBytes: if more of the body remains, the HTTP server closes the
// connection after the response instead of the handler reading a large upload
// to the end.
func drainRequestBody(r *http.Request) {
	if r.Body != nil {
		_, _ = io.CopyN(io.Discard, r.Body, maxDrainBytes)
	}
}

// payloadErrorCode returns the S3 error code for a request body that failed
// signature verification: a body that does not match its signed
// X-Amz-Content-Sha256, or an aws-chunked chunk with a wrong signature. It
// also covers an aws-chunked body that does not follow the encoding.
func payloadErrorCode(err error) (s3.ErrorCode, bool) {
	switch {
	case errors.Is(err, errMalformedChunk):
		return s3.ErrInvalidRequest, true
	case errors.Is(err, auth.ErrContentSHA256Mismatch):
		return s3.ErrXAmzContentSHA256Mismatch, true
	case errors.Is(err, auth.ErrChunkSignatureMismatch):
		return s3.ErrSignatureDoesNotMatch, true
	}
	return "", false
}

// errXMLBodyTooLarge is returned by readXMLBody for a body over the size limit
var errXMLBodyTooLarge = errors.New("XML request body too large")

// readXMLBody reads a request body of at most maxSize bytes and decodes it as
// XML into v. It reads the body to the end, rather than only up to the end of
// the XML element, so that the body's signed SHA-256 is verified.
func readXMLBody(r *http.Request, maxSize int64, v any) error {
	data, err := io.ReadAll(io.LimitReader(r.Body, maxSize+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxSize {
		return errXMLBodyTooLarge
	}
	return xml.Unmarshal(data, v)
}

// writeXMLBodyError writes the error response for a readXMLBody error
func writeXMLBodyError(w http.ResponseWriter, err error) {
	if code, ok := payloadErrorCode(err); ok {
		s3.WriteErrorResponse(w, code)
		return
	}
	s3.WriteErrorResponse(w, s3.ErrMalformedXML)
}

// isASCIIPrintable checks if a byte is ASCII printable (space through tilde)
func isASCIIPrintable(c byte) bool {
	return c >= 0x20 && c <= 0x7E
}

// validateMetadataValue checks that a metadata value doesn't contain characters
// that could be used for header injection attacks (CRLF injection).
// Values must be ASCII printable characters only.
func validateMetadataValue(value string) error {
	for i := 0; i < len(value); i++ {
		if !isASCIIPrintable(value[i]) {
			return ErrInvalidMetadata
		}
	}
	return nil
}

// validateMetadataKey checks that a metadata key is valid.
// Keys must be ASCII printable characters only (lowercase letters, numbers, hyphens).
func validateMetadataKey(key string) error {
	if key == "" {
		return ErrInvalidMetadata
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		// Allow lowercase letters, numbers, and hyphens (already lowercased by caller)
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		isHyphen := c == '-'
		if !isLower && !isDigit && !isHyphen {
			return ErrInvalidMetadata
		}
	}
	return nil
}

// extractAndValidateMetadata extracts x-amz-meta-* headers and validates them.
// Returns the metadata map and an error if validation fails.
func extractAndValidateMetadata(headers http.Header) (map[string]string, error) {
	userMetadata := make(map[string]string)
	for name, values := range headers {
		lowerName := strings.ToLower(name)
		if strings.HasPrefix(lowerName, "x-amz-meta-") && len(values) > 0 {
			metaKey := strings.TrimPrefix(lowerName, "x-amz-meta-")
			if err := validateMetadataKey(metaKey); err != nil {
				return nil, err
			}
			if err := validateMetadataValue(values[0]); err != nil {
				return nil, err
			}
			userMetadata[metaKey] = values[0]
		}
	}
	return userMetadata, nil
}

// limitedReader wraps an io.Reader to enforce a maximum read size.
// Returns an error when the limit is exceeded.
type limitedReader struct {
	r         io.Reader
	remaining int64
}

func newLimitedReader(r io.Reader, limit int64) *limitedReader {
	return &limitedReader{r: r, remaining: limit}
}

func (l *limitedReader) Read(p []byte) (n int, err error) {
	if l.remaining <= 0 {
		// Try to read one more byte to see if there's more data
		var buf [1]byte
		n, err := l.r.Read(buf[:])
		if n > 0 {
			return 0, storage.ErrEntityTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err = l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

// Handlers contains all S3 API handlers
type Handlers struct {
	cfg     *config.Config
	storage storage.MultipartStorage
}

// NewHandlers creates a new Handlers instance
func NewHandlers(cfg *config.Config, store storage.MultipartStorage) *Handlers {
	return &Handlers{
		cfg:     cfg,
		storage: store,
	}
}

// validateBucketExists checks if the bucket exists
func (h *Handlers) validateBucketExists(bucket string) error {
	exists, err := h.storage.BucketExists(bucket)
	if err != nil {
		return err
	}
	if !exists {
		return storage.ErrBucketNotFound
	}
	return nil
}

// CreateBucket handles PUT /{bucket}
func (h *Handlers) CreateBucket(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")

	err := h.storage.CreateBucket(bucket)
	if err != nil {
		if errors.Is(err, storage.ErrBucketAlreadyExists) {
			s3.WriteErrorResponse(w, s3.ErrBucketAlreadyOwnedByYou)
			return
		}
		if errors.Is(err, storage.ErrInvalidBucketName) {
			s3.WriteErrorResponse(w, s3.ErrInvalidBucketName)
			return
		}
		slog.Error("failed to create bucket", "error", err, "bucket", bucket, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	metrics.BucketCreationsTotal.Inc()
	metrics.BucketsTotal.Inc()
	w.WriteHeader(http.StatusOK)
}

// DeleteBucket handles DELETE /{bucket}
func (h *Handlers) DeleteBucket(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")

	err := h.storage.DeleteBucket(bucket)
	if err != nil {
		if errors.Is(err, storage.ErrBucketNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
			return
		}
		if errors.Is(err, storage.ErrBucketNotEmpty) {
			s3.WriteErrorResponse(w, s3.ErrBucketNotEmpty)
			return
		}
		if errors.Is(err, storage.ErrInvalidBucketName) {
			s3.WriteErrorResponse(w, s3.ErrInvalidBucketName)
			return
		}
		slog.Error("failed to delete bucket", "error", err, "bucket", bucket, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	metrics.BucketDeletionsTotal.Inc()
	metrics.BucketsTotal.Dec()
	w.WriteHeader(http.StatusNoContent)
}

// HeadBucket handles HEAD /{bucket}
func (h *Handlers) HeadBucket(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// PutObject handles PUT /{bucket}/{key...}
func (h *Handlers) PutObject(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	// Handle trailing slash on bucket (some SDKs like Minio send PUT /bucket/)
	// This should be treated as CreateBucket, not PutObject
	if key == "" {
		h.CreateBucket(w, r)
		return
	}

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	// Check for multipart upload operations
	query := r.URL.Query()
	if query.Has("uploadId") && query.Has("partNumber") {
		h.UploadPart(w, r)
		return
	}

	// Check for copy operation
	copySource := r.Header.Get("X-Amz-Copy-Source")
	if copySource != "" {
		h.CopyObject(w, r)
		return
	}

	// Track active upload
	metrics.UploadsActive.Inc()
	defer metrics.UploadsActive.Dec()

	// Regular put object
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	// Extract and validate user metadata (x-amz-meta-* headers)
	userMetadata, err := extractAndValidateMetadata(r.Header)
	if err != nil {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Conditional write (If-Match / If-None-Match: *)
	cond, code := writeCondition(r)
	if code != "" {
		drainRequestBody(r)
		s3.WriteErrorResponse(w, code)
		return
	}

	// Handle AWS chunked encoding (used by Minio SDK and some AWS SDK configurations)
	// and verify the client's SHA-256 checksum, if sent
	body, err := uploadBody(r, h.cfg.Limits.MaxChunkSize)
	if err != nil {
		drainRequestBody(r)
		s3.WriteErrorResponse(w, s3.ErrInvalidRequest)
		return
	}

	// Enforce maximum object size limit
	if h.cfg.Limits.MaxObjectSize > 0 {
		body = newLimitedReader(body, h.cfg.Limits.MaxObjectSize)
	}

	meta, err := h.storage.PutObjectConditional(bucket, key, contentType, userMetadata, body, cond)
	if err != nil {
		drainRequestBody(r)
		if errors.Is(err, storage.ErrPreconditionFailed) {
			s3.WriteErrorResponse(w, s3.ErrPreconditionFailed)
			return
		}
		if errors.Is(err, storage.ErrObjectNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchKey)
			return
		}
		if errors.Is(err, storage.ErrEntityTooLarge) {
			s3.WriteErrorResponse(w, s3.ErrEntityTooLarge)
			return
		}
		if errors.Is(err, storage.ErrBadDigest) {
			s3.WriteErrorResponse(w, s3.ErrBadDigest)
			return
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			s3.WriteErrorResponse(w, s3.ErrIncompleteBody)
			return
		}
		if code, ok := payloadErrorCode(err); ok {
			s3.WriteErrorResponse(w, code)
			return
		}
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		if errors.Is(err, storage.ErrBucketNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
			return
		}
		slog.Error("failed to put object", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	w.Header().Set("ETag", meta.ETag)
	setChecksumHeaders(w, meta.ChecksumSHA256)
	w.WriteHeader(http.StatusOK)
}

// CopyObject handles PUT /{bucket}/{key} with X-Amz-Copy-Source header
func (h *Handlers) CopyObject(w http.ResponseWriter, r *http.Request) {
	dstBucket := r.PathValue("bucket")
	dstKey := r.PathValue("key")

	// Validate destination bucket (already validated in PutObject, but verify again for safety)
	if err := h.validateBucketExists(dstBucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	copySource := r.Header.Get("X-Amz-Copy-Source")

	// Parse copy source: /bucket/key or bucket/key (URL encoded)
	copySource, _ = url.PathUnescape(copySource)
	copySource = strings.TrimPrefix(copySource, "/")

	parts := strings.SplitN(copySource, "/", 2)
	if len(parts) != 2 {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	srcBucket := parts[0]
	srcKey := parts[1]

	// Validate source bucket exists
	if err := h.validateBucketExists(srcBucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	// The copy keeps the source's content type and user metadata, unless
	// the request replaces them with its own
	var replace *storage.ObjectAttributes
	switch r.Header.Get("X-Amz-Metadata-Directive") {
	case "", "COPY":
	case "REPLACE":
		userMetadata, err := extractAndValidateMetadata(r.Header)
		if err != nil {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		contentType := r.Header.Get("Content-Type")
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		replace = &storage.ObjectAttributes{ContentType: contentType, UserMetadata: userMetadata}
	default:
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Copy the object
	meta, err := h.storage.CopyObject(srcBucket, srcKey, dstBucket, dstKey, replace)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchKey)
			return
		}
		if errors.Is(err, storage.ErrBucketNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
			return
		}
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		slog.Error("failed to copy object", "error", err, "src_bucket", srcBucket, "src_key", srcKey, "dst_bucket", dstBucket, "dst_key", dstKey, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	result := s3.CopyObjectResult{
		ETag:         meta.ETag,
		LastModified: meta.LastModified,
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// GetObject handles GET /{bucket}/{key...}
func (h *Handlers) GetObject(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	// Handle trailing slash on bucket (some SDKs send GET /bucket/)
	// This should be treated as GetBucket (list objects), not GetObject
	if key == "" {
		h.GetBucket(w, r)
		return
	}

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	if r.URL.Query().Has("uploadId") {
		h.ListParts(w, r)
		return
	}

	// Check for Range header
	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" {
		h.GetObjectRange(w, r)
		return
	}

	// Track active download
	metrics.DownloadsActive.Inc()
	defer metrics.DownloadsActive.Dec()

	reader, meta, err := h.storage.GetObject(bucket, key)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchKey)
			return
		}
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		slog.Error("failed to get object", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}
	defer func() { _ = reader.Close() }()

	if status := checkPreconditions(r, meta); status != 0 {
		writePreconditionResponse(w, status, meta)
		return
	}

	// Set response headers
	w.Header().Set("Content-Type", meta.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
	setChecksumHeaders(w, meta.ChecksumSHA256)
	w.Header().Set("Accept-Ranges", "bytes")

	// Set user metadata headers
	for k, v := range meta.UserMetadata {
		w.Header().Set("x-amz-meta-"+k, v)
	}

	// Apply response header overrides for presigned URLs
	applyResponseHeaderOverrides(w, r)

	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, reader)
}

// maxPartsLimit is the maximum number of parts returned by ListParts
const maxPartsLimit = 1000

// ListParts handles GET /{bucket}/{key}?uploadId=X, with support for
// part-number-marker and max-parts
func (h *Handlers) ListParts(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")
	query := r.URL.Query()
	uploadID := query.Get("uploadId")

	maxParts := maxPartsLimit
	if v := query.Get("max-parts"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		maxParts = min(n, maxPartsLimit)
	}
	partNumberMarker := 0
	if v := query.Get("part-number-marker"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		partNumberMarker = n
	}

	// The upload must belong to this bucket and key
	uploadMeta, err := h.storage.GetMultipartUpload(uploadID)
	if err != nil || uploadMeta.Bucket != bucket || uploadMeta.Key != key {
		s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
		return
	}

	parts, err := h.storage.ListParts(uploadID)
	if err != nil {
		if errors.Is(err, storage.ErrUploadNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
			return
		}
		slog.Error("failed to list parts", "error", err, "bucket", bucket, "key", key, "upload_id", uploadID, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	result := s3.ListPartsResult{
		Xmlns:            "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:           bucket,
		Key:              key,
		UploadID:         uploadID,
		StorageClass:     "STANDARD",
		PartNumberMarker: partNumberMarker,
		MaxParts:         maxParts,
	}
	for _, p := range parts {
		if p.PartNumber <= partNumberMarker {
			continue
		}
		if len(result.Parts) == maxParts {
			result.IsTruncated = true
			break
		}
		result.Parts = append(result.Parts, s3.Part{
			PartNumber:     p.PartNumber,
			LastModified:   p.LastModified,
			ETag:           p.ETag,
			Size:           p.Size,
			ChecksumSHA256: p.ChecksumSHA256,
		})
	}
	if result.IsTruncated && len(result.Parts) > 0 {
		result.NextPartNumberMarker = result.Parts[len(result.Parts)-1].PartNumber
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// GetObjectRange handles GET with Range header
func (h *Handlers) GetObjectRange(w http.ResponseWriter, r *http.Request) {
	// Track active download
	metrics.DownloadsActive.Inc()
	defer metrics.DownloadsActive.Dec()

	// Note: bucket validation is done in GetObject before calling this handler
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	rangeHeader := r.Header.Get("Range")

	// Parse range header: bytes=start-end or bytes=start- or bytes=-suffix.
	// A range that no object can satisfy is answered with 416 once the
	// object has been found, as the response gives the object's size.
	start, end, err := parseRangeHeader(rangeHeader)
	unsatisfiable := errors.Is(err, errUnsatisfiableRange)
	if err != nil && !unsatisfiable {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Open the object once and take the range, headers and data all from
	// it, so that an overwrite in between cannot mix two versions
	file, meta, err := h.storage.GetObject(bucket, key)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchKey)
			return
		}
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		slog.Error("failed to open object for range request", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}
	defer func() { _ = file.Close() }()

	// Conditional headers are evaluated before the range
	if status := checkPreconditions(r, meta); status != 0 {
		writePreconditionResponse(w, status, meta)
		return
	}

	// Handle suffix range (bytes=-N means last N bytes)
	if !unsatisfiable && start < 0 {
		start = meta.Size + start
		if start < 0 {
			start = 0
		}
		end = meta.Size - 1
	}

	// Handle open-ended range (bytes=N-)
	if end < 0 || end >= meta.Size {
		end = meta.Size - 1
	}

	// Validate range
	if unsatisfiable || start > end || start >= meta.Size {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
		s3.WriteErrorResponse(w, s3.ErrInvalidRange)
		return
	}

	if _, err := file.Seek(start, io.SeekStart); err != nil {
		slog.Error("failed to seek to object range", "error", err, "bucket", bucket, "key", key, "start", start, "end", end, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}
	contentLength := end - start + 1
	reader := io.LimitReader(file, contentLength)

	// Set response headers
	w.Header().Set("Content-Type", meta.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(contentLength, 10))
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")

	// Set user metadata headers
	for k, v := range meta.UserMetadata {
		w.Header().Set("x-amz-meta-"+k, v)
	}

	// Apply response header overrides for presigned URLs
	applyResponseHeaderOverrides(w, r)

	w.WriteHeader(http.StatusPartialContent)
	_, _ = io.Copy(w, reader)
}

// applyResponseHeaderOverrides applies response header overrides from presigned URL query parameters.
// Only applies overrides for presigned requests.
// validateHeaderValue checks if a header value is safe (no CRLF injection)
func validateHeaderValue(value string) bool {
	return !strings.ContainsAny(value, "\r\n\x00")
}

func applyResponseHeaderOverrides(w http.ResponseWriter, r *http.Request) {
	// Only apply overrides for presigned requests
	if !auth.IsPresignedRequest(r) {
		return
	}

	query := r.URL.Query()

	// Validate all header values to prevent CRLF injection
	if v := query.Get("response-content-type"); v != "" && validateHeaderValue(v) {
		w.Header().Set("Content-Type", v)
	}
	if v := query.Get("response-content-disposition"); v != "" && validateHeaderValue(v) {
		w.Header().Set("Content-Disposition", v)
	}
	if v := query.Get("response-cache-control"); v != "" && validateHeaderValue(v) {
		w.Header().Set("Cache-Control", v)
	}
}

// errUnsatisfiableRange is returned by parseRangeHeader for a range that no
// object can satisfy: a suffix of zero bytes, bytes=-0
var errUnsatisfiableRange = errors.New("unsatisfiable range")

// parseRangeHeader parses a Range header value
// Returns start, end (-1 means unspecified)
// Validates that values are within safe bounds to prevent integer overflow
func parseRangeHeader(rangeHeader string) (start, end int64, err error) {
	if !strings.HasPrefix(rangeHeader, "bytes=") {
		return 0, 0, fmt.Errorf("invalid range header: must start with 'bytes='")
	}

	rangeSpec := strings.TrimPrefix(rangeHeader, "bytes=")

	// Reject multiple ranges (not supported)
	if strings.Contains(rangeSpec, ",") {
		return 0, 0, fmt.Errorf("invalid range: multiple ranges not supported")
	}

	parts := strings.Split(rangeSpec, "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid range format")
	}

	// Maximum safe value for range (to prevent overflow)
	const maxRangeValue = math.MaxInt64 / 2

	// Parse start
	if parts[0] == "" {
		// Suffix range: -N
		if parts[1] == "" {
			return 0, 0, fmt.Errorf("invalid range: both start and end are empty")
		}
		end, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("invalid range end: %w", err)
		}
		if end < 0 || end > maxRangeValue {
			return 0, 0, fmt.Errorf("invalid range: end value out of bounds")
		}
		// -0 would be the same as 0-, the whole object, but asks for none
		// of it
		if end == 0 {
			return 0, 0, errUnsatisfiableRange
		}
		return -end, -1, nil
	}

	start, err = strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid range start: %w", err)
	}
	if start < 0 || start > maxRangeValue {
		return 0, 0, fmt.Errorf("invalid range: start value out of bounds")
	}

	// Parse end
	if parts[1] == "" {
		// Open-ended range: N-
		return start, -1, nil
	}

	end, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid range end: %w", err)
	}
	if end < 0 || end > maxRangeValue {
		return 0, 0, fmt.Errorf("invalid range: end value out of bounds")
	}

	// Validate start <= end
	if start > end {
		return 0, 0, fmt.Errorf("invalid range: start > end")
	}

	return start, end, nil
}

// HeadObject handles HEAD /{bucket}/{key...}
func (h *Handlers) HeadObject(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	// Handle trailing slash on bucket (some SDKs send HEAD /bucket/)
	// This should be treated as HeadBucket, not HeadObject
	if key == "" {
		h.HeadBucket(w, r)
		return
	}

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	meta, err := h.storage.HeadObject(bucket, key)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchKey)
			return
		}
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		slog.Error("failed to head object", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	if status := checkPreconditions(r, meta); status != 0 {
		writePreconditionResponse(w, status, meta)
		return
	}

	// Set response headers
	w.Header().Set("Content-Type", meta.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
	setChecksumHeaders(w, meta.ChecksumSHA256)
	w.Header().Set("Accept-Ranges", "bytes")

	// Set user metadata headers
	for k, v := range meta.UserMetadata {
		w.Header().Set("x-amz-meta-"+k, v)
	}

	w.WriteHeader(http.StatusOK)
}

// DeleteObject handles DELETE /{bucket}/{key...}
func (h *Handlers) DeleteObject(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	// Handle trailing slash on bucket (some SDKs send DELETE /bucket/)
	// This should be treated as DeleteBucket, not DeleteObject
	if key == "" {
		h.DeleteBucket(w, r)
		return
	}

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	// Check for multipart upload abort
	query := r.URL.Query()
	if query.Has("uploadId") {
		h.AbortMultipartUpload(w, r)
		return
	}

	err := h.storage.DeleteObject(bucket, key)
	if err != nil {
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		slog.Error("failed to delete object", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// CreateMultipartUpload handles POST /{bucket}/{key}?uploads
func (h *Handlers) CreateMultipartUpload(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	// Extract and validate user metadata
	userMetadata, err := extractAndValidateMetadata(r.Header)
	if err != nil {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	uploadID, err := h.storage.CreateMultipartUpload(bucket, key, contentType, userMetadata)
	if err != nil {
		if errors.Is(err, storage.ErrInvalidKey) {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		if errors.Is(err, storage.ErrBucketNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
			return
		}
		slog.Error("failed to create multipart upload", "error", err, "bucket", bucket, "key", key, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	result := s3.InitiateMultipartUploadResult{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// UploadPart handles PUT /{bucket}/{key}?partNumber=N&uploadId=X
func (h *Handlers) UploadPart(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	// UploadPartCopy is not supported. Its request has no body, so storing
	// it as a part would replace the part with an empty one. The header is
	// rejected even when it is empty.
	if _, ok := r.Header["X-Amz-Copy-Source"]; ok {
		s3.WriteErrorResponse(w, s3.ErrNotImplemented)
		return
	}

	query := r.URL.Query()
	uploadID := query.Get("uploadId")
	partNumberStr := query.Get("partNumber")

	if uploadID == "" || partNumberStr == "" {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	partNumber, err := strconv.Atoi(partNumberStr)
	if err != nil || partNumber < 1 || partNumber > 10000 {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Verify upload exists and key matches
	// An upload belongs to the bucket it was created in
	uploadMeta, err := h.storage.GetMultipartUpload(uploadID)
	if err != nil || uploadMeta.Bucket != bucket {
		s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
		return
	}

	if uploadMeta.Key != key {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Track active upload
	metrics.UploadsActive.Inc()
	defer metrics.UploadsActive.Dec()

	// Handle AWS chunked encoding and verify the client's SHA-256 checksum, if sent
	body, err := uploadBody(r, h.cfg.Limits.MaxChunkSize)
	if err != nil {
		drainRequestBody(r)
		s3.WriteErrorResponse(w, s3.ErrInvalidRequest)
		return
	}

	// Enforce maximum part size limit
	if h.cfg.Limits.MaxPartSize > 0 {
		body = newLimitedReader(body, h.cfg.Limits.MaxPartSize)
	}

	partMeta, err := h.storage.UploadPart(uploadID, partNumber, body)
	if err != nil {
		drainRequestBody(r)
		if errors.Is(err, storage.ErrEntityTooLarge) {
			s3.WriteErrorResponse(w, s3.ErrEntityTooLarge)
			return
		}
		if errors.Is(err, storage.ErrBadDigest) {
			s3.WriteErrorResponse(w, s3.ErrBadDigest)
			return
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			s3.WriteErrorResponse(w, s3.ErrIncompleteBody)
			return
		}
		if code, ok := payloadErrorCode(err); ok {
			s3.WriteErrorResponse(w, code)
			return
		}
		if errors.Is(err, storage.ErrUploadNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
			return
		}
		slog.Error("failed to upload part", "error", err, "bucket", bucket, "key", key, "upload_id", uploadID, "part_number", partNumber, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	w.Header().Set("ETag", partMeta.ETag)
	w.Header().Set(checksumSHA256Header, partMeta.ChecksumSHA256)
	w.WriteHeader(http.StatusOK)
}

// maxCompleteBodySize limits the size of a CompleteMultipartUpload request
// body, which is read into memory. It must fit 10,000 parts, the most an
// upload can have. With this service's ETags, a part takes about 130 bytes
// in the compact format, and up to about 300 when the client escapes the
// quotes of the ETags, adds checksums and indents the XML. 4 MiB leaves
// over 400 bytes per part.
const maxCompleteBodySize = 4 << 20

// CompleteMultipartUpload handles POST /{bucket}/{key}?uploadId=X
func (h *Handlers) CompleteMultipartUpload(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	query := r.URL.Query()
	uploadID := query.Get("uploadId")

	if uploadID == "" {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Verify upload exists and key matches
	// An upload belongs to the bucket it was created in
	uploadMeta, err := h.storage.GetMultipartUpload(uploadID)
	if err != nil || uploadMeta.Bucket != bucket {
		s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
		return
	}

	if uploadMeta.Key != key {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	var completeReq s3.CompleteMultipartUpload
	if err := readXMLBody(r, maxCompleteBodySize, &completeReq); err != nil {
		writeXMLBodyError(w, err)
		return
	}
	// S3 requires at least one part, and answers MalformedXML without
	if len(completeReq.Parts) == 0 {
		s3.WriteErrorResponse(w, s3.ErrMalformedXML)
		return
	}

	// Complete the upload
	objMeta, err := h.storage.CompleteMultipartUpload(uploadID, completeReq.Parts)
	if err != nil {
		if errors.Is(err, storage.ErrPartNotFound) {
			s3.WriteErrorResponse(w, s3.ErrInvalidPart)
			return
		}
		if errors.Is(err, storage.ErrEntityTooSmall) {
			s3.WriteErrorResponse(w, s3.ErrEntityTooSmall)
			return
		}
		if errors.Is(err, storage.ErrInvalidPartOrder) {
			s3.WriteErrorResponse(w, s3.ErrInvalidPartOrder)
			return
		}
		if errors.Is(err, storage.ErrUploadNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
			return
		}
		if errors.Is(err, storage.ErrBucketNotFound) {
			s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
			return
		}
		slog.Error("failed to complete multipart upload", "error", err, "bucket", bucket, "key", key, "upload_id", uploadID, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	result := s3.CompleteMultipartUploadResult{
		Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket: bucket,
		Key:    key,
		ETag:   objMeta.ETag,
		// Location intentionally omitted to prevent host header injection
		// Clients should construct the URL from Bucket and Key if needed
	}
	if objMeta.ChecksumSHA256 != "" {
		result.ChecksumSHA256 = objMeta.ChecksumSHA256
		result.ChecksumType = "COMPOSITE"
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// AbortMultipartUpload handles DELETE /{bucket}/{key}?uploadId=X
func (h *Handlers) AbortMultipartUpload(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	key := r.PathValue("key")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	query := r.URL.Query()
	uploadID := query.Get("uploadId")

	if uploadID == "" {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	// Verify upload exists
	// An upload belongs to the bucket it was created in
	uploadMeta, err := h.storage.GetMultipartUpload(uploadID)
	if err != nil || uploadMeta.Bucket != bucket {
		s3.WriteErrorResponse(w, s3.ErrNoSuchUpload)
		return
	}

	if uploadMeta.Key != key {
		s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
		return
	}

	if err := h.storage.AbortMultipartUpload(uploadID); err != nil {
		slog.Error("failed to abort multipart upload", "error", err, "bucket", bucket, "key", key, "upload_id", uploadID, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// PostObject handles POST requests to /{bucket}/{key...}
// Routes to either CreateMultipartUpload or CompleteMultipartUpload
func (h *Handlers) PostObject(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	// Handle trailing slash on bucket (some SDKs send POST /bucket/)
	// This should be treated as PostBucket, not PostObject
	if key == "" {
		h.PostBucket(w, r)
		return
	}

	query := r.URL.Query()

	if query.Has("uploads") {
		h.CreateMultipartUpload(w, r)
		return
	}

	if query.Has("uploadId") {
		h.CompleteMultipartUpload(w, r)
		return
	}

	s3.WriteErrorResponse(w, s3.ErrInvalidRequest)
}

// GetBucket handles GET /{bucket} for listing objects or bucket operations
func (h *Handlers) GetBucket(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	query := r.URL.Query()

	if query.Has("location") {
		h.GetBucketLocation(w, r)
		return
	}
	if query.Has("uploads") {
		h.ListMultipartUploads(w, r)
		return
	}

	// ListObjectsV2 (list-type=2) or ListObjects (no list-type)
	if query.Get("list-type") == "2" {
		h.ListObjectsV2(w, r)
		return
	}
	h.ListObjectsV1(w, r)
}

// GetBucketLocation handles GET /{bucket}?location. The service has no
// regions, so it reports an empty location constraint, which S3 clients
// read as us-east-1.
func (h *Handlers) GetBucketLocation(w http.ResponseWriter, r *http.Request) {
	result := s3.LocationConstraint{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// maxDeleteObjects is the maximum number of keys in one DeleteObjects request
const maxDeleteObjects = 1000

// maxUploadsLimit is the maximum number of uploads returned by ListMultipartUploads
const maxUploadsLimit = 1000

// ListMultipartUploads handles GET /{bucket}?uploads. It supports prefix,
// key-marker, upload-id-marker and max-uploads; delimiter is not supported
// and is ignored.
func (h *Handlers) ListMultipartUploads(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	query := r.URL.Query()
	prefix := query.Get("prefix")
	keyMarker := query.Get("key-marker")
	uploadIDMarker := query.Get("upload-id-marker")
	if keyMarker == "" {
		// S3 ignores upload-id-marker without key-marker
		uploadIDMarker = ""
	}

	maxUploads := maxUploadsLimit
	if v := query.Get("max-uploads"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			s3.WriteErrorResponse(w, s3.ErrInvalidArgument)
			return
		}
		maxUploads = min(n, maxUploadsLimit)
	}

	uploads, err := h.storage.ListMultipartUploads(bucket, prefix)
	if err != nil {
		slog.Error("failed to list multipart uploads", "error", err, "bucket", bucket, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	result := s3.ListMultipartUploadsResult{
		Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:         bucket,
		KeyMarker:      keyMarker,
		UploadIDMarker: uploadIDMarker,
		Prefix:         prefix,
		MaxUploads:     maxUploads,
	}
	for _, u := range uploads {
		// Skip uploads up to and including the markers
		if keyMarker != "" && (u.Key < keyMarker || (u.Key == keyMarker && (uploadIDMarker == "" || u.UploadID <= uploadIDMarker))) {
			continue
		}
		if len(result.Uploads) == maxUploads {
			result.IsTruncated = true
			break
		}
		result.Uploads = append(result.Uploads, s3.MultipartUpload{
			Key:          u.Key,
			UploadID:     u.UploadID,
			StorageClass: "STANDARD",
			Initiated:    u.Created,
		})
	}
	if result.IsTruncated && len(result.Uploads) > 0 {
		last := result.Uploads[len(result.Uploads)-1]
		result.NextKeyMarker = last.Key
		result.NextUploadIDMarker = last.UploadID
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}

// parseMaxKeys returns the max-keys of a listing request, capped at
// maxKeysLimit. Like S3, it rejects a value that is not an integer from 0 to
// the largest int32, and returns false.
func parseMaxKeys(query url.Values) (int, bool) {
	maxKeysStr := query.Get("max-keys")
	if maxKeysStr == "" {
		return maxKeysLimit, true
	}
	mk, err := strconv.ParseInt(maxKeysStr, 10, 32)
	if err != nil || mk < 0 {
		return 0, false
	}
	// Cap max-keys immediately to prevent resource exhaustion
	return min(int(mk), maxKeysLimit), true
}

// writeInvalidMaxKeys writes the error response for a max-keys value that
// parseMaxKeys rejected
func writeInvalidMaxKeys(w http.ResponseWriter) {
	s3.WriteErrorResponseMessage(w, s3.ErrInvalidArgument, "Provided max-keys not an integer or within integer range")
}

// listObjects lists a bucket for ListObjectsV1 and ListObjectsV2. With
// max-keys 0 it lists nothing, as S3 does, where storage would use its
// default.
func (h *Handlers) listObjects(bucket string, opts storage.ListObjectsOptions) (*storage.ListObjectsResult, error) {
	if opts.MaxKeys == 0 {
		return &storage.ListObjectsResult{}, nil
	}
	return h.storage.ListObjects(bucket, opts)
}

// listObjectsContents converts listed objects and common prefixes to the
// elements of a listing response
func listObjectsContents(result *storage.ListObjectsResult) ([]s3.Object, []s3.Prefix) {
	objects := make([]s3.Object, 0, len(result.Objects))
	for _, obj := range result.Objects {
		objects = append(objects, s3.Object{
			Key:          obj.Key,
			LastModified: obj.LastModified,
			ETag:         obj.ETag,
			Size:         obj.Size,
			StorageClass: "STANDARD",
		})
	}

	commonPrefixes := make([]s3.Prefix, 0, len(result.CommonPrefixes))
	for _, prefix := range result.CommonPrefixes {
		commonPrefixes = append(commonPrefixes, s3.Prefix{Prefix: prefix})
	}
	return objects, commonPrefixes
}

// ListObjectsV1 handles GET /{bucket} without list-type=2: ListObjects
// version 1, which pages with marker and NextMarker
func (h *Handlers) ListObjectsV1(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	query := r.URL.Query()
	maxKeys, ok := parseMaxKeys(query)
	if !ok {
		writeInvalidMaxKeys(w)
		return
	}

	opts := storage.ListObjectsOptions{
		Prefix:    query.Get("prefix"),
		Delimiter: query.Get("delimiter"),
		MaxKeys:   maxKeys,
		Marker:    query.Get("marker"),
	}

	result, err := h.listObjects(bucket, opts)
	if err != nil {
		slog.Error("failed to list objects", "error", err, "bucket", bucket, "prefix", opts.Prefix, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	objects, commonPrefixes := listObjectsContents(result)
	response := s3.ListBucketResultV1{
		Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:           bucket,
		Prefix:         opts.Prefix,
		Marker:         opts.Marker,
		MaxKeys:        maxKeys,
		Delimiter:      opts.Delimiter,
		IsTruncated:    result.IsTruncated,
		Contents:       objects,
		CommonPrefixes: commonPrefixes,
	}
	// S3 only returns NextMarker with a delimiter. Without one, clients
	// continue from the last key, which is the same.
	if result.IsTruncated && opts.Delimiter != "" {
		response.NextMarker = result.NextMarker
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(response)
}

// ListObjectsV2 handles GET /{bucket}?list-type=2
func (h *Handlers) ListObjectsV2(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	query := r.URL.Query()
	maxKeys, ok := parseMaxKeys(query)
	if !ok {
		writeInvalidMaxKeys(w)
		return
	}

	opts := storage.ListObjectsOptions{
		Prefix:            query.Get("prefix"),
		Delimiter:         query.Get("delimiter"),
		MaxKeys:           maxKeys,
		StartAfter:        query.Get("start-after"),
		ContinuationToken: query.Get("continuation-token"),
	}

	result, err := h.listObjects(bucket, opts)
	if err != nil {
		slog.Error("failed to list objects", "error", err, "bucket", bucket, "prefix", opts.Prefix, "request_id", GetRequestID(r))
		s3.WriteErrorResponse(w, s3.ErrInternalError)
		return
	}

	objects, commonPrefixes := listObjectsContents(result)
	response := s3.ListBucketResultV2{
		Xmlns:                 "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:                  bucket,
		Prefix:                opts.Prefix,
		Delimiter:             opts.Delimiter,
		MaxKeys:               maxKeys,
		KeyCount:              len(objects) + len(commonPrefixes),
		IsTruncated:           result.IsTruncated,
		StartAfter:            opts.StartAfter,
		ContinuationToken:     opts.ContinuationToken,
		NextContinuationToken: result.NextContinuationToken,
		Contents:              objects,
		CommonPrefixes:        commonPrefixes,
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(response)
}

// PostBucket handles POST /{bucket} for bucket-level operations like DeleteObjects
func (h *Handlers) PostBucket(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")

	if err := h.validateBucketExists(bucket); err != nil {
		s3.WriteErrorResponse(w, s3.ErrNoSuchBucket)
		return
	}

	query := r.URL.Query()

	if query.Has("delete") {
		h.DeleteObjects(w, r)
		return
	}

	s3.WriteErrorResponse(w, s3.ErrInvalidRequest)
}

// DeleteObjects handles POST /{bucket}?delete (batch delete)
func (h *Handlers) DeleteObjects(w http.ResponseWriter, r *http.Request) {
	// Note: bucket validation is done in PostBucket before calling this handler
	bucket := r.PathValue("bucket")

	// Parse request body with size limit to prevent XML bomb attacks
	// Limit to 1MB which is more than enough for batch delete requests
	const maxXMLBodySize = 1 * 1024 * 1024
	var deleteReq s3.Delete
	if err := readXMLBody(r, maxXMLBodySize, &deleteReq); err != nil {
		writeXMLBodyError(w, err)
		return
	}

	// S3 accepts at most 1,000 keys per request and answers MalformedXML
	// when there are more, as the request does not match its schema
	if len(deleteReq.Objects) > maxDeleteObjects {
		s3.WriteErrorResponse(w, s3.ErrMalformedXML)
		return
	}

	result := s3.DeleteObjectsResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/",
	}

	for _, obj := range deleteReq.Objects {
		// Versions are not supported, so deleting one must not delete the
		// object. "null" names the object in a bucket without versioning.
		if obj.VersionId != "" && obj.VersionId != "null" {
			result.Error = append(result.Error, s3.DeleteError{
				Key:       obj.Key,
				VersionId: obj.VersionId,
				Code:      string(s3.ErrNotImplemented),
				Message:   "Object versions are not supported",
			})
			continue
		}
		err := h.storage.DeleteObject(bucket, obj.Key)
		if errors.Is(err, storage.ErrInvalidKey) {
			result.Error = append(result.Error, s3.DeleteError{
				Key:     obj.Key,
				Code:    string(s3.ErrInvalidArgument),
				Message: "Invalid object key",
			})
		} else if err != nil {
			slog.Error("failed to delete object in batch", "error", err, "bucket", bucket, "key", obj.Key, "request_id", GetRequestID(r))
			result.Error = append(result.Error, s3.DeleteError{
				Key:     obj.Key,
				Code:    string(s3.ErrInternalError),
				Message: "Failed to delete object",
			})
		} else if !deleteReq.Quiet {
			result.Deleted = append(result.Deleted, s3.DeletedObject{
				Key: obj.Key,
			})
		}
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(result)
}
