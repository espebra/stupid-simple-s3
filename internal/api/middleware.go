package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/espen/stupid-simple-s3/internal/auth"
	"github.com/espen/stupid-simple-s3/internal/config"
	"github.com/espen/stupid-simple-s3/internal/metrics"
	"github.com/espen/stupid-simple-s3/internal/s3"
)

type contextKey string

const (
	credentialContextKey contextKey = "credential"
	// chunkVerifierContextKey holds the *auth.ChunkVerifier of a signed aws-chunked upload
	chunkVerifierContextKey contextKey = "chunk-verifier"
	requestIDContextKey     contextKey = "request_id"
)

const requestIDHeader = "X-Request-ID"

// authFailureDelay is the duration to sleep on authentication failures
// This slows down brute-force attacks without complex rate limiting
const authFailureDelay = 100 * time.Millisecond

// trustedProxyChecker validates if a request comes from a trusted proxy
type trustedProxyChecker struct {
	cidrs []*net.IPNet
	ips   map[string]bool
}

// newTrustedProxyChecker creates a checker from a list of trusted proxy IPs/CIDRs
func newTrustedProxyChecker(trustedProxies []string) *trustedProxyChecker {
	checker := &trustedProxyChecker{
		ips: make(map[string]bool),
	}

	for _, proxy := range trustedProxies {
		proxy = strings.TrimSpace(proxy)
		if proxy == "" {
			continue
		}

		// Try to parse as CIDR
		if _, cidr, err := net.ParseCIDR(proxy); err == nil {
			checker.cidrs = append(checker.cidrs, cidr)
		} else if ip := net.ParseIP(proxy); ip != nil {
			// Plain IP
			checker.ips[ip.String()] = true
		}
	}

	return checker
}

// isTrusted checks if an IP is from a trusted proxy
func (c *trustedProxyChecker) isTrusted(ipStr string) bool {
	// If no trusted proxies configured, don't trust any proxy headers
	if len(c.cidrs) == 0 && len(c.ips) == 0 {
		return false
	}

	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}

	// Check exact IP match
	if c.ips[ip.String()] {
		return true
	}

	// Check CIDR ranges
	for _, cidr := range c.cidrs {
		if cidr.Contains(ip) {
			return true
		}
	}

	return false
}

// responseWriter wraps http.ResponseWriter to capture status code and bytes written
type responseWriter struct {
	http.ResponseWriter
	statusCode   int
	bytesWritten int64
}

func newResponseWriter(w http.ResponseWriter) *responseWriter {
	return &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	n, err := rw.ResponseWriter.Write(b)
	rw.bytesWritten += int64(n)
	return n, err
}

// ReadFrom lets io.Copy hand the copy to the wrapped writer, so that the
// HTTP server can send object data from the file to the socket with
// sendfile instead of copying it through user space. Without it, the
// wrapper hides the server's own ReadFrom.
func (rw *responseWriter) ReadFrom(src io.Reader) (int64, error) {
	n, err := io.Copy(rw.ResponseWriter, src)
	rw.bytesWritten += n
	return n, err
}

// countingReader wraps io.ReadCloser to count bytes read
type countingReader struct {
	io.ReadCloser
	bytesRead int64
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.ReadCloser.Read(p)
	cr.bytesRead += int64(n)
	return n, err
}

// generateRequestID generates a random request ID
func generateRequestID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "unknown"
	}
	return hex.EncodeToString(b)
}

// RequestIDMiddleware adds a request ID to the context and response header
func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get(requestIDHeader)
		if requestID == "" {
			requestID = generateRequestID()
		}

		// Set request ID in response header
		w.Header().Set(requestIDHeader, requestID)

		// Add to context
		ctx := context.WithValue(r.Context(), requestIDContextKey, requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// GetRequestID retrieves the request ID from the request context
func GetRequestID(r *http.Request) string {
	if id, ok := r.Context().Value(requestIDContextKey).(string); ok {
		return id
	}
	return ""
}

// MetricsMiddleware collects request metrics
func MetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metrics.RequestsInFlight.Inc()
		defer metrics.RequestsInFlight.Dec()

		start := time.Now()
		rw := newResponseWriter(w)
		// Count the body as it is read. Content-Length is -1 for a body
		// sent with chunked transfer encoding, and is only what the client
		// declared. The access log middleware counts it already when it
		// runs first, so use its count then.
		body, counted := r.Body.(*countingReader)
		if !counted && r.Body != nil && r.Body != http.NoBody {
			body = &countingReader{ReadCloser: r.Body}
			r.Body = body
		}

		next.ServeHTTP(rw, r)

		duration := time.Since(start).Seconds()
		operation := detectOperation(r)
		status := strconv.Itoa(rw.statusCode)

		metrics.RequestsTotal.WithLabelValues(r.Method, operation, status).Inc()
		metrics.RequestDuration.WithLabelValues(r.Method, operation).Observe(duration)

		if rw.bytesWritten > 0 {
			metrics.BytesSent.WithLabelValues(operation).Add(float64(rw.bytesWritten))
		}

		if body != nil && body.bytesRead > 0 {
			metrics.BytesReceived.WithLabelValues(operation).Add(float64(body.bytesRead))
		}

		// Track errors
		if rw.statusCode >= 400 {
			errorCode := getErrorCodeFromStatus(rw.statusCode)
			metrics.ErrorsTotal.WithLabelValues(operation, errorCode).Inc()
		}
	})
}

// AccessLogMiddleware logs HTTP requests using structured logging
func AccessLogMiddleware(trustedProxies []string) func(http.Handler) http.Handler {
	return accessLogMiddleware(trustedProxies, isHealthEndpoint)
}

// accessLogMiddleware logs requests, logging paths for which isInternal
// returns true at debug level to reduce noise.
func accessLogMiddleware(trustedProxies []string, isInternal func(path string) bool) func(http.Handler) http.Handler {
	proxyChecker := newTrustedProxyChecker(trustedProxies)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := newResponseWriter(w)
			cr := &countingReader{ReadCloser: r.Body}
			r.Body = cr

			next.ServeHTTP(rw, r)

			duration := time.Since(start)
			clientIP := getClientIPWithTrust(r, proxyChecker)
			requestID := GetRequestID(r)

			// Log health and metrics endpoints at debug level to reduce noise
			if isInternal(r.URL.Path) {
				slog.Debug("request",
					"client_ip", clientIP,
					"method", r.Method,
					"path", r.URL.Path,
					"status", rw.statusCode,
					"bytes_in", cr.bytesRead,
					"bytes_out", rw.bytesWritten,
					"duration", duration.Seconds(),
					"request_id", requestID,
				)
				return
			}

			operation := detectOperation(r)

			attrs := []slog.Attr{
				slog.String("client_ip", clientIP),
				slog.String("method", r.Method),
				slog.String("path", redactedRequestURI(r.URL)),
				slog.Int("status", rw.statusCode),
				slog.Int64("bytes_in", cr.bytesRead),
				slog.Int64("bytes_out", rw.bytesWritten),
				slog.Float64("duration", duration.Seconds()),
				slog.String("request_id", requestID),
				slog.String("operation", operation),
			}

			if operation == metrics.OpGetObject {
				if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
					attrs = append(attrs, slog.String("range", rangeHeader))
				}
			}

			slog.LogAttrs(r.Context(), slog.LevelInfo, "request", attrs...)
		})
	}
}

// redactedRequestURI returns the request URI for logging, with the values of
// all X-Amz-* query parameters replaced. A presigned URL carries its
// credential and signature in these parameters, and anyone who can read the
// logs could otherwise reuse it until it expires. Other parameters, such as
// uploadId and partNumber, are kept in their original order and encoding.
func redactedRequestURI(u *url.URL) string {
	if u.RawQuery == "" {
		return u.RequestURI()
	}
	params := strings.Split(u.RawQuery, "&")
	for i, param := range params {
		name, _, _ := strings.Cut(param, "=")
		if unescaped, err := url.QueryUnescape(name); err == nil {
			name = unescaped
		}
		if len(name) >= 6 && strings.EqualFold(name[:6], "x-amz-") {
			params[i] = url.QueryEscape(name) + "=REDACTED"
		}
	}
	return u.EscapedPath() + "?" + strings.Join(params, "&")
}

// isHealthEndpoint returns true for health check endpoints
func isHealthEndpoint(path string) bool {
	return path == "/healthz" || path == "/readyz"
}

// isMetricsEndpoint returns true for the metrics endpoint
func isMetricsEndpoint(path string) bool {
	return path == "/metrics"
}

// getClientIP extracts the client IP from the request
// This version does NOT trust proxy headers - use getClientIPWithTrust for that
func getClientIP(r *http.Request) string {
	// net.SplitHostPort also removes the brackets around an IPv6 address,
	// which isTrusted needs to parse it
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// getClientIPWithTrust extracts the client IP, trusting proxy headers only from trusted sources
func getClientIPWithTrust(r *http.Request, checker *trustedProxyChecker) string {
	remoteIP := getClientIP(r)

	// Only trust proxy headers if the direct connection is from a trusted proxy
	if checker != nil && checker.isTrusted(remoteIP) {
		clientIP := strings.TrimSpace(r.Header.Get("X-Real-IP"))
		if clientIP != "" && net.ParseIP(clientIP) != nil {
			return clientIP
		}
	}

	return remoteIP
}

// isBucketPath reports whether a request path addresses a bucket rather than
// an object. GetObject treats a trailing slash ("/bucket/") as the bucket.
func isBucketPath(path string) bool {
	_, key, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	return key == ""
}

// detectOperation determines the S3 operation from the request
func detectOperation(r *http.Request) string {
	query := r.URL.Query()
	bucketLevel := isBucketPath(r.URL.Path)

	switch r.Method {
	case "HEAD":
		if bucketLevel {
			return metrics.OpHeadBucket
		}
		return metrics.OpHeadObject

	case "GET":
		if bucketLevel {
			if query.Has("location") {
				return metrics.OpGetBucketLocation
			}
			if query.Has("uploads") {
				return metrics.OpListMultipartUploads
			}
			return metrics.OpListObjects
		}
		if query.Has("uploadId") {
			return metrics.OpListParts
		}
		return metrics.OpGetObject

	case "PUT":
		if bucketLevel {
			return metrics.OpCreateBucket
		}
		if query.Has("uploadId") && query.Has("partNumber") {
			return metrics.OpUploadPart
		}
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			return metrics.OpCopyObject
		}
		return metrics.OpPutObject

	case "DELETE":
		if bucketLevel {
			return metrics.OpDeleteBucket
		}
		if query.Has("uploadId") {
			return metrics.OpAbortMultipartUpload
		}
		return metrics.OpDeleteObject

	case "POST":
		if bucketLevel {
			if query.Has("delete") {
				return metrics.OpDeleteObjects
			}
			return metrics.OpUnknown
		}
		if query.Has("uploads") {
			return metrics.OpCreateMultipartUpload
		}
		if query.Has("uploadId") {
			return metrics.OpCompleteMultipartUpload
		}
	}

	return metrics.OpUnknown
}

func getErrorCodeFromStatus(status int) string {
	switch status {
	case http.StatusNotFound:
		return "not_found"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusInternalServerError:
		return "internal_error"
	default:
		return "other"
	}
}

// AuthMiddleware creates middleware that verifies AWS Signature v4 authentication
func AuthMiddleware(cfg *config.Config) func(http.Handler) http.Handler {
	sigv4 := &auth.SignatureV4{}
	proxyChecker := newTrustedProxyChecker(cfg.Server.TrustedProxies)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Check if this is a presigned URL request
			if auth.IsPresignedRequest(r) {
				handlePresignedAuth(w, r, cfg, sigv4, proxyChecker, next)
				return
			}

			clientIP := getClientIPWithTrust(r, proxyChecker)

			// Parse authorization header to get access key ID
			authHeader := r.Header.Get("Authorization")
			if authHeader == "" {
				time.Sleep(authFailureDelay) // Slow down brute-force attempts
				metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonMissingHeader).Inc()
				slog.Debug("auth failure: missing authorization header",
					"client_ip", clientIP,
					"request_id", GetRequestID(r),
					"method", r.Method,
					"path", r.URL.Path,
				)
				s3.WriteErrorResponse(w, s3.ErrAccessDenied)
				return
			}

			parsed, err := sigv4.ParseAuthorization(authHeader)
			if err != nil {
				time.Sleep(authFailureDelay)
				metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonMalformedHeader).Inc()
				slog.Debug("auth failure: malformed authorization header",
					"client_ip", clientIP,
					"request_id", GetRequestID(r),
					"method", r.Method,
					"path", r.URL.Path,
					"error", err,
				)
				s3.WriteErrorResponse(w, s3.ErrAuthorizationHeaderMalformed)
				return
			}

			// Look up credential
			cred := cfg.GetCredential(parsed.AccessKeyID)
			if cred == nil {
				time.Sleep(authFailureDelay)
				metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonInvalidAccessKey).Inc()
				slog.Debug("auth failure: invalid access key",
					"client_ip", clientIP,
					"request_id", GetRequestID(r),
					"method", r.Method,
					"path", r.URL.Path,
					"access_key_id", parsed.AccessKeyID,
				)
				s3.WriteErrorResponse(w, s3.ErrInvalidAccessKeyId)
				return
			}

			// Verify signature
			authResult, err := sigv4.VerifyRequest(r, cred.SecretAccessKey)
			if err != nil {
				time.Sleep(authFailureDelay)
				// Check for specific error types
				if errors.Is(err, auth.ErrRequestTimeTooSkewed) {
					metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonTimeSkew).Inc()
					slog.Debug("auth failure: request time too skewed",
						"client_ip", clientIP,
						"request_id", GetRequestID(r),
						"method", r.Method,
						"path", r.URL.Path,
						"access_key_id", parsed.AccessKeyID,
						"error", err,
					)
					s3.WriteErrorResponse(w, s3.ErrRequestTimeTooSkewed)
					return
				}
				metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonSignatureMismatch).Inc()
				slog.Debug("auth failure: signature mismatch",
					"client_ip", clientIP,
					"request_id", GetRequestID(r),
					"method", r.Method,
					"path", r.URL.Path,
					"access_key_id", parsed.AccessKeyID,
					"error", err,
				)
				s3.WriteErrorResponse(w, s3.ErrSignatureDoesNotMatch)
				return
			}

			// The signature covers the X-Amz-Content-Sha256 header, not the
			// body. Verify that the body matches it as it is read, or for a
			// signed aws-chunked upload, let uploadBody verify each chunk.
			if payloadHash := r.Header.Get("X-Amz-Content-Sha256"); auth.IsPayloadHash(payloadHash) && r.Body != nil {
				r.Body = auth.NewPayloadVerifier(r.Body, payloadHash)
			}

			// Store credential in context for handlers to check privileges
			ctx := context.WithValue(r.Context(), credentialContextKey, cred)
			if authResult.ChunkVerifier != nil {
				ctx = context.WithValue(ctx, chunkVerifierContextKey, authResult.ChunkVerifier)
			}
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// handlePresignedAuth handles authentication for presigned URL requests
func handlePresignedAuth(w http.ResponseWriter, r *http.Request, cfg *config.Config, sigv4 *auth.SignatureV4, proxyChecker *trustedProxyChecker, next http.Handler) {
	clientIP := getClientIPWithTrust(r, proxyChecker)

	// Check the query parameters before looking up the access key, as S3
	// does, so that a malformed presigned URL is reported as such
	parsed, err := sigv4.ParsePresignedURL(r)
	if err != nil {
		time.Sleep(authFailureDelay)
		metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonMalformedHeader).Inc()
		slog.Debug("auth failure: malformed presigned URL",
			"client_ip", clientIP,
			"request_id", GetRequestID(r),
			"method", r.Method,
			"path", r.URL.Path,
			"error", err,
		)
		s3.WriteErrorResponse(w, s3.ErrAuthorizationQueryParametersError)
		return
	}
	accessKeyID := parsed.AccessKeyID

	// Look up credential
	cred := cfg.GetCredential(accessKeyID)
	if cred == nil {
		time.Sleep(authFailureDelay)
		metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonInvalidAccessKey).Inc()
		slog.Debug("auth failure: invalid access key (presigned)",
			"client_ip", clientIP,
			"request_id", GetRequestID(r),
			"method", r.Method,
			"path", r.URL.Path,
			"access_key_id", accessKeyID,
		)
		s3.WriteErrorResponse(w, s3.ErrInvalidAccessKeyId)
		return
	}

	// Verify presigned URL signature
	_, err = sigv4.VerifyPresignedRequest(r, cred.SecretAccessKey)
	if err != nil {
		time.Sleep(authFailureDelay)
		// Check for specific error types
		if errors.Is(err, auth.ErrPresignedExpired) {
			metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonTimeSkew).Inc()
			slog.Debug("auth failure: presigned URL expired",
				"client_ip", clientIP,
				"request_id", GetRequestID(r),
				"method", r.Method,
				"path", r.URL.Path,
				"access_key_id", accessKeyID,
				"error", err,
			)
			s3.WriteErrorResponseMessage(w, s3.ErrAccessDenied, "Request has expired")
			return
		}
		if errors.Is(err, auth.ErrPresignedFuture) {
			metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonTimeSkew).Inc()
			slog.Debug("auth failure: presigned URL time in future",
				"client_ip", clientIP,
				"request_id", GetRequestID(r),
				"method", r.Method,
				"path", r.URL.Path,
				"access_key_id", accessKeyID,
				"error", err,
			)
			s3.WriteErrorResponseMessage(w, s3.ErrAccessDenied, "Request is not valid yet")
			return
		}
		if errors.Is(err, auth.ErrMalformedPresigned) {
			metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonMalformedHeader).Inc()
			slog.Debug("auth failure: malformed presigned URL",
				"client_ip", clientIP,
				"request_id", GetRequestID(r),
				"method", r.Method,
				"path", r.URL.Path,
				"access_key_id", accessKeyID,
				"error", err,
			)
			s3.WriteErrorResponse(w, s3.ErrAuthorizationQueryParametersError)
			return
		}
		metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonSignatureMismatch).Inc()
		slog.Debug("auth failure: signature mismatch (presigned)",
			"client_ip", clientIP,
			"request_id", GetRequestID(r),
			"method", r.Method,
			"path", r.URL.Path,
			"access_key_id", accessKeyID,
			"error", err,
		)
		s3.WriteErrorResponse(w, s3.ErrSignatureDoesNotMatch)
		return
	}

	// Store credential in context for handlers to check privileges
	ctx := context.WithValue(r.Context(), credentialContextKey, cred)
	next.ServeHTTP(w, r.WithContext(ctx))
}

// GetCredential retrieves the authenticated credential from the request context
func GetCredential(r *http.Request) *config.Credential {
	cred, ok := r.Context().Value(credentialContextKey).(*config.Credential)
	if !ok {
		return nil
	}
	return cred
}

// RequireWritePrivilege middleware checks if the credential has write privilege
func RequireWritePrivilege(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cred := GetCredential(r)
		if cred == nil || !cred.CanWrite() {
			metrics.AuthFailuresTotal.WithLabelValues(metrics.AuthReasonAccessDenied).Inc()
			s3.WriteErrorResponse(w, s3.ErrAccessDenied)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// s3Subresources are the query parameters that select an S3 operation other
// than the one of the request's method and path alone, such as ?tagging,
// which turns DELETE /bucket/key from DeleteObject into DeleteObjectTagging
//
// TestSubresourcesCoverSDKOperations checks that every subresource the
// vendored AWS SDK sends is in this list or served.
var s3Subresources = []string{
	"abac", "accelerate", "acl", "analytics", "annotation", "attributes",
	"cors", "default-storage-class", "delete", "encryption",
	"intelligent-tiering", "inventory", "legal-hold", "lifecycle",
	"location", "logging", "metadataAnnotationTable",
	"metadataConfiguration", "metadataInventoryTable",
	"metadataJournalTable", "metadataTable", "metrics", "notification",
	"object-lock", "ownershipControls", "part", "policy", "policyStatus",
	"publicAccessBlock", "renameObject", "replication", "requestPayment",
	"restore", "retention", "select", "session", "tagging", "torrent",
	"uploads", "versioning", "versions", "website",
}

// servedSubresources are the subresources that the handlers serve, by
// method, on bucket paths and on object paths
var servedSubresources = map[string]struct{ bucket, object []string }{
	http.MethodGet:  {bucket: []string{"location", "uploads"}},
	http.MethodPost: {bucket: []string{"delete"}, object: []string{"uploads"}},
}

// RejectUnsupportedSubresources answers 501 NotImplemented to a request for
// an S3 operation that is not supported, selected by a subresource or by a
// version ID. The handlers only look for the query parameters they serve,
// so without this check such a request would be served as the operation
// of its method and path alone: DELETE /bucket/key?tagging would delete the
// object, and PUT /bucket/key?acl would replace it with the request body.
//
// A version ID of "null" is accepted, as it names the object in a bucket
// without versioning. Other query parameters are ignored, as SDKs add some
// of their own, such as x-id.
func RejectUnsupportedSubresources(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			next.ServeHTTP(w, r)
			return
		}
		query := r.URL.Query()
		served := servedSubresources[r.Method].object
		// A bucket path with a trailing slash ("/bucket/") is served by the
		// bucket handlers
		if r.PathValue("key") == "" {
			served = servedSubresources[r.Method].bucket
		}
		for _, name := range s3Subresources {
			if query.Has(name) && !slices.Contains(served, name) {
				s3.WriteErrorResponse(w, s3.ErrNotImplemented)
				return
			}
		}
		if v, ok := query["versionId"]; ok && !slices.Equal(v, []string{"null"}) {
			s3.WriteErrorResponse(w, s3.ErrNotImplemented)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// MetricsBasicAuth creates middleware that requires basic auth for the metrics endpoint.
// If username and password are both empty, anonymous access is allowed.
func MetricsBasicAuth(username, password string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Allow anonymous access if no credentials are configured
			if username == "" && password == "" {
				next.ServeHTTP(w, r)
				return
			}

			// Check basic auth credentials
			u, p, ok := r.BasicAuth()
			if !ok || u != username || p != password {
				w.Header().Set("WWW-Authenticate", `Basic realm="metrics"`)
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
