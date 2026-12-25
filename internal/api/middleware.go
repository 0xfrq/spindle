package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	redisc "github.com/spindle-workflow/spindle/internal/platform/redis"
)

const (
	cookieAccess  = "spindle_at"
	cookieRefresh = "spindle_rt"
	cookieCSRF    = "spindle_csrf"
	headerCSRF    = "X-CSRF-Token"

	idempotencyTTL       = 24 * time.Hour
	idempotencyReserveTT = 2 * time.Minute
)

type ctxKey int

const (
	ctxKeyRequestID ctxKey = iota + 1
	ctxKeyPrincipal
)

// principal is the authenticated caller for one request.
type principal struct {
	UserID    uuid.UUID
	OrgID     uuid.UUID
	Role      string
	Email     string
	ViaCookie bool
}

var roleLevel = map[string]int{"viewer": 1, "developer": 2, "admin": 3, "owner": 4}

// roleAtLeast reports whether have is at least want in the role hierarchy.
func roleAtLeast(have, want string) bool {
	return roleLevel[have] >= roleLevel[want] && roleLevel[want] > 0
}

func principalFrom(ctx context.Context) *principal {
	p, _ := ctx.Value(ctxKeyPrincipal).(*principal)
	return p
}

func withPrincipal(ctx context.Context, p *principal) context.Context {
	return context.WithValue(ctx, ctxKeyPrincipal, p)
}

func requestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(ctxKeyRequestID).(string)
	return id
}

func withRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyRequestID, id)
}

// statusRecorder captures the status code and byte count for metrics, logging
// and idempotency replay.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	bytes       int
	wroteHeader bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	if sr.wroteHeader {
		return
	}
	sr.status = code
	sr.wroteHeader = true
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	if !sr.wroteHeader {
		sr.WriteHeader(http.StatusOK)
	}
	n, err := sr.ResponseWriter.Write(p)
	sr.bytes += n
	return n, err
}

// Flush forwards to the underlying writer for SSE responses.
func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter { return sr.ResponseWriter }

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// recoverer converts panics into a 500 response without killing the process.
func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				s.logError("panic recovered in http handler", "panic", fmt.Sprint(rec), "stack", string(debug.Stack()),
					"path", r.URL.Path, "request_id", requestIDFrom(r.Context()))
				writeError(w, http.StatusInternalServerError, "internal_error", "an unexpected error occurred")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// requestIDMiddleware assigns a request ID and echoes it in the response.
func (s *Server) requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if id == "" || len(id) > 128 {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(withRequestID(r.Context(), id)))
	})
}

// observe records Prometheus HTTP metrics and one structured access log line.
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		elapsed := time.Since(start)

		route := "unmatched"
		if rc := chi.RouteContext(r.Context()); rc != nil {
			if p := rc.RoutePattern(); p != "" {
				route = p
			}
		}
		if s.metrics != nil {
			s.metrics.HTTPRequestsTotal.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
			s.metrics.HTTPRequestDurationSeconds.WithLabelValues(r.Method, route).Observe(elapsed.Seconds())
		}
		if s.logger == nil {
			return
		}
		attrs := []any{
			"method", r.Method, "path", r.URL.Path, "route", route, "status", rec.status,
			"duration_ms", float64(elapsed.Microseconds()) / 1000.0, "bytes", rec.bytes,
			"request_id", requestIDFrom(r.Context()), "remote", clientIP(r),
		}
		if p := principalFrom(r.Context()); p != nil {
			attrs = append(attrs, "org_id", p.OrgID, "user_id", p.UserID)
		}
		switch {
		case rec.status >= 500:
			s.logger.Error("http request", attrs...)
		case rec.status >= 400:
			s.logger.Warn("http request", attrs...)
		default:
			s.logger.Info("http request", attrs...)
		}
	})
}

// cors applies the configured allow-list. Credentials are allowed because the
// console authenticates with HttpOnly cookies.
func (s *Server) cors(next http.Handler) http.Handler {
	allowed := map[string]bool{}
	for _, o := range s.cfg.API.CORSAllowedOrigins {
		allowed[strings.TrimRight(o, "/")] = true
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && allowed[strings.TrimRight(origin, "/")] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-CSRF-Token, Idempotency-Key, X-Request-ID, Last-Event-ID")
			w.Header().Set("Access-Control-Expose-Headers", "X-Request-ID, Retry-After, X-RateLimit-Limit, X-RateLimit-Remaining, X-RateLimit-Reset, Idempotent-Replayed")
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// bodyLimit caps request bodies for API routes.
func (s *Server) bodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.Security.MaxBodyBytes > 0 && r.Body != nil && r.Method != http.MethodGet && r.Method != http.MethodHead {
			r.Body = http.MaxBytesReader(w, r.Body, s.cfg.Security.MaxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

// rateLimit enforces a per-client fixed window using the supplied Redis
// limiter. A nil limiter disables limiting.
func (s *Server) rateLimit(limiter *redisc.Limiter, name string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if limiter == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			res, err := limiter.Allow(r.Context(), clientIP(r), s.metrics)
			if err != nil {
				if s.logger != nil {
					s.logger.Warn("rate limiter degraded; failing open", "bucket", name, "error", err)
				}
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
			w.Header().Set("X-RateLimit-Reset", strconv.Itoa(int(res.ResetAfter.Seconds()+0.999)))
			if !res.Allowed {
				retry := int(res.ResetAfter.Seconds() + 0.999)
				if retry < 1 {
					retry = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retry))
				writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry later")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// authenticate resolves the caller from the Authorization header (API clients)
// or the HttpOnly access cookie (console).
func (s *Server) authenticate(r *http.Request) (*principal, error) {
	var (
		token     string
		viaCookie bool
	)
	if h := strings.TrimSpace(r.Header.Get("Authorization")); h != "" {
		parts := strings.SplitN(h, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || strings.TrimSpace(parts[1]) == "" {
			return nil, errors.New("malformed authorization header")
		}
		token = strings.TrimSpace(parts[1])
	} else if c, err := r.Cookie(cookieAccess); err == nil && c.Value != "" {
		token = c.Value
		viaCookie = true
	}
	if token == "" {
		return nil, errors.New("missing credentials")
	}
	claims, err := s.tokens.ParseAccessToken(token)
	if err != nil {
		return nil, err
	}
	return &principal{UserID: claims.UserID, OrgID: claims.OrgID, Role: claims.Role, Email: claims.Email, ViaCookie: viaCookie}, nil
}

func isUnsafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}
	return true
}

// requireAuth rejects unauthenticated requests and enforces double-submit CSRF
// protection when the caller authenticates via cookie.
func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, err := s.authenticate(r)
		if err != nil || p == nil {
			w.Header().Set("WWW-Authenticate", `Bearer realm="spindle"`)
			code, msg := "unauthenticated", "authentication is required"
			if r.Header.Get("Authorization") != "" || strings.Contains(errString(err), "malformed") {
				code, msg = "invalid_token", "the access token is invalid or expired"
			}
			writeError(w, http.StatusUnauthorized, code, msg)
			return
		}
		if p.ViaCookie && isUnsafeMethod(r.Method) {
			cookie, cerr := r.Cookie(cookieCSRF)
			header := r.Header.Get(headerCSRF)
			if cerr != nil || cookie.Value == "" || header == "" || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(header)) != 1 {
				writeError(w, http.StatusForbidden, "csrf_failed", "missing or invalid CSRF token")
				return
			}
		}
		next.ServeHTTP(w, r.WithContext(withPrincipal(r.Context(), p)))
	})
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// requireRole checks the caller's organization role against a minimum.
func requireRole(min string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := principalFrom(r.Context())
			if p == nil {
				writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication is required")
				return
			}
			if !roleAtLeast(p.Role, min) {
				writeError(w, http.StatusForbidden, "insufficient_role", fmt.Sprintf("this action requires the %s role or higher", min))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func generateCSRFToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return uuid.NewString()
	}
	return hex.EncodeToString(b)
}

// setAuthCookies writes the session cookies for console clients and returns
// the CSRF token.
func (s *Server) setAuthCookies(w http.ResponseWriter, access, refresh string, accessExp, refreshExp time.Time) string {
	secure := s.cfg.Auth.CookieSecure
	maxAgeRefresh := int(time.Until(refreshExp).Seconds())
	if maxAgeRefresh < 1 {
		maxAgeRefresh = 1
	}
	maxAgeAccess := int(time.Until(accessExp).Seconds())
	if maxAgeAccess < 1 {
		maxAgeAccess = 1
	}
	http.SetCookie(w, &http.Cookie{
		Name: cookieAccess, Value: access, Path: "/", HttpOnly: true, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: maxAgeAccess, Expires: accessExp,
	})
	http.SetCookie(w, &http.Cookie{
		Name: cookieRefresh, Value: refresh, Path: "/api/v1/auth", HttpOnly: true, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: maxAgeRefresh, Expires: refreshExp,
	})
	csrf := generateCSRFToken()
	http.SetCookie(w, &http.Cookie{
		Name: cookieCSRF, Value: csrf, Path: "/", HttpOnly: false, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: maxAgeRefresh, Expires: refreshExp,
	})
	return csrf
}

// clearAuthCookies removes all session cookies.
func (s *Server) clearAuthCookies(w http.ResponseWriter) {
	for _, c := range []struct {
		name, path string
		httpOnly   bool
	}{
		{cookieAccess, "/", true},
		{cookieRefresh, "/api/v1/auth", true},
		{cookieCSRF, "/", false},
	} {
		http.SetCookie(w, &http.Cookie{
			Name: c.name, Value: "", Path: c.path, HttpOnly: c.httpOnly, Secure: s.cfg.Auth.CookieSecure,
			SameSite: http.SameSiteLaxMode, MaxAge: -1, Expires: time.Unix(0, 0),
		})
	}
}

// idempotency makes POST endpoints safe to retry. The first request with a
// given Idempotency-Key reserves the key in PostgreSQL and stores the
// response; replays with the same request hash receive the stored response,
// while reusing the key for a different request is rejected with 409.
func (s *Server) idempotency(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		p := principalFrom(r.Context())
		if key == "" || p == nil || r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}
		if len(key) > 255 {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key must be at most 255 characters")
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			s.writeMappedError(w, r, err)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))

		endpoint := r.Method + " " + r.URL.Path
		sum := sha256.Sum256(append([]byte(endpoint+"\n"), body...))
		hash := hex.EncodeToString(sum[:])

		// Reserve the key atomically. A zero status marks an in-flight request.
		tag, err := s.pool.Exec(r.Context(), `
			INSERT INTO idempotency_keys (organization_id, idempotency_key, endpoint, request_hash, response_status, response_body, expires_at)
			VALUES ($1, $2, $3, $4, 0, '{}'::jsonb, now() + $5::interval)
			ON CONFLICT (organization_id, idempotency_key, endpoint) DO NOTHING`,
			p.OrgID, key, endpoint, hash, fmt.Sprintf("%d seconds", int(idempotencyReserveTT.Seconds())))
		if err != nil {
			s.writeMappedError(w, r, fmt.Errorf("reserve idempotency key: %w", err))
			return
		}
		if tag.RowsAffected() == 0 {
			var storedHash string
			var status int
			var storedBody []byte
			var expired bool
			err := s.pool.QueryRow(r.Context(), `
				SELECT request_hash, response_status, response_body, expires_at <= now()
				FROM idempotency_keys
				WHERE organization_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
				p.OrgID, key, endpoint).Scan(&storedHash, &status, &storedBody, &expired)
			if errors.Is(err, pgx.ErrNoRows) {
				// The key expired between our insert attempt and lookup; ask for a retry.
				writeError(w, http.StatusConflict, "idempotency_retry", "idempotency key state changed; retry the request")
				return
			}
			if err != nil {
				s.writeMappedError(w, r, fmt.Errorf("load idempotency key: %w", err))
				return
			}
			if storedHash != hash {
				writeError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key was already used with a different request")
				return
			}
			if status == 0 {
				writeError(w, http.StatusConflict, "idempotency_in_progress", "a request with this Idempotency-Key is still in progress; retry shortly")
				return
			}
			w.Header().Set("Idempotent-Replayed", "true")
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(status)
			_, _ = w.Write(storedBody)
			return
		}

		// We own the reservation: execute the handler and buffer the response.
		rec := &statusRecorder{ResponseWriter: newBufferedResponseWriter(), status: http.StatusOK}
		next.ServeHTTP(rec, r)
		buffered, _ := rec.ResponseWriter.(*bufferedResponseWriter)

		if rec.status >= 500 {
			// Do not cache server failures; release the key so the client can retry.
			_, _ = s.pool.Exec(context.Background(), `
				DELETE FROM idempotency_keys WHERE organization_id = $1 AND idempotency_key = $2 AND endpoint = $3 AND response_status = 0`,
				p.OrgID, key, endpoint)
		} else {
			bodyJSON := []byte("{}")
			if buffered != nil && json.Valid(buffered.buf.Bytes()) {
				bodyJSON = buffered.buf.Bytes()
			}
			_, uerr := s.pool.Exec(context.Background(), `
				UPDATE idempotency_keys SET response_status = $4, response_body = $5, expires_at = now() + $6::interval
				WHERE organization_id = $1 AND idempotency_key = $2 AND endpoint = $3`,
				p.OrgID, key, endpoint, rec.status, bodyJSON, fmt.Sprintf("%d seconds", int(idempotencyTTL.Seconds())))
			if uerr != nil {
				s.logError("store idempotent response failed", "error", uerr)
			}
		}

		// Copy buffered headers and body to the real response.
		for hk, vals := range rec.Header() {
			for _, v := range vals {
				w.Header().Add(hk, v)
			}
		}
		w.WriteHeader(rec.status)
		if buffered != nil {
			_, _ = w.Write(buffered.buf.Bytes())
		}
	})
}

// bufferedResponseWriter captures a handler's response for idempotent replay.
type bufferedResponseWriter struct {
	header http.Header
	buf    bytes.Buffer
	status int
}

func newBufferedResponseWriter() *bufferedResponseWriter {
	return &bufferedResponseWriter{header: http.Header{}}
}

func (b *bufferedResponseWriter) Header() http.Header { return b.header }

func (b *bufferedResponseWriter) WriteHeader(code int) {
	if b.status == 0 {
		b.status = code
	}
}

func (b *bufferedResponseWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.buf.Write(p)
}

func (b *bufferedResponseWriter) WriteHeaderNow() {}

// logAttrs is a convenience wrapper used by handlers for structured logs.
func (s *Server) logInfo(msg string, args ...any) {
	if s.logger != nil {
		s.logger.Info(msg, args...)
	} else {
		slog.Default().Info(msg, args...)
	}
}
