package httpapi

import (
	"crypto/subtle"
	"embed"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/bridge"
	"github.com/wxlbd/faka/internal/config"
)

//go:embed portal_assets/index.html
var portalAssets embed.FS

// Server bundles HTTP handlers for Dujiao-Next upstream API, buyer portal, and admin API.
type Server struct {
	cfg    *config.Config
	svc    *bridge.Service
	logger *slog.Logger
	now    func() time.Time
}

// NewHandler wires all HTTP routes onto a standard library net/http handler.
func NewHandler(cfg *config.Config, svc *bridge.Service, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		cfg:    cfg,
		svc:    svc,
		logger: logger,
		now:    time.Now,
	}

	mux := http.NewServeMux()

	// Health check
	mux.HandleFunc("GET /healthz", s.handleHealthz)

	// Dujiao-Next OpenAPI (/api/v1/upstream/*) protected by HMAC-SHA256 signature auth
	mux.Handle("POST /api/v1/upstream/ping", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamPing)))
	mux.Handle("GET /api/v1/upstream/categories", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamCategories)))
	mux.Handle("GET /api/v1/upstream/products", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamListProducts)))
	mux.Handle("GET /api/v1/upstream/products/{id}", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamGetProduct)))
	mux.Handle("POST /api/v1/upstream/orders", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamCreateOrder)))
	mux.Handle("GET /api/v1/upstream/orders/{id}", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamGetOrder)))
	mux.Handle("POST /api/v1/upstream/orders/{id}/cancel", s.requireDujiaoAuth(http.HandlerFunc(s.handleUpstreamCancelOrder)))

	// Buyer self-service KYC redeem & retry portal
	if cfg.Portal.Enabled {
		mux.HandleFunc("GET /", s.handlePortalPage)
		mux.HandleFunc("GET /redeem", s.handlePortalPage)
		mux.HandleFunc("POST /api/portal/lookup", s.handlePortalLookup)
		mux.HandleFunc("POST /api/portal/refresh", s.handlePortalRefresh)
		mux.HandleFunc("POST /api/portal/submit", s.handlePortalSubmit)
	}

	// Operator admin API (Bearer token protected)
	mux.Handle("GET /api/admin/status", s.requireAdminAuth(http.HandlerFunc(s.handleAdminStatus)))
	mux.Handle("GET /api/admin/products", s.requireAdminAuth(http.HandlerFunc(s.handleAdminProducts)))
	mux.Handle("POST /api/admin/catalog/sync", s.requireAdminAuth(http.HandlerFunc(s.handleAdminCatalogSync)))
	mux.Handle("GET /api/admin/orders", s.requireAdminAuth(http.HandlerFunc(s.handleAdminListOrders)))
	mux.Handle("GET /api/admin/orders/{id}", s.requireAdminAuth(http.HandlerFunc(s.handleAdminGetOrder)))
	mux.Handle("POST /api/admin/orders/{id}/callback", s.requireAdminAuth(http.HandlerFunc(s.handleAdminTriggerCallback)))
	mux.Handle("POST /api/admin/items/{id}/redeem", s.requireAdminAuth(http.HandlerFunc(s.handleAdminSubmitRedeem)))
	mux.Handle("POST /api/admin/items/{id}/refresh", s.requireAdminAuth(http.HandlerFunc(s.handleAdminRefreshItem)))

	return s.loggingMiddleware(mux)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"time": s.now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) requireAdminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expected := strings.TrimSpace(s.cfg.Admin.Token)
		if expected == "" {
			writeError(w, http.StatusServiceUnavailable, "admin_disabled", "admin API is disabled because ADMIN_TOKEN is not configured")
			return
		}
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		const prefix = "Bearer "
		if !strings.HasPrefix(auth, prefix) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing bearer token")
			return
		}
		provided := strings.TrimSpace(strings.TrimPrefix(auth, prefix))
		if subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "invalid admin token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		// Never log query strings (which may carry portal tokens) or request bodies (which may carry links/cards).
		s.logger.Info("http_request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"ok":            false,
		"error_code":    code,
		"error_message": message,
	})
}
