package httpapi

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/bridge"
	"github.com/wxlbd/faka/internal/signer"
	"github.com/wxlbd/faka/internal/store"
)

const maxUpstreamBodyBytes = 1 << 20 // 1 MiB

// requireDujiaoAuth verifies Dujiao-Next HMAC-SHA256 upstream request headers.
func (s *Server) requireDujiaoAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiKey := strings.TrimSpace(r.Header.Get(signer.HeaderAPIKey))
		tsRaw := strings.TrimSpace(r.Header.Get(signer.HeaderTimestamp))
		sig := strings.TrimSpace(r.Header.Get(signer.HeaderSignature))

		if apiKey == "" || tsRaw == "" || sig == "" {
			writeError(w, http.StatusUnauthorized, "missing_auth_headers", "missing required authentication headers")
			return
		}

		ts, err := signer.ParseTimestamp(tsRaw)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid_timestamp", "invalid timestamp header")
			return
		}
		if !signer.IsTimestampValid(ts, s.now()) {
			writeError(w, http.StatusUnauthorized, "timestamp_expired", "timestamp outside allowed ±60s skew window")
			return
		}

		if subtle.ConstantTimeCompare([]byte(apiKey), []byte(s.cfg.Bridge.APIKey)) != 1 {
			writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid api key")
			return
		}

		var body []byte
		if r.Body != nil {
			body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, maxUpstreamBodyBytes))
			if err != nil {
				writeError(w, http.StatusBadRequest, "bad_request", "failed to read request body")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}

		if !signer.Verify(s.cfg.Bridge.APISecret, r.Method, r.URL.Path, sig, ts, body) {
			writeError(w, http.StatusUnauthorized, "invalid_signature", "signature verification failed")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleUpstreamPing(w http.ResponseWriter, r *http.Request) {
	res, err := s.svc.Ping(r.Context())
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUpstreamCategories(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                           true,
		"categories":                   s.svc.Categories(),
		"product_category_filter":      true,
		"product_updated_after_filter": true,
	})
}

func (s *Server) handleUpstreamListProducts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page := parsePositiveInt(q.Get("page"), 1)
	pageSize := parsePositiveInt(q.Get("page_size"), 50)
	if pageSize > 200 {
		pageSize = 200
	}

	var categoryID int64
	if raw := strings.TrimSpace(q.Get("category_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "invalid category_id")
			return
		}
		categoryID = id
	}

	includeInactive := strings.EqualFold(strings.TrimSpace(q.Get("include_inactive")), "true")

	var updatedAfter *time.Time
	if raw := strings.TrimSpace(q.Get("updated_after")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			utc := t.UTC()
			updatedAfter = &utc
		}
	}

	res, err := s.svc.ListUpstreamProducts(r.Context(), page, pageSize, categoryID, includeInactive, updatedAfter)
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUpstreamGetProduct(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid product id")
		return
	}
	prod, err := s.svc.GetUpstreamProduct(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "product_not_found", "product not found")
		return
	}
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"product": prod,
	})
}

func (s *Server) handleUpstreamCreateOrder(w http.ResponseWriter, r *http.Request) {
	var req bridge.CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return
	}
	res, err := s.svc.CreateOrder(r.Context(), req)
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUpstreamGetOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid order id")
		return
	}
	detail, err := s.svc.GetUpstreamOrder(r.Context(), id)
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleUpstreamCancelOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid order id")
		return
	}
	if err := s.svc.CancelUpstreamOrder(r.Context(), id); err != nil {
		writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"order_id": id,
		"status":   "canceled",
	})
}

func writeUpstreamError(w http.ResponseWriter, err error) {
	var ue *bridge.UpstreamError
	if errors.As(err, &ue) {
		writeError(w, ue.HTTPStatus, ue.Code, ue.Message)
		return
	}
	writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}

func parsePositiveInt(raw string, def int) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return def
	}
	return v
}
