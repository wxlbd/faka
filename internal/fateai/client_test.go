package fateai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newTestClient(t *testing.T, serverURL string, logBuf *bytes.Buffer) *Client {
	t.Helper()
	var logger *slog.Logger
	if logBuf != nil {
		logger = slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return NewClient(ClientOptions{
		BaseURL:                serverURL,
		APIKey:                 "fk_live_super_secret_key_value",
		DefaultRateLimitPerMin: 6000,
		SafetyRatio:            1.0,
		MaxRetries:             2,
		Logger:                 logger,
	})
}

func TestClientAuthHeadersNoOriginAndDynamicRateLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fk_live_super_secret_key_value" {
			t.Errorf("unexpected Authorization header: %q", r.Header.Get("Authorization"))
		}
		if r.Header.Get("Origin") != "" {
			t.Errorf("Origin header must never be sent, got %q", r.Header.Get("Origin"))
		}
		if r.URL.Path != "/account" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"userId": 7,
			"email": "a***@example.com",
			"balanceFen": 12000,
			"pricingTier": "standard",
			"api": {
				"keyPrefix": "fk_live_12345678",
				"scopes": ["read", "orders", "redeem"],
				"rateLimitPerMin": 40,
				"dailySpendLimitFen": null,
				"spentLast24hFen": 0,
				"allowForeignCards": false
			},
			"services": {"shop": true, "wallet": true, "redeem": true}
		}`))
	}))
	defer srv.Close()

	c := NewClient(ClientOptions{
		BaseURL:                srv.URL,
		APIKey:                 "fk_live_super_secret_key_value",
		DefaultRateLimitPerMin: 60,
		SafetyRatio:            0.85,
	})
	acc, err := c.GetAccount(context.Background())
	if err != nil {
		t.Fatalf("GetAccount failed: %v", err)
	}
	if acc.BalanceFen != 12000 || acc.UserID != 7 {
		t.Fatalf("unexpected account: %+v", acc)
	}
	// 40 * 0.85 = 34
	if got := c.CurrentRateLimitPerMin(); got != 34 {
		t.Fatalf("expected updated effective rate 34, got %d", got)
	}
}

func TestClientRateLimitRetryAnd409PriceChanged(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req-test-1")
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":"rate_limited","detail":"too fast"}`))
			return
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"price_changed","detail":"price updated","unitPriceFen":8500}`))
	}))
	defer srv.Close()

	c := newTestClient(t, srv.URL, nil)
	_, err := c.CreateOrder(context.Background(), CreateOrderRequest{
		ProductID:            "persona-single",
		Quantity:             1,
		ExpectedUnitPriceFen: 8000,
		IdempotencyKey:       "order-12345678",
	})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts (1 retry after 429), got %d", attempts.Load())
	}
	if apiErr.Code != "price_changed" || apiErr.UnitPriceFen == nil || *apiErr.UnitPriceFen != 8500 {
		t.Fatalf("unexpected apiErr: %+v", apiErr)
	}
	if apiErr.RequestID != "req-test-1" {
		t.Fatalf("expected request id req-test-1, got %q", apiErr.RequestID)
	}
}

func TestClientStopsImmediatelyOnCloudflareHTML(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "text/html; charset=UTF-8")
		w.Header().Set("CF-Ray", "8f1234567890abcd-NRT")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<!DOCTYPE html><html><title>Just a moment...</title><body>Cloudflare challenge</body></html>`))
	}))
	defer srv.Close()

	c := newTestClient(t, srv.URL, nil)
	_, err := c.GetProducts(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %v", err)
	}
	if !apiErr.CloudflareBlocked || apiErr.CFRay != "8f1234567890abcd-NRT" {
		t.Fatalf("expected CloudflareBlocked with CF-Ray, got %+v", apiErr)
	}
	if attempts.Load() != 1 {
		t.Fatalf("Cloudflare block must NOT be retried, got %d attempts", attempts.Load())
	}
}

func TestClientLogsNeverExposeSecretsOrCardCode(t *testing.T) {
	var logBuf bytes.Buffer
	secretCard := "PER-SECRET-CARD-9999"
	secretLink := "https://verify.example.com/ultra-secret-kyc-token-12345"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"card_locked","detail":"card is locked"}`))
	}))
	defer srv.Close()

	c := newTestClient(t, srv.URL, &logBuf)
	_, _ = c.GetRedeem(context.Background(), secretCard)
	_, _ = c.SubmitRedeem(context.Background(), SubmitRedeemRequest{
		CardCode:       secretCard,
		Account:        "user@example.com",
		Link:           secretLink,
		IdempotencyKey: "redeem-12345678",
	})

	logs := logBuf.String()
	for _, forbidden := range []string{"fk_live_super_secret_key_value", secretCard, secretLink} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("logs leaked sensitive string %q:\n%s", forbidden, logs)
		}
	}
}

func TestClientAllRemainingEndpoints(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/products":
			_ = json.NewEncoder(w).Encode(ProductsResponse{
				PricingTier: "vip",
				Products: []Product{{
					ProductID: "persona-single", Type: ProductTypeKYCCard, SKU: "persona",
					Name: "Persona US", UnitPriceFen: 7500, StandardPriceFen: 8000,
					PriceTier: "vip", StockStatus: "in_stock", MaxQty: 5, Available: true,
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/orders":
			_ = json.NewEncoder(w).Encode(ListOrdersResponse{
				Items: []Order{{OrderNo: "FW123", Status: "fulfilled"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/orders/FW123":
			_ = json.NewEncoder(w).Encode(GetOrderResponse{
				Order: Order{OrderNo: "FW123", Status: "fulfilled"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/redeem":
			if r.URL.Query().Get("updatedSince") == "" || r.URL.Query().Get("limit") != "200" {
				t.Errorf("unexpected query: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(ListRedeemResponse{
				Items:     []RedeemStatus{{CardCode: "PER-1", State: RedeemStateSucceeded, UpdatedAt: "2026-12-23T00:00:00Z"}},
				NextSince: "2026-12-23T00:00:00Z",
			})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestClient(t, srv.URL, nil)
	ctx := context.Background()

	prods, err := c.GetProducts(ctx)
	if err != nil || len(prods.Products) != 1 {
		t.Fatalf("GetProducts: %+v, %v", prods, err)
	}
	orders, err := c.ListOrders(ctx, ListOrdersParams{Status: "fulfilled", Limit: 10})
	if err != nil || len(orders.Items) != 1 {
		t.Fatalf("ListOrders: %+v, %v", orders, err)
	}
	ord, err := c.GetOrder(ctx, "FW123")
	if err != nil || ord.Order.OrderNo != "FW123" {
		t.Fatalf("GetOrder: %+v, %v", ord, err)
	}
	redeems, err := c.ListRedeem(ctx, time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC), 500)
	if err != nil || len(redeems.Items) != 1 {
		t.Fatalf("ListRedeem: %+v, %v", redeems, err)
	}
}

func TestFormatFenToYuan(t *testing.T) {
	cases := map[int64]string{
		0:     "0.00",
		5:     "0.05",
		100:   "1.00",
		8000:  "80.00",
		12345: "123.45",
		-50:   "-0.50",
	}
	for in, want := range cases {
		if got := FormatFenToYuan(in); got != want {
			t.Errorf("FormatFenToYuan(%d) = %q, want %q", in, got, want)
		}
	}
}
