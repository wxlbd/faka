package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wxlbd/faka/internal/bridge"
	"github.com/wxlbd/faka/internal/config"
	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/signer"
	"github.com/wxlbd/faka/internal/store"
)

func setupTestHTTPServer(t *testing.T) (*httptest.Server, *config.Config) {
	t.Helper()
	fateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		now := time.Now().UTC().Format(time.RFC3339)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/account":
			_ = json.NewEncoder(w).Encode(fateai.AccountResponse{
				UserID: 7, Email: "a***@example.com", BalanceFen: 25000, PricingTier: "standard",
				API:      fateai.AccountAPIInfo{KeyPrefix: "fk_live_1", Scopes: []string{"read", "orders", "redeem"}, RateLimitPerMin: 60},
				Services: fateai.AccountServices{Shop: true, Wallet: true, Redeem: true},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/products":
			_ = json.NewEncoder(w).Encode(fateai.ProductsResponse{
				PricingTier: "standard",
				Products: []fateai.Product{{
					ProductID: "persona-single", Type: fateai.ProductTypeKYCCard, SKU: "persona",
					Name: "Claude KYC US", UnitPriceFen: 8000, StandardPriceFen: 8000,
					PriceTier: "standard", StockStatus: "in_stock", MaxQty: 5, Available: true,
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/orders":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(fateai.CreateOrderResponse{
				Order: fateai.Order{
					OrderNo: "FW-HTTP-001", Source: "api", Status: "fulfilled",
					ProductID: "persona-single", Type: fateai.ProductTypeKYCCard, SKU: "persona",
					Quantity: 1, UnitPriceFen: 8000, TotalFen: 8000, CreatedAt: now, FulfilledAt: &now,
					Items: []fateai.OrderItem{{Seq: 1, Type: fateai.ItemTypeRedeemCard, CardCode: "PER-HTTP-TEST-1234", CardStatus: "unused"}},
				},
				Wallet: fateai.WalletState{BalanceFen: 17000},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/redeem/submit":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(fateai.SubmitRedeemResponse{
				Redeem: fateai.RedeemStatus{
					CardCode: "PER-HTTP-TEST-1234", SKU: "persona", CardStatus: "locked",
					State: fateai.RedeemStateQueued, UpdatedAt: now, Attempts: []fateai.RedeemAttempt{},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(fateSrv.Close)

	cfg := config.Default()
	cfg.Server.PublicBaseURL = "https://bridge.example.com"
	cfg.FateAI.BaseURL = fateSrv.URL
	cfg.FateAI.APIKey = "fk_live_http_test"
	cfg.Bridge.APIKey = "dujiao_key_1"
	cfg.Bridge.APISecret = "dujiao_secret_1"
	cfg.Bridge.CatalogCacheSeconds = 0
	cfg.Admin.Token = "admin_token_xyz"

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	fc := fateai.NewClient(fateai.ClientOptions{BaseURL: cfg.FateAI.BaseURL, APIKey: cfg.FateAI.APIKey, DefaultRateLimitPerMin: 6000, SafetyRatio: 1})
	cb := bridge.NewCallbackDeliverer(cfg.Bridge.APIKey, cfg.Bridge.APISecret, 5*time.Second, nil)
	svc := bridge.NewService(cfg, st, fc, cb, nil)
	ts := httptest.NewServer(NewHandler(cfg, svc, nil))
	t.Cleanup(ts.Close)
	return ts, cfg
}

func signedRequest(t *testing.T, ts *httptest.Server, cfg *config.Config, method, pathWithQuery string, body any) *http.Response {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	signPath := pathWithQuery
	if idx := strings.IndexByte(pathWithQuery, '?'); idx >= 0 {
		signPath = pathWithQuery[:idx]
	}
	now := time.Now().Unix()
	sig := signer.Sign(cfg.Bridge.APISecret, method, signPath, now, raw)
	req, err := http.NewRequest(method, ts.URL+pathWithQuery, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(signer.HeaderAPIKey, cfg.Bridge.APIKey)
	req.Header.Set(signer.HeaderTimestamp, fmt.Sprintf("%d", now))
	req.Header.Set(signer.HeaderSignature, sig)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestUpstreamAuthAndProtocolFlow(t *testing.T) {
	ts, cfg := setupTestHTTPServer(t)

	// 1. Missing headers rejected with 401
	resp, err := http.Post(ts.URL+"/api/v1/upstream/ping", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without headers, got %d", resp.StatusCode)
	}

	// 2. Signed Ping succeeds
	resp = signedRequest(t, ts, cfg, http.MethodPost, "/api/v1/upstream/ping", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 ping, got %d", resp.StatusCode)
	}
	var pingRes bridge.PingResult
	if err := json.NewDecoder(resp.Body).Decode(&pingRes); err != nil || !pingRes.OK || pingRes.Balance != "250.00" {
		t.Fatalf("unexpected ping body: %+v, err=%v", pingRes, err)
	}

	// 3. Signed Categories & Products
	respCat := signedRequest(t, ts, cfg, http.MethodGet, "/api/v1/upstream/categories", nil)
	_ = respCat.Body.Close()
	if respCat.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 categories, got %d", respCat.StatusCode)
	}

	respProd := signedRequest(t, ts, cfg, http.MethodGet, "/api/v1/upstream/products?page=1&page_size=20&include_inactive=true", nil)
	defer respProd.Body.Close()
	var listRes bridge.ProductListResult
	if err := json.NewDecoder(respProd.Body).Decode(&listRes); err != nil || !listRes.OK || listRes.Total != 2 {
		t.Fatalf("unexpected products response: %+v, err=%v", listRes, err)
	}
	directSKU := listRes.Items[0].SKUs[0].ID

	// 4. Signed CreateOrder -> GetOrder -> Portal Lookup + Submit -> Admin Inspection (masked!)
	respOrd := signedRequest(t, ts, cfg, http.MethodPost, "/api/v1/upstream/orders", map[string]any{
		"sku_id":              directSKU,
		"quantity":            1,
		"downstream_order_no": "DJ-HTTP-001",
	})
	defer respOrd.Body.Close()
	var ordRes bridge.CreateOrderResponse
	if err := json.NewDecoder(respOrd.Body).Decode(&ordRes); err != nil || !ordRes.OK || ordRes.OrderID <= 0 {
		t.Fatalf("unexpected create order: %+v, err=%v", ordRes, err)
	}

	// GetOrder returns completed with cardCode
	respGet := signedRequest(t, ts, cfg, http.MethodGet, fmt.Sprintf("/api/v1/upstream/orders/%d", ordRes.OrderID), nil)
	defer respGet.Body.Close()
	var detail bridge.UpstreamOrderDetail
	if err := json.NewDecoder(respGet.Body).Decode(&detail); err != nil || detail.Fulfillment == nil || !strings.Contains(detail.Fulfillment.Payload, "PER-HTTP-TEST-1234") {
		t.Fatalf("unexpected get order: %+v, err=%v", detail, err)
	}

	// Portal HTML serves cleanly
	htmlResp, err := http.Get(ts.URL + "/redeem")
	if err != nil {
		t.Fatal(err)
	}
	_ = htmlResp.Body.Close()
	if htmlResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /redeem HTML, got %d", htmlResp.StatusCode)
	}

	// Portal lookup by (order_no, card_code) + submit
	lookupBody := `{"order_no":"DJ-HTTP-001","card_code":"PER-HTTP-TEST-1234"}`
	pResp, err := http.Post(ts.URL+"/api/portal/lookup", "application/json", strings.NewReader(lookupBody))
	if err != nil {
		t.Fatal(err)
	}
	defer pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 portal lookup, got %d", pResp.StatusCode)
	}
	var pData struct {
		OK    bool             `json:"ok"`
		Items []portalItemView `json:"items"`
	}
	if err := json.NewDecoder(pResp.Body).Decode(&pData); err != nil || len(pData.Items) != 1 || !pData.Items[0].CanSubmit {
		t.Fatalf("unexpected portal lookup: %+v, err=%v", pData, err)
	}

	subReq := fmt.Sprintf(`{"order_no":"DJ-HTTP-001","card_code":"PER-HTTP-TEST-1234","item_id":%d,"account":"user@example.com","link":"https://verify.example.com/long-abc"}`, pData.Items[0].ID)
	sResp, err := http.Post(ts.URL+"/api/portal/submit", "application/json", strings.NewReader(subReq))
	if err != nil {
		t.Fatal(err)
	}
	defer sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 portal submit, got %d", sResp.StatusCode)
	}

	// Admin order detail MUST mask card code!
	adminReq, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/api/admin/orders/%d", ts.URL, ordRes.OrderID), nil)
	adminReq.Header.Set("Authorization", "Bearer admin_token_xyz")
	aResp, err := http.DefaultClient.Do(adminReq)
	if err != nil {
		t.Fatal(err)
	}
	defer aResp.Body.Close()
	if aResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 admin order, got %d", aResp.StatusCode)
	}
	var rawAdmin bytes.Buffer
	_, _ = rawAdmin.ReadFrom(aResp.Body)
	if strings.Contains(rawAdmin.String(), "PER-HTTP-TEST-1234") {
		t.Fatalf("admin order API leaked unmasked card code: %s", rawAdmin.String())
	}
	if !strings.Contains(rawAdmin.String(), "PER-****-****-1234") {
		t.Fatalf("expected masked card code in admin response, got: %s", rawAdmin.String())
	}
}
