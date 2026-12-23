package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wxlbd/faka/internal/config"
	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/signer"
	"github.com/wxlbd/faka/internal/store"
)

type mockFateAIState struct {
	mu                     sync.Mutex
	balanceFen             int64
	products               []fateai.Product
	ordersByIdem           map[string]fateai.CreateOrderResponse
	orderCalls             int
	redeems                map[string]*fateai.RedeemStatus
	redeemSubmitsByIdem    map[string]fateai.SubmitRedeemRequest
	redeemSubmitCount      int
	forcePriceChanged      *int64
	forceInsufficientBal   bool
	lastSubmittedRedeemReq *fateai.SubmitRedeemRequest
}

func newMockFateAIServer(t *testing.T, state *mockFateAIState) *httptest.Server {
	t.Helper()
	state.ordersByIdem = map[string]fateai.CreateOrderResponse{}
	state.redeems = map[string]*fateai.RedeemStatus{}
	state.redeemSubmitsByIdem = map[string]fateai.SubmitRedeemRequest{}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") != "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":"browser_not_allowed","detail":"no origin"}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer fk_live_test_secret_token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"invalid_api_key","detail":"bad key"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")

		state.mu.Lock()
		defer state.mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/account":
			_ = json.NewEncoder(w).Encode(fateai.AccountResponse{
				UserID:      42,
				Email:       "r***@example.com",
				BalanceFen:  state.balanceFen,
				PricingTier: "vip",
				API: fateai.AccountAPIInfo{
					KeyPrefix:       "fk_live_test",
					Scopes:          []string{"read", "orders", "redeem"},
					RateLimitPerMin: 6000,
				},
				Services: fateai.AccountServices{Shop: true, Wallet: true, Redeem: true},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/products":
			_ = json.NewEncoder(w).Encode(fateai.ProductsResponse{
				PricingTier: "vip",
				Products:    state.products,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/orders":
			var req fateai.CreateOrderRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":"invalid_request","detail":"bad json"}`))
				return
			}
			if prev, ok := state.ordersByIdem[req.IdempotencyKey]; ok {
				prev.Replayed = true
				_ = json.NewEncoder(w).Encode(prev)
				return
			}
			state.orderCalls++

			if state.forceInsufficientBal {
				w.WriteHeader(http.StatusPaymentRequired)
				_, _ = w.Write([]byte(`{"code":"insufficient_balance","detail":"not enough funds","balanceFen":100,"shortfallFen":7900}`))
				return
			}
			if state.forcePriceChanged != nil && req.ExpectedUnitPriceFen != *state.forcePriceChanged {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":         "price_changed",
					"detail":       "unit price changed",
					"unitPriceFen": *state.forcePriceChanged,
				})
				return
			}

			var prod *fateai.Product
			for i := range state.products {
				if state.products[i].ProductID == req.ProductID {
					prod = &state.products[i]
					break
				}
			}
			if prod == nil {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":"product_not_found","detail":"missing"}`))
				return
			}

			total := req.ExpectedUnitPriceFen * req.Quantity
			state.balanceFen -= total
			nowStr := time.Now().UTC().Format(time.RFC3339)
			orderNo := "FW" + randomHex(8)
			items := make([]fateai.OrderItem, 0, req.Quantity)
			for i := int64(1); i <= req.Quantity; i++ {
				if prod.Type == fateai.ProductTypeAccountVoucher {
					items = append(items, fateai.OrderItem{
						Seq:          i,
						Type:         fateai.ItemTypeAccountVoucher,
						Email:        "acct@example.com",
						Password:     "super-secret-pass-9876",
						Region:       "US",
						Instructions: "Login directly",
					})
				} else {
					prefix := "PER"
					if strings.Contains(strings.ToLower(prod.SKU), "kr") {
						prefix = "KRP"
					}
					card := prefix + "-" + strings.ToUpper(randomHex(2)) + "-" + strings.ToUpper(randomHex(2)) + "-" + strings.ToUpper(randomHex(2))
					items = append(items, fateai.OrderItem{
						Seq:        i,
						Type:       fateai.ItemTypeRedeemCard,
						CardCode:   card,
						CardStatus: "unused",
					})
					state.redeems[card] = &fateai.RedeemStatus{
						CardCode:   card,
						SKU:        prod.SKU,
						CardStatus: "unused",
						State:      fateai.RedeemStateIdle,
						UpdatedAt:  nowStr,
						Attempts:   []fateai.RedeemAttempt{},
					}
				}
			}

			resp := fateai.CreateOrderResponse{
				Order: fateai.Order{
					OrderNo:      orderNo,
					Source:       "api",
					Status:       "fulfilled",
					ProductID:    prod.ProductID,
					Type:         prod.Type,
					SKU:          prod.SKU,
					Quantity:     req.Quantity,
					UnitPriceFen: req.ExpectedUnitPriceFen,
					TotalFen:     total,
					CreatedAt:    nowStr,
					FulfilledAt:  &nowStr,
					Items:        items,
				},
				Wallet:   fateai.WalletState{BalanceFen: state.balanceFen},
				Replayed: false,
			}
			state.ordersByIdem[req.IdempotencyKey] = resp
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(resp)

		case r.Method == http.MethodPost && r.URL.Path == "/redeem/submit":
			var req fateai.SubmitRedeemRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			state.lastSubmittedRedeemReq = &req
			if prev, ok := state.redeemSubmitsByIdem[req.IdempotencyKey]; ok {
				if prev.Link != req.Link || prev.CardCode != req.CardCode {
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"code":"idempotency_conflict","detail":"different params"}`))
					return
				}
				_ = json.NewEncoder(w).Encode(fateai.SubmitRedeemResponse{
					Redeem:   *state.redeems[req.CardCode],
					Replayed: true,
				})
				return
			}
			state.redeemSubmitsByIdem[req.IdempotencyKey] = req
			state.redeemSubmitCount++

			rs, ok := state.redeems[req.CardCode]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":"card_not_found","detail":"not found"}`))
				return
			}
			nowStr := time.Now().UTC().Format(time.RFC3339Nano)
			rs.CardStatus = "locked"
			rs.State = fateai.RedeemStateQueued
			rs.Retryable = false
			rs.UpdatedAt = nowStr
			rs.Attempts = append(rs.Attempts, fateai.RedeemAttempt{
				AttemptID:  int64(len(rs.Attempts) + 1),
				Account:    req.Account,
				MaskedLink: "https://verify.example.com/…",
				Phase:      "queued",
				CreatedAt:  nowStr,
			})
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(fateai.SubmitRedeemResponse{Redeem: *rs, Replayed: false})

		case r.Method == http.MethodGet && r.URL.Path == "/redeem":
			items := make([]fateai.RedeemStatus, 0, len(state.redeems))
			nextSince := time.Now().UTC().Format(time.RFC3339Nano)
			for _, rs := range state.redeems {
				items = append(items, *rs)
				if rs.UpdatedAt != "" {
					nextSince = rs.UpdatedAt
				}
			}
			_ = json.NewEncoder(w).Encode(fateai.ListRedeemResponse{
				Items:     items,
				NextSince: nextSince,
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/redeem/"):
			card := strings.TrimPrefix(r.URL.Path, "/redeem/")
			rs, ok := state.redeems[card]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":"card_not_found","detail":"not found"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(fateai.GetRedeemResponse{Redeem: *rs})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func setupTestBridge(t *testing.T, state *mockFateAIState, cbHandler http.HandlerFunc) (*Service, *httptest.Server, *httptest.Server, *bytes.Buffer) {
	t.Helper()
	fateSrv := newMockFateAIServer(t, state)
	t.Cleanup(fateSrv.Close)

	var cbSrv *httptest.Server
	if cbHandler != nil {
		cbSrv = httptest.NewServer(cbHandler)
		t.Cleanup(cbSrv.Close)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := config.Default()
	cfg.Server.PublicBaseURL = "https://bridge.example.com"
	cfg.FateAI.BaseURL = fateSrv.URL
	cfg.FateAI.APIKey = "fk_live_test_secret_token"
	cfg.FateAI.DefaultRateLimitPerMin = 6000
	cfg.FateAI.RateLimitSafetyRatio = 1.0
	cfg.Bridge.APIKey = "dj_bridge_key"
	cfg.Bridge.APISecret = "dj_bridge_secret_value"
	cfg.Bridge.AllowPrivateCallback = true
	cfg.Bridge.CatalogCacheSeconds = 0

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open sqlite memory: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	fc := fateai.NewClient(fateai.ClientOptions{
		BaseURL:                cfg.FateAI.BaseURL,
		APIKey:                 cfg.FateAI.APIKey,
		DefaultRateLimitPerMin: 6000,
		SafetyRatio:            1.0,
		Logger:                 logger,
	})
	cb := NewCallbackDeliverer(cfg.Bridge.APIKey, cfg.Bridge.APISecret, 5*time.Second, nil)
	svc := NewService(cfg, st, fc, cb, logger)
	return svc, fateSrv, cbSrv, &logBuf
}

func TestEndToEndDirectVoucherAndAutoRedeemAndRetry(t *testing.T) {
	state := &mockFateAIState{
		balanceFen: 100000,
		products: []fateai.Product{
			{
				ProductID: "claude-pro-acc", Type: fateai.ProductTypeAccountVoucher, SKU: "acc-us",
				Name: "Claude 成品号", UnitPriceFen: 5000, StandardPriceFen: 6000,
				PriceTier: "vip", StockStatus: "in_stock", MaxQty: 3, Available: true,
			},
			{
				ProductID: "persona-us", Type: fateai.ProductTypeKYCCard, SKU: "persona",
				Name: "美区 Claude KYC", UnitPriceFen: 8000, StandardPriceFen: 8500,
				PriceTier: "vip", StockStatus: "in_stock", MaxQty: 5, Available: true,
			},
			{
				ProductID: "kcb-kr", Type: fateai.ProductTypeKYCCard, SKU: "kr-kcb",
				Name: "韩区 Claude KYC", UnitPriceFen: 7000, StandardPriceFen: 7000,
				PriceTier: "vip", StockStatus: "in_stock", MaxQty: 5, Available: true,
			},
		},
	}

	var cbMu sync.Mutex
	receivedCallbacks := map[string]CallbackPayload{}
	cbHandler := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		key := r.Header.Get(signer.HeaderAPIKey)
		tsStr := r.Header.Get(signer.HeaderTimestamp)
		sig := r.Header.Get(signer.HeaderSignature)
		ts, err := signer.ParseTimestamp(tsStr)
		if err != nil || key != "dj_bridge_key" || !signer.Verify("dj_bridge_secret_value", http.MethodPost, signer.CallbackSignPath, sig, ts, body) {
			t.Errorf("invalid callback signature! key=%s sig=%s", key, sig)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var payload CallbackPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Errorf("invalid callback json: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		cbMu.Lock()
		receivedCallbacks[payload.DownstreamOrderNo] = payload
		cbMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"message":"received"}`))
	}

	svc, _, cbSrv, logBuf := setupTestBridge(t, state, cbHandler)
	ctx := context.Background()

	// 1. Ping check
	ping, err := svc.Ping(ctx)
	if err != nil || !ping.OK || ping.Balance != "1000.00" || ping.UserID != 42 {
		t.Fatalf("unexpected Ping: %+v, err=%v", ping, err)
	}

	// 2. Catalog sync: 1 voucher + 2*(direct + auto_redeem) = 5 upstream products
	listRes, err := svc.ListUpstreamProducts(ctx, 1, 50, 0, true, nil)
	if err != nil || listRes.Total != 5 {
		t.Fatalf("expected 5 products, got %d, err=%v", listRes.Total, err)
	}

	var voucherSKU, usRedeemSKU, krRedeemSKU int64
	for _, p := range listRes.Items {
		switch {
		case p.Slug == "claude-pro-acc":
			voucherSKU = p.SKUs[0].ID
			if p.FulfillmentType != "auto" || p.ManualFormSchema != nil {
				t.Fatalf("voucher should be auto without form schema: %+v", p)
			}
		case p.Slug == "persona-us-redeem":
			usRedeemSKU = p.SKUs[0].ID
			if p.FulfillmentType != "manual" || p.ManualFormSchema == nil {
				t.Fatalf("US auto-redeem should be manual with schema: %+v", p)
			}
		case p.Slug == "kcb-kr-redeem":
			krRedeemSKU = p.SKUs[0].ID
			if p.FulfillmentType != "manual" || p.ManualFormSchema == nil {
				t.Fatalf("KR auto-redeem should be manual with schema: %+v", p)
			}
		}
	}
	if voucherSKU == 0 || usRedeemSKU == 0 || krRedeemSKU == 0 {
		t.Fatalf("missing expected SKUs: voucher=%d us=%d kr=%d", voucherSKU, usRedeemSKU, krRedeemSKU)
	}

	cbURL := cbSrv.URL + "/api/v1/upstream/callback"

	// 3. Direct account_voucher order + idempotency check
	vResp, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             voucherSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-VOUCHER-001",
		CallbackURL:       cbURL,
	})
	if err != nil || !vResp.OK {
		t.Fatalf("voucher CreateOrder failed: %+v, %v", vResp, err)
	}
	// Duplicate call must return same order without creating a second FateAI order
	vResp2, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             voucherSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-VOUCHER-001",
		CallbackURL:       cbURL,
	})
	if err != nil || vResp2.OrderID != vResp.OrderID || state.orderCalls != 1 {
		t.Fatalf("idempotency failed: ord1=%d ord2=%d calls=%d err=%v", vResp.OrderID, vResp2.OrderID, state.orderCalls, err)
	}

	svc.ProcessDueCallbacks(ctx)
	cbMu.Lock()
	vCB, hasVCB := receivedCallbacks["DJ-VOUCHER-001"]
	cbMu.Unlock()
	if !hasVCB || vCB.Status != "completed" || vCB.Fulfillment == nil || !strings.Contains(vCB.Fulfillment.Payload, "super-secret-pass-9876") {
		t.Fatalf("unexpected voucher callback: has=%v payload=%+v", hasVCB, vCB)
	}

	// Cancel must be rejected with 409 cancel_not_allowed
	var cancelErr *UpstreamError
	if err := svc.CancelUpstreamOrder(ctx, vResp.OrderID); !errors.As(err, &cancelErr) || cancelErr.HTTPStatus != 409 || cancelErr.Code != "cancel_not_allowed" {
		t.Fatalf("expected 409 cancel_not_allowed, got %v", err)
	}

	// 4. US KYC auto-redeem: full flow -> submit -> poll succeeded -> callback
	secretLinkUS := "https://verify.example.com/secret-us-verification-token-abc"
	usResp, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             usRedeemSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-US-KYC-001",
		CallbackURL:       cbURL,
		ManualFormData: map[string]any{
			"account": "buyer@example.com",
			"link":    secretLinkUS,
			"country": "JP", // Must be stripped for US cards!
		},
	})
	if err != nil || !usResp.OK || usResp.Status != "fulfilling" {
		t.Fatalf("US auto-redeem CreateOrder failed: %+v, %v", usResp, err)
	}

	// Process pending submit -> calls FateAI /redeem/submit and wipes pending_link
	svc.ProcessPendingSubmits(ctx)

	items, err := svc.Store().ListOrderItems(ctx, usResp.OrderID)
	if err != nil || len(items) != 1 {
		t.Fatalf("list US items failed: %v", err)
	}
	usCard := items[0].CardCode
	if items[0].PendingLink != "" {
		t.Fatalf("pending_link MUST be wiped immediately after submit, got %q", items[0].PendingLink)
	}
	if state.lastSubmittedRedeemReq == nil || state.lastSubmittedRedeemReq.Country != "" {
		t.Fatalf("US card submit must NOT send country, got %+v", state.lastSubmittedRedeemReq)
	}

	// Simulate FateAI completing KYC asynchronously
	state.mu.Lock()
	acc := "buyer@example.com"
	nowDone := time.Now().UTC().Add(time.Second).Format(time.RFC3339Nano)
	upNo := "UP-999"
	state.redeems[usCard].State = fateai.RedeemStateSucceeded
	state.redeems[usCard].CardStatus = "redeemed"
	state.redeems[usCard].RedeemedAccount = &acc
	state.redeems[usCard].RedeemedAt = &nowDone
	state.redeems[usCard].UpstreamOrderNo = &upNo
	state.redeems[usCard].UpdatedAt = nowDone
	state.mu.Unlock()

	svc.PollIncrementalRedeems(ctx)
	svc.ProcessDueCallbacks(ctx)

	cbMu.Lock()
	usCB, hasUSCB := receivedCallbacks["DJ-US-KYC-001"]
	cbMu.Unlock()
	if !hasUSCB || usCB.Status != "completed" || usCB.Fulfillment == nil || !strings.Contains(usCB.Fulfillment.Payload, "核销成功") {
		t.Fatalf("unexpected US KYC callback: has=%v cb=%+v", hasUSCB, usCB)
	}

	// 5. KR KYC auto-redeem: optional empty account + country forwarded -> failure retryable -> portal resubmit with new key
	secretLinkKR1 := "https://kcb.example.com/secret-kr-link-1"
	secretLinkKR2 := "https://kcb.example.com/secret-kr-link-2"
	krResp, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             krRedeemSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-KR-KYC-001",
		CallbackURL:       cbURL,
		ManualFormData: map[string]any{
			"link":    secretLinkKR1,
			"country": "JP",
		},
	})
	if err != nil || !krResp.OK {
		t.Fatalf("KR auto-redeem CreateOrder failed: %+v, %v", krResp, err)
	}
	svc.ProcessPendingSubmits(ctx)
	if state.lastSubmittedRedeemReq == nil || state.lastSubmittedRedeemReq.Country != "JP" {
		t.Fatalf("KR card submit should pass country JP, got %+v", state.lastSubmittedRedeemReq)
	}
	krItems, _ := svc.Store().ListOrderItems(ctx, krResp.OrderID)
	krCard := krItems[0].CardCode

	// Simulate retryable failure
	state.mu.Lock()
	failMsg := "link expired, generate new link"
	tFail := time.Now().UTC().Add(2 * time.Second).Format(time.RFC3339Nano)
	state.redeems[krCard].State = fateai.RedeemStateFailed
	state.redeems[krCard].Retryable = true
	state.redeems[krCard].Message = &failMsg
	state.redeems[krCard].UpdatedAt = tFail
	state.mu.Unlock()

	svc.PollIncrementalRedeems(ctx)
	svc.ProcessDueCallbacks(ctx)

	cbMu.Lock()
	krCB, hasKRCB := receivedCallbacks["DJ-KR-KYC-001"]
	cbMu.Unlock()
	if !hasKRCB || krCB.Status != "completed" || !strings.Contains(krCB.Fulfillment.Payload, "/redeem?token=") {
		t.Fatalf("expected failure delivery with self-service retry link, got %+v", krCB)
	}

	// Buyer retries via self-service with a NEW link -> must use a fresh idempotencyKey
	retried, err := svc.SubmitItemRedeem(ctx, krItems[0].ID, "", secretLinkKR2, "SG")
	if err != nil || retried.RedeemState != fateai.RedeemStateQueued {
		t.Fatalf("retry submit failed: %+v, err=%v", retried, err)
	}
	if state.lastSubmittedRedeemReq.Country != "SG" {
		t.Fatalf("expected country SG on retry, got %q", state.lastSubmittedRedeemReq.Country)
	}

	// 6. Strict log leak audit: no secret keys, passwords, card codes, or verification links!
	logs := logBuf.String()
	for _, secret := range []string{
		"fk_live_test_secret_token",
		"dj_bridge_secret_value",
		"super-secret-pass-9876",
		usCard,
		krCard,
		secretLinkUS,
		secretLinkKR1,
		secretLinkKR2,
	} {
		if strings.Contains(logs, secret) {
			t.Fatalf("SECURITY VIOLATION: logs leaked secret %q!\nLogs:\n%s", secret, logs)
		}
	}
}

func TestPriceChangedPolicyAndInsufficientBalanceCleanup(t *testing.T) {
	state := &mockFateAIState{
		balanceFen: 50000,
		products: []fateai.Product{
			{
				ProductID: "persona-us", Type: fateai.ProductTypeKYCCard, SKU: "persona",
				Name: "美区 KYC", UnitPriceFen: 8000, StandardPriceFen: 8000,
				PriceTier: "standard", StockStatus: "in_stock", MaxQty: 5, Available: true,
			},
		},
	}

	svc, _, _, _ := setupTestBridge(t, state, nil)
	ctx := context.Background()
	prods, _ := svc.ListUpstreamProducts(ctx, 1, 20, 0, true, nil)
	var directSKU int64
	for _, p := range prods.Items {
		if p.Slug == "persona-us-card" {
			directSKU = p.SKUs[0].ID
		}
	}

	// 1. Insufficient balance returns 402 and cleans up unpurchased row so same order_no can retry later
	state.forceInsufficientBal = true
	_, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             directSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-RETRY-BAL-1",
	})
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.HTTPStatus != 402 || ue.Code != "insufficient_balance" {
		t.Fatalf("expected 402 insufficient_balance, got %v", err)
	}

	// After topping up FateAI wallet, retrying same downstream_order_no succeeds!
	state.forceInsufficientBal = false
	res, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             directSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-RETRY-BAL-1",
	})
	if err != nil || !res.OK {
		t.Fatalf("retry after top-up should succeed, got %+v, err=%v", res, err)
	}

	// 2. Price hike rejected under default confirm_if_not_higher policy
	higher := int64(9000)
	state.forcePriceChanged = &higher
	_, err = svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             directSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-PRICE-HIKE-1",
	})
	if !errors.As(err, &ue) || ue.HTTPStatus != 409 || ue.Code != "price_changed" {
		t.Fatalf("expected 409 price_changed on price hike, got %v", err)
	}

	// 3. Price drop auto-reconfirmed with a fresh idempotencyKey!
	lower := int64(7500)
	state.forcePriceChanged = &lower
	resLower, err := svc.CreateOrder(ctx, CreateOrderRequest{
		SKUID:             directSKU,
		Quantity:          1,
		DownstreamOrderNo: "DJ-PRICE-DROP-1",
	})
	if err != nil || !resLower.OK || resLower.Amount != "75.00" {
		t.Fatalf("expected auto-reconfirm on price drop to 75.00, got %+v, err=%v", resLower, err)
	}
}
