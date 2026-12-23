package bridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/wxlbd/faka/internal/config"
	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/redact"
	"github.com/wxlbd/faka/internal/store"
)

// CreateOrderRequest matches Dujiao-Next POST /api/v1/upstream/orders body.
type CreateOrderRequest struct {
	SKUID             int64          `json:"sku_id"`
	Quantity          int64          `json:"quantity"`
	ManualFormData    map[string]any `json:"manual_form_data"`
	DownstreamOrderNo string         `json:"downstream_order_no"`
	TraceID           string         `json:"trace_id"`
	CallbackURL       string         `json:"callback_url"`
}

// CreateOrderResponse matches Dujiao-Next POST /api/v1/upstream/orders response.
type CreateOrderResponse struct {
	OK           bool   `json:"ok"`
	OrderID      int64  `json:"order_id,omitempty"`
	OrderNo      string `json:"order_no,omitempty"`
	Status       string `json:"status,omitempty"`
	Amount       string `json:"amount,omitempty"`
	Currency     string `json:"currency,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

// UpstreamOrderDetail matches Dujiao-Next GET /api/v1/upstream/orders/:id response.
type UpstreamOrderDetail struct {
	OK             bool                 `json:"ok"`
	OrderID        int64                `json:"order_id"`
	OrderNo        string               `json:"order_no"`
	Status         string               `json:"status"`
	Amount         string               `json:"amount"`
	RefundedAmount string               `json:"refunded_amount"`
	Currency       string               `json:"currency"`
	RefundRecords  []map[string]any     `json:"refund_records"`
	Items          []UpstreamOrderItem  `json:"items,omitempty"`
	Fulfillment    *UpstreamFulfillment `json:"fulfillment,omitempty"`
}

// UpstreamOrderItem matches Dujiao-Next GET /api/v1/upstream/orders/:id items[].
type UpstreamOrderItem struct {
	ProductID       int64             `json:"product_id"`
	SKUID           int64             `json:"sku_id"`
	Title           map[string]string `json:"title"`
	Quantity        int64             `json:"quantity"`
	UnitPrice       string            `json:"unit_price"`
	TotalPrice      string            `json:"total_price"`
	FulfillmentType string            `json:"fulfillment_type"`
}

// UpstreamError represents a Dujiao-Next protocol error with HTTP status & error_code.
type UpstreamError struct {
	HTTPStatus int
	Code       string
	Message    string
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("upstream error %d (%s): %s", e.HTTPStatus, e.Code, e.Message)
}

// Service coordinates FateAI API calls, SQLite persistence, Dujiao-Next protocol mapping,
// async KYC redemption, incremental polling, and signed callbacks.
type Service struct {
	cfg       *config.Config
	store     *store.Store
	fateai    *fateai.Client
	callbacks *CallbackDeliverer
	logger    *slog.Logger
	now       func() time.Time

	catalogMu       sync.Mutex
	catalogLastSync time.Time

	orderLocksMu sync.Mutex
	orderLocks   map[string]*sync.Mutex

	submitWake   chan struct{}
	callbackWake chan struct{}
}

// NewService constructs a bridge Service.
func NewService(cfg *config.Config, st *store.Store, fc *fateai.Client, cb *CallbackDeliverer, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		cfg:          cfg,
		store:        st,
		fateai:       fc,
		callbacks:    cb,
		logger:       logger,
		now:          time.Now,
		orderLocks:   make(map[string]*sync.Mutex),
		submitWake:   make(chan struct{}, 1),
		callbackWake: make(chan struct{}, 1),
	}
}

func (s *Service) lockForDownstreamOrder(key string) func() {
	if key == "" {
		return func() {}
	}
	s.orderLocksMu.Lock()
	mu, ok := s.orderLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		s.orderLocks[key] = mu
	}
	s.orderLocksMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

// Ping handles POST /api/v1/upstream/ping by checking FateAI GET /account.
func (s *Service) Ping(ctx context.Context) (*PingResult, error) {
	acc, err := s.fateai.GetAccount(ctx)
	if err != nil {
		return nil, mapFateAIError(err)
	}
	var memberLevel map[string]any
	if strings.TrimSpace(acc.PricingTier) != "" {
		memberLevel = map[string]any{
			"id":   1,
			"name": map[string]string{"zh-CN": acc.PricingTier, "en-US": acc.PricingTier},
			"slug": strings.ToLower(strings.TrimSpace(acc.PricingTier)),
			"icon": "",
		}
	}
	return &PingResult{
		OK:              true,
		SiteName:        s.cfg.Server.SiteName,
		ProtocolVersion: "1.0",
		UserID:          acc.UserID,
		Balance:         fateai.FormatFenToYuan(acc.BalanceFen),
		Currency:        s.cfg.Bridge.Currency,
		MemberLevel:     memberLevel,
	}, nil
}

// CreateOrder handles POST /api/v1/upstream/orders from Dujiao-Next.
func (s *Service) CreateOrder(ctx context.Context, req CreateOrderRequest) (*CreateOrderResponse, error) {
	if req.SKUID <= 0 || req.Quantity < 1 {
		return nil, &UpstreamError{HTTPStatus: 400, Code: "bad_request", Message: "sku_id and quantity >= 1 are required"}
	}
	if err := ValidateCallbackURL(req.CallbackURL, s.cfg.Bridge.AllowPrivateCallback); err != nil {
		return nil, &UpstreamError{HTTPStatus: 400, Code: "invalid_callback_url", Message: err.Error()}
	}

	downstreamNo := strings.TrimSpace(req.DownstreamOrderNo)
	if downstreamNo == "" {
		downstreamNo = "DN-" + randomHex(12)
	}

	unlock := s.lockForDownstreamOrder(downstreamNo)
	defer unlock()

	// 1. Idempotency check by downstream_order_no.
	var existing *store.Order
	if found, err := s.store.GetOrderByDownstreamNo(ctx, downstreamNo); err == nil && found != nil {
		if found.FateAIOrderNo != "" {
			return &CreateOrderResponse{
				OK:       true,
				OrderID:  found.ID,
				OrderNo:  found.FateAIOrderNo,
				Status:   found.Status,
				Amount:   fateai.FormatFenToYuan(found.TotalFen),
				Currency: found.Currency,
			}, nil
		}
		existing = found
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to check order idempotency"}
	}

	// 2. Resolve catalog mapping.
	catalogItem, err := s.store.GetCatalogItemByID(ctx, req.SKUID)
	if errors.Is(err, store.ErrNotFound) {
		_, _ = s.SyncCatalog(ctx, true)
		catalogItem, err = s.store.GetCatalogItemByID(ctx, req.SKUID)
	}
	if errors.Is(err, store.ErrNotFound) {
		return nil, &UpstreamError{HTTPStatus: 400, Code: "sku_unavailable", Message: "sku not found"}
	}
	if err != nil {
		return nil, &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to load sku"}
	}
	if !catalogItem.IsActive {
		return nil, &UpstreamError{HTTPStatus: 400, Code: "product_unavailable", Message: "product is inactive"}
	}

	// 3. Validate buyer manual_form_data BEFORE spending FateAI wallet balance!
	var formAccount, formLink, formCountry string
	if catalogItem.Mode == store.CatalogModeAutoRedeem {
		var valErr error
		formAccount, formLink, formCountry, valErr = parseAndValidateRedeemForm(req.ManualFormData, catalogItem.Region)
		if valErr != nil {
			return nil, &UpstreamError{HTTPStatus: 400, Code: "bad_request", Message: valErr.Error()}
		}
	}

	// 4. Fetch live FateAI product price & stock before ordering (required by FateAI docs).
	liveProduct, err := s.fetchLiveFateAIProduct(ctx, catalogItem.FateAIProductID)
	if err != nil {
		return nil, err
	}
	if !liveProduct.Available || strings.EqualFold(liveProduct.StockStatus, "out_of_stock") {
		return nil, &UpstreamError{HTTPStatus: 409, Code: "insufficient_stock", Message: "upstream product is out of stock"}
	}
	if liveProduct.MaxQty > 0 && req.Quantity > liveProduct.MaxQty {
		return nil, &UpstreamError{
			HTTPStatus: 409,
			Code:       "insufficient_stock",
			Message:    fmt.Sprintf("quantity %d exceeds upstream maxQty %d", req.Quantity, liveProduct.MaxQty),
		}
	}

	// 5. Persist order record with fixed idempotencyKey BEFORE calling FateAI POST /orders.
	var ord *store.Order
	if existing != nil {
		ord = existing
	} else {
		ord = &store.Order{
			DownstreamOrderNo:    downstreamNo,
			TraceID:              strings.TrimSpace(req.TraceID),
			CallbackURL:          strings.TrimSpace(req.CallbackURL),
			CatalogItemID:        catalogItem.ID,
			FateAIProductID:      liveProduct.ProductID,
			FateAIProductType:    liveProduct.Type,
			Mode:                 catalogItem.Mode,
			Quantity:             req.Quantity,
			OrderIdempotencyKey:  newIdempotencyKey("ord"),
			ExpectedUnitPriceFen: liveProduct.UnitPriceFen,
			Currency:             s.cfg.Bridge.Currency,
			Status:               store.OrderStatusPaid,
			PortalToken:          randomHex(24),
			CallbackStatus:       store.CallbackStatusNone,
		}
		if err := s.store.CreateOrder(ctx, ord); err != nil {
			return nil, &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to persist order"}
		}
	}

	// 6. Execute FateAI POST /orders (with price_changed policy support).
	fateResp, err := s.purchaseFromFateAI(ctx, ord, liveProduct.UnitPriceFen)
	if err != nil {
		var apiErr *fateai.APIError
		if errors.As(err, &apiErr) {
			// Definite non-purchase rejection -> clean up unpurchased order row so Dujiao-Next can retry cleanly.
			if isDefiniteUnpurchasedError(apiErr) {
				_ = s.store.DeleteUnpurchasedOrder(ctx, ord.ID)
			}
			return nil, mapFateAIError(apiErr)
		}
		// Ambiguous network/timeout error -> keep order row with OrderIdempotencyKey so retries replay safely!
		return nil, &UpstreamError{HTTPStatus: 503, Code: "upstream_unavailable", Message: "upstream order request failed, please retry"}
	}

	// 7. Build persisted order items & delivery plan.
	now := s.now().UTC()
	items := make([]store.OrderItem, 0, len(fateResp.Order.Items))
	for _, fi := range fateResp.Order.Items {
		item := store.OrderItem{
			Seq:                 fi.Seq,
			ItemType:            fi.Type,
			SKU:                 fateResp.Order.SKU,
			CardCode:            fi.CardCode,
			CardStatus:          fi.CardStatus,
			ExpiresAt:           parseOptionalISO(fi.ExpiresAt),
			VoucherRaw:          fi.Raw,
			VoucherEmail:        fi.Email,
			VoucherPassword:     fi.Password,
			VoucherRegion:       fi.Region,
			VoucherInstructions: fi.Instructions,
			RedeemState:         fateai.RedeemStateIdle,
			AttemptsJSON:        "[]",
		}
		if ord.Mode == store.CatalogModeAutoRedeem && fi.Type == fateai.ItemTypeRedeemCard && fi.Seq == 1 {
			item.AutoRedeem = true
			item.RedeemState = store.RedeemStatePendingSubmit
			item.PendingAccount = formAccount
			item.PendingLink = formLink
			item.PendingCountry = normalizeCountryForCard(fi.CardCode, catalogItem.Region, formCountry)
			item.PendingIdempotencyKey = newIdempotencyKey("rdm")
			item.SubmitAttemptCount = 1
			next := now
			item.NextSubmitAt = &next
		}
		items = append(items, item)
	}

	ord.FateAIOrderNo = fateResp.Order.OrderNo
	ord.FateAIOrderStatus = fateResp.Order.Status
	ord.UnitPriceFen = fateResp.Order.UnitPriceFen
	ord.TotalFen = fateResp.Order.TotalFen

	hasPendingAutoRedeem := false
	for _, it := range items {
		if it.AutoRedeem && it.RedeemState == store.RedeemStatePendingSubmit {
			hasPendingAutoRedeem = true
			break
		}
	}

	if hasPendingAutoRedeem {
		ord.Status = store.OrderStatusFulfilling
		ord.CallbackStatus = store.CallbackStatusNone
	} else {
		// Direct delivery (account_voucher or pure kyc_card)
		payload, dataJSON := s.formatDelivery(ord, items)
		ord.Status = store.OrderStatusCompleted
		ord.FulfillmentPayload = payload
		ord.FulfillmentDataJSON = dataJSON
		ord.DeliveredAt = &now
		if ord.CallbackURL != "" {
			ord.CallbackStatus = store.CallbackStatusPending
			ord.CallbackNextRetryAt = &now
		}
	}

	if err := s.store.UpdateOrderAfterPurchase(ctx, ord, items); err != nil {
		s.logger.Error("persist_purchased_order_failed",
			"order_id", ord.ID,
			"downstream_order_no", ord.DownstreamOrderNo,
			"fateai_order_no", ord.FateAIOrderNo,
			"error", err,
		)
		return nil, &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to save purchased order"}
	}

	s.logger.Info("fateai_order_purchased",
		"order_id", ord.ID,
		"downstream_order_no", ord.DownstreamOrderNo,
		"fateai_order_no", ord.FateAIOrderNo,
		"product_id", ord.FateAIProductID,
		"mode", ord.Mode,
		"quantity", ord.Quantity,
		"total_fen", ord.TotalFen,
		"replayed", fateResp.Replayed,
		"wallet_balance_fen", fateResp.Wallet.BalanceFen,
	)

	if hasPendingAutoRedeem {
		s.signalSubmitWorker()
	} else if ord.CallbackURL != "" {
		s.signalCallbackWorker()
	}

	// Return "paid" for immediate response (Dujiao-Next transitions to fulfilling, then callback/poll completes it).
	respStatus := store.OrderStatusPaid
	if ord.Status == store.OrderStatusFulfilling {
		respStatus = store.OrderStatusFulfilling
	}
	return &CreateOrderResponse{
		OK:       true,
		OrderID:  ord.ID,
		OrderNo:  ord.FateAIOrderNo,
		Status:   respStatus,
		Amount:   fateai.FormatFenToYuan(ord.TotalFen),
		Currency: ord.Currency,
	}, nil
}

func (s *Service) purchaseFromFateAI(ctx context.Context, ord *store.Order, livePriceFen int64) (*fateai.CreateOrderResponse, error) {
	expectedPrice := ord.ExpectedUnitPriceFen
	if expectedPrice <= 0 {
		expectedPrice = livePriceFen
	}
	idemKey := ord.OrderIdempotencyKey

	resp, err := s.fateai.CreateOrder(ctx, fateai.CreateOrderRequest{
		ProductID:            ord.FateAIProductID,
		Quantity:             ord.Quantity,
		ExpectedUnitPriceFen: expectedPrice,
		IdempotencyKey:       idemKey,
	})
	if err == nil {
		return resp, nil
	}

	var apiErr *fateai.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "price_changed" || apiErr.UnitPriceFen == nil || *apiErr.UnitPriceFen <= 0 {
		return nil, err
	}

	newPrice := *apiErr.UnitPriceFen
	if !s.allowPriceReconfirm(expectedPrice, newPrice) {
		s.logger.Warn("fateai_price_changed_rejected_by_policy",
			"order_id", ord.ID,
			"product_id", ord.FateAIProductID,
			"expected_fen", expectedPrice,
			"new_fen", newPrice,
			"policy", s.cfg.Order.PriceChangePolicy,
		)
		return nil, apiErr
	}

	// Changing expectedUnitPriceFen MUST use a fresh idempotencyKey to prevent 409 idempotency_conflict.
	retryKey := newIdempotencyKey("ordp")
	ord.OrderIdempotencyKey = retryKey
	ord.ExpectedUnitPriceFen = newPrice
	if err := s.store.UpdateOrderIdempotency(ctx, ord.ID, retryKey, newPrice); err != nil {
		return nil, err
	}
	s.logger.Info("fateai_price_changed_reconfirming",
		"order_id", ord.ID,
		"product_id", ord.FateAIProductID,
		"old_fen", expectedPrice,
		"new_fen", newPrice,
	)
	return s.fateai.CreateOrder(ctx, fateai.CreateOrderRequest{
		ProductID:            ord.FateAIProductID,
		Quantity:             ord.Quantity,
		ExpectedUnitPriceFen: newPrice,
		IdempotencyKey:       retryKey,
	})
}

func (s *Service) allowPriceReconfirm(expectedFen, newFen int64) bool {
	switch s.cfg.Order.PriceChangePolicy {
	case config.PricePolicyAlwaysConfirm:
		return true
	case config.PricePolicyConfirmIfNotHigher:
		return newFen <= expectedFen
	case config.PricePolicyConfirmWithinPercent:
		if newFen <= expectedFen {
			return true
		}
		limit := float64(expectedFen) * (1.0 + s.cfg.Order.MaxPriceIncreasePercent/100.0)
		return float64(newFen) <= math.Floor(limit+1e-9)
	default:
		return false
	}
}

func (s *Service) fetchLiveFateAIProduct(ctx context.Context, fateAIProductID string) (*fateai.Product, error) {
	prods, err := s.fateai.GetProducts(ctx)
	if err != nil {
		return nil, mapFateAIError(err)
	}
	for i := range prods.Products {
		if prods.Products[i].ProductID == fateAIProductID {
			return &prods.Products[i], nil
		}
	}
	return nil, &UpstreamError{HTTPStatus: 400, Code: "product_unavailable", Message: "upstream product no longer exists"}
}

// GetUpstreamOrder handles GET /api/v1/upstream/orders/:id from Dujiao-Next.
func (s *Service) GetUpstreamOrder(ctx context.Context, orderID int64) (*UpstreamOrderDetail, error) {
	ord, err := s.store.GetOrderByID(ctx, orderID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, &UpstreamError{HTTPStatus: 404, Code: "order_not_found", Message: "order not found"}
	}
	if err != nil {
		return nil, &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to load order"}
	}

	catalogItem, _ := s.store.GetCatalogItemByID(ctx, ord.CatalogItemID)
	title := map[string]string{"zh-CN": ord.FateAIProductID, "en-US": ord.FateAIProductID}
	fulfillType := "auto"
	if catalogItem != nil {
		up := s.toUpstreamProduct(*catalogItem)
		title = up.Title
		fulfillType = up.FulfillmentType
	}

	orderNo := ord.FateAIOrderNo
	if orderNo == "" {
		orderNo = fmt.Sprintf("BRG-%d", ord.ID)
	}

	detail := &UpstreamOrderDetail{
		OK:             true,
		OrderID:        ord.ID,
		OrderNo:        orderNo,
		Status:         ord.Status,
		Amount:         fateai.FormatFenToYuan(ord.TotalFen),
		RefundedAmount: "0.00",
		Currency:       ord.Currency,
		RefundRecords:  []map[string]any{},
		Items: []UpstreamOrderItem{
			{
				ProductID:       ord.CatalogItemID,
				SKUID:           ord.CatalogItemID,
				Title:           title,
				Quantity:        ord.Quantity,
				UnitPrice:       fateai.FormatFenToYuan(ord.UnitPriceFen),
				TotalPrice:      fateai.FormatFenToYuan(ord.TotalFen),
				FulfillmentType: fulfillType,
			},
		},
	}

	if ord.Status == store.OrderStatusCompleted && ord.FulfillmentPayload != "" {
		var data map[string]any
		if ord.FulfillmentDataJSON != "" {
			_ = json.Unmarshal([]byte(ord.FulfillmentDataJSON), &data)
		}
		detail.Fulfillment = &UpstreamFulfillment{
			Type:         fulfillType,
			Status:       "delivered",
			Payload:      ord.FulfillmentPayload,
			DeliveryData: data,
			DeliveredAt:  ord.DeliveredAt,
		}
	}

	return detail, nil
}

// CancelUpstreamOrder handles POST /api/v1/upstream/orders/:id/cancel.
// FateAI wallet orders are fulfilled immediately upon POST /orders and cannot be canceled.
func (s *Service) CancelUpstreamOrder(ctx context.Context, orderID int64) error {
	_, err := s.store.GetOrderByID(ctx, orderID)
	if errors.Is(err, store.ErrNotFound) {
		return &UpstreamError{HTTPStatus: 404, Code: "order_not_found", Message: "order not found"}
	}
	if err != nil {
		return &UpstreamError{HTTPStatus: 500, Code: "internal_error", Message: "failed to load order"}
	}
	return &UpstreamError{
		HTTPStatus: 409,
		Code:       "cancel_not_allowed",
		Message:    "FateAI upstream orders are fulfilled immediately and cannot be canceled",
	}
}

// SubmitItemRedeem validates and submits a KYC card for redemption (or retries a retryable failure)
// with a fresh idempotencyKey. Used by both buyer portal and admin API.
func (s *Service) SubmitItemRedeem(ctx context.Context, itemID int64, account, link, country string) (*store.OrderItem, error) {
	item, err := s.store.GetOrderItemByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if item.ItemType != fateai.ItemTypeRedeemCard || item.CardCode == "" {
		return nil, fmt.Errorf("this item is not a redeemable KYC card")
	}

	switch item.RedeemState {
	case fateai.RedeemStateIdle:
		// OK
	case fateai.RedeemStateFailed, fateai.RedeemStateRejected:
		if !item.RedeemRetryable {
			return nil, fmt.Errorf("redemption is in %s state and is not retryable", item.RedeemState)
		}
	case store.RedeemStatePendingSubmit, fateai.RedeemStateQueued, fateai.RedeemStateProcessing:
		return nil, fmt.Errorf("redemption is already in progress (%s)", item.RedeemState)
	case fateai.RedeemStateSucceeded:
		return nil, fmt.Errorf("card has already been redeemed successfully")
	case fateai.RedeemStateManualReview:
		return nil, fmt.Errorf("card is under manual review, please wait for result")
	case fateai.RedeemStateVoided:
		return nil, fmt.Errorf("card is voided and cannot be redeemed")
	default:
		return nil, fmt.Errorf("card state %s does not allow submission", item.RedeemState)
	}

	region := fateai.DetectCardRegion(item.CardCode)
	if region == "" {
		if ord, ordErr := s.store.GetOrderByID(ctx, item.OrderID); ordErr == nil {
			if ci, ciErr := s.store.GetCatalogItemByID(ctx, ord.CatalogItemID); ciErr == nil {
				region = ci.Region
			}
		}
	}
	if region == "" {
		region = fateai.RegionUS
	}

	acc, lnk, ctry, err := validateRedeemInputs(account, link, country, region)
	if err != nil {
		return nil, err
	}
	ctry = normalizeCountryForCard(item.CardCode, region, ctry)

	idemKey := newIdempotencyKey("rdm")
	if err := s.store.ScheduleItemRedeemSubmit(ctx, item.ID, acc, lnk, ctry, idemKey, s.now()); err != nil {
		return nil, err
	}

	// Execute synchronously for immediate user feedback; if transient error occurs, background worker retries.
	updated, submitErr := s.executeSinglePendingSubmit(ctx, item.ID)
	if submitErr != nil {
		return updated, submitErr
	}
	return updated, nil
}

// RefreshItemRedeem refreshes a single card's redeem status from FateAI (with cooldown).
func (s *Service) RefreshItemRedeem(ctx context.Context, itemID int64, ignoreCooldown bool) (*store.OrderItem, error) {
	item, err := s.store.GetOrderItemByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if item.ItemType != fateai.ItemTypeRedeemCard || item.CardCode == "" {
		return item, nil
	}
	if !ignoreCooldown && item.LastPolledAt != nil {
		cooldown := time.Duration(s.cfg.Portal.SingleCardRefreshCooldownSeconds) * time.Second
		if s.now().Sub(*item.LastPolledAt) < cooldown {
			return item, nil
		}
	}

	resp, err := s.fateai.GetRedeem(ctx, item.CardCode)
	if err != nil {
		return item, err
	}
	updated, changed, err := s.store.ApplyRedeemStatus(ctx, resp.Redeem, false)
	if err != nil {
		return item, err
	}
	if changed {
		s.EvaluateOrderDelivery(ctx, updated.OrderID)
	}
	return updated, nil
}

// EvaluateOrderDelivery checks if an auto_redeem order is ready to deliver (and trigger callback) to Dujiao-Next.
func (s *Service) EvaluateOrderDelivery(ctx context.Context, orderID int64) {
	ord, err := s.store.GetOrderByID(ctx, orderID)
	if err != nil || ord == nil {
		return
	}
	if ord.Mode != store.CatalogModeAutoRedeem {
		return
	}

	items, err := s.store.ListOrderItems(ctx, ord.ID)
	if err != nil || len(items) == 0 {
		return
	}

	var primary *store.OrderItem
	for i := range items {
		if items[i].AutoRedeem {
			primary = &items[i]
			break
		}
	}
	if primary == nil {
		return
	}

	shouldDeliver := false
	switch primary.RedeemState {
	case fateai.RedeemStateSucceeded, fateai.RedeemStateVoided:
		shouldDeliver = true
	case fateai.RedeemStateFailed, fateai.RedeemStateRejected:
		if s.cfg.Order.DeliverOnRedeemFailure || !primary.RedeemRetryable {
			shouldDeliver = true
		}
	case fateai.RedeemStateManualReview:
		if s.cfg.Order.DeliverOnManualReview {
			shouldDeliver = true
		}
	default:
		// Still pending_submit / queued / processing
		return
	}

	if !shouldDeliver {
		return
	}

	now := s.now().UTC()
	payload, dataJSON := s.formatDelivery(ord, items)
	// Only enqueue callback when transitioning to completed for the first time (Dujiao-Next ignores post-delivered callbacks).
	enqueueCB := ord.Status != store.OrderStatusCompleted && ord.CallbackURL != ""
	if err := s.store.UpdateOrderDelivery(ctx, ord.ID, store.OrderStatusCompleted, payload, dataJSON, &now, enqueueCB); err != nil {
		s.logger.Error("update_order_delivery_failed", "order_id", ord.ID, "error", err)
		return
	}

	s.logger.Info("auto_redeem_order_ready_for_delivery",
		"order_id", ord.ID,
		"downstream_order_no", ord.DownstreamOrderNo,
		"redeem_state", primary.RedeemState,
		"retryable", primary.RedeemRetryable,
		"callback_queued", enqueueCB,
	)

	if enqueueCB {
		s.signalCallbackWorker()
	}
}

func (s *Service) formatDelivery(ord *store.Order, items []store.OrderItem) (string, string) {
	portalURL := s.portalURLForOrder(ord)
	var b strings.Builder
	dataItems := make([]map[string]any, 0, len(items))

	if ord.FateAIProductType == fateai.ProductTypeAccountVoucher {
		b.WriteString("【成品号交付信息】\n")
		for _, it := range items {
			if len(items) > 1 {
				b.WriteString(fmt.Sprintf("\n--- 第 %d 份 ---\n", it.Seq))
			}
			if it.VoucherEmail != "" {
				b.WriteString("账号/邮箱: " + it.VoucherEmail + "\n")
			}
			if it.VoucherPassword != "" {
				b.WriteString("密码: " + it.VoucherPassword + "\n")
			}
			if it.VoucherRegion != "" {
				b.WriteString("地区: " + it.VoucherRegion + "\n")
			}
			if it.VoucherRaw != "" && (it.VoucherEmail == "" || it.VoucherPassword == "") {
				b.WriteString("凭据内容: " + it.VoucherRaw + "\n")
			}
			if it.VoucherInstructions != "" {
				b.WriteString("使用说明: " + it.VoucherInstructions + "\n")
			}
			dataItems = append(dataItems, map[string]any{
				"seq":          it.Seq,
				"type":         it.ItemType,
				"email":        it.VoucherEmail,
				"password":     it.VoucherPassword,
				"region":       it.VoucherRegion,
				"raw":          it.VoucherRaw,
				"instructions": it.VoucherInstructions,
			})
		}
	} else if ord.Mode == store.CatalogModeAutoRedeem {
		for _, it := range items {
			if it.AutoRedeem {
				b.WriteString(fmt.Sprintf("【Claude KYC 自动核销结果】%s\n", humanRedeemState(it.RedeemState, it.RedeemRetryable)))
				b.WriteString("卡密: " + it.CardCode + "\n")
				if it.RedeemedAccount != "" {
					b.WriteString("核销账号: " + it.RedeemedAccount + "\n")
				}
				if it.RedeemUpstreamOrderNo != "" {
					b.WriteString("上游核销单号: " + it.RedeemUpstreamOrderNo + "\n")
				}
				if it.RedeemedAt != nil {
					b.WriteString("核销时间: " + it.RedeemedAt.UTC().Format(time.RFC3339) + "\n")
				}
				if it.RedeemMessage != "" {
					b.WriteString("结果说明: " + it.RedeemMessage + "\n")
				}
				if (it.RedeemState == fateai.RedeemStateFailed || it.RedeemState == fateai.RedeemStateRejected) && it.RedeemRetryable {
					b.WriteString("重试提示: 当前卡密未消耗，请重新生成新的验证长链接，通过下方自助入口免费重新提交核销。\n")
				} else if it.RedeemState == fateai.RedeemStateManualReview {
					b.WriteString("审核提示: 订单已进入人工审核，可通过下方入口查看实时进度或联系客服。\n")
				}
			} else {
				b.WriteString(fmt.Sprintf("\n【附带未使用卡密 #%d】\n卡密: %s\n", it.Seq, it.CardCode))
			}
			dataItems = append(dataItems, map[string]any{
				"seq":               it.Seq,
				"type":              it.ItemType,
				"card_code":         it.CardCode,
				"card_status":       it.CardStatus,
				"redeem_state":      it.RedeemState,
				"retryable":         it.RedeemRetryable,
				"redeemed_account":  it.RedeemedAccount,
				"upstream_order_no": it.RedeemUpstreamOrderNo,
				"message":           it.RedeemMessage,
			})
		}
		if portalURL != "" {
			b.WriteString("\n自助查询/重试入口: " + portalURL + "\n")
		}
	} else {
		// Pure kyc_card direct delivery
		b.WriteString("【Claude KYC 卡密交付】\n")
		for _, it := range items {
			if len(items) > 1 {
				b.WriteString(fmt.Sprintf("%d. %s\n", it.Seq, it.CardCode))
			} else {
				b.WriteString("卡密: " + it.CardCode + "\n")
			}
			if it.ExpiresAt != nil {
				b.WriteString("有效期至: " + it.ExpiresAt.UTC().Format(time.RFC3339) + "\n")
			}
			dataItems = append(dataItems, map[string]any{
				"seq":         it.Seq,
				"type":        it.ItemType,
				"card_code":   it.CardCode,
				"card_status": it.CardStatus,
			})
		}
		if portalURL != "" {
			b.WriteString("\n在线自助核销与进度查询: " + portalURL + "\n")
		}
	}

	dataObj := map[string]any{
		"fateai_order_no": ord.FateAIOrderNo,
		"mode":            ord.Mode,
		"items":           dataItems,
	}
	if portalURL != "" {
		dataObj["portal_url"] = portalURL
	}
	dataBytes, _ := json.Marshal(dataObj)
	return strings.TrimSpace(b.String()), string(dataBytes)
}

func (s *Service) portalURLForOrder(ord *store.Order) string {
	if !s.cfg.Portal.Enabled || !s.cfg.Order.IncludePortalLinkInDelivery || s.cfg.Server.PublicBaseURL == "" {
		return ""
	}
	return s.cfg.Server.PublicBaseURL + "/redeem?token=" + ord.PortalToken
}

// PortalURL exposes the buyer portal URL for an order (for admin inspection).
func (s *Service) PortalURL(ord *store.Order) string {
	return s.portalURLForOrder(ord)
}

func humanRedeemState(state string, retryable bool) string {
	switch state {
	case fateai.RedeemStateSucceeded:
		return "核销成功"
	case fateai.RedeemStateFailed:
		if retryable {
			return "核销失败（可换新链接免费重试）"
		}
		return "核销失败"
	case fateai.RedeemStateRejected:
		if retryable {
			return "核销被拒（可换新链接免费重试）"
		}
		return "核销被拒"
	case fateai.RedeemStateManualReview:
		return "人工审核中"
	case fateai.RedeemStateVoided:
		return "卡密已作废"
	case fateai.RedeemStateQueued:
		return "排队处理中"
	case fateai.RedeemStateProcessing:
		return "正在核销"
	default:
		return state
	}
}

func parseAndValidateRedeemForm(form map[string]any, region string) (account, link, country string, err error) {
	if len(form) == 0 {
		return "", "", "", fmt.Errorf("manual_form_data is required for auto-redeem products")
	}
	account = extractFormString(form, "account")
	link = extractFormString(form, "link")
	country = extractFormString(form, "country")
	return validateRedeemInputs(account, link, country, region)
}

func validateRedeemInputs(account, link, country, region string) (string, string, string, error) {
	account = strings.TrimSpace(account)
	link = strings.TrimSpace(link)
	country = strings.ToUpper(strings.TrimSpace(country))

	if link == "" {
		return "", "", "", fmt.Errorf("verification link is required")
	}
	if len(link) > 2048 {
		return "", "", "", fmt.Errorf("verification link exceeds 2048 characters")
	}
	lowerLink := strings.ToLower(link)
	if !strings.HasPrefix(lowerLink, "http://") && !strings.HasPrefix(lowerLink, "https://") {
		return "", "", "", fmt.Errorf("verification link must start with http:// or https://")
	}
	if len(account) > 128 {
		return "", "", "", fmt.Errorf("account exceeds 128 characters")
	}
	if region != fateai.RegionKR && account == "" {
		return "", "", "", fmt.Errorf("account is required for US KYC cards")
	}
	if country != "" && !fateai.IsValidKRCountry(country) {
		return "", "", "", fmt.Errorf("unsupported country %q", country)
	}
	return account, link, country, nil
}

// normalizeCountryForCard ensures country is only forwarded for Korean cards (KRP-/KRO-).
func normalizeCountryForCard(cardCode, fallbackRegion, country string) string {
	country = strings.ToUpper(strings.TrimSpace(country))
	if country == "" {
		return ""
	}
	region := fateai.DetectCardRegion(cardCode)
	if region == "" {
		region = fallbackRegion
	}
	if region != fateai.RegionKR {
		return ""
	}
	if !fateai.IsValidKRCountry(country) {
		return ""
	}
	return country
}

func extractFormString(form map[string]any, key string) string {
	raw, ok := form[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}

func isDefiniteUnpurchasedError(apiErr *fateai.APIError) bool {
	if apiErr == nil {
		return false
	}
	if apiErr.CloudflareBlocked {
		return true
	}
	switch apiErr.StatusCode {
	case 400, 401, 402, 403, 404, 409, 422:
		return true
	case 503:
		return apiErr.Code == "out_of_stock" || apiErr.Code == "shop_unavailable" || apiErr.Code == "wallet_unavailable"
	default:
		return false
	}
}

func mapFateAIError(err error) *UpstreamError {
	var ue *UpstreamError
	if errors.As(err, &ue) {
		return ue
	}
	var apiErr *fateai.APIError
	if !errors.As(err, &apiErr) {
		return &UpstreamError{HTTPStatus: 503, Code: "upstream_unavailable", Message: "upstream service unavailable"}
	}
	if apiErr.CloudflareBlocked {
		return &UpstreamError{
			HTTPStatus: 503,
			Code:       "upstream_blocked",
			Message:    fmt.Sprintf("FateAI blocked by Cloudflare (CF-Ray: %s)", apiErr.CFRay),
		}
	}
	switch apiErr.Code {
	case "insufficient_balance":
		msg := "FateAI wallet balance insufficient"
		if apiErr.BalanceFen != nil && apiErr.ShortfallFen != nil {
			msg = fmt.Sprintf("FateAI wallet balance insufficient (balance: %s, shortfall: %s)",
				fateai.FormatFenToYuan(*apiErr.BalanceFen), fateai.FormatFenToYuan(*apiErr.ShortfallFen))
		}
		return &UpstreamError{HTTPStatus: 402, Code: "insufficient_balance", Message: msg}
	case "daily_spend_limit_exceeded":
		return &UpstreamError{HTTPStatus: 402, Code: "insufficient_balance", Message: "FateAI daily spend limit exceeded: " + apiErr.Detail}
	case "out_of_stock":
		return &UpstreamError{HTTPStatus: 409, Code: "insufficient_stock", Message: "FateAI product out of stock"}
	case "price_changed":
		msg := "FateAI unit price changed"
		if apiErr.UnitPriceFen != nil {
			msg = fmt.Sprintf("FateAI unit price changed to %s CNY", fateai.FormatFenToYuan(*apiErr.UnitPriceFen))
		}
		return &UpstreamError{HTTPStatus: 409, Code: "price_changed", Message: msg}
	case "product_not_found":
		return &UpstreamError{HTTPStatus: 400, Code: "product_unavailable", Message: "FateAI product not found"}
	case "invalid_api_key":
		return &UpstreamError{HTTPStatus: 401, Code: "unauthorized", Message: "FateAI API key invalid or revoked"}
	case "api_paused", "api_orders_disabled", "api_access_disabled", "account_disabled", "ip_not_allowed", "ip_allowlist_required", "insufficient_scope", "browser_not_allowed", "order_required_for_api":
		return &UpstreamError{HTTPStatus: 403, Code: "forbidden", Message: fmt.Sprintf("FateAI %s: %s", apiErr.Code, apiErr.Detail)}
	case "rate_limited", "too_many_misses":
		return &UpstreamError{HTTPStatus: 503, Code: "rate_limited", Message: "FateAI rate limited, retry later"}
	case "api_unavailable", "shop_unavailable", "wallet_unavailable", "redeem_unavailable":
		return &UpstreamError{HTTPStatus: 503, Code: "upstream_unavailable", Message: fmt.Sprintf("FateAI %s: %s", apiErr.Code, apiErr.Detail)}
	default:
		if apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
			return &UpstreamError{HTTPStatus: 400, Code: "bad_request", Message: fmt.Sprintf("FateAI %s: %s", apiErr.Code, apiErr.Detail)}
		}
		return &UpstreamError{HTTPStatus: 503, Code: "upstream_unavailable", Message: fmt.Sprintf("FateAI error (%s, req=%s)", apiErr.Code, apiErr.RequestID)}
	}
}

func newIdempotencyKey(prefix string) string {
	return prefix + "-" + randomHex(12)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func parseOptionalISO(raw *string) *time.Time {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(*raw)); err == nil {
		utc := t.UTC()
		return &utc
	}
	if t, err := time.Parse(time.RFC3339, strings.TrimSpace(*raw)); err == nil {
		utc := t.UTC()
		return &utc
	}
	return nil
}

// Store returns the underlying SQLite store (for portal/admin read handlers).
func (s *Service) Store() *store.Store {
	return s.store
}

// FateAI returns the underlying FateAI client (for admin status endpoints).
func (s *Service) FateAI() *fateai.Client {
	return s.fateai
}

// SafeLogFields returns redacted fields for logging an order item without leaking card codes or links.
func SafeLogFields(it *store.OrderItem) []any {
	return []any{
		"item_id", it.ID,
		"order_id", it.OrderID,
		"masked_card", redact.MaskCardCode(it.CardCode),
		"redeem_state", it.RedeemState,
		"retryable", it.RedeemRetryable,
	}
}
