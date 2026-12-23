package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/redact"
	"github.com/wxlbd/faka/internal/store"
)

func (s *Server) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	acc, accErr := s.svc.FateAI().GetAccount(r.Context())
	active, pendingSubmit, manualReview, _ := s.svc.Store().CountRedeemStates(r.Context())
	cursor, _ := s.svc.Store().GetSyncState(r.Context(), "redeem_cursor_since")

	resp := map[string]any{
		"ok":                     true,
		"effective_rate_per_min": s.svc.FateAI().CurrentRateLimitPerMin(),
		"poller": map[string]any{
			"cursor_since":        cursor,
			"active_redeems":      active,
			"pending_submits":     pendingSubmit,
			"manual_review_count": manualReview,
		},
	}
	if accErr != nil {
		resp["fateai_error"] = accErr.Error()
	} else {
		resp["fateai"] = map[string]any{
			"user_id":               acc.UserID,
			"email":                 acc.Email,
			"balance_fen":           acc.BalanceFen,
			"balance_yuan":          fateai.FormatFenToYuan(acc.BalanceFen),
			"pricing_tier":          acc.PricingTier,
			"key_prefix":            acc.API.KeyPrefix,
			"scopes":                acc.API.Scopes,
			"rate_limit_per_min":    acc.API.RateLimitPerMin,
			"daily_spend_limit_fen": acc.API.DailySpendLimitFen,
			"spent_last_24h_fen":    acc.API.SpentLast24hFen,
			"allow_foreign_cards":   acc.API.AllowForeignCards,
			"services":              acc.Services,
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleAdminProducts(w http.ResponseWriter, r *http.Request) {
	items, err := s.svc.Store().ListCatalogItems(r.Context(), true, nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to load catalog")
		return
	}
	out := make([]map[string]any, 0, len(items))
	for _, it := range items {
		out = append(out, map[string]any{
			"dujiao_product_id":  it.ID,
			"dujiao_sku_id":      it.ID,
			"dujiao_category_id": it.CategoryID(),
			"fateai_product_id":  it.FateAIProductID,
			"fateai_type":        it.FateAIType,
			"mode":               it.Mode,
			"sku":                it.SKU,
			"name":               it.Name,
			"region":             it.Region,
			"unit_price_fen":     it.UnitPriceFen,
			"unit_price_yuan":    fateai.FormatFenToYuan(it.UnitPriceFen),
			"standard_price_fen": it.StandardPriceFen,
			"stock_status":       it.StockStatus,
			"max_qty":            it.MaxQty,
			"available":          it.Available,
			"is_active":          it.IsActive,
			"updated_at":         it.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "items": out})
}

func (s *Server) handleAdminCatalogSync(w http.ResponseWriter, r *http.Request) {
	items, err := s.svc.SyncCatalog(r.Context(), true)
	if err != nil {
		writeError(w, http.StatusBadGateway, "sync_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"count": len(items),
	})
}

func (s *Server) handleAdminListOrders(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	status := strings.TrimSpace(q.Get("status"))
	limit := parsePositiveInt(q.Get("limit"), 50)
	offset := 0
	if raw := strings.TrimSpace(q.Get("offset")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			offset = v
		}
	}
	orders, total, err := s.svc.Store().ListOrders(r.Context(), status, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to list orders")
		return
	}
	rows := make([]map[string]any, 0, len(orders))
	for i := range orders {
		o := &orders[i]
		rows = append(rows, map[string]any{
			"id":                   o.ID,
			"downstream_order_no":  o.DownstreamOrderNo,
			"fateai_order_no":      o.FateAIOrderNo,
			"fateai_product_id":    o.FateAIProductID,
			"mode":                 o.Mode,
			"quantity":             o.Quantity,
			"total_fen":            o.TotalFen,
			"total_yuan":           fateai.FormatFenToYuan(o.TotalFen),
			"status":               o.Status,
			"callback_status":      o.CallbackStatus,
			"callback_retry_count": o.CallbackRetryCount,
			"callback_last_error":  o.CallbackLastError,
			"delivered_at":         o.DeliveredAt,
			"created_at":           o.CreatedAt,
			"updated_at":           o.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"total":  total,
		"orders": rows,
	})
}

func (s *Server) handleAdminGetOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid order id")
		return
	}
	ord, err := s.svc.Store().GetOrderByID(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "order_not_found", "order not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to load order")
		return
	}
	items, err := s.svc.Store().ListOrderItems(r.Context(), ord.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to load items")
		return
	}
	redactedItems := make([]map[string]any, 0, len(items))
	for _, it := range items {
		var attempts []fateai.RedeemAttempt
		if it.AttemptsJSON != "" {
			_ = json.Unmarshal([]byte(it.AttemptsJSON), &attempts)
		}
		redactedItems = append(redactedItems, map[string]any{
			"id":                   it.ID,
			"seq":                  it.Seq,
			"item_type":            it.ItemType,
			"sku":                  it.SKU,
			"masked_card_code":     redact.MaskCardCode(it.CardCode),
			"card_status":          it.CardStatus,
			"masked_voucher_email": redact.MaskEmail(it.VoucherEmail),
			"auto_redeem":          it.AutoRedeem,
			"redeem_state":         it.RedeemState,
			"retryable":            it.RedeemRetryable,
			"upstream_order_no":    it.RedeemUpstreamOrderNo,
			"message":              it.RedeemMessage,
			"redeemed_account":     it.RedeemedAccount,
			"redeemed_at":          it.RedeemedAt,
			"submit_attempt_count": it.SubmitAttemptCount,
			"attempts":             attempts,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true,
		"order": map[string]any{
			"id":                   ord.ID,
			"downstream_order_no":  ord.DownstreamOrderNo,
			"fateai_order_no":      ord.FateAIOrderNo,
			"fateai_product_id":    ord.FateAIProductID,
			"mode":                 ord.Mode,
			"quantity":             ord.Quantity,
			"unit_price_fen":       ord.UnitPriceFen,
			"total_fen":            ord.TotalFen,
			"status":               ord.Status,
			"callback_url":         ord.CallbackURL,
			"callback_status":      ord.CallbackStatus,
			"callback_retry_count": ord.CallbackRetryCount,
			"callback_last_error":  ord.CallbackLastError,
			"portal_url":           s.svc.PortalURL(ord),
			"delivered_at":         ord.DeliveredAt,
			"created_at":           ord.CreatedAt,
			"updated_at":           ord.UpdatedAt,
		},
		"items": redactedItems,
	})
}

func (s *Server) handleAdminTriggerCallback(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid order id")
		return
	}
	if err := s.svc.TriggerOrderCallback(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "order_not_found", "order not found or has no callback_url")
			return
		}
		writeError(w, http.StatusBadGateway, "callback_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "callback sent"})
}

func (s *Server) handleAdminSubmitRedeem(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid item id")
		return
	}
	var req struct {
		Account string `json:"account"`
		Link    string `json:"link"`
		Country string `json:"country"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	item, err := s.svc.SubmitItemRedeem(r.Context(), id, req.Account, req.Link, req.Country)
	if err != nil {
		writeError(w, http.StatusBadRequest, "submit_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"item_id":          item.ID,
		"masked_card_code": redact.MaskCardCode(item.CardCode),
		"redeem_state":     item.RedeemState,
		"retryable":        item.RedeemRetryable,
	})
}

func (s *Server) handleAdminRefreshItem(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid item id")
		return
	}
	item, err := s.svc.RefreshItemRedeem(r.Context(), id, true)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "item_not_found", "item not found")
			return
		}
		writeError(w, http.StatusBadGateway, "refresh_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"item_id":          item.ID,
		"masked_card_code": redact.MaskCardCode(item.CardCode),
		"redeem_state":     item.RedeemState,
		"retryable":        item.RedeemRetryable,
		"message":          item.RedeemMessage,
	})
}
