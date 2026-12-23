package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/store"
)

type portalAuthRequest struct {
	Token    string `json:"token"`
	OrderNo  string `json:"order_no"`
	CardCode string `json:"card_code"`
}

type portalRefreshRequest struct {
	portalAuthRequest
	ItemID int64 `json:"item_id"`
}

type portalSubmitRequest struct {
	portalAuthRequest
	ItemID  int64  `json:"item_id"`
	Account string `json:"account"`
	Link    string `json:"link"`
	Country string `json:"country"`
}

type portalItemView struct {
	ID              int64                  `json:"id"`
	Seq             int64                  `json:"seq"`
	ItemType        string                 `json:"item_type"`
	SKU             string                 `json:"sku"`
	Region          string                 `json:"region"`
	CardCode        string                 `json:"card_code,omitempty"`
	CardStatus      string                 `json:"card_status,omitempty"`
	ExpiresAt       *time.Time             `json:"expires_at,omitempty"`
	RedeemState     string                 `json:"redeem_state"`
	Retryable       bool                   `json:"retryable"`
	CanSubmit       bool                   `json:"can_submit"`
	Message         string                 `json:"message,omitempty"`
	RedeemedAccount string                 `json:"redeemed_account,omitempty"`
	RedeemedAt      *time.Time             `json:"redeemed_at,omitempty"`
	UpstreamOrderNo string                 `json:"upstream_order_no,omitempty"`
	Attempts        []fateai.RedeemAttempt `json:"attempts"`
}

func (s *Server) handlePortalPage(w http.ResponseWriter, r *http.Request) {
	data, err := portalAssets.ReadFile("portal_assets/index.html")
	if err != nil {
		http.Error(w, "portal unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handlePortalLookup(w http.ResponseWriter, r *http.Request) {
	var req portalAuthRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求参数格式错误")
		return
	}
	ord, items, err := s.authorizePortalOrder(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusNotFound, "order_not_found", "未找到匹配的订单或卡密，请检查链接或订单号与卡密")
		return
	}
	writeJSON(w, http.StatusOK, s.buildPortalOrderResponse(ord, items))
}

func (s *Server) handlePortalRefresh(w http.ResponseWriter, r *http.Request) {
	var req portalRefreshRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求参数格式错误")
		return
	}
	ord, items, err := s.authorizePortalOrder(r.Context(), req.portalAuthRequest)
	if err != nil {
		writeError(w, http.StatusNotFound, "order_not_found", "未找到匹配的订单")
		return
	}
	targetID := req.ItemID
	if targetID == 0 && len(items) == 1 {
		targetID = items[0].ID
	}
	if !containsItemID(items, targetID) {
		writeError(w, http.StatusNotFound, "item_not_found", "未找到对应卡密项")
		return
	}

	if _, err := s.svc.RefreshItemRedeem(r.Context(), targetID, false); err != nil {
		writeError(w, http.StatusBadGateway, "refresh_failed", "暂无法同步上游状态，请稍后再试")
		return
	}

	// Reload order items after refresh
	refreshedItems, err := s.svc.Store().ListOrderItems(r.Context(), ord.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "读取订单失败")
		return
	}
	if len(items) == 1 && req.Token == "" {
		// If authenticated by (order_no, card_code), only expose that specific card item.
		refreshedItems = filterItemByID(refreshedItems, targetID)
	}
	writeJSON(w, http.StatusOK, s.buildPortalOrderResponse(ord, refreshedItems))
}

func (s *Server) handlePortalSubmit(w http.ResponseWriter, r *http.Request) {
	var req portalSubmitRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求参数格式错误")
		return
	}
	ord, items, err := s.authorizePortalOrder(r.Context(), req.portalAuthRequest)
	if err != nil {
		writeError(w, http.StatusNotFound, "order_not_found", "未找到匹配的订单")
		return
	}
	targetID := req.ItemID
	if targetID == 0 && len(items) == 1 {
		targetID = items[0].ID
	}
	if !containsItemID(items, targetID) {
		writeError(w, http.StatusNotFound, "item_not_found", "未找到对应卡密项")
		return
	}

	_, submitErr := s.svc.SubmitItemRedeem(r.Context(), targetID, req.Account, req.Link, req.Country)
	if submitErr != nil {
		var apiErr *fateai.APIError
		if errors.As(submitErr, &apiErr) {
			writeError(w, http.StatusBadRequest, apiErr.Code, apiErr.Detail)
			return
		}
		writeError(w, http.StatusBadRequest, "submit_failed", submitErr.Error())
		return
	}

	refreshedItems, err := s.svc.Store().ListOrderItems(r.Context(), ord.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "读取订单失败")
		return
	}
	if req.Token == "" {
		refreshedItems = filterItemByID(refreshedItems, targetID)
	}
	writeJSON(w, http.StatusOK, s.buildPortalOrderResponse(ord, refreshedItems))
}

func (s *Server) authorizePortalOrder(ctx context.Context, auth portalAuthRequest) (*store.Order, []store.OrderItem, error) {
	if token := strings.TrimSpace(auth.Token); token != "" {
		ord, err := s.svc.Store().GetOrderByPortalToken(ctx, token)
		if err != nil {
			return nil, nil, err
		}
		items, err := s.svc.Store().ListOrderItems(ctx, ord.ID)
		if err != nil {
			return nil, nil, err
		}
		return ord, items, nil
	}
	orderNo := strings.TrimSpace(auth.OrderNo)
	cardCode := strings.TrimSpace(auth.CardCode)
	if orderNo == "" || cardCode == "" {
		return nil, nil, store.ErrNotFound
	}
	item, ord, err := s.svc.Store().GetOrderItemByOrderNoAndCardCode(ctx, orderNo, cardCode)
	if err != nil {
		return nil, nil, err
	}
	return ord, []store.OrderItem{*item}, nil
}

func (s *Server) buildPortalOrderResponse(ord *store.Order, items []store.OrderItem) map[string]any {
	views := make([]portalItemView, 0, len(items))
	for _, it := range items {
		if it.ItemType != fateai.ItemTypeRedeemCard {
			continue
		}
		var attempts []fateai.RedeemAttempt
		if it.AttemptsJSON != "" {
			_ = json.Unmarshal([]byte(it.AttemptsJSON), &attempts)
		}
		if attempts == nil {
			attempts = []fateai.RedeemAttempt{}
		}
		region := fateai.DetectCardRegion(it.CardCode)
		if region == "" {
			region = fateai.RegionUS
		}
		canSubmit := it.RedeemState == fateai.RedeemStateIdle ||
			((it.RedeemState == fateai.RedeemStateFailed || it.RedeemState == fateai.RedeemStateRejected) && it.RedeemRetryable)
		views = append(views, portalItemView{
			ID:              it.ID,
			Seq:             it.Seq,
			ItemType:        it.ItemType,
			SKU:             it.SKU,
			Region:          region,
			CardCode:        it.CardCode,
			CardStatus:      it.CardStatus,
			ExpiresAt:       it.ExpiresAt,
			RedeemState:     it.RedeemState,
			Retryable:       it.RedeemRetryable,
			CanSubmit:       canSubmit,
			Message:         it.RedeemMessage,
			RedeemedAccount: it.RedeemedAccount,
			RedeemedAt:      it.RedeemedAt,
			UpstreamOrderNo: it.RedeemUpstreamOrderNo,
			Attempts:        attempts,
		})
	}
	return map[string]any{
		"ok":                  true,
		"site_name":           s.cfg.Server.SiteName,
		"downstream_order_no": ord.DownstreamOrderNo,
		"mode":                ord.Mode,
		"order_status":        ord.Status,
		"created_at":          ord.CreatedAt,
		"valid_countries":     fateai.ValidKRCountries,
		"items":               views,
	}
}

func containsItemID(items []store.OrderItem, id int64) bool {
	for _, it := range items {
		if it.ID == id {
			return true
		}
	}
	return false
}

func filterItemByID(items []store.OrderItem, id int64) []store.OrderItem {
	for _, it := range items {
		if it.ID == id {
			return []store.OrderItem{it}
		}
	}
	return nil
}
