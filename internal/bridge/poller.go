package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/redact"
	"github.com/wxlbd/faka/internal/store"
)

const (
	syncKeyRedeemCursor = "redeem_cursor_since"
	maxCursorLookback   = 6*24*time.Hour + 23*time.Hour // Stay safely within FateAI's 7-day limit
)

var callbackRetryDelays = []time.Duration{
	5 * time.Second,
	30 * time.Second,
	60 * time.Second,
	120 * time.Second,
	300 * time.Second,
}

const maxCallbackAttempts = 6

func (s *Service) signalSubmitWorker() {
	select {
	case s.submitWake <- struct{}{}:
	default:
	}
}

func (s *Service) signalCallbackWorker() {
	select {
	case s.callbackWake <- struct{}{}:
	default:
	}
}

// RunBackgroundWorkers starts all durable background pumps (pending redeem submits,
// incremental FateAI redeem polling, slow manual_review refresh, and Dujiao-Next callbacks)
// until ctx is canceled.
func (s *Service) RunBackgroundWorkers(ctx context.Context) {
	// Warm dynamic rate limit from FateAI GET /account once on startup (best effort).
	go func() {
		warmCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if acc, err := s.fateai.GetAccount(warmCtx); err == nil {
			s.logger.Info("fateai_account_initialized",
				"user_id", acc.UserID,
				"pricing_tier", acc.PricingTier,
				"balance_fen", acc.BalanceFen,
				"rate_limit_per_min", acc.API.RateLimitPerMin,
				"effective_rate_per_min", s.fateai.CurrentRateLimitPerMin(),
			)
		} else {
			s.logger.Warn("fateai_startup_account_check_failed", "error", err)
		}
	}()

	submitTicker := time.NewTicker(time.Duration(s.cfg.Poller.PendingSubmitIntervalSeconds) * time.Second)
	pollTicker := time.NewTicker(time.Duration(s.cfg.Poller.IntervalSeconds) * time.Second)
	manualTicker := time.NewTicker(time.Duration(s.cfg.Poller.ManualReviewRefreshSeconds) * time.Second)
	callbackTicker := time.NewTicker(time.Duration(s.cfg.Poller.CallbackRetryIntervalSeconds) * time.Second)

	defer submitTicker.Stop()
	defer pollTicker.Stop()
	defer manualTicker.Stop()
	defer callbackTicker.Stop()

	// Run immediate recovery pass on startup for crash safety.
	s.ProcessPendingSubmits(ctx)
	s.ProcessDueCallbacks(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.submitWake:
			s.ProcessPendingSubmits(ctx)
		case <-submitTicker.C:
			s.ProcessPendingSubmits(ctx)
		case <-s.callbackWake:
			s.ProcessDueCallbacks(ctx)
		case <-callbackTicker.C:
			s.ProcessDueCallbacks(ctx)
		case <-pollTicker.C:
			s.PollIncrementalRedeems(ctx)
		case <-manualTicker.C:
			s.RefreshManualReviewItems(ctx)
		}
	}
}

// ProcessPendingSubmits drains due pending_submit items to FateAI POST /redeem/submit.
func (s *Service) ProcessPendingSubmits(ctx context.Context) {
	items, err := s.store.ListDuePendingSubmits(ctx, s.now(), 20)
	if err != nil {
		s.logger.Warn("list_due_pending_submits_failed", "error", err)
		return
	}
	for _, it := range items {
		if ctx.Err() != nil {
			return
		}
		_, _ = s.executeSinglePendingSubmit(ctx, it.ID)
	}
}

func (s *Service) executeSinglePendingSubmit(ctx context.Context, itemID int64) (*store.OrderItem, error) {
	item, err := s.store.GetOrderItemByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if item.RedeemState != store.RedeemStatePendingSubmit || item.PendingLink == "" {
		return item, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.FateAITimeout())
	defer cancel()

	resp, err := s.fateai.SubmitRedeem(reqCtx, fateai.SubmitRedeemRequest{
		CardCode:       item.CardCode,
		Account:        item.PendingAccount,
		Link:           item.PendingLink,
		Country:        item.PendingCountry,
		IdempotencyKey: item.PendingIdempotencyKey,
	})
	if err == nil {
		updated, _, applyErr := s.store.ApplyRedeemStatus(ctx, resp.Redeem, true)
		if applyErr != nil {
			return item, applyErr
		}
		s.logger.Info("fateai_redeem_submitted",
			"item_id", updated.ID,
			"order_id", updated.OrderID,
			"masked_card", redact.MaskCardCode(updated.CardCode),
			"state", updated.RedeemState,
			"replayed", resp.Replayed,
		)
		if fateai.IsRedeemPollTerminal(updated.RedeemState) {
			s.EvaluateOrderDelivery(ctx, updated.OrderID)
		}
		return updated, nil
	}

	var apiErr *fateai.APIError
	if !errors.As(err, &apiErr) {
		// Transport/timeout error -> keep exact same PendingIdempotencyKey and retry shortly.
		next := s.now().Add(15 * time.Second)
		_ = s.store.UpdateItemSubmitRetry(ctx, item.ID, "temporary submit error, retrying", next)
		s.logger.Warn("fateai_redeem_submit_transport_retry",
			"item_id", item.ID,
			"masked_card", redact.MaskCardCode(item.CardCode),
			"error", err,
		)
		return item, err
	}

	if apiErr.CloudflareBlocked {
		// Never retry Cloudflare challenge automatically.
		updated, _ := s.store.MarkItemSubmitTerminalError(ctx, item.ID, fateai.RedeemStateFailed, true,
			fmt.Sprintf("Cloudflare blocked request (CF-Ray: %s); contact support", apiErr.CFRay))
		s.EvaluateOrderDelivery(ctx, item.OrderID)
		return updated, apiErr
	}

	switch apiErr.Code {
	// Buyer-provided input issues -> clear link and mark retryable so buyer can resubmit a new link!
	case "invalid_account", "invalid_link", "invalid_country", "kr_inquiry_link", "duplicate_expired_inquiry_id", "invalid_request":
		updated, _ := s.store.MarkItemSubmitTerminalError(ctx, item.ID, fateai.RedeemStateFailed, true, apiErr.Detail)
		s.logger.Warn("fateai_redeem_submit_input_rejected",
			"item_id", item.ID,
			"masked_card", redact.MaskCardCode(item.CardCode),
			"code", apiErr.Code,
		)
		s.EvaluateOrderDelivery(ctx, item.OrderID)
		return updated, apiErr

	// Card already in another state on FateAI -> pull authoritative single-card state immediately!
	case "card_locked", "card_redeemed", "card_manual_review", "card_voided", "card_expired", "card_unavailable":
		s.logger.Info("fateai_redeem_submit_conflict_syncing_card",
			"item_id", item.ID,
			"masked_card", redact.MaskCardCode(item.CardCode),
			"code", apiErr.Code,
		)
		if getResp, getErr := s.fateai.GetRedeem(reqCtx, item.CardCode); getErr == nil {
			updated, _, applyErr := s.store.ApplyRedeemStatus(ctx, getResp.Redeem, true)
			if applyErr == nil {
				s.EvaluateOrderDelivery(ctx, updated.OrderID)
				return updated, nil
			}
		}
		updated, _ := s.store.MarkItemSubmitTerminalError(ctx, item.ID, fateai.RedeemStateFailed, false, apiErr.Detail)
		s.EvaluateOrderDelivery(ctx, item.OrderID)
		return updated, apiErr

	// Transient rate limit / pause / service unavailable -> keep exact same PendingIdempotencyKey!
	case "rate_limited", "too_many_misses", "api_paused", "api_unavailable", "redeem_unavailable", "out_of_stock":
		wait := 30 * time.Second
		if apiErr.RetryAfterSec > 0 {
			wait = time.Duration(apiErr.RetryAfterSec) * time.Second
		}
		_ = s.store.UpdateItemSubmitRetry(ctx, item.ID, apiErr.Detail, s.now().Add(wait))
		return item, apiErr

	default:
		if apiErr.StatusCode >= 500 {
			_ = s.store.UpdateItemSubmitRetry(ctx, item.ID, apiErr.Detail, s.now().Add(30*time.Second))
			return item, apiErr
		}
		updated, _ := s.store.MarkItemSubmitTerminalError(ctx, item.ID, fateai.RedeemStateFailed, false, apiErr.Detail)
		s.EvaluateOrderDelivery(ctx, item.OrderID)
		return updated, apiErr
	}
}

// PollIncrementalRedeems runs one incremental poll cycle via GET /redeem?updatedSince=...
// strictly adhering to FateAI's cursor, dedupe, 7-day lookback, limit-escalation, and single-card fallback rules.
func (s *Service) PollIncrementalRedeems(ctx context.Context) {
	activeItems, err := s.store.ListActiveRedeemItems(ctx, 200)
	if err != nil {
		s.logger.Warn("list_active_redeem_items_failed", "error", err)
		return
	}
	if len(activeItems) == 0 {
		return
	}

	now := s.now().UTC()
	since := now.Add(-10 * time.Minute)
	if rawCursor, err := s.store.GetSyncState(ctx, syncKeyRedeemCursor); err == nil && rawCursor != "" {
		if parsed, parseErr := time.Parse(time.RFC3339Nano, rawCursor); parseErr == nil {
			since = parsed.UTC()
		} else if parsed, parseErr := time.Parse(time.RFC3339, rawCursor); parseErr == nil {
			since = parsed.UTC()
		}
	}
	// Never query older than 7 days (prevents 422 since_too_old).
	minAllowed := now.Add(-maxCursorLookback)
	if since.Before(minAllowed) {
		since = minAllowed
	}

	limit := s.cfg.Poller.BatchLimit
	prevSinceStr := since.Format(time.RFC3339)

	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.FateAITimeout())
	resp, err := s.fateai.ListRedeem(reqCtx, since, limit)
	cancel()
	if err != nil {
		s.logger.Warn("fateai_incremental_poll_failed", "error", err)
		return
	}

	// If page is full and cursor did not advance, escalate limit up to 200 per FateAI docs.
	stalledFullPage := false
	if len(resp.Items) >= limit && resp.NextSince == prevSinceStr {
		if limit < 200 {
			reqCtx2, cancel2 := context.WithTimeout(ctx, s.cfg.FateAITimeout())
			resp2, err2 := s.fateai.ListRedeem(reqCtx2, since, 200)
			cancel2()
			if err2 == nil {
				resp = resp2
				limit = 200
			}
		}
		if len(resp.Items) >= limit && resp.NextSince == prevSinceStr {
			stalledFullPage = true
		}
	}

	updatedCards := make(map[string]struct{}, len(resp.Items))
	for _, st := range resp.Items {
		updatedCards[st.CardCode] = struct{}{}
		item, changed, applyErr := s.store.ApplyRedeemStatus(ctx, st, false)
		if errors.Is(applyErr, store.ErrNotFound) {
			// Card from another source (e.g. FateAI web UI), safely ignore.
			continue
		}
		if applyErr != nil {
			s.logger.Warn("apply_redeem_status_failed",
				"masked_card", redact.MaskCardCode(st.CardCode), "error", applyErr)
			continue
		}
		if changed {
			s.logger.Info("fateai_redeem_state_updated",
				"item_id", item.ID,
				"order_id", item.OrderID,
				"masked_card", redact.MaskCardCode(item.CardCode),
				"state", item.RedeemState,
				"retryable", item.RedeemRetryable,
			)
			s.EvaluateOrderDelivery(ctx, item.OrderID)
		}
	}

	if resp.NextSince != "" {
		_ = s.store.SetSyncState(ctx, syncKeyRedeemCursor, resp.NextSince)
	}

	// Single-card fallback when cursor page stalled OR an active item hasn't been polled for >60s.
	staleCutoff := now.Add(-60 * time.Second)
	for _, it := range activeItems {
		if ctx.Err() != nil {
			return
		}
		if _, seen := updatedCards[it.CardCode]; seen {
			continue
		}
		needsFallback := stalledFullPage || it.LastPolledAt == nil || it.LastPolledAt.Before(staleCutoff)
		if !needsFallback {
			continue
		}
		singleCtx, singleCancel := context.WithTimeout(ctx, s.cfg.FateAITimeout())
		singleResp, singleErr := s.fateai.GetRedeem(singleCtx, it.CardCode)
		singleCancel()
		if singleErr != nil {
			s.logger.Warn("fateai_single_card_fallback_failed",
				"item_id", it.ID,
				"masked_card", redact.MaskCardCode(it.CardCode),
				"error", singleErr,
			)
			continue
		}
		updated, changed, applyErr := s.store.ApplyRedeemStatus(ctx, singleResp.Redeem, false)
		if applyErr == nil && changed {
			s.EvaluateOrderDelivery(ctx, updated.OrderID)
		} else {
			_ = s.store.TouchItemLastPolled(ctx, it.ID, now)
		}
	}
}

// RefreshManualReviewItems slowly refreshes cards stuck in manual_review so the portal reflects final resolutions.
func (s *Service) RefreshManualReviewItems(ctx context.Context) {
	cutoff := s.now().Add(-time.Duration(s.cfg.Poller.ManualReviewRefreshSeconds) * time.Second)
	items, err := s.store.ListManualReviewItemsDue(ctx, cutoff, 20)
	if err != nil {
		return
	}
	for _, it := range items {
		if ctx.Err() != nil {
			return
		}
		_, _ = s.RefreshItemRedeem(ctx, it.ID, true)
	}
}

// ProcessDueCallbacks delivers signed Dujiao-Next upstream callbacks for ready orders.
func (s *Service) ProcessDueCallbacks(ctx context.Context) {
	orders, err := s.store.ListDueCallbacks(ctx, s.now(), 50)
	if err != nil {
		s.logger.Warn("list_due_callbacks_failed", "error", err)
		return
	}
	for _, ord := range orders {
		if ctx.Err() != nil {
			return
		}
		s.deliverOrderCallback(ctx, &ord)
	}
}

// TriggerOrderCallback forces an immediate callback attempt for an order (used by admin API).
func (s *Service) TriggerOrderCallback(ctx context.Context, orderID int64) error {
	ord, err := s.store.GetOrderByID(ctx, orderID)
	if err != nil {
		return err
	}
	if ord.CallbackURL == "" {
		return fmt.Errorf("order has no callback_url")
	}
	if err := s.store.ForceEnqueueCallback(ctx, orderID); err != nil {
		return err
	}
	ord, err = s.store.GetOrderByID(ctx, orderID)
	if err != nil {
		return err
	}
	return s.deliverOrderCallback(ctx, ord)
}

func (s *Service) deliverOrderCallback(ctx context.Context, ord *store.Order) error {
	if ord.CallbackURL == "" {
		return nil
	}

	now := s.now().UTC()
	var fulfillment *UpstreamFulfillment
	if ord.Status == store.OrderStatusCompleted && ord.FulfillmentPayload != "" {
		var data map[string]any
		if ord.FulfillmentDataJSON != "" {
			_ = json.Unmarshal([]byte(ord.FulfillmentDataJSON), &data)
		}
		fulfillType := "auto"
		if ord.Mode == store.CatalogModeAutoRedeem {
			fulfillType = "manual"
		}
		fulfillment = &UpstreamFulfillment{
			Type:         fulfillType,
			Status:       "delivered",
			Payload:      ord.FulfillmentPayload,
			DeliveryData: data,
			DeliveredAt:  ord.DeliveredAt,
		}
	}

	event := "order.status_changed"
	if ord.Status == store.OrderStatusCompleted {
		event = "order.fulfilled"
	}

	payload := CallbackPayload{
		Event:             event,
		OrderID:           ord.ID,
		OrderNo:           ord.FateAIOrderNo,
		DownstreamOrderNo: ord.DownstreamOrderNo,
		Status:            ord.Status,
		Fulfillment:       fulfillment,
		Timestamp:         now.Unix(),
	}

	cbCtx, cancel := context.WithTimeout(ctx, s.cfg.CallbackTimeout())
	err := s.callbacks.Send(cbCtx, ord.CallbackURL, payload)
	cancel()

	if err == nil {
		_ = s.store.UpdateOrderCallbackState(ctx, ord.ID, store.CallbackStatusSent, ord.CallbackRetryCount, nil, "")
		s.logger.Info("dujiao_callback_sent",
			"order_id", ord.ID,
			"downstream_order_no", ord.DownstreamOrderNo,
			"status", ord.Status,
		)
		return nil
	}

	retries := ord.CallbackRetryCount + 1
	if retries >= maxCallbackAttempts {
		_ = s.store.UpdateOrderCallbackState(ctx, ord.ID, store.CallbackStatusFailed, retries, nil, err.Error())
		s.logger.Error("dujiao_callback_exhausted",
			"order_id", ord.ID,
			"downstream_order_no", ord.DownstreamOrderNo,
			"retries", retries,
			"error", err,
		)
		return err
	}

	delayIdx := retries - 1
	if delayIdx >= len(callbackRetryDelays) {
		delayIdx = len(callbackRetryDelays) - 1
	}
	next := now.Add(callbackRetryDelays[delayIdx])
	_ = s.store.UpdateOrderCallbackState(ctx, ord.ID, store.CallbackStatusPending, retries, &next, err.Error())
	s.logger.Warn("dujiao_callback_retry_scheduled",
		"order_id", ord.ID,
		"downstream_order_no", ord.DownstreamOrderNo,
		"retries", retries,
		"next_retry_at", next.Format(time.RFC3339),
		"error", err,
	)
	return err
}
