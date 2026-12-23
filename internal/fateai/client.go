package fateai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultUserAgent   = "fateai-dujiao-bridge/1.0"
	maxRetryAfterWait  = 120 * time.Second
	maxResponseBodyLen = 4 << 20 // 4 MiB
)

// ClientOptions configures the FateAI HTTP API client.
type ClientOptions struct {
	BaseURL                string
	APIKey                 string
	HTTPClient             *http.Client
	Timeout                time.Duration
	DefaultRateLimitPerMin int
	SafetyRatio            float64
	MaxRetries             int
	Logger                 *slog.Logger
	Now                    func() time.Time
}

// Client is a server-side HTTP client for FateAI Reseller API v1.1.
// It enforces Bearer auth without Origin header, dynamic rate-limit pacing,
// 429 Retry-After global cooldown, Cloudflare HTML challenge detection,
// and strict secret redaction in logs.
type Client struct {
	baseURL     string
	apiKey      string
	httpClient  *http.Client
	maxRetries  int
	safetyRatio float64
	logger      *slog.Logger
	now         func() time.Time
	pacer       *ratePacer
}

// NewClient constructs a configured FateAI Client.
func NewClient(opts ClientOptions) *Client {
	baseURL := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if baseURL == "" {
		baseURL = "https://fate86.com/api/v1"
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: timeout}
	}
	rpm := opts.DefaultRateLimitPerMin
	if rpm <= 0 {
		rpm = 60
	}
	safety := opts.SafetyRatio
	if safety <= 0 || safety > 1 {
		safety = 0.85
	}
	maxRetries := opts.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	c := &Client{
		baseURL:     baseURL,
		apiKey:      strings.TrimSpace(opts.APIKey),
		httpClient:  httpClient,
		maxRetries:  maxRetries,
		safetyRatio: safety,
		logger:      logger,
		now:         nowFn,
		pacer:       newRatePacer(rpm, safety, nowFn),
	}
	return c
}

// SetRateLimitPerMin updates the client pacing rate dynamically (from GET /account).
func (c *Client) SetRateLimitPerMin(rpm int64) {
	if rpm > 0 {
		c.pacer.UpdateRate(int(rpm), c.safetyRatio)
	}
}

// CurrentRateLimitPerMin returns the configured effective rate limit per minute.
func (c *Client) CurrentRateLimitPerMin() int {
	return c.pacer.RatePerMin()
}

// GetAccount calls GET /account and updates the client's internal rate limit pacer.
func (c *Client) GetAccount(ctx context.Context) (*AccountResponse, error) {
	var resp AccountResponse
	if err := c.doJSON(ctx, http.MethodGet, "/account", nil, &resp, true); err != nil {
		return nil, err
	}
	if resp.API.RateLimitPerMin > 0 {
		c.SetRateLimitPerMin(resp.API.RateLimitPerMin)
	}
	return &resp, nil
}

// GetProducts calls GET /products.
func (c *Client) GetProducts(ctx context.Context) (*ProductsResponse, error) {
	var resp ProductsResponse
	if err := c.doJSON(ctx, http.MethodGet, "/products", nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CreateOrder calls POST /orders with an idempotencyKey.
// Retrying with the same idempotencyKey on 429/503/network failures is safe per FateAI spec.
func (c *Client) CreateOrder(ctx context.Context, req CreateOrderRequest) (*CreateOrderResponse, error) {
	if !IsValidIdempotencyKey(req.IdempotencyKey) {
		return nil, fmt.Errorf("invalid order idempotencyKey format")
	}
	var resp CreateOrderResponse
	if err := c.doJSON(ctx, http.MethodPost, "/orders", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListOrders calls GET /orders with optional status, limit, and beforeOrderNo cursor.
func (c *Client) ListOrders(ctx context.Context, params ListOrdersParams) (*ListOrdersResponse, error) {
	q := url.Values{}
	if strings.TrimSpace(params.Status) != "" {
		q.Set("status", strings.TrimSpace(params.Status))
	}
	if params.Limit > 0 {
		q.Set("limit", strconv.Itoa(params.Limit))
	}
	if strings.TrimSpace(params.BeforeOrderNo) != "" {
		q.Set("beforeOrderNo", strings.TrimSpace(params.BeforeOrderNo))
	}
	path := "/orders"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp ListOrdersResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetOrder calls GET /orders/{orderNo}.
func (c *Client) GetOrder(ctx context.Context, orderNo string) (*GetOrderResponse, error) {
	orderNo = strings.TrimSpace(orderNo)
	if orderNo == "" {
		return nil, fmt.Errorf("orderNo is required")
	}
	var resp GetOrderResponse
	if err := c.doJSON(ctx, http.MethodGet, "/orders/"+url.PathEscape(orderNo), nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SubmitRedeem calls POST /redeem/submit with an idempotencyKey.
func (c *Client) SubmitRedeem(ctx context.Context, req SubmitRedeemRequest) (*SubmitRedeemResponse, error) {
	if !IsValidIdempotencyKey(req.IdempotencyKey) {
		return nil, fmt.Errorf("invalid redeem idempotencyKey format")
	}
	if strings.TrimSpace(req.CardCode) == "" || strings.TrimSpace(req.Link) == "" {
		return nil, fmt.Errorf("cardCode and link are required")
	}
	var resp SubmitRedeemResponse
	if err := c.doJSON(ctx, http.MethodPost, "/redeem/submit", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetRedeem calls GET /redeem/{cardCode}.
func (c *Client) GetRedeem(ctx context.Context, cardCode string) (*GetRedeemResponse, error) {
	cardCode = strings.TrimSpace(cardCode)
	if cardCode == "" {
		return nil, fmt.Errorf("cardCode is required")
	}
	var resp GetRedeemResponse
	if err := c.doJSON(ctx, http.MethodGet, "/redeem/"+url.PathEscape(cardCode), nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListRedeem calls GET /redeem?updatedSince=...&limit=...
func (c *Client) ListRedeem(ctx context.Context, updatedSince time.Time, limit int) (*ListRedeemResponse, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 200 {
		limit = 200
	}
	q := url.Values{}
	q.Set("updatedSince", updatedSince.UTC().Format(time.RFC3339))
	q.Set("limit", strconv.Itoa(limit))
	var resp ListRedeemResponse
	if err := c.doJSON(ctx, http.MethodGet, "/redeem?"+q.Encode(), nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) doJSON(ctx context.Context, method, pathWithQuery string, body any, out any, retryable bool) error {
	var bodyBytes []byte
	if body != nil {
		var err error
		bodyBytes, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal fateai request: %w", err)
		}
	}

	// Sanitize path for logs so cardCode in /redeem/{cardCode} is never logged raw.
	logPath := sanitizeLogPath(pathWithQuery)
	fullURL := c.baseURL + pathWithQuery

	maxAttempts := 1
	if retryable {
		maxAttempts += c.maxRetries
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := c.pacer.Wait(ctx); err != nil {
			return err
		}

		var reader io.Reader
		if bodyBytes != nil {
			reader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(ctx, method, fullURL, reader)
		if err != nil {
			return fmt.Errorf("build fateai request: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUserAgent)
		// Explicitly guarantee no Origin header is ever sent (prevents 403 browser_not_allowed).
		req.Header.Del("Origin")
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("fateai transport error on %s %s: %w", method, logPath, err)
			if attempt < maxAttempts && !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				backoff := time.Duration(attempt) * time.Second
				c.logger.Warn("fateai_request_transport_retry",
					"method", method, "path", logPath, "attempt", attempt, "wait_ms", backoff.Milliseconds())
				if waitErr := sleepContext(ctx, backoff); waitErr != nil {
					return lastErr
				}
				continue
			}
			return lastErr
		}

		rawBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyLen))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = fmt.Errorf("read fateai response: %w", readErr)
			if attempt < maxAttempts {
				if waitErr := sleepContext(ctx, time.Duration(attempt)*time.Second); waitErr != nil {
					return lastErr
				}
				continue
			}
			return lastErr
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if isCloudflareHTML(resp, rawBody) {
				cfErr := &APIError{
					StatusCode:        resp.StatusCode,
					CFRay:             resp.Header.Get("CF-Ray"),
					CloudflareBlocked: true,
				}
				c.logger.Error("fateai_cloudflare_blocked",
					"method", method, "path", logPath,
					"status", resp.StatusCode, "cf_ray", cfErr.CFRay,
					"time_utc", c.now().UTC().Format(time.RFC3339))
				return cfErr
			}
			if out != nil && len(rawBody) > 0 {
				if err := json.Unmarshal(rawBody, out); err != nil {
					return fmt.Errorf("decode fateai response (%s %s): %w", method, logPath, err)
				}
			}
			return nil
		}

		apiErr := parseAPIError(resp, rawBody)
		if apiErr.CloudflareBlocked {
			// FateAI anti-ban rule: NEVER retry Cloudflare HTML challenges/blocks.
			c.logger.Error("fateai_cloudflare_blocked",
				"method", method, "path", logPath,
				"status", apiErr.StatusCode, "cf_ray", apiErr.CFRay,
				"time_utc", c.now().UTC().Format(time.RFC3339))
			return apiErr
		}

		c.logger.Warn("fateai_api_error",
			"method", method,
			"path", logPath,
			"status", apiErr.StatusCode,
			"code", apiErr.Code,
			"request_id", apiErr.RequestID,
			"cf_ray", apiErr.CFRay,
			"retry_after", apiErr.RetryAfterSec,
			"attempt", attempt,
		)

		if apiErr.StatusCode == http.StatusTooManyRequests {
			wait := time.Duration(apiErr.RetryAfterSec) * time.Second
			if wait <= 0 {
				wait = time.Duration(attempt*5) * time.Second
			}
			if wait > maxRetryAfterWait {
				wait = maxRetryAfterWait
			}
			c.pacer.SetCooldown(wait)
			if attempt < maxAttempts {
				if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= wait {
					return apiErr
				}
				if waitErr := sleepContext(ctx, wait); waitErr != nil {
					return apiErr
				}
				continue
			}
			return apiErr
		}

		if apiErr.StatusCode == http.StatusServiceUnavailable &&
			apiErr.Code != "out_of_stock" &&
			attempt < maxAttempts {
			wait := time.Duration(attempt*2) * time.Second
			if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= wait {
				return apiErr
			}
			if waitErr := sleepContext(ctx, wait); waitErr != nil {
				return apiErr
			}
			continue
		}

		return apiErr
	}
	return lastErr
}

func parseAPIError(resp *http.Response, body []byte) *APIError {
	apiErr := &APIError{
		StatusCode: resp.StatusCode,
		RequestID:  strings.TrimSpace(resp.Header.Get("X-Request-Id")),
		CFRay:      strings.TrimSpace(resp.Header.Get("CF-Ray")),
	}
	if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
		if sec, err := strconv.Atoi(ra); err == nil && sec > 0 {
			apiErr.RetryAfterSec = sec
		}
	}
	if isCloudflareHTML(resp, body) {
		apiErr.CloudflareBlocked = true
		apiErr.Detail = "blocked by Cloudflare challenge/WAF"
		return apiErr
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, apiErr); err != nil {
			// Avoid leaking raw non-JSON body into error messages.
			apiErr.Detail = http.StatusText(resp.StatusCode)
		}
	}
	if apiErr.Detail == "" {
		apiErr.Detail = http.StatusText(resp.StatusCode)
	}
	return apiErr
}

func isCloudflareHTML(resp *http.Response, body []byte) bool {
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/json") {
		return false
	}
	if strings.TrimSpace(resp.Header.Get("cf-mitigated")) != "" {
		return true
	}
	if !strings.Contains(ct, "text/html") && !bytes.Contains(bytes.ToLower(body), []byte("<html")) {
		return false
	}
	lower := strings.ToLower(string(body))
	return strings.Contains(lower, "cloudflare") ||
		strings.Contains(lower, "just a moment") ||
		strings.Contains(lower, "attention required") ||
		strings.Contains(lower, "cf-browser-verification") ||
		strings.TrimSpace(resp.Header.Get("CF-Ray")) != ""
}

func sanitizeLogPath(pathWithQuery string) string {
	pathOnly := pathWithQuery
	if idx := strings.IndexByte(pathWithQuery, '?'); idx >= 0 {
		pathOnly = pathWithQuery[:idx]
	}
	// Redact card code in GET /redeem/{cardCode}
	if strings.HasPrefix(pathOnly, "/redeem/") && pathOnly != "/redeem/submit" {
		return "/redeem/[masked-card]"
	}
	return pathOnly
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ratePacer implements a thread-safe token bucket with global 429 cooldown support.
type ratePacer struct {
	mu            sync.Mutex
	ratePerMin    int
	burst         float64
	tokens        float64
	refillPerSec  float64
	lastRefill    time.Time
	cooldownUntil time.Time
	now           func() time.Time
}

func newRatePacer(rpm int, safetyRatio float64, now func() time.Time) *ratePacer {
	p := &ratePacer{now: now}
	p.UpdateRate(rpm, safetyRatio)
	return p
}

func (p *ratePacer) UpdateRate(rpm int, safetyRatio float64) {
	if rpm <= 0 {
		rpm = 60
	}
	if safetyRatio <= 0 || safetyRatio > 1 {
		safetyRatio = 0.85
	}
	effective := int(math.Floor(float64(rpm) * safetyRatio))
	if effective < 1 {
		effective = 1
	}
	burst := math.Min(float64(effective), 5)
	if burst < 1 {
		burst = 1
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.ratePerMin = effective
	p.refillPerSec = float64(effective) / 60.0
	p.burst = burst
	if p.lastRefill.IsZero() {
		p.tokens = burst
		p.lastRefill = p.now()
	} else if p.tokens > burst {
		p.tokens = burst
	}
}

func (p *ratePacer) RatePerMin() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ratePerMin
}

func (p *ratePacer) SetCooldown(d time.Duration) {
	if d <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	until := p.now().Add(d)
	if until.After(p.cooldownUntil) {
		p.cooldownUntil = until
	}
}

func (p *ratePacer) Wait(ctx context.Context) error {
	for {
		p.mu.Lock()
		now := p.now()
		if now.Before(p.cooldownUntil) {
			wait := p.cooldownUntil.Sub(now)
			p.mu.Unlock()
			if err := sleepContext(ctx, wait); err != nil {
				return err
			}
			continue
		}

		if p.lastRefill.IsZero() {
			p.lastRefill = now
		}
		elapsed := now.Sub(p.lastRefill).Seconds()
		if elapsed > 0 {
			p.tokens += elapsed * p.refillPerSec
			if p.tokens > p.burst {
				p.tokens = p.burst
			}
			p.lastRefill = now
		}
		if p.tokens >= 1.0 {
			p.tokens -= 1.0
			p.mu.Unlock()
			return nil
		}
		need := (1.0 - p.tokens) / p.refillPerSec
		wait := time.Duration(need * float64(time.Second))
		if wait < 10*time.Millisecond {
			wait = 10 * time.Millisecond
		}
		p.mu.Unlock()

		if err := sleepContext(ctx, wait); err != nil {
			return err
		}
	}
}
