package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/signer"
)

// UpstreamFulfillment matches Dujiao-Next fulfillment JSON structure in callbacks and GetOrder.
type UpstreamFulfillment struct {
	Type         string         `json:"type"`
	Status       string         `json:"status"`
	Payload      string         `json:"payload"`
	DeliveryData map[string]any `json:"delivery_data"`
	DeliveredAt  *time.Time     `json:"delivered_at,omitempty"`
}

// CallbackPayload matches Dujiao-Next POST /api/v1/upstream/callback body.
type CallbackPayload struct {
	Event             string               `json:"event"`
	OrderID           int64                `json:"order_id"`
	OrderNo           string               `json:"order_no"`
	DownstreamOrderNo string               `json:"downstream_order_no"`
	Status            string               `json:"status"`
	Fulfillment       *UpstreamFulfillment `json:"fulfillment,omitempty"`
	Timestamp         int64                `json:"timestamp"`
}

// CallbackDeliverer signs and sends Dujiao-Next upstream callback webhooks.
type CallbackDeliverer struct {
	apiKey     string
	apiSecret  string
	httpClient *http.Client
}

func NewCallbackDeliverer(apiKey, apiSecret string, timeout time.Duration, httpClient *http.Client) *CallbackDeliverer {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: timeout}
	}
	return &CallbackDeliverer{
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		httpClient: httpClient,
	}
}

// Send posts a Dujiao-Next signed callback payload and verifies HTTP 200 + {"ok": true}.
func (d *CallbackDeliverer) Send(ctx context.Context, callbackURL string, payload CallbackPayload) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal callback payload: %w", err)
	}
	// Dujiao-Next strictly verifies signatures against "/api/v1/upstream/callback".
	sig := signer.Sign(d.apiSecret, http.MethodPost, signer.CallbackSignPath, payload.Timestamp, body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build callback request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(signer.HeaderAPIKey, d.apiKey)
	req.Header.Set(signer.HeaderTimestamp, fmt.Sprintf("%d", payload.Timestamp))
	req.Header.Set(signer.HeaderSignature, sig)

	resp, err := d.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send callback: %w", err)
	}
	defer resp.Body.Close()

	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if readErr != nil {
		return fmt.Errorf("read callback response: %w", readErr)
	}
	if resp.StatusCode == http.StatusOK {
		var res struct {
			OK      bool   `json:"ok"`
			Message string `json:"message"`
		}
		if json.Unmarshal(respBody, &res) == nil && res.OK {
			return nil
		}
	}
	return fmt.Errorf("callback returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
}

// ValidateCallbackURL validates a callback URL, optionally blocking localhost/private IPs.
func ValidateCallbackURL(rawURL string, allowPrivate bool) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid callback_url format")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("callback_url must use http or https")
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return fmt.Errorf("callback_url must include a host")
	}
	if allowPrivate {
		return nil
	}
	if host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "0.0.0.0" {
		return fmt.Errorf("callback_url must not point to localhost")
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
			return fmt.Errorf("callback_url must not point to a private network")
		}
	}
	return nil
}
