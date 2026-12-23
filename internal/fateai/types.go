package fateai

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	ProductTypeKYCCard        = "kyc_card"
	ProductTypeAccountVoucher = "account_voucher"

	ItemTypeRedeemCard     = "redeem_card"
	ItemTypeAccountVoucher = "account_voucher"

	RedeemStateIdle         = "idle"
	RedeemStateQueued       = "queued"
	RedeemStateProcessing   = "processing"
	RedeemStateSucceeded    = "succeeded"
	RedeemStateFailed       = "failed"
	RedeemStateRejected     = "rejected"
	RedeemStateManualReview = "manual_review"
	RedeemStateVoided       = "voided"

	RegionUS = "us"
	RegionKR = "kr"
)

// ValidKRCountries lists the 23 exit IP regions supported by FateAI for Korean KYC cards.
var ValidKRCountries = []string{
	"AU", "BR", "CA", "DE", "ES", "FR", "GB", "ID", "IN", "IR",
	"IT", "JP", "KR", "MX", "MY", "NL", "PH", "PY", "SG", "TH",
	"TR", "US", "VN",
}

var validKRCountrySet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(ValidKRCountries))
	for _, c := range ValidKRCountries {
		m[c] = struct{}{}
	}
	return m
}()

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)

// IsValidKRCountry checks if country is one of FateAI's 23 supported exit regions.
func IsValidKRCountry(country string) bool {
	_, ok := validKRCountrySet[strings.ToUpper(strings.TrimSpace(country))]
	return ok
}

// IsValidIdempotencyKey verifies that key matches FateAI's ^[A-Za-z0-9_-]{8,64}$ rule.
func IsValidIdempotencyKey(key string) bool {
	return idempotencyKeyPattern.MatchString(key)
}

// DetectCardRegion infers card region ("us" or "kr") from card code prefix.
// US cards: PER- / POR-; KR cards: KRP- / KRO-.
func DetectCardRegion(cardCode string) string {
	upper := strings.ToUpper(strings.TrimSpace(cardCode))
	switch {
	case strings.HasPrefix(upper, "KRP-"), strings.HasPrefix(upper, "KRO-"):
		return RegionKR
	case strings.HasPrefix(upper, "PER-"), strings.HasPrefix(upper, "POR-"):
		return RegionUS
	default:
		return ""
	}
}

// IsRedeemPollTerminal returns true when short-cycle polling for a redeem attempt should stop.
func IsRedeemPollTerminal(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case RedeemStateSucceeded, RedeemStateFailed, RedeemStateRejected, RedeemStateManualReview, RedeemStateVoided:
		return true
	default:
		return false
	}
}

// IsRedeemHardTerminal returns true when a card will not transition further on its own.
func IsRedeemHardTerminal(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case RedeemStateSucceeded, RedeemStateVoided:
		return true
	default:
		return false
	}
}

// FormatFenToYuan formats an integer fen amount (e.g. 8000) to fixed-2-decimal yuan ("80.00").
func FormatFenToYuan(fen int64) string {
	neg := fen < 0
	if neg {
		fen = -fen
	}
	yuan := fen / 100
	rem := fen % 100
	if neg {
		return fmt.Sprintf("-%d.%02d", yuan, rem)
	}
	return fmt.Sprintf("%d.%02d", yuan, rem)
}

// AccountResponse matches GET /account.
type AccountResponse struct {
	UserID      int64           `json:"userId"`
	Email       string          `json:"email"`
	BalanceFen  int64           `json:"balanceFen"`
	PricingTier string          `json:"pricingTier"`
	API         AccountAPIInfo  `json:"api"`
	Services    AccountServices `json:"services"`
}

type AccountAPIInfo struct {
	KeyPrefix          string   `json:"keyPrefix"`
	Scopes             []string `json:"scopes"`
	RateLimitPerMin    int64    `json:"rateLimitPerMin"`
	DailySpendLimitFen *int64   `json:"dailySpendLimitFen"`
	SpentLast24hFen    int64    `json:"spentLast24hFen"`
	AllowForeignCards  bool     `json:"allowForeignCards"`
}

type AccountServices struct {
	Shop   bool `json:"shop"`
	Wallet bool `json:"wallet"`
	Redeem bool `json:"redeem"`
}

// ProductsResponse matches GET /products.
type ProductsResponse struct {
	PricingTier string    `json:"pricingTier"`
	Products    []Product `json:"products"`
}

type Product struct {
	ProductID        string `json:"productId"`
	Type             string `json:"type"`
	SKU              string `json:"sku"`
	Name             string `json:"name"`
	UnitPriceFen     int64  `json:"unitPriceFen"`
	StandardPriceFen int64  `json:"standardPriceFen"`
	PriceTier        string `json:"priceTier"`
	StockStatus      string `json:"stockStatus"`
	MaxQty           int64  `json:"maxQty"`
	Available        bool   `json:"available"`
}

// CreateOrderRequest matches POST /orders request body.
type CreateOrderRequest struct {
	ProductID            string `json:"productId"`
	Quantity             int64  `json:"quantity"`
	ExpectedUnitPriceFen int64  `json:"expectedUnitPriceFen"`
	IdempotencyKey       string `json:"idempotencyKey"`
}

// CreateOrderResponse matches POST /orders response (201 or 200 replayed).
type CreateOrderResponse struct {
	Order    Order       `json:"order"`
	Wallet   WalletState `json:"wallet"`
	Replayed bool        `json:"replayed"`
}

type WalletState struct {
	BalanceFen int64 `json:"balanceFen"`
}

type Order struct {
	OrderNo      string      `json:"orderNo"`
	Source       string      `json:"source"`
	Status       string      `json:"status"`
	ProductID    string      `json:"productId"`
	Type         string      `json:"type"`
	SKU          string      `json:"sku"`
	Quantity     int64       `json:"quantity"`
	UnitPriceFen int64       `json:"unitPriceFen"`
	TotalFen     int64       `json:"totalFen"`
	CreatedAt    string      `json:"createdAt"`
	FulfilledAt  *string     `json:"fulfilledAt"`
	RefundedAt   *string     `json:"refundedAt"`
	Items        []OrderItem `json:"items"`
}

// OrderItem represents either a redeem_card or account_voucher delivery item.
type OrderItem struct {
	Seq            int64   `json:"seq"`
	Type           string  `json:"type"`
	CardCode       string  `json:"cardCode,omitempty"`
	MaskedCardCode string  `json:"maskedCardCode,omitempty"`
	CardStatus     string  `json:"cardStatus,omitempty"`
	ExpiresAt      *string `json:"expiresAt,omitempty"`
	MaskedVoucher  string  `json:"maskedVoucher,omitempty"`
	Raw            string  `json:"raw,omitempty"`
	Email          string  `json:"email,omitempty"`
	Password       string  `json:"password,omitempty"`
	Region         string  `json:"region,omitempty"`
	Instructions   string  `json:"instructions,omitempty"`
}

// ListOrdersParams holds query options for GET /orders.
type ListOrdersParams struct {
	Status        string
	Limit         int
	BeforeOrderNo string
}

// ListOrdersResponse matches GET /orders.
type ListOrdersResponse struct {
	Items             []Order `json:"items"`
	NextBeforeOrderNo *string `json:"nextBeforeOrderNo"`
}

// GetOrderResponse matches GET /orders/{orderNo}.
type GetOrderResponse struct {
	Order Order `json:"order"`
}

// SubmitRedeemRequest matches POST /redeem/submit request body.
type SubmitRedeemRequest struct {
	CardCode       string `json:"cardCode"`
	Account        string `json:"account,omitempty"`
	Link           string `json:"link"`
	Country        string `json:"country,omitempty"`
	IdempotencyKey string `json:"idempotencyKey"`
}

// SubmitRedeemResponse matches POST /redeem/submit response (201 or 200 replayed).
type SubmitRedeemResponse struct {
	Redeem   RedeemStatus `json:"redeem"`
	Replayed bool         `json:"replayed"`
}

// GetRedeemResponse matches GET /redeem/{cardCode}.
type GetRedeemResponse struct {
	Redeem RedeemStatus `json:"redeem"`
}

// ListRedeemResponse matches GET /redeem?updatedSince=...&limit=...
type ListRedeemResponse struct {
	Items     []RedeemStatus `json:"items"`
	NextSince string         `json:"nextSince"`
}

type RedeemStatus struct {
	CardCode        string          `json:"cardCode"`
	SKU             string          `json:"sku"`
	CardStatus      string          `json:"cardStatus"`
	Expired         bool            `json:"expired"`
	ExpiresAt       *string         `json:"expiresAt"`
	State           string          `json:"state"`
	Retryable       bool            `json:"retryable"`
	UpstreamOrderNo *string         `json:"upstreamOrderNo"`
	Message         *string         `json:"message"`
	RedeemedAccount *string         `json:"redeemedAccount"`
	RedeemedAt      *string         `json:"redeemedAt"`
	UpdatedAt       string          `json:"updatedAt"`
	Attempts        []RedeemAttempt `json:"attempts"`
}

type RedeemAttempt struct {
	AttemptID  int64   `json:"attemptId"`
	Account    string  `json:"account"`
	MaskedLink string  `json:"maskedLink"`
	Phase      string  `json:"phase"`
	Outcome    *string `json:"outcome"`
	Message    *string `json:"message"`
	OrderNo    *string `json:"orderNo"`
	CreatedAt  string  `json:"createdAt"`
	AcceptedAt *string `json:"acceptedAt"`
	FinishedAt *string `json:"finishedAt"`
}

// APIError captures structured FateAI API error responses and diagnostic headers without leaking secrets.
type APIError struct {
	StatusCode        int
	Code              string   `json:"code"`
	Detail            string   `json:"detail"`
	Fields            []string `json:"fields,omitempty"`
	UnitPriceFen      *int64   `json:"unitPriceFen,omitempty"`
	BalanceFen        *int64   `json:"balanceFen,omitempty"`
	ShortfallFen      *int64   `json:"shortfallFen,omitempty"`
	RequiredScope     string   `json:"requiredScope,omitempty"`
	LimitFen          *int64   `json:"limitFen,omitempty"`
	SpentFen          *int64   `json:"spentFen,omitempty"`
	RetryAfterSec     int
	RequestID         string
	CFRay             string
	CloudflareBlocked bool
}

func (e *APIError) Error() string {
	if e.CloudflareBlocked {
		return fmt.Sprintf("fateai blocked by cloudflare (http %d, cf-ray=%s)", e.StatusCode, e.CFRay)
	}
	if e.Code != "" {
		if e.RequestID != "" {
			return fmt.Sprintf("fateai error %d (%s, req=%s): %s", e.StatusCode, e.Code, e.RequestID, e.Detail)
		}
		return fmt.Sprintf("fateai error %d (%s): %s", e.StatusCode, e.Code, e.Detail)
	}
	return fmt.Sprintf("fateai http error %d (req=%s)", e.StatusCode, e.RequestID)
}

func (e *APIError) IsCode(codes ...string) bool {
	if e == nil {
		return false
	}
	for _, c := range codes {
		if e.Code == c {
			return true
		}
	}
	return false
}
