package store

import "time"

const (
	CatalogModeDirect     = "direct"
	CatalogModeAutoRedeem = "auto_redeem"

	OrderStatusPaid       = "paid"
	OrderStatusFulfilling = "fulfilling"
	OrderStatusCompleted  = "completed"
	OrderStatusCanceled   = "canceled"

	CallbackStatusNone    = "none"
	CallbackStatusPending = "pending"
	CallbackStatusSent    = "sent"
	CallbackStatusFailed  = "failed"

	RedeemStatePendingSubmit = "pending_submit"
)

// Category IDs exposed to Dujiao-Next.
const (
	CategoryAccountVoucher int64 = 1
	CategoryKYCCardDirect  int64 = 2
	CategoryKYCAutoRedeem  int64 = 3
)

// CatalogItem maps a (FateAI productId, bridge mode) pair to a stable Dujiao-Next numeric product/SKU ID.
type CatalogItem struct {
	ID               int64
	FateAIProductID  string
	Mode             string // "direct" or "auto_redeem"
	FateAIType       string // "kyc_card" or "account_voucher"
	SKU              string
	Name             string
	Region           string // "us", "kr", or ""
	UnitPriceFen     int64
	StandardPriceFen int64
	PriceTier        string
	StockStatus      string
	MaxQty           int64
	Available        bool
	IsActive         bool
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// CategoryID returns the Dujiao-Next virtual category ID for this catalog entry.
func (c CatalogItem) CategoryID() int64 {
	if c.FateAIType == "account_voucher" {
		return CategoryAccountVoucher
	}
	if c.Mode == CatalogModeAutoRedeem {
		return CategoryKYCAutoRedeem
	}
	return CategoryKYCCardDirect
}

// Order represents a Dujiao-Next downstream procurement order bridged to a FateAI order.
type Order struct {
	ID                   int64
	DownstreamOrderNo    string
	TraceID              string
	CallbackURL          string
	CatalogItemID        int64
	FateAIProductID      string
	FateAIProductType    string
	Mode                 string
	Quantity             int64
	ManualFormJSON       string
	OrderIdempotencyKey  string
	ExpectedUnitPriceFen int64
	FateAIOrderNo        string
	FateAIOrderStatus    string
	UnitPriceFen         int64
	TotalFen             int64
	Currency             string
	Status               string
	PortalToken          string
	FulfillmentPayload   string
	FulfillmentDataJSON  string
	DeliveredAt          *time.Time
	CallbackStatus       string
	CallbackRetryCount   int
	CallbackNextRetryAt  *time.Time
	CallbackLastError    string
	LastError            string
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// OrderItem represents one delivered card or account voucher inside a bridged order.
type OrderItem struct {
	ID                    int64
	OrderID               int64
	Seq                   int64
	ItemType              string // "redeem_card" or "account_voucher"
	SKU                   string
	CardCode              string
	CardStatus            string
	ExpiresAt             *time.Time
	VoucherRaw            string
	VoucherEmail          string
	VoucherPassword       string
	VoucherRegion         string
	VoucherInstructions   string
	AutoRedeem            bool
	RedeemState           string
	RedeemRetryable       bool
	RedeemUpstreamOrderNo string
	RedeemMessage         string
	RedeemedAccount       string
	RedeemedAt            *time.Time
	RedeemUpdatedAt       string // ISO-8601 string from FateAI for (cardCode, updatedAt) dedupe
	AttemptsJSON          string
	PendingAccount        string
	PendingLink           string // Cleared immediately after FateAI accepts submit
	PendingCountry        string
	PendingIdempotencyKey string
	SubmitAttemptCount    int
	NextSubmitAt          *time.Time
	LastPolledAt          *time.Time
	CreatedAt             time.Time
	UpdatedAt             time.Time
}
