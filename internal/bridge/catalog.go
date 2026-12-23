package bridge

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/store"
)

// UpstreamCategory matches Dujiao-Next GET /api/v1/upstream/categories item schema.
type UpstreamCategory struct {
	ID        int64             `json:"id"`
	ParentID  int64             `json:"parent_id"`
	Slug      string            `json:"slug"`
	Name      map[string]string `json:"name"`
	Icon      string            `json:"icon"`
	SortOrder int               `json:"sort_order"`
}

// UpstreamSKU matches Dujiao-Next SKU schema inside product payloads.
type UpstreamSKU struct {
	ID            int64             `json:"id"`
	SKUCode       string            `json:"sku_code"`
	SpecValues    map[string]string `json:"spec_values"`
	PriceAmount   string            `json:"price_amount"`
	OriginalPrice string            `json:"original_price,omitempty"`
	MemberPrice   string            `json:"member_price,omitempty"`
	StockStatus   string            `json:"stock_status"`
	StockQuantity int               `json:"stock_quantity"`
	IsActive      bool              `json:"is_active"`
}

// UpstreamProduct matches Dujiao-Next Product schema for GET /products and GET /products/:id.
type UpstreamProduct struct {
	ID               int64             `json:"id"`
	Slug             string            `json:"slug"`
	SeoMeta          map[string]any    `json:"seo_meta"`
	Title            map[string]string `json:"title"`
	Description      map[string]string `json:"description"`
	Content          map[string]string `json:"content"`
	Images           []string          `json:"images"`
	Tags             []string          `json:"tags"`
	PriceAmount      string            `json:"price_amount"`
	OriginalPrice    string            `json:"original_price,omitempty"`
	MemberPrice      string            `json:"member_price,omitempty"`
	Currency         string            `json:"currency"`
	FulfillmentType  string            `json:"fulfillment_type"`
	ManualFormSchema map[string]any    `json:"manual_form_schema"`
	IsActive         bool              `json:"is_active"`
	CategoryID       int64             `json:"category_id"`
	SKUs             []UpstreamSKU     `json:"skus"`
	CreatedAt        time.Time         `json:"created_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

// ProductListResult matches Dujiao-Next GET /api/v1/upstream/products response.
type ProductListResult struct {
	OK               bool              `json:"ok"`
	Items            []UpstreamProduct `json:"items"`
	Total            int               `json:"total"`
	Page             int               `json:"page"`
	PageSize         int               `json:"page_size"`
	IncludesInactive bool              `json:"includes_inactive"`
	CategoryID       int64             `json:"category_id,omitempty"`
}

// PingResult matches Dujiao-Next POST /api/v1/upstream/ping response.
type PingResult struct {
	OK              bool           `json:"ok"`
	SiteName        string         `json:"site_name"`
	ProtocolVersion string         `json:"protocol_version"`
	UserID          int64          `json:"user_id"`
	Balance         string         `json:"balance"`
	Currency        string         `json:"currency"`
	MemberLevel     map[string]any `json:"member_level"`
}

// Categories returns the virtual categories exposed by the bridge to Dujiao-Next.
func (s *Service) Categories() []UpstreamCategory {
	var cats []UpstreamCategory
	if s.cfg.Catalog.EnableAccountVoucher {
		cats = append(cats, UpstreamCategory{
			ID:        store.CategoryAccountVoucher,
			ParentID:  0,
			Slug:      "fateai-account-vouchers",
			Name:      map[string]string{"zh-CN": "FateAI 成品号", "en-US": "FateAI Account Vouchers"},
			SortOrder: 30,
		})
	}
	if s.cfg.Catalog.EnableKYCCardDirect {
		cats = append(cats, UpstreamCategory{
			ID:        store.CategoryKYCCardDirect,
			ParentID:  0,
			Slug:      "fateai-kyc-cards",
			Name:      map[string]string{"zh-CN": "FateAI KYC 卡密（直发）", "en-US": "FateAI KYC Cards (Direct)"},
			SortOrder: 20,
		})
	}
	if s.cfg.Catalog.EnableKYCAutoRedeem {
		cats = append(cats, UpstreamCategory{
			ID:        store.CategoryKYCAutoRedeem,
			ParentID:  0,
			Slug:      "fateai-kyc-auto-redeem",
			Name:      map[string]string{"zh-CN": "FateAI KYC 自动核销（代提交）", "en-US": "FateAI KYC Auto-Redeem"},
			SortOrder: 10,
		})
	}
	return cats
}

// SyncCatalog fetches live products from FateAI and upserts stable numeric Dujiao-Next mappings in SQLite.
func (s *Service) SyncCatalog(ctx context.Context, force bool) ([]store.CatalogItem, error) {
	s.catalogMu.Lock()
	defer s.catalogMu.Unlock()

	ttl := s.cfg.CatalogCacheTTL()
	if !force && ttl > 0 && !s.catalogLastSync.IsZero() && s.now().Sub(s.catalogLastSync) < ttl {
		return s.store.ListCatalogItems(ctx, true, nil)
	}

	resp, err := s.fateai.GetProducts(ctx)
	if err != nil {
		return nil, err
	}

	activeIDs := make([]int64, 0, len(resp.Products)*2)
	for _, p := range resp.Products {
		modes := s.catalogModesForProduct(p)
		region := s.inferProductRegion(p)
		for _, mode := range modes {
			upserted, err := s.store.UpsertCatalogItem(ctx, store.CatalogItem{
				FateAIProductID:  p.ProductID,
				Mode:             mode,
				FateAIType:       p.Type,
				SKU:              p.SKU,
				Name:             p.Name,
				Region:           region,
				UnitPriceFen:     p.UnitPriceFen,
				StandardPriceFen: p.StandardPriceFen,
				PriceTier:        p.PriceTier,
				StockStatus:      p.StockStatus,
				MaxQty:           p.MaxQty,
				Available:        p.Available,
				IsActive:         true,
			})
			if err != nil {
				return nil, err
			}
			activeIDs = append(activeIDs, upserted.ID)
		}
	}

	if err := s.store.MarkMissingCatalogItemsInactive(ctx, activeIDs, s.now()); err != nil {
		return nil, err
	}
	s.catalogLastSync = s.now()
	return s.store.ListCatalogItems(ctx, true, nil)
}

func (s *Service) catalogModesForProduct(p fateai.Product) []string {
	switch p.Type {
	case fateai.ProductTypeAccountVoucher:
		if s.cfg.Catalog.EnableAccountVoucher {
			return []string{store.CatalogModeDirect}
		}
		return nil
	case fateai.ProductTypeKYCCard:
		var modes []string
		if s.cfg.Catalog.EnableKYCCardDirect {
			modes = append(modes, store.CatalogModeDirect)
		}
		if s.cfg.Catalog.EnableKYCAutoRedeem {
			modes = append(modes, store.CatalogModeAutoRedeem)
		}
		return modes
	default:
		return []string{store.CatalogModeDirect}
	}
}

func (s *Service) inferProductRegion(p fateai.Product) string {
	if p.Type != fateai.ProductTypeKYCCard {
		return ""
	}
	for _, key := range []string{p.ProductID, p.SKU} {
		if override, ok := s.cfg.Catalog.KYCRegionOverrides[key]; ok {
			val := strings.ToLower(strings.TrimSpace(override))
			if val == fateai.RegionKR || val == fateai.RegionUS {
				return val
			}
		}
	}
	haystack := strings.ToLower(p.ProductID + " " + p.SKU + " " + p.Name)
	if strings.Contains(haystack, "krp") ||
		strings.Contains(haystack, "kro") ||
		strings.Contains(haystack, "kcb") ||
		strings.Contains(haystack, "korea") ||
		strings.Contains(haystack, "韩") ||
		strings.HasPrefix(strings.ToLower(p.SKU), "kr") ||
		strings.HasPrefix(strings.ToLower(p.ProductID), "kr") ||
		strings.Contains(haystack, "-kr") ||
		strings.Contains(haystack, "_kr") {
		return fateai.RegionKR
	}
	return fateai.RegionUS
}

// ListUpstreamProducts returns paginated Dujiao-Next products synchronized from FateAI.
func (s *Service) ListUpstreamProducts(ctx context.Context, page, pageSize int, categoryID int64, includeInactive bool, updatedAfter *time.Time) (*ProductListResult, error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}

	if _, err := s.SyncCatalog(ctx, false); err != nil {
		// Fallback to cached catalog in SQLite if FateAI is temporarily unreachable during list
		s.logger.Warn("catalog_sync_failed_using_cache", "error", err)
	}

	all, err := s.store.ListCatalogItems(ctx, includeInactive, updatedAfter)
	if err != nil {
		return nil, err
	}

	filtered := make([]UpstreamProduct, 0, len(all))
	for _, item := range all {
		if categoryID > 0 && item.CategoryID() != categoryID {
			continue
		}
		filtered = append(filtered, s.toUpstreamProduct(item))
	}

	total := len(filtered)
	start := (page - 1) * pageSize
	if start > total {
		start = total
	}
	end := start + pageSize
	if end > total {
		end = total
	}

	return &ProductListResult{
		OK:               true,
		Items:            filtered[start:end],
		Total:            total,
		Page:             page,
		PageSize:         pageSize,
		IncludesInactive: includeInactive,
		CategoryID:       categoryID,
	}, nil
}

// GetUpstreamProduct returns a single Dujiao-Next product by its stable numeric ID.
func (s *Service) GetUpstreamProduct(ctx context.Context, id int64) (*UpstreamProduct, error) {
	if _, err := s.SyncCatalog(ctx, false); err != nil {
		s.logger.Warn("catalog_sync_failed_on_get_product", "product_id", id, "error", err)
	}
	item, err := s.store.GetCatalogItemByID(ctx, id)
	if err != nil {
		return nil, err
	}
	prod := s.toUpstreamProduct(*item)
	return &prod, nil
}

func (s *Service) toUpstreamProduct(item store.CatalogItem) UpstreamProduct {
	priceStr := fateai.FormatFenToYuan(item.UnitPriceFen)
	var origPrice, memberPrice string
	if item.StandardPriceFen > item.UnitPriceFen && item.StandardPriceFen > 0 {
		origPrice = fateai.FormatFenToYuan(item.StandardPriceFen)
		memberPrice = priceStr
	}

	stockStatus, stockQty := mapFateAIStock(item.Available && item.IsActive, item.StockStatus, item.MaxQty, item.Mode)

	titleZH := item.Name
	titleEN := item.Name
	descZH := fmt.Sprintf("FateAI 商品（SKU: %s，单笔限购 %d）", item.SKU, item.MaxQty)
	descEN := fmt.Sprintf("FateAI product (SKU: %s, max qty %d per order)", item.SKU, item.MaxQty)
	contentZH := descZH
	contentEN := descEN
	fulfillmentType := "auto"
	var formSchema map[string]any
	tags := []string{"fateai", item.FateAIType}
	slugSuffix := ""

	if item.FateAIType == fateai.ProductTypeKYCCard {
		if item.Mode == store.CatalogModeAutoRedeem {
			titleZH = item.Name + "（自动核销）"
			titleEN = item.Name + " (Auto-Redeem)"
			fulfillmentType = "manual"
			formSchema = buildKYCManualFormSchema(item.Region)
			tags = append(tags, "auto-redeem")
			slugSuffix = "-redeem"
			if item.Region == fateai.RegionKR {
				descZH = "下单填写 KCB 验证长链接（可选备注账号及出口 IP 地区），付款后自动购买卡密并提交 Claude KYC 核销，完成后自动交付结果。"
				descEN = "Submit KCB verification link (optional account note & exit IP country). Auto-purchases card and runs Claude KYC redemption upon payment."
			} else {
				descZH = "下单填写账号和验证长链接，付款后自动购买卡密并提交 Claude KYC 核销，完成后自动交付结果。"
				descEN = "Submit account and verification link. Auto-purchases card and runs Claude KYC redemption upon payment."
			}
			contentZH = descZH + "\n\n如核销失败且状态可重试，订单交付内容中将提供卡密与自助重试链接，可免费更换新验证链接再次提交。"
			contentEN = descEN + "\n\nIf redemption fails with retryable status, the delivery note includes your card code and self-service retry link."
		} else {
			titleZH = item.Name + "（卡密直发）"
			titleEN = item.Name + " (Card Code)"
			tags = append(tags, "card-direct")
			slugSuffix = "-card"
			descZH = "付款后即时发放 Claude KYC 核销卡密，可在交付页提供的自助核销入口随时提交核销与查询进度。"
			descEN = "Instant Claude KYC card code delivery after payment, with a self-service redemption portal link."
			contentZH = descZH
			contentEN = descEN
		}
	} else {
		descZH = "付款后自动从上游采购并即时发放成品号凭据。"
		descEN = "Instant account voucher delivery upon payment."
		contentZH = descZH
		contentEN = descEN
	}

	specValues := map[string]string{}
	if item.Mode == store.CatalogModeAutoRedeem {
		specValues["交付方式"] = "自动核销"
	} else if item.FateAIType == fateai.ProductTypeKYCCard {
		specValues["交付方式"] = "卡密直发"
	} else {
		specValues["类型"] = "成品号"
	}

	skuCode := strings.ToUpper(sanitizeSlug(item.FateAIProductID + slugSuffix))
	if len(skuCode) > 64 {
		skuCode = skuCode[:64]
	}

	return UpstreamProduct{
		ID:      item.ID,
		Slug:    sanitizeSlug(item.FateAIProductID + slugSuffix),
		SeoMeta: map[string]any{},
		Title: map[string]string{
			"zh-CN": titleZH,
			"en-US": titleEN,
		},
		Description: map[string]string{
			"zh-CN": descZH,
			"en-US": descEN,
		},
		Content: map[string]string{
			"zh-CN": contentZH,
			"en-US": contentEN,
		},
		Images:           []string{},
		Tags:             tags,
		PriceAmount:      priceStr,
		OriginalPrice:    origPrice,
		MemberPrice:      memberPrice,
		Currency:         s.cfg.Bridge.Currency,
		FulfillmentType:  fulfillmentType,
		ManualFormSchema: formSchema,
		IsActive:         item.IsActive,
		CategoryID:       item.CategoryID(),
		SKUs: []UpstreamSKU{
			{
				ID:            item.ID,
				SKUCode:       skuCode,
				SpecValues:    specValues,
				PriceAmount:   priceStr,
				OriginalPrice: origPrice,
				MemberPrice:   memberPrice,
				StockStatus:   stockStatus,
				StockQuantity: stockQty,
				IsActive:      item.IsActive && item.Available,
			},
		},
		CreatedAt: item.CreatedAt,
		UpdatedAt: item.UpdatedAt,
	}
}

func mapFateAIStock(available bool, stockStatus string, maxQty int64, mode string) (string, int) {
	status := strings.ToLower(strings.TrimSpace(stockStatus))
	if !available || status == "out_of_stock" || status == "sold_out" {
		return "out_of_stock", 0
	}
	// Dujiao-Next checks UpstreamStock >= requiredQty before checkout without decrementing it locally.
	// Reporting 1 for auto_redeem (single form per order) and maxQty for direct prevents buyers from
	// paying for quantities that FateAI POST /orders would reject.
	qty := 999
	if maxQty > 0 {
		qty = int(maxQty)
	}
	if mode == store.CatalogModeAutoRedeem && qty > 1 {
		qty = 1
	}
	if status == "low_stock" || status == "limited" {
		if qty > 5 {
			qty = 5
		}
		return "low_stock", qty
	}
	return "in_stock", qty
}

// buildKYCManualFormSchema builds a manual_form_schema strictly compatible with
// Dujiao-Next's internal/modules/catalog/product/manualform validator.
func buildKYCManualFormSchema(region string) map[string]any {
	isKR := region == fateai.RegionKR
	accountField := map[string]any{
		"key":      "account",
		"type":     "text",
		"required": !isKR,
		"max_len":  128,
		"label": map[string]string{
			"zh-CN": map[bool]string{true: "账号（选填，仅作备注）", false: "Claude 账号（必填）"}[isKR],
			"en-US": map[bool]string{true: "Account (Optional Note)", false: "Claude Account (Required)"}[isKR],
		},
		"placeholder": map[string]string{
			"zh-CN": "例如 customer@example.com",
			"en-US": "e.g. customer@example.com",
		},
	}

	linkField := map[string]any{
		"key":      "link",
		"type":     "textarea",
		"required": true,
		"max_len":  2048,
		"regex":    `^https?://`,
		"label": map[string]string{
			"zh-CN": map[bool]string{true: "KCB 认证长链接（必填）", false: "KYC 验证长链接（必填）"}[isKR],
			"en-US": map[bool]string{true: "KCB Verification Link (Required)", false: "KYC Verification Link (Required)"}[isKR],
		},
		"placeholder": map[string]string{
			"zh-CN": "请粘贴以 https:// 开头的完整验证长链接",
			"en-US": "Paste the full verification URL starting with https://",
		},
	}

	fields := []map[string]any{accountField, linkField}
	if isKR {
		opts := make([]string, len(fateai.ValidKRCountries))
		copy(opts, fateai.ValidKRCountries)
		fields = append(fields, map[string]any{
			"key":      "country",
			"type":     "select",
			"required": false,
			"options":  opts,
			"label": map[string]string{
				"zh-CN": "出口 IP 地区（选填，默认 US）",
				"en-US": "Exit IP Country (Optional, default US)",
			},
			"placeholder": map[string]string{
				"zh-CN": "默认 US",
				"en-US": "Default US",
			},
		})
	}
	return map[string]any{"fields": fields}
}

var nonSlugChars = regexp.MustCompile(`[^a-z0-9]+`)

func sanitizeSlug(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = nonSlugChars.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if s == "" {
		s = "fateai-item"
	}
	if len(s) > 96 {
		s = strings.TrimRight(s[:96], "-")
	}
	return s
}
