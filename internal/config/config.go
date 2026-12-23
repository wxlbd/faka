package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// PriceChangePolicy controls how the bridge reacts when FateAI returns 409 price_changed.
type PriceChangePolicy string

const (
	// PricePolicyStrict rejects the order on any FateAI price change (admin must resync/retry).
	PricePolicyStrict PriceChangePolicy = "strict"
	// PricePolicyConfirmIfNotHigher auto-reconfirms if the new price is <= expected price.
	PricePolicyConfirmIfNotHigher PriceChangePolicy = "confirm_if_not_higher"
	// PricePolicyConfirmWithinPercent auto-reconfirms if price increase is <= MaxPriceIncreasePercent.
	PricePolicyConfirmWithinPercent PriceChangePolicy = "confirm_within_percent"
	// PricePolicyAlwaysConfirm accepts FateAI's latest unitPriceFen on price_changed.
	PricePolicyAlwaysConfirm PriceChangePolicy = "always_confirm"
)

// Config holds all runtime settings for the FateAI <-> Dujiao-Next bridge.
type Config struct {
	Server   ServerConfig   `yaml:"server"`
	Database DatabaseConfig `yaml:"database"`
	FateAI   FateAIConfig   `yaml:"fateai"`
	Bridge   BridgeConfig   `yaml:"bridge"`
	Catalog  CatalogConfig  `yaml:"catalog"`
	Order    OrderConfig    `yaml:"order"`
	Poller   PollerConfig   `yaml:"poller"`
	Admin    AdminConfig    `yaml:"admin"`
	Portal   PortalConfig   `yaml:"portal"`
}

type ServerConfig struct {
	ListenAddr    string `yaml:"listen_addr"`
	PublicBaseURL string `yaml:"public_base_url"`
	SiteName      string `yaml:"site_name"`
	LogLevel      string `yaml:"log_level"`
}

type DatabaseConfig struct {
	Path string `yaml:"path"`
}

type FateAIConfig struct {
	BaseURL                string  `yaml:"base_url"`
	APIKey                 string  `yaml:"-"` // Always loaded from FATEAI_API_KEY env var
	TimeoutSeconds         int     `yaml:"timeout_seconds"`
	DefaultRateLimitPerMin int     `yaml:"default_rate_limit_per_min"`
	RateLimitSafetyRatio   float64 `yaml:"rate_limit_safety_ratio"`
	MaxRetries             int     `yaml:"max_retries"`
}

type BridgeConfig struct {
	APIKey                 string `yaml:"api_key"`
	APISecret              string `yaml:"api_secret"`
	Currency               string `yaml:"currency"`
	AllowPrivateCallback   bool   `yaml:"allow_private_callback"`
	CallbackTimeoutSeconds int    `yaml:"callback_timeout_seconds"`
	CatalogCacheSeconds    int    `yaml:"catalog_cache_seconds"`
}

type CatalogConfig struct {
	EnableKYCCardDirect  bool              `yaml:"enable_kyc_card_direct"`
	EnableKYCAutoRedeem  bool              `yaml:"enable_kyc_auto_redeem"`
	EnableAccountVoucher bool              `yaml:"enable_account_voucher"`
	KYCRegionOverrides   map[string]string `yaml:"kyc_region_overrides"`
}

type OrderConfig struct {
	PriceChangePolicy           PriceChangePolicy `yaml:"price_change_policy"`
	MaxPriceIncreasePercent     float64           `yaml:"max_price_increase_percent"`
	DeliverOnRedeemFailure      bool              `yaml:"deliver_on_redeem_failure"`
	DeliverOnManualReview       bool              `yaml:"deliver_on_manual_review"`
	IncludePortalLinkInDelivery bool              `yaml:"include_portal_link_in_delivery"`
}

type PollerConfig struct {
	IntervalSeconds              int `yaml:"interval_seconds"`
	BatchLimit                   int `yaml:"batch_limit"`
	ManualReviewRefreshSeconds   int `yaml:"manual_review_refresh_seconds"`
	CallbackRetryIntervalSeconds int `yaml:"callback_retry_interval_seconds"`
	PendingSubmitIntervalSeconds int `yaml:"pending_submit_interval_seconds"`
}

type AdminConfig struct {
	Token string `yaml:"token"`
}

type PortalConfig struct {
	Enabled                          bool `yaml:"enabled"`
	SingleCardRefreshCooldownSeconds int  `yaml:"single_card_refresh_cooldown_seconds"`
}

// Default returns a Config populated with safe, production-ready defaults.
func Default() *Config {
	return &Config{
		Server: ServerConfig{
			ListenAddr: ":8090",
			SiteName:   "FateAI Upstream Bridge",
			LogLevel:   "info",
		},
		Database: DatabaseConfig{
			Path: "./data/bridge.db",
		},
		FateAI: FateAIConfig{
			BaseURL:                "https://fate86.com/api/v1",
			TimeoutSeconds:         20,
			DefaultRateLimitPerMin: 60,
			RateLimitSafetyRatio:   0.85,
			MaxRetries:             3,
		},
		Bridge: BridgeConfig{
			Currency:               "CNY",
			AllowPrivateCallback:   true,
			CallbackTimeoutSeconds: 15,
			CatalogCacheSeconds:    15,
		},
		Catalog: CatalogConfig{
			EnableKYCCardDirect:  true,
			EnableKYCAutoRedeem:  true,
			EnableAccountVoucher: true,
			KYCRegionOverrides:   map[string]string{},
		},
		Order: OrderConfig{
			PriceChangePolicy:           PricePolicyConfirmIfNotHigher,
			MaxPriceIncreasePercent:     0,
			DeliverOnRedeemFailure:      true,
			DeliverOnManualReview:       true,
			IncludePortalLinkInDelivery: true,
		},
		Poller: PollerConfig{
			IntervalSeconds:              15,
			BatchLimit:                   100,
			ManualReviewRefreshSeconds:   120,
			CallbackRetryIntervalSeconds: 15,
			PendingSubmitIntervalSeconds: 10,
		},
		Portal: PortalConfig{
			Enabled:                          true,
			SingleCardRefreshCooldownSeconds: 15,
		},
	}
}

// Load reads defaults, optionally overlays a YAML config file, then overlays environment variables.
func Load(path string) (*Config, error) {
	cfg := Default()

	if path == "" {
		path = strings.TrimSpace(os.Getenv("CONFIG_PATH"))
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) || os.Getenv("CONFIG_PATH") != "" {
				return nil, fmt.Errorf("read config file %q: %w", path, err)
			}
		} else {
			if err := yaml.Unmarshal(raw, cfg); err != nil {
				return nil, fmt.Errorf("parse config file %q: %w", path, err)
			}
		}
	}

	applyEnvOverrides(cfg)
	normalize(cfg)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("SERVER_LISTEN_ADDR")); v != "" {
		cfg.Server.ListenAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("PUBLIC_BASE_URL")); v != "" {
		cfg.Server.PublicBaseURL = v
	}
	if v := strings.TrimSpace(os.Getenv("SITE_NAME")); v != "" {
		cfg.Server.SiteName = v
	}
	if v := strings.TrimSpace(os.Getenv("LOG_LEVEL")); v != "" {
		cfg.Server.LogLevel = v
	}
	if v := strings.TrimSpace(os.Getenv("DATABASE_PATH")); v != "" {
		cfg.Database.Path = v
	}
	if v := strings.TrimSpace(os.Getenv("FATEAI_BASE_URL")); v != "" {
		cfg.FateAI.BaseURL = v
	}
	// FATEAI_API_KEY is strictly sourced from environment variable as mandated by FateAI docs.
	cfg.FateAI.APIKey = strings.TrimSpace(os.Getenv("FATEAI_API_KEY"))

	if v, ok := envInt("FATEAI_TIMEOUT_SECONDS"); ok {
		cfg.FateAI.TimeoutSeconds = v
	}
	if v, ok := envInt("FATEAI_RATE_LIMIT_PER_MIN"); ok {
		cfg.FateAI.DefaultRateLimitPerMin = v
	}
	if v, ok := envInt("FATEAI_MAX_RETRIES"); ok {
		cfg.FateAI.MaxRetries = v
	}

	if v := strings.TrimSpace(os.Getenv("BRIDGE_API_KEY")); v != "" {
		cfg.Bridge.APIKey = v
	}
	if v := strings.TrimSpace(os.Getenv("BRIDGE_API_SECRET")); v != "" {
		cfg.Bridge.APISecret = v
	}
	if v := strings.TrimSpace(os.Getenv("BRIDGE_CURRENCY")); v != "" {
		cfg.Bridge.Currency = v
	}
	if v, ok := envBool("BRIDGE_ALLOW_PRIVATE_CALLBACK"); ok {
		cfg.Bridge.AllowPrivateCallback = v
	}
	if v, ok := envInt("BRIDGE_CATALOG_CACHE_SECONDS"); ok {
		cfg.Bridge.CatalogCacheSeconds = v
	}

	if v, ok := envBool("CATALOG_ENABLE_KYC_CARD_DIRECT"); ok {
		cfg.Catalog.EnableKYCCardDirect = v
	}
	if v, ok := envBool("CATALOG_ENABLE_KYC_AUTO_REDEEM"); ok {
		cfg.Catalog.EnableKYCAutoRedeem = v
	}
	if v, ok := envBool("CATALOG_ENABLE_ACCOUNT_VOUCHER"); ok {
		cfg.Catalog.EnableAccountVoucher = v
	}

	if v := strings.TrimSpace(os.Getenv("ORDER_PRICE_CHANGE_POLICY")); v != "" {
		cfg.Order.PriceChangePolicy = PriceChangePolicy(strings.ToLower(v))
	}
	if v, ok := envFloat("ORDER_MAX_PRICE_INCREASE_PERCENT"); ok {
		cfg.Order.MaxPriceIncreasePercent = v
	}
	if v, ok := envBool("ORDER_DELIVER_ON_REDEEM_FAILURE"); ok {
		cfg.Order.DeliverOnRedeemFailure = v
	}
	if v, ok := envBool("ORDER_DELIVER_ON_MANUAL_REVIEW"); ok {
		cfg.Order.DeliverOnManualReview = v
	}
	if v, ok := envBool("ORDER_INCLUDE_PORTAL_LINK"); ok {
		cfg.Order.IncludePortalLinkInDelivery = v
	}

	if v, ok := envInt("POLLER_INTERVAL_SECONDS"); ok {
		cfg.Poller.IntervalSeconds = v
	}
	if v, ok := envInt("POLLER_BATCH_LIMIT"); ok {
		cfg.Poller.BatchLimit = v
	}

	if v := strings.TrimSpace(os.Getenv("ADMIN_TOKEN")); v != "" {
		cfg.Admin.Token = v
	}
	if v, ok := envBool("PORTAL_ENABLED"); ok {
		cfg.Portal.Enabled = v
	}
}

func normalize(cfg *Config) {
	cfg.Server.PublicBaseURL = strings.TrimRight(strings.TrimSpace(cfg.Server.PublicBaseURL), "/")
	cfg.FateAI.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.FateAI.BaseURL), "/")
	if cfg.FateAI.TimeoutSeconds <= 0 {
		cfg.FateAI.TimeoutSeconds = 20
	}
	if cfg.FateAI.DefaultRateLimitPerMin <= 0 {
		cfg.FateAI.DefaultRateLimitPerMin = 60
	}
	if cfg.FateAI.RateLimitSafetyRatio <= 0 || cfg.FateAI.RateLimitSafetyRatio > 1 {
		cfg.FateAI.RateLimitSafetyRatio = 0.85
	}
	if cfg.FateAI.MaxRetries < 0 {
		cfg.FateAI.MaxRetries = 0
	}
	if cfg.Bridge.Currency == "" {
		cfg.Bridge.Currency = "CNY"
	}
	if cfg.Bridge.CallbackTimeoutSeconds <= 0 {
		cfg.Bridge.CallbackTimeoutSeconds = 15
	}
	if cfg.Bridge.CatalogCacheSeconds < 0 {
		cfg.Bridge.CatalogCacheSeconds = 0
	}
	// FateAI recommends polling every 10-30s and limit up to 200.
	if cfg.Poller.IntervalSeconds < 10 {
		cfg.Poller.IntervalSeconds = 10
	}
	if cfg.Poller.IntervalSeconds > 30 {
		cfg.Poller.IntervalSeconds = 30
	}
	if cfg.Poller.BatchLimit <= 0 {
		cfg.Poller.BatchLimit = 100
	}
	if cfg.Poller.BatchLimit > 200 {
		cfg.Poller.BatchLimit = 200
	}
	if cfg.Poller.ManualReviewRefreshSeconds < 30 {
		cfg.Poller.ManualReviewRefreshSeconds = 30
	}
	if cfg.Poller.CallbackRetryIntervalSeconds < 5 {
		cfg.Poller.CallbackRetryIntervalSeconds = 5
	}
	if cfg.Poller.PendingSubmitIntervalSeconds < 5 {
		cfg.Poller.PendingSubmitIntervalSeconds = 5
	}
	if cfg.Portal.SingleCardRefreshCooldownSeconds < 5 {
		cfg.Portal.SingleCardRefreshCooldownSeconds = 5
	}
	if cfg.Catalog.KYCRegionOverrides == nil {
		cfg.Catalog.KYCRegionOverrides = map[string]string{}
	}
}

// Validate checks required secrets and parameter ranges.
func (c *Config) Validate() error {
	var errs []string
	if c.FateAI.APIKey == "" {
		errs = append(errs, "FATEAI_API_KEY environment variable is required")
	}
	if c.FateAI.BaseURL == "" {
		errs = append(errs, "fateai.base_url is required")
	}
	if c.Bridge.APIKey == "" {
		errs = append(errs, "BRIDGE_API_KEY (bridge.api_key) is required")
	}
	if c.Bridge.APISecret == "" {
		errs = append(errs, "BRIDGE_API_SECRET (bridge.api_secret) is required")
	}
	if c.Database.Path == "" {
		errs = append(errs, "database.path is required")
	}
	switch c.Order.PriceChangePolicy {
	case PricePolicyStrict, PricePolicyConfirmIfNotHigher, PricePolicyConfirmWithinPercent, PricePolicyAlwaysConfirm:
	default:
		errs = append(errs, fmt.Sprintf("invalid order.price_change_policy: %q", c.Order.PriceChangePolicy))
	}
	if c.Order.MaxPriceIncreasePercent < 0 {
		errs = append(errs, "order.max_price_increase_percent must be >= 0")
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func (c *Config) FateAITimeout() time.Duration {
	return time.Duration(c.FateAI.TimeoutSeconds) * time.Second
}

func (c *Config) CallbackTimeout() time.Duration {
	return time.Duration(c.Bridge.CallbackTimeoutSeconds) * time.Second
}

func (c *Config) CatalogCacheTTL() time.Duration {
	return time.Duration(c.Bridge.CatalogCacheSeconds) * time.Second
}

func envInt(key string) (int, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return v, true
}

func envFloat(key string) (float64, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func envBool(key string) (bool, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return false, false
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, false
	}
	return v, true
}
