package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wxlbd/faka/internal/fateai"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound = errors.New("record not found")
)

// Store wraps SQLite persistence for the bridge service.
type Store struct {
	db *sql.DB
}

// Open initializes a SQLite database at path (or ":memory:") and runs migrations.
func Open(path string) (*Store, error) {
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		dir := filepath.Dir(path)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create database dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// Single writer connection prevents SQLITE_BUSY contention across goroutines.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA synchronous=NORMAL;",
	} {
		if _, err := db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply sqlite pragma %q: %w", pragma, err)
		}
	}

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	const ddl = `
CREATE TABLE IF NOT EXISTS catalog_items (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	fateai_product_id TEXT NOT NULL,
	mode TEXT NOT NULL,
	fateai_type TEXT NOT NULL,
	sku TEXT NOT NULL,
	name TEXT NOT NULL,
	region TEXT NOT NULL DEFAULT '',
	unit_price_fen INTEGER NOT NULL,
	standard_price_fen INTEGER NOT NULL,
	price_tier TEXT NOT NULL DEFAULT '',
	stock_status TEXT NOT NULL DEFAULT '',
	max_qty INTEGER NOT NULL DEFAULT 1,
	available INTEGER NOT NULL DEFAULT 0,
	is_active INTEGER NOT NULL DEFAULT 1,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	UNIQUE(fateai_product_id, mode)
);

CREATE TABLE IF NOT EXISTS orders (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	downstream_order_no TEXT NOT NULL UNIQUE,
	trace_id TEXT NOT NULL DEFAULT '',
	callback_url TEXT NOT NULL DEFAULT '',
	catalog_item_id INTEGER NOT NULL,
	fateai_product_id TEXT NOT NULL,
	fateai_product_type TEXT NOT NULL,
	mode TEXT NOT NULL,
	quantity INTEGER NOT NULL,
	manual_form_json TEXT NOT NULL DEFAULT '',
	order_idempotency_key TEXT NOT NULL UNIQUE,
	expected_unit_price_fen INTEGER NOT NULL,
	fateai_order_no TEXT NOT NULL DEFAULT '',
	fateai_order_status TEXT NOT NULL DEFAULT '',
	unit_price_fen INTEGER NOT NULL DEFAULT 0,
	total_fen INTEGER NOT NULL DEFAULT 0,
	currency TEXT NOT NULL DEFAULT 'CNY',
	status TEXT NOT NULL,
	portal_token TEXT NOT NULL UNIQUE,
	fulfillment_payload TEXT NOT NULL DEFAULT '',
	fulfillment_data_json TEXT NOT NULL DEFAULT '',
	delivered_at TEXT,
	callback_status TEXT NOT NULL DEFAULT 'none',
	callback_retry_count INTEGER NOT NULL DEFAULT 0,
	callback_next_retry_at TEXT,
	callback_last_error TEXT NOT NULL DEFAULT '',
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_callback_due ON orders(callback_status, callback_next_retry_at);
CREATE INDEX IF NOT EXISTS idx_orders_fateai_no ON orders(fateai_order_no);

CREATE TABLE IF NOT EXISTS order_items (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	order_id INTEGER NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
	seq INTEGER NOT NULL,
	item_type TEXT NOT NULL,
	sku TEXT NOT NULL DEFAULT '',
	card_code TEXT NOT NULL DEFAULT '',
	card_status TEXT NOT NULL DEFAULT '',
	expires_at TEXT,
	voucher_raw TEXT NOT NULL DEFAULT '',
	voucher_email TEXT NOT NULL DEFAULT '',
	voucher_password TEXT NOT NULL DEFAULT '',
	voucher_region TEXT NOT NULL DEFAULT '',
	voucher_instructions TEXT NOT NULL DEFAULT '',
	auto_redeem INTEGER NOT NULL DEFAULT 0,
	redeem_state TEXT NOT NULL DEFAULT 'idle',
	redeem_retryable INTEGER NOT NULL DEFAULT 0,
	redeem_upstream_order_no TEXT NOT NULL DEFAULT '',
	redeem_message TEXT NOT NULL DEFAULT '',
	redeemed_account TEXT NOT NULL DEFAULT '',
	redeemed_at TEXT,
	redeem_updated_at TEXT NOT NULL DEFAULT '',
	attempts_json TEXT NOT NULL DEFAULT '[]',
	pending_account TEXT NOT NULL DEFAULT '',
	pending_link TEXT NOT NULL DEFAULT '',
	pending_country TEXT NOT NULL DEFAULT '',
	pending_idempotency_key TEXT NOT NULL DEFAULT '',
	submit_attempt_count INTEGER NOT NULL DEFAULT 0,
	next_submit_at TEXT,
	last_polled_at TEXT,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	UNIQUE(order_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_order_items_card_code ON order_items(card_code);
CREATE INDEX IF NOT EXISTS idx_order_items_redeem_state ON order_items(redeem_state, next_submit_at);
CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id);

CREATE TABLE IF NOT EXISTS sync_state (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`
	if _, err := s.db.Exec(ddl); err != nil {
		return fmt.Errorf("migrate sqlite schema: %w", err)
	}
	return nil
}

// UpsertCatalogItem inserts or updates a catalog mapping while preserving its numeric ID.
func (s *Store) UpsertCatalogItem(ctx context.Context, item CatalogItem) (*CatalogItem, error) {
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `
INSERT INTO catalog_items (
	fateai_product_id, mode, fateai_type, sku, name, region,
	unit_price_fen, standard_price_fen, price_tier, stock_status,
	max_qty, available, is_active, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(fateai_product_id, mode) DO UPDATE SET
	fateai_type = excluded.fateai_type,
	sku = excluded.sku,
	name = excluded.name,
	region = excluded.region,
	unit_price_fen = excluded.unit_price_fen,
	standard_price_fen = excluded.standard_price_fen,
	price_tier = excluded.price_tier,
	stock_status = excluded.stock_status,
	max_qty = excluded.max_qty,
	available = excluded.available,
	is_active = excluded.is_active,
	updated_at = excluded.updated_at
`, item.FateAIProductID, item.Mode, item.FateAIType, item.SKU, item.Name, item.Region,
		item.UnitPriceFen, item.StandardPriceFen, item.PriceTier, item.StockStatus,
		item.MaxQty, boolToInt(item.Available), boolToInt(item.IsActive), nowStr, nowStr)
	if err != nil {
		return nil, fmt.Errorf("upsert catalog item: %w", err)
	}

	row := s.db.QueryRowContext(ctx, `
SELECT id, fateai_product_id, mode, fateai_type, sku, name, region,
       unit_price_fen, standard_price_fen, price_tier, stock_status,
       max_qty, available, is_active, created_at, updated_at
FROM catalog_items WHERE fateai_product_id = ? AND mode = ?
`, item.FateAIProductID, item.Mode)
	return scanCatalogItem(row)
}

// MarkMissingCatalogItemsInactive deactivates catalog items not present in activeIDs.
func (s *Store) MarkMissingCatalogItemsInactive(ctx context.Context, activeIDs []int64, now time.Time) error {
	nowStr := now.UTC().Format(time.RFC3339Nano)
	if len(activeIDs) == 0 {
		_, err := s.db.ExecContext(ctx, `UPDATE catalog_items SET is_active = 0, available = 0, updated_at = ? WHERE is_active = 1`, nowStr)
		return err
	}
	placeholders := make([]string, len(activeIDs))
	args := make([]any, 0, len(activeIDs)+1)
	args = append(args, nowStr)
	for i, id := range activeIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	query := fmt.Sprintf(
		`UPDATE catalog_items SET is_active = 0, available = 0, updated_at = ? WHERE is_active = 1 AND id NOT IN (%s)`,
		strings.Join(placeholders, ","),
	)
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

// ListCatalogItems lists stored catalog mappings filtered by active status and optional updatedAfter.
func (s *Store) ListCatalogItems(ctx context.Context, includeInactive bool, updatedAfter *time.Time) ([]CatalogItem, error) {
	var where []string
	var args []any
	if !includeInactive {
		where = append(where, "is_active = 1")
	}
	if updatedAfter != nil {
		where = append(where, "updated_at >= ?")
		args = append(args, updatedAfter.UTC().Format(time.RFC3339Nano))
	}
	query := `
SELECT id, fateai_product_id, mode, fateai_type, sku, name, region,
       unit_price_fen, standard_price_fen, price_tier, stock_status,
       max_qty, available, is_active, created_at, updated_at
FROM catalog_items`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id ASC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []CatalogItem
	for rows.Next() {
		item, err := scanCatalogItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, *item)
	}
	return items, rows.Err()
}

// GetCatalogItemByID fetches a catalog item by its stable numeric Dujiao-Next ID.
func (s *Store) GetCatalogItemByID(ctx context.Context, id int64) (*CatalogItem, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, fateai_product_id, mode, fateai_type, sku, name, region,
       unit_price_fen, standard_price_fen, price_tier, stock_status,
       max_qty, available, is_active, created_at, updated_at
FROM catalog_items WHERE id = ?
`, id)
	item, err := scanCatalogItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return item, err
}

// CreateOrder inserts a newly accepted downstream order prior to upstream fulfillment.
func (s *Store) CreateOrder(ctx context.Context, o *Order) error {
	now := time.Now().UTC()
	if o.CreatedAt.IsZero() {
		o.CreatedAt = now
	}
	o.UpdatedAt = now
	res, err := s.db.ExecContext(ctx, `
INSERT INTO orders (
	downstream_order_no, trace_id, callback_url, catalog_item_id,
	fateai_product_id, fateai_product_type, mode, quantity,
	manual_form_json, order_idempotency_key, expected_unit_price_fen,
	fateai_order_no, fateai_order_status, unit_price_fen, total_fen,
	currency, status, portal_token, fulfillment_payload, fulfillment_data_json,
	delivered_at, callback_status, callback_retry_count, callback_next_retry_at,
	callback_last_error, last_error, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`, o.DownstreamOrderNo, o.TraceID, o.CallbackURL, o.CatalogItemID,
		o.FateAIProductID, o.FateAIProductType, o.Mode, o.Quantity,
		o.ManualFormJSON, o.OrderIdempotencyKey, o.ExpectedUnitPriceFen,
		o.FateAIOrderNo, o.FateAIOrderStatus, o.UnitPriceFen, o.TotalFen,
		o.Currency, o.Status, o.PortalToken, o.FulfillmentPayload, o.FulfillmentDataJSON,
		formatNullTime(o.DeliveredAt), o.CallbackStatus, o.CallbackRetryCount, formatNullTime(o.CallbackNextRetryAt),
		o.CallbackLastError, o.LastError, o.CreatedAt.Format(time.RFC3339Nano), o.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return err
	}
	o.ID = id
	return nil
}

// UpdateOrderAfterPurchase atomically records FateAI purchase results and persists delivered items.
func (s *Store) UpdateOrderAfterPurchase(ctx context.Context, o *Order, items []OrderItem) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	o.UpdatedAt = now

	_, err = tx.ExecContext(ctx, `
UPDATE orders SET
	fateai_order_no = ?,
	fateai_order_status = ?,
	unit_price_fen = ?,
	total_fen = ?,
	status = ?,
	manual_form_json = ?,
	fulfillment_payload = ?,
	fulfillment_data_json = ?,
	delivered_at = ?,
	callback_status = ?,
	callback_next_retry_at = ?,
	last_error = ?,
	updated_at = ?
WHERE id = ?
`, o.FateAIOrderNo, o.FateAIOrderStatus, o.UnitPriceFen, o.TotalFen,
		o.Status, o.ManualFormJSON, o.FulfillmentPayload, o.FulfillmentDataJSON,
		formatNullTime(o.DeliveredAt), o.CallbackStatus, formatNullTime(o.CallbackNextRetryAt),
		o.LastError, nowStr, o.ID)
	if err != nil {
		return fmt.Errorf("update order after purchase: %w", err)
	}

	for i := range items {
		it := &items[i]
		it.OrderID = o.ID
		if it.AttemptsJSON == "" {
			it.AttemptsJSON = "[]"
		}
		res, err := tx.ExecContext(ctx, `
INSERT INTO order_items (
	order_id, seq, item_type, sku, card_code, card_status, expires_at,
	voucher_raw, voucher_email, voucher_password, voucher_region, voucher_instructions,
	auto_redeem, redeem_state, redeem_retryable, redeem_upstream_order_no,
	redeem_message, redeemed_account, redeemed_at, redeem_updated_at, attempts_json,
	pending_account, pending_link, pending_country, pending_idempotency_key,
	submit_attempt_count, next_submit_at, last_polled_at, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(order_id, seq) DO NOTHING
`, it.OrderID, it.Seq, it.ItemType, it.SKU, it.CardCode, it.CardStatus, formatNullTime(it.ExpiresAt),
			it.VoucherRaw, it.VoucherEmail, it.VoucherPassword, it.VoucherRegion, it.VoucherInstructions,
			boolToInt(it.AutoRedeem), it.RedeemState, boolToInt(it.RedeemRetryable), it.RedeemUpstreamOrderNo,
			it.RedeemMessage, it.RedeemedAccount, formatNullTime(it.RedeemedAt), it.RedeemUpdatedAt, it.AttemptsJSON,
			it.PendingAccount, it.PendingLink, it.PendingCountry, it.PendingIdempotencyKey,
			it.SubmitAttemptCount, formatNullTime(it.NextSubmitAt), formatNullTime(it.LastPolledAt), nowStr, nowStr)
		if err != nil {
			return fmt.Errorf("insert order item seq=%d: %w", it.Seq, err)
		}
		if id, err := res.LastInsertId(); err == nil && id > 0 {
			it.ID = id
		}
	}

	return tx.Commit()
}

// DeleteUnpurchasedOrder deletes an unpurchased order row so Dujiao-Next can retry with the same downstream_order_no.
func (s *Store) DeleteUnpurchasedOrder(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM orders WHERE id = ? AND fateai_order_no = ''`, id)
	return err
}

// UpdateOrderIdempotency persists a new idempotencyKey and expectedUnitPriceFen prior to reconfirming after 409 price_changed.
func (s *Store) UpdateOrderIdempotency(ctx context.Context, id int64, newKey string, newExpectedPriceFen int64) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE orders SET
	order_idempotency_key = ?,
	expected_unit_price_fen = ?,
	updated_at = ?
WHERE id = ? AND fateai_order_no = ''
`, newKey, newExpectedPriceFen, time.Now().UTC().Format(time.RFC3339Nano), id)
	return err
}

// UpdateOrderDelivery updates fulfillment payload/status and optionally queues a Dujiao-Next callback.
func (s *Store) UpdateOrderDelivery(ctx context.Context, orderID int64, status, payload, dataJSON string, deliveredAt *time.Time, enqueueCallback bool) error {
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	if enqueueCallback {
		_, err := s.db.ExecContext(ctx, `
UPDATE orders SET
	status = ?,
	fulfillment_payload = ?,
	fulfillment_data_json = ?,
	delivered_at = COALESCE(delivered_at, ?),
	callback_status = CASE WHEN callback_url != '' THEN 'pending' ELSE 'none' END,
	callback_retry_count = 0,
	callback_next_retry_at = CASE WHEN callback_url != '' THEN ? ELSE NULL END,
	updated_at = ?
WHERE id = ?
`, status, payload, dataJSON, formatNullTime(deliveredAt), nowStr, nowStr, orderID)
		return err
	}
	_, err := s.db.ExecContext(ctx, `
UPDATE orders SET
	status = ?,
	fulfillment_payload = ?,
	fulfillment_data_json = ?,
	delivered_at = COALESCE(delivered_at, ?),
	updated_at = ?
WHERE id = ?
`, status, payload, dataJSON, formatNullTime(deliveredAt), nowStr, orderID)
	return err
}

// UpdateOrderCallbackState records callback delivery attempt result.
func (s *Store) UpdateOrderCallbackState(ctx context.Context, orderID int64, status string, retryCount int, nextRetryAt *time.Time, lastErr string) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE orders SET
	callback_status = ?,
	callback_retry_count = ?,
	callback_next_retry_at = ?,
	callback_last_error = ?,
	updated_at = ?
WHERE id = ?
`, status, retryCount, formatNullTime(nextRetryAt), lastErr, time.Now().UTC().Format(time.RFC3339Nano), orderID)
	return err
}

// ForceEnqueueCallback resets callback status to pending for manual retry.
func (s *Store) ForceEnqueueCallback(ctx context.Context, orderID int64) error {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(ctx, `
UPDATE orders SET
	callback_status = 'pending',
	callback_retry_count = 0,
	callback_next_retry_at = ?,
	callback_last_error = '',
	updated_at = ?
WHERE id = ? AND callback_url != ''
`, nowStr, nowStr, orderID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

const orderSelectCols = `
SELECT id, downstream_order_no, trace_id, callback_url, catalog_item_id,
       fateai_product_id, fateai_product_type, mode, quantity,
       manual_form_json, order_idempotency_key, expected_unit_price_fen,
       fateai_order_no, fateai_order_status, unit_price_fen, total_fen,
       currency, status, portal_token, fulfillment_payload, fulfillment_data_json,
       delivered_at, callback_status, callback_retry_count, callback_next_retry_at,
       callback_last_error, last_error, created_at, updated_at
FROM orders`

func (s *Store) GetOrderByID(ctx context.Context, id int64) (*Order, error) {
	row := s.db.QueryRowContext(ctx, orderSelectCols+` WHERE id = ?`, id)
	o, err := scanOrder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return o, err
}

func (s *Store) GetOrderByDownstreamNo(ctx context.Context, downstreamNo string) (*Order, error) {
	row := s.db.QueryRowContext(ctx, orderSelectCols+` WHERE downstream_order_no = ?`, downstreamNo)
	o, err := scanOrder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return o, err
}

func (s *Store) GetOrderByPortalToken(ctx context.Context, token string) (*Order, error) {
	row := s.db.QueryRowContext(ctx, orderSelectCols+` WHERE portal_token = ?`, token)
	o, err := scanOrder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return o, err
}

func (s *Store) ListDueCallbacks(ctx context.Context, now time.Time, limit int) ([]Order, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, orderSelectCols+`
WHERE callback_status = 'pending' AND callback_url != ''
  AND (callback_next_retry_at IS NULL OR callback_next_retry_at <= ?)
ORDER BY id ASC LIMIT ?
`, now.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []Order
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, *o)
	}
	return list, rows.Err()
}

func (s *Store) ListOrders(ctx context.Context, status string, limit, offset int) ([]Order, int, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	var where string
	var countArgs []any
	var listArgs []any
	if strings.TrimSpace(status) != "" {
		where = " WHERE status = ?"
		countArgs = append(countArgs, strings.TrimSpace(status))
		listArgs = append(listArgs, strings.TrimSpace(status))
	}
	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders"+where, countArgs...).Scan(&total); err != nil {
		return nil, 0, err
	}
	listArgs = append(listArgs, limit, offset)
	rows, err := s.db.QueryContext(ctx, orderSelectCols+where+` ORDER BY id DESC LIMIT ? OFFSET ?`, listArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var orders []Order
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, 0, err
		}
		orders = append(orders, *o)
	}
	return orders, total, rows.Err()
}

const orderItemSelectCols = `
SELECT id, order_id, seq, item_type, sku, card_code, card_status, expires_at,
       voucher_raw, voucher_email, voucher_password, voucher_region, voucher_instructions,
       auto_redeem, redeem_state, redeem_retryable, redeem_upstream_order_no,
       redeem_message, redeemed_account, redeemed_at, redeem_updated_at, attempts_json,
       pending_account, pending_link, pending_country, pending_idempotency_key,
       submit_attempt_count, next_submit_at, last_polled_at, created_at, updated_at
FROM order_items`

func (s *Store) ListOrderItems(ctx context.Context, orderID int64) ([]OrderItem, error) {
	rows, err := s.db.QueryContext(ctx, orderItemSelectCols+` WHERE order_id = ? ORDER BY seq ASC`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []OrderItem
	for rows.Next() {
		it, err := scanOrderItem(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, *it)
	}
	return list, rows.Err()
}

func (s *Store) GetOrderItemByID(ctx context.Context, id int64) (*OrderItem, error) {
	row := s.db.QueryRowContext(ctx, orderItemSelectCols+` WHERE id = ?`, id)
	it, err := scanOrderItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return it, err
}

func (s *Store) GetOrderItemByCardCode(ctx context.Context, cardCode string) (*OrderItem, error) {
	row := s.db.QueryRowContext(ctx, orderItemSelectCols+` WHERE card_code = ? LIMIT 1`, strings.TrimSpace(cardCode))
	it, err := scanOrderItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return it, err
}

func (s *Store) GetOrderItemByOrderNoAndCardCode(ctx context.Context, downstreamOrderNo, cardCode string) (*OrderItem, *Order, error) {
	o, err := s.GetOrderByDownstreamNo(ctx, strings.TrimSpace(downstreamOrderNo))
	if err != nil {
		return nil, nil, err
	}
	row := s.db.QueryRowContext(ctx, orderItemSelectCols+` WHERE order_id = ? AND UPPER(card_code) = UPPER(?) LIMIT 1`, o.ID, strings.TrimSpace(cardCode))
	it, err := scanOrderItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	return it, o, nil
}

// ScheduleItemRedeemSubmit queues a new redeem attempt with a brand new idempotencyKey.
func (s *Store) ScheduleItemRedeemSubmit(ctx context.Context, itemID int64, account, link, country, idempotencyKey string, nextSubmitAt time.Time) error {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(ctx, `
UPDATE order_items SET
	redeem_state = ?,
	redeem_retryable = 0,
	redeem_message = '',
	pending_account = ?,
	pending_link = ?,
	pending_country = ?,
	pending_idempotency_key = ?,
	submit_attempt_count = submit_attempt_count + 1,
	next_submit_at = ?,
	updated_at = ?
WHERE id = ?
`, RedeemStatePendingSubmit, account, link, country, idempotencyKey,
		nextSubmitAt.UTC().Format(time.RFC3339Nano), nowStr, itemID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListDuePendingSubmits(ctx context.Context, now time.Time, limit int) ([]OrderItem, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, orderItemSelectCols+`
WHERE redeem_state = ? AND pending_link != ''
  AND (next_submit_at IS NULL OR next_submit_at <= ?)
ORDER BY id ASC LIMIT ?
`, RedeemStatePendingSubmit, now.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []OrderItem
	for rows.Next() {
		it, err := scanOrderItem(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, *it)
	}
	return list, rows.Err()
}

func (s *Store) UpdateItemSubmitRetry(ctx context.Context, itemID int64, msg string, nextSubmitAt time.Time) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE order_items SET
	redeem_message = ?,
	next_submit_at = ?,
	updated_at = ?
WHERE id = ?
`, msg, nextSubmitAt.UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), itemID)
	return err
}

// MarkItemSubmitTerminalError clears pending_link and moves an item out of pending_submit when submission is rejected permanently.
func (s *Store) MarkItemSubmitTerminalError(ctx context.Context, itemID int64, state string, retryable bool, msg string) (*OrderItem, error) {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `
UPDATE order_items SET
	redeem_state = ?,
	redeem_retryable = ?,
	redeem_message = ?,
	pending_account = '',
	pending_link = '',
	pending_country = '',
	pending_idempotency_key = '',
	next_submit_at = NULL,
	updated_at = ?
WHERE id = ?
`, state, boolToInt(retryable), msg, nowStr, itemID)
	if err != nil {
		return nil, err
	}
	return s.GetOrderItemByID(ctx, itemID)
}

// ApplyRedeemStatus updates an item from a FateAI RedeemStatus snapshot, deduplicating by (cardCode, updatedAt).
// When clearPending is true (e.g., immediately after POST /redeem/submit succeeds), pending_link is wiped.
func (s *Store) ApplyRedeemStatus(ctx context.Context, status fateai.RedeemStatus, clearPending bool) (*OrderItem, bool, error) {
	existing, err := s.GetOrderItemByCardCode(ctx, status.CardCode)
	if err != nil {
		return nil, false, err
	}

	// Dedupe inclusive cursor events by (cardCode, updatedAt) unless clearing pending submit state.
	if !clearPending && existing.RedeemUpdatedAt != "" && status.UpdatedAt != "" &&
		existing.RedeemUpdatedAt == status.UpdatedAt && existing.RedeemState == status.State {
		return existing, false, nil
	}

	attemptsBytes, _ := json.Marshal(status.Attempts)
	if len(attemptsBytes) == 0 {
		attemptsBytes = []byte("[]")
	}

	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	var upstreamNo, msg, redeemedAccount string
	if status.UpstreamOrderNo != nil {
		upstreamNo = *status.UpstreamOrderNo
	}
	if status.Message != nil {
		msg = *status.Message
	}
	if status.RedeemedAccount != nil {
		redeemedAccount = *status.RedeemedAccount
	}
	var redeemedAt, expiresAt *string
	if status.RedeemedAt != nil && strings.TrimSpace(*status.RedeemedAt) != "" {
		redeemedAt = status.RedeemedAt
	}
	if status.ExpiresAt != nil && strings.TrimSpace(*status.ExpiresAt) != "" {
		expiresAt = status.ExpiresAt
	}

	if clearPending {
		_, err = s.db.ExecContext(ctx, `
UPDATE order_items SET
	card_status = ?,
	expires_at = COALESCE(?, expires_at),
	redeem_state = ?,
	redeem_retryable = ?,
	redeem_upstream_order_no = ?,
	redeem_message = ?,
	redeemed_account = ?,
	redeemed_at = ?,
	redeem_updated_at = ?,
	attempts_json = ?,
	pending_account = '',
	pending_link = '',
	pending_country = '',
	pending_idempotency_key = '',
	next_submit_at = NULL,
	last_polled_at = ?,
	updated_at = ?
WHERE id = ?
`, status.CardStatus, expiresAt, status.State, boolToInt(status.Retryable),
			upstreamNo, msg, redeemedAccount, redeemedAt, status.UpdatedAt,
			string(attemptsBytes), nowStr, nowStr, existing.ID)
	} else {
		_, err = s.db.ExecContext(ctx, `
UPDATE order_items SET
	card_status = ?,
	expires_at = COALESCE(?, expires_at),
	redeem_state = ?,
	redeem_retryable = ?,
	redeem_upstream_order_no = ?,
	redeem_message = ?,
	redeemed_account = ?,
	redeemed_at = ?,
	redeem_updated_at = ?,
	attempts_json = ?,
	last_polled_at = ?,
	updated_at = ?
WHERE id = ?
`, status.CardStatus, expiresAt, status.State, boolToInt(status.Retryable),
			upstreamNo, msg, redeemedAccount, redeemedAt, status.UpdatedAt,
			string(attemptsBytes), nowStr, nowStr, existing.ID)
	}
	if err != nil {
		return nil, false, err
	}

	updated, err := s.GetOrderItemByID(ctx, existing.ID)
	if err != nil {
		return nil, false, err
	}
	return updated, true, nil
}

func (s *Store) ListActiveRedeemItems(ctx context.Context, limit int) ([]OrderItem, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, orderItemSelectCols+`
WHERE item_type = ? AND redeem_state IN (?, ?)
ORDER BY id ASC LIMIT ?
`, fateai.ItemTypeRedeemCard, fateai.RedeemStateQueued, fateai.RedeemStateProcessing, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []OrderItem
	for rows.Next() {
		it, err := scanOrderItem(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, *it)
	}
	return list, rows.Err()
}

func (s *Store) ListManualReviewItemsDue(ctx context.Context, cutoff time.Time, limit int) ([]OrderItem, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, orderItemSelectCols+`
WHERE item_type = ? AND redeem_state = ?
  AND (last_polled_at IS NULL OR last_polled_at <= ?)
ORDER BY id ASC LIMIT ?
`, fateai.ItemTypeRedeemCard, fateai.RedeemStateManualReview, cutoff.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []OrderItem
	for rows.Next() {
		it, err := scanOrderItem(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, *it)
	}
	return list, rows.Err()
}

func (s *Store) TouchItemLastPolled(ctx context.Context, itemID int64, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE order_items SET last_polled_at = ? WHERE id = ?`, now.UTC().Format(time.RFC3339Nano), itemID)
	return err
}

func (s *Store) CountRedeemStates(ctx context.Context) (active int, pendingSubmit int, manualReview int, err error) {
	err = s.db.QueryRowContext(ctx, `
SELECT
	COALESCE(SUM(CASE WHEN redeem_state IN ('queued','processing') THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN redeem_state = 'pending_submit' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN redeem_state = 'manual_review' THEN 1 ELSE 0 END), 0)
FROM order_items WHERE item_type = 'redeem_card'
`).Scan(&active, &pendingSubmit, &manualReview)
	return
}

func (s *Store) GetSyncState(ctx context.Context, key string) (string, error) {
	var val string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM sync_state WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return val, err
}

func (s *Store) SetSyncState(ctx context.Context, key, value string) error {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `
INSERT INTO sync_state (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
`, key, value, nowStr)
	return err
}

type scanner interface {
	Scan(dest ...any) error
}

func scanCatalogItem(sc scanner) (*CatalogItem, error) {
	var it CatalogItem
	var avail, active int
	var createdStr, updatedStr string
	if err := sc.Scan(
		&it.ID, &it.FateAIProductID, &it.Mode, &it.FateAIType, &it.SKU, &it.Name, &it.Region,
		&it.UnitPriceFen, &it.StandardPriceFen, &it.PriceTier, &it.StockStatus,
		&it.MaxQty, &avail, &active, &createdStr, &updatedStr,
	); err != nil {
		return nil, err
	}
	it.Available = avail != 0
	it.IsActive = active != 0
	it.CreatedAt = parseTime(createdStr)
	it.UpdatedAt = parseTime(updatedStr)
	return &it, nil
}

func scanOrder(sc scanner) (*Order, error) {
	var o Order
	var deliveredAt, cbNext sql.NullString
	var createdStr, updatedStr string
	if err := sc.Scan(
		&o.ID, &o.DownstreamOrderNo, &o.TraceID, &o.CallbackURL, &o.CatalogItemID,
		&o.FateAIProductID, &o.FateAIProductType, &o.Mode, &o.Quantity,
		&o.ManualFormJSON, &o.OrderIdempotencyKey, &o.ExpectedUnitPriceFen,
		&o.FateAIOrderNo, &o.FateAIOrderStatus, &o.UnitPriceFen, &o.TotalFen,
		&o.Currency, &o.Status, &o.PortalToken, &o.FulfillmentPayload, &o.FulfillmentDataJSON,
		&deliveredAt, &o.CallbackStatus, &o.CallbackRetryCount, &cbNext,
		&o.CallbackLastError, &o.LastError, &createdStr, &updatedStr,
	); err != nil {
		return nil, err
	}
	o.DeliveredAt = parseNullTime(deliveredAt)
	o.CallbackNextRetryAt = parseNullTime(cbNext)
	o.CreatedAt = parseTime(createdStr)
	o.UpdatedAt = parseTime(updatedStr)
	return &o, nil
}

func scanOrderItem(sc scanner) (*OrderItem, error) {
	var it OrderItem
	var expiresAt, redeemedAt, nextSubmit, lastPolled sql.NullString
	var autoRedeem, retryable int
	var createdStr, updatedStr string
	if err := sc.Scan(
		&it.ID, &it.OrderID, &it.Seq, &it.ItemType, &it.SKU, &it.CardCode, &it.CardStatus, &expiresAt,
		&it.VoucherRaw, &it.VoucherEmail, &it.VoucherPassword, &it.VoucherRegion, &it.VoucherInstructions,
		&autoRedeem, &it.RedeemState, &retryable, &it.RedeemUpstreamOrderNo,
		&it.RedeemMessage, &it.RedeemedAccount, &redeemedAt, &it.RedeemUpdatedAt, &it.AttemptsJSON,
		&it.PendingAccount, &it.PendingLink, &it.PendingCountry, &it.PendingIdempotencyKey,
		&it.SubmitAttemptCount, &nextSubmit, &lastPolled, &createdStr, &updatedStr,
	); err != nil {
		return nil, err
	}
	it.AutoRedeem = autoRedeem != 0
	it.RedeemRetryable = retryable != 0
	it.ExpiresAt = parseNullTime(expiresAt)
	it.RedeemedAt = parseNullTime(redeemedAt)
	it.NextSubmitAt = parseNullTime(nextSubmit)
	it.LastPolledAt = parseNullTime(lastPolled)
	it.CreatedAt = parseTime(createdStr)
	it.UpdatedAt = parseTime(updatedStr)
	return &it, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func formatNullTime(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func parseNullTime(ns sql.NullString) *time.Time {
	if !ns.Valid || strings.TrimSpace(ns.String) == "" {
		return nil
	}
	t := parseTime(ns.String)
	if t.IsZero() {
		return nil
	}
	return &t
}

func parseTime(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC()
	}
	return time.Time{}
}
