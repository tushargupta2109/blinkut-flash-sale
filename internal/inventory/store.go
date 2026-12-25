// Package inventory owns stock. It is the only code that may change how many
// units of a product a store has.
package inventory

import (
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/outbox"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
)

//go:embed schema.sql
var schema string

var (
	ErrNotFound  = errors.New("not found")
	ErrSoldOut   = errors.New("sold out")
	ErrTooFew    = errors.New("fewer are left than you asked for")
	ErrBusy      = errors.New("too many requests waiting")
	ErrReleased  = errors.New("reservation was already released")
	ErrConfirmed = errors.New("reservation was already confirmed")
)

// SKU is one product in one store. Stock is counted, locked and ordered per SKU.
type SKU struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
}

type Stock struct {
	SKU
	Total     int64 `json:"total"`
	Available int64 `json:"available"`
	Reserved  int64 `json:"reserved"`
	Sold      int64 `json:"sold"`
	Version   int64 `json:"version"`
}

type Status string

const (
	Held      Status = "HELD"
	Confirmed Status = "CONFIRMED"
	Released  Status = "RELEASED"
	Expired   Status = "EXPIRED"
)

type Reservation struct {
	ID string `json:"reservation_id"`
	SKU
	UserID    string    `json:"user_id"`
	Qty       int64     `json:"qty"`
	Status    Status    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Event is what other services learn about a change. It carries the full stock
// numbers, not a difference, so handling the same event twice does no harm.
type Event struct {
	ID             string    `json:"event_id"`
	Type           string    `json:"type"` // always "stock.changed"
	Reason         string    `json:"reason"`
	Stock          Stock     `json:"stock"`
	ReservationIDs []string  `json:"reservation_ids,omitempty"`
	OccurredAt     time.Time `json:"occurred_at"`
}

type Store struct {
	db  *pgxpool.Pool
	ttl time.Duration
}

func NewStore(db *pgxpool.Pool, ttl time.Duration) *Store {
	return &Store{db: db, ttl: ttl}
}

func (s *Store) Migrate(ctx context.Context) error {
	return pg.Migrate(ctx, s.db, schema, outbox.Schema)
}

// SetStock starts a product again with the given number of units. Open holds are
// released, because the units they held no longer exist.
func (s *Store) SetStock(ctx context.Context, sku SKU, units int64) (Stock, error) {
	var out Stock
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Make sure the row exists, so that there is something to lock.
		_, err := tx.Exec(ctx, `
			INSERT INTO stock (store_id, product_id, total, available, reserved, sold, version)
			VALUES ($1, $2, 0, 0, 0, 0, 0) ON CONFLICT DO NOTHING`, sku.StoreID, sku.ProductID)
		if err != nil {
			return err
		}
		st, err := lockStock(ctx, tx, sku)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE reservations SET status = 'RELEASED'
			WHERE store_id = $1 AND product_id = $2 AND status = 'HELD'`, sku.StoreID, sku.ProductID)
		if err != nil {
			return err
		}
		st.Total, st.Available, st.Reserved, st.Sold = units, units, 0, 0
		out, err = saveStock(ctx, tx, st, "stock_set", nil)
		return err
	})
	return out, err
}

// SeedDemo fills an empty database with the sale from the brief: 20 products in 500
// stores, 50,000 units in all. It adds no stock if there is any already.
//
// The stores are made up: 50 in each of 10 cities, in a spiral up to 12 km from the
// centre. 137.5 degrees between two stores spreads them evenly.
func (s *Store) SeedDemo(ctx context.Context) (int64, error) {
	var added int64
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO stores (store_id, lat, lng)
			SELECT 'store-' || (city - 1) * 50 + n,
				lat + 12 * sqrt(n / 50.0) * sind(n * 137.5) / 111.2,
				lng + 12 * sqrt(n / 50.0) * cosd(n * 137.5) / (111.2 * cosd(lat))
			FROM generate_series(1, 50) n, (VALUES
				(1, 12.97, 77.59), (2, 28.61, 77.21), (3, 19.08, 72.88), (4, 17.39, 78.49), (5, 13.08, 80.27),
				(6, 18.52, 73.86), (7, 22.57, 88.36), (8, 23.02, 72.57), (9, 26.91, 75.79), (10, 26.85, 80.95)
			) AS cities (city, lat, lng)
			ON CONFLICT DO NOTHING`)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO stock (store_id, product_id, total, available, reserved, sold, version)
			SELECT 'store-' || s, 'p' || p, 5, 5, 0, 0, 1
			FROM generate_series(1, 500) s, generate_series(1, 20) p
			WHERE NOT EXISTS (SELECT 1 FROM stock)
			ON CONFLICT DO NOTHING`)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		added = tag.RowsAffected()
		_, err = tx.Exec(ctx, `
			INSERT INTO outbox (event_key, payload)
			SELECT store_id || ':' || product_id, jsonb_build_object(
				'event_id', 'evt_seed_' || store_id || '_' || product_id, 'type', 'stock.changed', 'reason', 'stock_set',
				'stock', to_jsonb(stock), 'occurred_at', now())
			FROM stock`)
		return err
	})
	return added, err
}

func (s *Store) GetStock(ctx context.Context, sku SKU) (Stock, error) {
	return scanStock(sku, s.db.QueryRow(ctx, `
		SELECT total, available, reserved, sold, version FROM stock
		WHERE store_id = $1 AND product_id = $2`, sku.StoreID, sku.ProductID))
}

func (s *Store) GetReservation(ctx context.Context, id string) (Reservation, error) {
	r := Reservation{ID: id}
	err := s.db.QueryRow(ctx, `
		SELECT store_id, product_id, user_id, qty, status, expires_at
		FROM reservations WHERE id = $1`, id).
		Scan(&r.StoreID, &r.ProductID, &r.UserID, &r.Qty, &r.Status, &r.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

type ReserveRequest struct {
	UserID string
	Qty    int64
	Key    string // optional; repeating a key returns the first reservation
}

type idemKey struct{ user, key string }

type Result struct {
	Reservation Reservation
	Err         error // ErrSoldOut when none are left, ErrTooFew when some are
}

// ReserveBatch answers many requests for one SKU in a single transaction. The
// results are in the same order as the requests.
func (s *Store) ReserveBatch(ctx context.Context, sku SKU, reqs []ReserveRequest) ([]Result, error) {
	results := make([]Result, len(reqs))
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		st, err := lockStock(ctx, tx, sku)
		if err != nil {
			return err
		}

		// We hold the lock, so nobody else can change st while we share it out.
		expires := time.Now().Add(s.ttl).UTC().Truncate(time.Microsecond)
		seen, err := findByKey(ctx, tx, sku, reqs)
		if err != nil {
			return err
		}
		var ids, users, keys []string
		var qtys []int64
		for i, r := range reqs {
			k := idemKey{r.UserID, r.Key}
			if first, ok := seen[k]; ok && r.Key != "" {
				results[i].Reservation = first
				continue
			}
			if r.Qty > st.Available {
				results[i].Err = ErrTooFew
				if st.Available == 0 {
					results[i].Err = ErrSoldOut
				}
				continue
			}
			st.Available -= r.Qty
			st.Reserved += r.Qty
			id := "rsv_" + rand.Text()
			results[i].Reservation = Reservation{
				ID: id, SKU: sku, UserID: r.UserID, Qty: r.Qty, Status: Held, ExpiresAt: expires,
			}
			seen[k] = results[i].Reservation // the same key may be in this batch twice
			ids, users, keys = append(ids, id), append(users, r.UserID), append(keys, r.Key)
			qtys = append(qtys, r.Qty)
		}
		if len(ids) == 0 {
			return nil
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO reservations (id, store_id, product_id, user_id, qty, idem_key, status, expires_at)
			SELECT id, $1, $2, user_id, qty, NULLIF(key, ''), 'HELD', $3
			FROM unnest($4::text[], $5::text[], $6::bigint[], $7::text[]) AS r (id, user_id, qty, key)`,
			sku.StoreID, sku.ProductID, expires, ids, users, qtys, keys)
		if err != nil {
			return err
		}
		_, err = saveStock(ctx, tx, st, "reserved", ids)
		return err
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// findByKey returns the reservations that these requests already made earlier. It
// runs under the stock lock, so a repeat cannot slip in between check and insert.
func findByKey(ctx context.Context, tx pgx.Tx, sku SKU, reqs []ReserveRequest) (map[idemKey]Reservation, error) {
	seen := make(map[idemKey]Reservation)
	var users, keys []string
	for _, r := range reqs {
		if r.Key != "" {
			users, keys = append(users, r.UserID), append(keys, r.Key)
		}
	}
	if len(keys) == 0 {
		return seen, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT r.id, r.user_id, r.idem_key, r.qty, r.status, r.expires_at
		FROM reservations r JOIN unnest($3::text[], $4::text[]) AS k (user_id, key)
			ON r.user_id = k.user_id AND r.idem_key = k.key
		WHERE r.store_id = $1 AND r.product_id = $2`, sku.StoreID, sku.ProductID, users, keys)
	if err != nil {
		return nil, err
	}
	r := Reservation{SKU: sku}
	var key string
	_, err = pgx.ForEachRow(rows, []any{&r.ID, &r.UserID, &key, &r.Qty, &r.Status, &r.ExpiresAt}, func() error {
		seen[idemKey{r.UserID, key}] = r
		return nil
	})
	return seen, err
}

// Confirm turns a hold into a sale, after payment. Confirming twice is safe.
//
// A payment can arrive after its hold expired. The units went back on sale, so we
// take them again if they are still there. If not, it returns ErrSoldOut and the
// caller must refund.
func (s *Store) Confirm(ctx context.Context, id string) (Reservation, error) {
	return s.closeOne(ctx, id, Confirmed)
}

// Release gives a hold back, for example after a failed payment. Releasing twice
// is safe, and so is releasing a hold that already expired.
func (s *Store) Release(ctx context.Context, id string) (Reservation, error) {
	return s.closeOne(ctx, id, Released)
}

func (s *Store) closeOne(ctx context.Context, id string, to Status) (Reservation, error) {
	r, err := s.GetReservation(ctx, id) // its SKU never changes, so no lock is needed
	if err != nil {
		return r, err
	}
	results, err := s.CloseBatch(ctx, r.SKU, to, []string{id})
	if err != nil {
		return r, err
	}
	return results[0].Reservation, results[0].Err
}

// CloseBatch confirms or releases many reservations of one SKU in a single
// transaction. The results are in the same order as the ids.
func (s *Store) CloseBatch(ctx context.Context, sku SKU, to Status, ids []string) ([]Result, error) {
	results := make([]Result, len(ids))
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		st, err := lockStock(ctx, tx, sku)
		if err != nil {
			return err
		}
		found, err := findByID(ctx, tx, sku, ids)
		if err != nil {
			return err
		}
		var changed, moved []string // moved are those that also changed the stock
		for i, id := range ids {
			r, ok := found[id]
			if !ok {
				results[i].Err = ErrNotFound
				continue
			}
			before := st
			err := closeHold(r, to, &st)
			if err == nil && r.Status != to {
				r.Status = to
				found[id] = r // the same id may be in this batch twice
				changed = append(changed, id)
				if st != before {
					moved = append(moved, id)
				}
			}
			results[i] = Result{Reservation: r, Err: err}
		}
		if len(changed) == 0 {
			return nil
		}
		if _, err = tx.Exec(ctx, `UPDATE reservations SET status = $2 WHERE id = ANY($1)`, changed, to); err != nil {
			return err
		}
		if len(moved) == 0 {
			return nil
		}
		reason := "released"
		if to == Confirmed {
			reason = "confirmed"
		}
		_, err = saveStock(ctx, tx, st, reason, moved)
		return err
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// closeHold moves the units of r in st for its new status. On an error, and for a
// repeat of a call that already worked, st stays as it was.
func closeHold(r Reservation, to Status, st *Stock) error {
	switch {
	case r.Status == to:
		return nil
	case r.Status == Released:
		return ErrReleased
	case r.Status == Confirmed:
		return ErrConfirmed
	case r.Status == Expired && to == Released:
		return nil // the units are already back; this only closes the door on a late payment
	case r.Status == Expired && st.Available < r.Qty:
		return ErrSoldOut
	case r.Status == Expired:
		st.Available -= r.Qty
	default:
		st.Reserved -= r.Qty
	}
	if to == Confirmed {
		st.Sold += r.Qty
	} else {
		st.Available += r.Qty
	}
	return nil
}

func findByID(ctx context.Context, tx pgx.Tx, sku SKU, ids []string) (map[string]Reservation, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, user_id, qty, status, expires_at FROM reservations
		WHERE id = ANY($1) AND store_id = $2 AND product_id = $3`, ids, sku.StoreID, sku.ProductID)
	if err != nil {
		return nil, err
	}
	found := make(map[string]Reservation)
	r := Reservation{SKU: sku}
	_, err = pgx.ForEachRow(rows, []any{&r.ID, &r.UserID, &r.Qty, &r.Status, &r.ExpiresAt}, func() error {
		found[r.ID] = r
		return nil
	})
	return found, err
}

// ExpireDue puts back the units of overdue holds and returns how many holds it
// closed. It handles up to maxSKUs products, each in its own short transaction.
func (s *Store) ExpireDue(ctx context.Context, maxSKUs int) (int, error) {
	rows, err := s.db.Query(ctx, `
		SELECT DISTINCT store_id, product_id FROM reservations
		WHERE status = 'HELD' AND expires_at <= now() LIMIT $1`, maxSKUs)
	if err != nil {
		return 0, err
	}
	skus, err := pgx.CollectRows(rows, pgx.RowToStructByPos[SKU])
	if err != nil {
		return 0, err
	}

	closed := 0
	for _, sku := range skus {
		n, err := s.expireSKU(ctx, sku)
		if err != nil {
			return closed, fmt.Errorf("expire %s/%s: %w", sku.StoreID, sku.ProductID, err)
		}
		closed += n
	}
	return closed, nil
}

func (s *Store) expireSKU(ctx context.Context, sku SKU) (int, error) {
	var ids []string
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		st, err := lockStock(ctx, tx, sku)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			UPDATE reservations SET status = 'EXPIRED'
			WHERE store_id = $1 AND product_id = $2 AND status = 'HELD' AND expires_at <= now()
			RETURNING id, qty`, sku.StoreID, sku.ProductID)
		if err != nil {
			return err
		}
		var id string
		var qty int64
		_, err = pgx.ForEachRow(rows, []any{&id, &qty}, func() error {
			ids = append(ids, id)
			st.Reserved -= qty
			st.Available += qty
			return nil
		})
		if err != nil || len(ids) == 0 {
			return err
		}
		_, err = saveStock(ctx, tx, st, "expired", ids)
		return err
	})
	if err != nil {
		return 0, err
	}
	return len(ids), nil
}

// lockStock must be the first lock every transaction takes. FOR UPDATE makes any
// other transaction for the same SKU wait here until this one ends.
func lockStock(ctx context.Context, tx pgx.Tx, sku SKU) (Stock, error) {
	return scanStock(sku, tx.QueryRow(ctx, `
		SELECT total, available, reserved, sold, version FROM stock
		WHERE store_id = $1 AND product_id = $2 FOR UPDATE`, sku.StoreID, sku.ProductID))
}

func scanStock(sku SKU, row pgx.Row) (Stock, error) {
	st := Stock{SKU: sku}
	err := row.Scan(&st.Total, &st.Available, &st.Reserved, &st.Sold, &st.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return st, ErrNotFound
	}
	return st, err
}

// saveStock writes the new numbers and the event about them together. The caller
// must hold the lock from lockStock.
func saveStock(ctx context.Context, tx pgx.Tx, st Stock, reason string, ids []string) (Stock, error) {
	st.Version++
	_, err := tx.Exec(ctx, `
		UPDATE stock SET total = $3, available = $4, reserved = $5, sold = $6, version = $7
		WHERE store_id = $1 AND product_id = $2`,
		st.StoreID, st.ProductID, st.Total, st.Available, st.Reserved, st.Sold, st.Version)
	if err != nil {
		return st, err
	}
	err = outbox.Add(ctx, tx, st.StoreID+":"+st.ProductID, Event{
		ID: "evt_" + rand.Text(), Type: "stock.changed", Reason: reason,
		Stock: st, ReservationIDs: ids, OccurredAt: time.Now().UTC(),
	})
	return st, err
}
