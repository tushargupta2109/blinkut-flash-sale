// Package checkout turns a reservation into a paid order. It runs a saga across
// inventory and payments: every step can be repeated, and has a way back.
package checkout

import (
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/outbox"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
)

//go:embed schema.sql
var schema string

type Status string

const (
	Created         Status = "CREATED"          // next: ask payments to charge
	AwaitingPayment Status = "AWAITING_PAYMENT" // next: wait for the webhook, until pay_by
	Paid            Status = "PAID"             // next: confirm the stock
	Cancelling      Status = "CANCELLING"       // next: give the stock back
	Refunding       Status = "REFUNDING"        // next: give the stock and the money back
	Confirmed       Status = "CONFIRMED"        // finished
	Cancelled       Status = "CANCELLED"        // finished
	Refunded        Status = "REFUNDED"         // finished
)

var (
	finished = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "orders_finished_total", Help: "Finished orders, by result and reason.",
	}, []string{"status", "reason"})
	stepFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "saga_step_failures_total", Help: "Saga steps that failed and will be retried.",
	}, []string{"status"})
)

func (s Status) finished() bool { return s == Confirmed || s == Cancelled || s == Refunded }

var (
	ErrNotFound       = errors.New("not found")
	ErrNotHeld        = errors.New("the reservation has expired or was released")
	ErrKeyReused      = errors.New("this Idempotency-Key was used for another reservation")
	ErrAmountMismatch = errors.New("the amount paid is not the amount of the order")
)

type Order struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id"`
	ReservationID string    `json:"reservation_id"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int64     `json:"qty"`
	Amount        int64     `json:"amount"`
	Status        Status    `json:"status"`
	Reason        string    `json:"reason,omitempty"`
	RequestID     string    `json:"request_id,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`

	scenario string
	payBy    time.Time
	attempts int
}

// Event tells other services that an order was created or finished.
type Event struct {
	ID         string    `json:"event_id"`
	Type       string    `json:"type"` // order.created, .confirmed, .cancelled or .refunded
	Order      Order     `json:"order"`
	OccurredAt time.Time `json:"occurred_at"`
}

type Config struct {
	UnitPrice     int64         // in paise
	PaymentWindow time.Duration // how long we wait for a payment
	WebhookSecret string
}

type Service struct {
	db        *pgxpool.Pool
	inventory *httpx.Client
	payments  *httpx.Client
	cfg       Config
	log       *slog.Logger
	wake      chan struct{}
}

func New(db *pgxpool.Pool, inventory, payments *httpx.Client, cfg Config, log *slog.Logger) *Service {
	return &Service{db: db, inventory: inventory, payments: payments, cfg: cfg, log: log, wake: make(chan struct{}, 1)}
}

func (s *Service) Migrate(ctx context.Context) error {
	return pg.Migrate(ctx, s.db, schema, outbox.Schema)
}

const columns = `id, user_id, reservation_id, store_id, product_id, qty, amount, status, reason,
	created_at, updated_at, scenario, pay_by, attempts, request_id`

func scan(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.UserID, &o.ReservationID, &o.StoreID, &o.ProductID, &o.Qty, &o.Amount, &o.Status,
		&o.Reason, &o.CreatedAt, &o.UpdatedAt, &o.scenario, &o.payBy, &o.attempts, &o.RequestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrNotFound
	}
	return o, err
}

// Get returns an order to the user it belongs to, and to nobody else.
func (s *Service) Get(ctx context.Context, id, userID string) (Order, error) {
	return scan(s.db.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE id = $1 AND user_id = $2`, id, userID))
}

type Request struct {
	UserID        string `json:"user_id"`
	ReservationID string `json:"reservation_id"`
	Key           string `json:"-"`
	// Scenario chooses how the mock payment behaves. Empty means success.
	Scenario string `json:"payment_scenario"`
}

// Checkout places an order for a reservation. Repeating it returns the same order,
// with created set to false.
func (s *Service) Checkout(ctx context.Context, in Request) (o Order, created bool, err error) {
	// A repeat must work even after the hold is gone, so look for the order first.
	o, err = scan(s.db.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE reservation_id = $1 AND user_id = $2`,
		in.ReservationID, in.UserID))
	found := err == nil
	if err != nil && !errors.Is(err, ErrNotFound) {
		return o, false, err
	}
	if !found {
		if o, err = s.newOrder(ctx, in); err != nil {
			return o, false, err
		}
	}

	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// If the same key arrives twice at once, the second insert waits for the first.
		_, err := tx.Exec(ctx, `
			INSERT INTO idempotency_keys (user_id, key, reservation_id) VALUES ($1, $2, $3)
			ON CONFLICT DO NOTHING`, in.UserID, in.Key, in.ReservationID)
		if err != nil {
			return err
		}
		var usedFor string
		err = tx.QueryRow(ctx, `SELECT reservation_id FROM idempotency_keys WHERE user_id = $1 AND key = $2`,
			in.UserID, in.Key).Scan(&usedFor)
		if err != nil {
			return err
		}
		if usedFor != in.ReservationID {
			return ErrKeyReused
		}
		if found {
			return nil
		}

		tag, err := tx.Exec(ctx, `
			INSERT INTO orders (id, user_id, reservation_id, store_id, product_id, qty, amount, scenario,
				status, pay_by, next_at, created_at, updated_at, request_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11, $11, $12)
			ON CONFLICT (reservation_id) DO NOTHING`,
			o.ID, o.UserID, o.ReservationID, o.StoreID, o.ProductID, o.Qty, o.Amount, o.scenario,
			o.Status, o.payBy, o.CreatedAt, o.RequestID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 { // another request for this reservation was faster
			o, err = scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE reservation_id = $1`, in.ReservationID))
			return err
		}
		created = true
		return addEvent(ctx, tx, o)
	})
	if err != nil {
		return Order{}, false, err
	}
	if created {
		s.poke()
	}
	return o, created, nil
}

// newOrder checks the reservation with inventory and prepares an order for it.
func (s *Service) newOrder(ctx context.Context, in Request) (Order, error) {
	var r struct {
		StoreID   string    `json:"store_id"`
		ProductID string    `json:"product_id"`
		UserID    string    `json:"user_id"`
		Qty       int64     `json:"qty"`
		Status    string    `json:"status"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	err := s.inventory.Do(ctx, http.MethodGet, "/internal/reservations/"+url.PathEscape(in.ReservationID), nil, &r)
	if hasStatus(err, http.StatusNotFound) || (err == nil && r.UserID != in.UserID) {
		return Order{}, ErrNotFound // do not reveal that someone else holds it
	}
	if err != nil {
		return Order{}, err
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if r.Status != "HELD" || !now.Before(r.ExpiresAt) {
		return Order{}, ErrNotHeld
	}
	return Order{
		ID: "ord_" + rand.Text(), UserID: in.UserID, ReservationID: in.ReservationID,
		StoreID: r.StoreID, ProductID: r.ProductID, Qty: r.Qty, Amount: r.Qty * s.cfg.UnitPrice,
		Status: Created, CreatedAt: now, UpdatedAt: now,
		RequestID: obs.RequestID(ctx), scenario: in.Scenario, payBy: now.Add(s.cfg.PaymentWindow),
	}, nil
}

// PaymentResult handles a webhook. Webhooks can come twice, late or out of order,
// so what we do depends on the order's status and not only on the message. The
// amount is checked when the webhook has one.
func (s *Service) PaymentResult(ctx context.Context, orderID string, paid bool, amount *int64) error {
	o, err := scan(s.db.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE id = $1`, orderID))
	if err != nil {
		return err
	}
	if !paid {
		_, err = s.move(ctx, orderID, Cancelling, "payment_declined", Created, AwaitingPayment)
		return err
	}
	if amount != nil && *amount != o.Amount {
		return ErrAmountMismatch
	}
	moved, err := s.move(ctx, orderID, Paid, "", Created, AwaitingPayment)
	if err != nil || moved {
		return err
	}
	// We had already given up on this order, so the money must go back. In any other
	// status this webhook is a repeat, and nothing matches.
	_, err = s.move(ctx, orderID, Refunding, "paid_after_cancel", Cancelling, Cancelled)
	return err
}

// move changes the status, but only from one of the given statuses. When two things
// happen at once, such as a payment and a timeout, the first one wins and the other
// gets false.
func (s *Service) move(ctx context.Context, id string, to Status, reason string, from ...Status) (bool, error) {
	moved := false
	var after Order
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		o, err := scan(tx.QueryRow(ctx, `
			UPDATE orders SET status = $2, reason = CASE WHEN $3 = '' THEN reason ELSE $3 END,
				attempts = 0, updated_at = now(),
				next_at = CASE WHEN $4 THEN NULL WHEN $2 = 'AWAITING_PAYMENT' THEN pay_by ELSE now() END
			WHERE id = $1 AND status = ANY($5) RETURNING `+columns, id, string(to), reason, to.finished(), from))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		moved, after = true, o
		if to.finished() {
			return addEvent(ctx, tx, o)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if !moved {
		return false, nil
	}
	s.log.InfoContext(obs.WithRequestID(ctx, after.RequestID), "order moved",
		"order_id", id, "status", to, "reason", after.Reason)
	if to.finished() {
		finished.WithLabelValues(string(to), after.Reason).Inc()
	} else {
		s.poke()
	}
	return true, nil
}

func addEvent(ctx context.Context, tx pgx.Tx, o Order) error {
	kind := map[Status]string{
		Created: "order.created", Confirmed: "order.confirmed",
		Cancelled: "order.cancelled", Refunded: "order.refunded",
	}[o.Status]
	return outbox.Add(ctx, tx, o.ID, Event{
		ID: "evt_" + rand.Text(), Type: kind, Order: o, OccurredAt: time.Now().UTC(),
	})
}

func hasStatus(err error, status int) bool {
	var se *httpx.StatusError
	return errors.As(err, &se) && se.Status == status
}
