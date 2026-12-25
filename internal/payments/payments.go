// Package payments is a mock payment provider. Like a real one it answers later,
// through signed webhooks that can be late, lost or sent twice.
package payments

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/signing"
)

//go:embed schema.sql
var schema string

type Status string

const (
	Pending   Status = "PENDING"
	Succeeded Status = "SUCCEEDED"
	Failed    Status = "FAILED"
	Cancelled Status = "CANCELLED"
	Refunded  Status = "REFUNDED"
)

// A scenario makes the mock behave in a chosen way, like a provider's test cards.
const (
	Success     = "success"
	Decline     = "decline"
	NoAnswer    = "no_answer"    // the charge stays pending for ever
	LostWebhook = "lost_webhook" // the customer pays, but we are never told
)

func ValidScenario(s string) bool {
	return s == Success || s == Decline || s == NoAnswer || s == LostWebhook
}

const (
	batch       = 64
	lease       = 15 * time.Second // must be longer than one webhook call can take
	maxAttempts = 12
)

type Config struct {
	WebhookURL, WebhookSecret string
	// Each charge finishes after a random time between these two.
	MinDelay, MaxDelay time.Duration
	// How often the first webhook is dropped, and how often one is sent twice.
	DropRate, DuplicateRate float64
}

type Charge struct {
	OrderID  string `json:"order_id"`
	ID       string `json:"payment_id"`
	Amount   int64  `json:"amount"`
	Scenario string `json:"scenario"`
	Status   Status `json:"status"`
	attempts int
	request  string
}

// Webhook is the body we send to checkout. Amount is in paise.
type Webhook struct {
	EventID   string `json:"event_id"`
	Type      string `json:"type"` // "payment.succeeded" or "payment.failed"
	OrderID   string `json:"order_id"`
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
}

type Service struct {
	db   *pgxpool.Pool
	cfg  Config
	log  *slog.Logger
	http *http.Client
}

func New(db *pgxpool.Pool, cfg Config, log *slog.Logger) *Service {
	return &Service{db: db, cfg: cfg, log: log, http: &http.Client{Timeout: 5 * time.Second}}
}

func (s *Service) Migrate(ctx context.Context) error { return pg.Migrate(ctx, s.db, schema) }

const columns = `order_id, id, amount, scenario, status, attempts, request_id`

func scan(row pgx.Row) (c Charge, err error) {
	err = row.Scan(&c.OrderID, &c.ID, &c.Amount, &c.Scenario, &c.Status, &c.attempts, &c.request)
	return c, err
}

// Create starts a charge. Asking again for the same order returns the first one.
func (s *Service) Create(ctx context.Context, orderID string, amount int64, scenario string) (Charge, error) {
	delay := s.cfg.MinDelay + mrand.N(s.cfg.MaxDelay-s.cfg.MinDelay+1)
	_, err := s.db.Exec(ctx, `
		INSERT INTO charges (order_id, id, amount, scenario, status, next_at, request_id)
		VALUES ($1, $2, $3, $4, 'PENDING', CASE WHEN $4 = 'no_answer' THEN NULL ELSE now() + $5::interval END, $6)
		ON CONFLICT (order_id) DO NOTHING`, orderID, "pay_"+rand.Text(), amount, scenario, delay, obs.RequestID(ctx))
	if err != nil {
		return Charge{}, err
	}
	return scan(s.db.QueryRow(ctx, `SELECT `+columns+` FROM charges WHERE order_id = $1`, orderID))
}

// Cancel stops a charge that has not finished, and returns its final state. If the
// customer had already paid, the answer is SUCCEEDED and nothing is cancelled.
//
// It also works for an order it has never seen. That leaves a cancelled charge
// behind, so a delayed Create cannot charge the customer afterwards.
func (s *Service) Cancel(ctx context.Context, orderID string) (Charge, error) {
	return s.end(ctx, orderID, Cancelled, []Status{Pending})
}

// Refund returns the money, or makes sure that it is never taken.
func (s *Service) Refund(ctx context.Context, orderID string) (Charge, error) {
	return s.end(ctx, orderID, Refunded, []Status{Pending, Succeeded, Failed, Cancelled})
}

func (s *Service) end(ctx context.Context, orderID string, to Status, from []Status) (Charge, error) {
	_, err := s.db.Exec(ctx, `
		INSERT INTO charges (order_id, id, amount, scenario, status) VALUES ($1, $2, 0, 'success', $3)
		ON CONFLICT (order_id) DO UPDATE SET status = $3, next_at = NULL WHERE charges.status = ANY($4)`,
		orderID, "pay_"+rand.Text(), to, from)
	if err != nil {
		return Charge{}, err
	}
	return scan(s.db.QueryRow(ctx, `SELECT `+columns+` FROM charges WHERE order_id = $1`, orderID))
}

// Run finishes charges and sends webhooks until ctx ends.
func (s *Service) Run(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := s.runOnce(ctx)
		if err != nil && ctx.Err() == nil {
			s.log.Error("charge worker failed", "error", err)
		}
		if n < batch {
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

func (s *Service) runOnce(ctx context.Context) (int, error) {
	// Taking a charge moves its next_at forward. If we crash now, it comes due again.
	rows, err := s.db.Query(ctx, `
		UPDATE charges SET attempts = attempts + 1, next_at = now() + $1::interval
		WHERE order_id IN (
			SELECT order_id FROM charges WHERE next_at <= now()
			ORDER BY next_at LIMIT $2 FOR UPDATE SKIP LOCKED)
		RETURNING `+columns, lease, batch)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Charge, error) { return scan(r) })
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	for _, c := range due {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := obs.WithRequestID(ctx, c.request)
			if err := s.advance(ctx, c); err != nil && ctx.Err() == nil {
				s.log.WarnContext(ctx, "charge step failed", "order_id", c.OrderID, "attempt", c.attempts, "error", err)
			}
		}()
	}
	wg.Wait()
	return len(due), nil
}

func (s *Service) advance(ctx context.Context, c Charge) error {
	if c.Status == Pending {
		to := Succeeded
		if c.Scenario == Decline {
			to = Failed
		}
		// Only if it is still pending: a cancel may have come first.
		tag, err := s.db.Exec(ctx, `UPDATE charges SET status = $2 WHERE order_id = $1 AND status = 'PENDING'`, c.OrderID, to)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		c.Status = to
	}

	var sendErr error
	switch {
	case c.Scenario == LostWebhook:
	case c.attempts == 1 && mrand.Float64() < s.cfg.DropRate:
		sendErr = errors.New("webhook dropped on purpose")
	default:
		sendErr = s.send(ctx, c)
		if sendErr == nil && mrand.Float64() < s.cfg.DuplicateRate {
			sendErr = s.send(ctx, c)
		}
	}

	if sendErr == nil || c.attempts >= maxAttempts {
		_, err := s.db.Exec(ctx, `UPDATE charges SET next_at = NULL WHERE order_id = $1`, c.OrderID)
		return errors.Join(sendErr, err)
	}
	wait := min(500*time.Millisecond<<(c.attempts-1), time.Minute)
	_, err := s.db.Exec(ctx, `
		UPDATE charges SET next_at = now() + $2::interval WHERE order_id = $1 AND next_at IS NOT NULL`, c.OrderID, wait)
	return errors.Join(sendErr, err)
}

func (s *Service) send(ctx context.Context, c Charge) error {
	kind := "payment.succeeded"
	if c.Status == Failed {
		kind = "payment.failed"
	}
	body, err := json.Marshal(Webhook{
		EventID: "evt_" + c.ID, Type: kind, OrderID: c.OrderID, PaymentID: c.ID, Amount: c.Amount,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.request != "" {
		req.Header.Set(obs.RequestIDHeader, c.request)
	}
	req.Header.Set(signing.Header, signing.Sign(s.cfg.WebhookSecret, body, time.Now()))
	res, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10)) //nolint:errcheck // lets the connection be reused
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("webhook got status %d", res.StatusCode)
	}
	return nil
}

// Handler serves the provider's API, for checkout only.
func (s *Service) Handler(token string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("POST /internal/charges", func(w http.ResponseWriter, r *http.Request) {
		var in Charge
		if !httpx.ReadJSON(w, r, &in) {
			return
		}
		if in.OrderID == "" || in.Amount <= 0 || !ValidScenario(in.Scenario) {
			httpx.WriteError(w, http.StatusBadRequest, "bad_request", "order_id, a positive amount and a known scenario are required")
			return
		}
		c, err := s.Create(r.Context(), in.OrderID, in.Amount, in.Scenario)
		s.reply(w, c, err)
	})
	api.HandleFunc("POST /internal/charges/{order}/cancel", func(w http.ResponseWriter, r *http.Request) {
		c, err := s.Cancel(r.Context(), r.PathValue("order"))
		s.reply(w, c, err)
	})
	api.HandleFunc("POST /internal/charges/{order}/refund", func(w http.ResponseWriter, r *http.Request) {
		c, err := s.Refund(r.Context(), r.PathValue("order"))
		s.reply(w, c, err)
	})
	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", pg.Health(s.db))
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}

func (s *Service) reply(w http.ResponseWriter, c Charge, err error) {
	if err != nil {
		s.log.Error("request failed", "error", err)
		httpx.WriteError(w, http.StatusInternalServerError, "internal", "something went wrong")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, c)
}
