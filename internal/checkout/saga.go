package checkout

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
)

const (
	loops       = 4
	batch       = 32
	stepTimeout = 10 * time.Second
	lease       = 15 * time.Second // longer than a step, so two workers never overlap
	idleWait    = 200 * time.Millisecond
)

// Run carries orders forward until ctx ends. Everything it needs is in the orders
// table, so after a crash the next start carries on where this one stopped.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range loops {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.loop(ctx)
		}()
	}
	wg.Wait()
}

func (s *Service) loop(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := s.runOnce(ctx)
		if err != nil && ctx.Err() == nil {
			s.log.Error("saga worker failed", "error", err)
		}
		if n == batch {
			continue // there is probably more
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-time.After(idleWait):
		}
	}
}

// poke tells a worker that there is something to do now.
func (s *Service) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) runOnce(ctx context.Context) (int, error) {
	// Taking an order moves its next_at forward by the lease. Other workers leave it
	// alone, and if we crash it comes due again.
	rows, err := s.db.Query(ctx, `
		UPDATE orders SET attempts = attempts + 1, next_at = now() + $1::interval
		WHERE id IN (
			SELECT id FROM orders WHERE next_at <= now()
			ORDER BY next_at LIMIT $2 FOR UPDATE SKIP LOCKED)
		RETURNING `+columns, lease, batch)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Order, error) { return scan(r) })
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	for _, o := range due {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stepCtx, cancel := context.WithTimeout(obs.WithRequestID(ctx, o.RequestID), stepTimeout)
			defer cancel()
			if err := s.step(stepCtx, o); err != nil && ctx.Err() == nil {
				stepFailures.WithLabelValues(string(o.Status)).Inc()
				s.log.WarnContext(stepCtx, "saga step failed, will retry",
					"order_id", o.ID, "status", o.Status, "attempt", o.attempts, "error", err)
				s.retryLater(ctx, o)
			}
		}()
	}
	wg.Wait()
	return len(due), nil
}

// step does the one next action for an order's status.
func (s *Service) step(ctx context.Context, o Order) error {
	switch o.Status {
	case Created:
		if time.Now().After(o.payBy) {
			return s.giveUp(ctx, o)
		}
		err := s.payments.Do(ctx, http.MethodPost, "/internal/charges",
			map[string]any{"order_id": o.ID, "amount": o.Amount, "scenario": o.scenario}, nil)
		if err != nil {
			return err
		}
		_, err = s.move(ctx, o.ID, AwaitingPayment, "", Created)
		return err

	case AwaitingPayment: // it only comes due when the time to pay is over
		return s.giveUp(ctx, o)

	case Paid:
		err := s.reservation(ctx, o, "confirm")
		if hasStatus(err, http.StatusConflict) {
			// The hold ran out and someone else bought the units.
			_, err = s.move(ctx, o.ID, Refunding, "stock_gone", Paid)
			return err
		}
		if err != nil {
			return err
		}
		_, err = s.move(ctx, o.ID, Confirmed, "", Paid)
		return err

	case Cancelling:
		if err := s.reservation(ctx, o, "release"); err != nil {
			return err
		}
		_, err := s.move(ctx, o.ID, Cancelled, "", Cancelling)
		return err

	case Refunding:
		if err := s.reservation(ctx, o, "release"); err != nil {
			return err
		}
		if err := s.payments.Do(ctx, http.MethodPost, "/internal/charges/"+url.PathEscape(o.ID)+"/refund", nil, nil); err != nil {
			return err
		}
		_, err := s.move(ctx, o.ID, Refunded, "", Refunding)
		return err
	}
	return fmt.Errorf("no step for status %s", o.Status)
}

// giveUp ends an order that was not paid in time. The webhook may simply be lost,
// so it first asks payments to cancel. If the customer did pay, the order goes on.
func (s *Service) giveUp(ctx context.Context, o Order) error {
	var charge struct {
		Status string `json:"status"`
	}
	err := s.payments.Do(ctx, http.MethodPost, "/internal/charges/"+url.PathEscape(o.ID)+"/cancel", nil, &charge)
	if err != nil {
		return err
	}
	if charge.Status == "SUCCEEDED" {
		_, err = s.move(ctx, o.ID, Paid, "", o.Status)
		return err
	}
	_, err = s.move(ctx, o.ID, Cancelling, "payment_timeout", o.Status)
	return err
}

func (s *Service) reservation(ctx context.Context, o Order, action string) error {
	return s.inventory.Do(ctx, http.MethodPost,
		"/internal/reservations/"+url.PathEscape(o.ReservationID)+"/"+action, nil, nil)
}

// retryLater waits longer after each failure, up to 30 seconds.
func (s *Service) retryLater(ctx context.Context, o Order) {
	wait := min(200*time.Millisecond<<min(o.attempts-1, 10), 30*time.Second)
	// If the status changed meanwhile, for example by a webhook, leave the order alone.
	_, err := s.db.Exec(ctx, `UPDATE orders SET next_at = now() + $3::interval WHERE id = $1 AND status = $2`,
		o.ID, o.Status, wait)
	if err != nil && ctx.Err() == nil {
		s.log.Error("could not schedule a retry; the lease will", "order_id", o.ID, "error", err)
	}
}
