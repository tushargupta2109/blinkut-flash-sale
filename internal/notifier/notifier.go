// Package notifier tells customers what happened to their orders. Sending is a mock:
// a message counts as sent once it is in the notifications table.
package notifier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
)

// The event id is the primary key, so an event that comes twice is sent once.
const schema = `
CREATE TABLE IF NOT EXISTS notifications (
    event_id   text        PRIMARY KEY,
    user_id    text        NOT NULL,
    order_id   text        NOT NULL,
    message    text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, created_at DESC);`

type Notifier struct {
	db  *pgxpool.Pool
	log *slog.Logger
}

func New(db *pgxpool.Pool, log *slog.Logger) *Notifier { return &Notifier{db: db, log: log} }

func (n *Notifier) Migrate(ctx context.Context) error { return pg.Migrate(ctx, n.db, schema) }

// Apply handles one order event.
func (n *Notifier) Apply(ctx context.Context, value []byte) error {
	var e struct {
		ID    string `json:"event_id"`
		Type  string `json:"type"`
		Order struct {
			ID        string `json:"id"`
			UserID    string `json:"user_id"`
			Reason    string `json:"reason"`
			RequestID string `json:"request_id"`
		} `json:"order"`
	}
	if err := json.Unmarshal(value, &e); err != nil {
		return events.Permanent(err)
	}
	if e.ID == "" || e.Order.ID == "" {
		return events.Permanent(errors.New("not an order event"))
	}
	var message string
	switch e.Type {
	case "order.confirmed":
		message = fmt.Sprintf("Order %s is confirmed and on its way.", e.Order.ID)
	case "order.cancelled":
		message = fmt.Sprintf("Order %s was cancelled (%s). You were not charged.", e.Order.ID, e.Order.Reason)
	case "order.refunded":
		message = fmt.Sprintf("Order %s could not be completed (%s). Your money is on its way back.", e.Order.ID, e.Order.Reason)
	default:
		return nil // nothing to tell the customer
	}
	tag, err := n.db.Exec(ctx, `
		INSERT INTO notifications (event_id, user_id, order_id, message) VALUES ($1, $2, $3, $4)
		ON CONFLICT DO NOTHING`, e.ID, e.Order.UserID, e.Order.ID, message)
	if err == nil && tag.RowsAffected() == 1 {
		n.log.InfoContext(obs.WithRequestID(ctx, e.Order.RequestID), "customer notified", "order_id", e.Order.ID, "type", e.Type)
	}
	return err
}

type notification struct {
	OrderID   string    `json:"order_id"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}

func (n *Notifier) list(ctx context.Context, userID string) ([]notification, error) {
	rows, err := n.db.Query(ctx, `
		SELECT order_id, message, created_at FROM notifications
		WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`, userID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[notification])
}

func (n *Notifier) Handler(token string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("GET /internal/notifications", func(w http.ResponseWriter, r *http.Request) {
		list, err := n.list(r.Context(), r.URL.Query().Get("user_id"))
		if err != nil {
			n.log.Error("could not list notifications", "error", err)
			httpx.WriteError(w, http.StatusInternalServerError, "internal", "something went wrong")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"notifications": list})
	})
	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", pg.Health(n.db))
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}
