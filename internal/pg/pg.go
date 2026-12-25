// Package pg holds the database helpers that every service shares.
package pg

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

// Migrate creates a service's tables. The lock stops two copies of a service that
// start together from creating them at the same moment.
func Migrate(ctx context.Context, db *pgxpool.Pool, schemas ...string) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(820001)`); err != nil {
			return err
		}
		for _, schema := range schemas {
			if _, err := tx.Exec(ctx, schema); err != nil {
				return err
			}
		}
		return nil
	})
}

// Health answers whether a service can reach its database.
func Health(db *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "database unreachable"})
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}
