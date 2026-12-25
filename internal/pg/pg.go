// Package pg holds the database helpers that every service shares.
package pg

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
