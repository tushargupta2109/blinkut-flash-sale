// Package outbox saves events in the same transaction as the change they describe.
// An event is therefore stored if, and only if, its change is.
package outbox

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

// Schema is the table each service with events keeps in its own database.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_key    text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;`

// Add stores an event. Events with the same key keep their order, as long as the
// caller holds a lock on the thing the key names.
func Add(ctx context.Context, tx pgx.Tx, key string, event any) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_key, payload) VALUES ($1, $2)`, key, payload)
	return err
}
