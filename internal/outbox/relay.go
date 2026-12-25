package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
)

const (
	relayBatch = 500
	relayWait  = 50 * time.Millisecond
	// Any number works, as long as every relay of one database uses the same.
	relayLock = 820002
)

// Start waits for the broker and then relays until ctx ends.
func Start(ctx context.Context, db *pgxpool.Pool, bus events.Bus, topic string, log *slog.Logger) {
	if bus.WaitReady(ctx, log) != nil {
		return
	}
	cl, err := bus.Client()
	if err != nil {
		log.Error("event relay cannot start", "error", err)
		return
	}
	defer cl.Close()
	relay(ctx, db, cl, bus.Topic(topic), log)
}

// relay sends saved events to a topic until ctx ends. It marks an event as sent only
// after the broker has it. A crash in between sends it twice, but never loses it.
func relay(ctx context.Context, db *pgxpool.Pool, cl *kgo.Client, topic string, log *slog.Logger) {
	for ctx.Err() == nil {
		n, err := relayOnce(ctx, db, cl, topic)
		sentEvents.Add(float64(n))
		if err != nil && ctx.Err() == nil {
			log.Error("could not send events, will retry", "topic", topic, "error", err)
			n = 0
		}
		if n == relayBatch {
			continue
		}
		wait := relayWait
		if err != nil {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

var sentEvents = promauto.NewCounter(prometheus.CounterOpts{
	Name: "outbox_events_sent_total", Help: "Events that the broker accepted.",
})

func relayOnce(ctx context.Context, db *pgxpool.Pool, cl *kgo.Client, topic string) (int, error) {
	sent := 0
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// Two relays at once could swap the order of events, so only one may work.
		var mine bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, relayLock).Scan(&mine); err != nil || !mine {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT id, event_key, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT $1`, relayBatch)
		if err != nil {
			return err
		}
		var ids []int64
		var records []*kgo.Record
		var id int64
		var key string
		var payload []byte
		_, err = pgx.ForEachRow(rows, []any{&id, &key, &payload}, func() error {
			ids = append(ids, id)
			// The same key always goes to the same partition, which keeps its order.
			records = append(records, &kgo.Record{Topic: topic, Key: []byte(key), Value: append([]byte(nil), payload...)})
			return nil
		})
		if err != nil || len(ids) == 0 {
			return err
		}
		if err := cl.ProduceSync(ctx, records...).FirstErr(); err != nil {
			return err
		}
		sent = len(ids)
		_, err = tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids)
		return err
	})
	return sent, err
}
