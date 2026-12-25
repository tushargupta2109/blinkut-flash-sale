// Command inventory runs the inventory service.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/inventory"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/outbox"
)

func main() { app.Main("inventory", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	dbURL := env.Required("INVENTORY_DATABASE_URL")
	token := env.Required("INTERNAL_TOKEN")
	bus := events.Bus{Brokers: strings.Split(env.Required("KAFKA_BROKERS"), ",")}
	addr := env.String("INVENTORY_ADDR", ":8082")
	ttl := env.Duration("RESERVATION_TTL", 5*time.Minute)
	seed := env.String("SEED_DEMO", "false") == "true"
	if env.Err != nil {
		return env.Err
	}

	// Workers outlive the stop signal, so requests already accepted get an answer.
	work, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	db, err := pgxpool.New(work, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	store := inventory.NewStore(db, ttl)
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	if seed {
		n, err := store.SeedDemo(ctx)
		if err != nil {
			return fmt.Errorf("seed: %w", err)
		}
		log.Info("seeded the demo sale", "products", n)
	}
	go outbox.Start(ctx, db, bus, events.Stock, log)
	go expireLoop(ctx, store, log)
	return app.Serve(ctx, addr, inventory.Handler(store, inventory.NewBatcher(work, store), token, log), log)
}

// expireLoop returns overdue holds to stock once a second.
func expireLoop(ctx context.Context, store *inventory.Store, log *slog.Logger) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			n, err := store.ExpireDue(ctx, 200)
			if err != nil && ctx.Err() == nil {
				log.Error("expiry failed", "error", err)
			}
			if n > 0 {
				log.Info("expired holds", "count", n)
			}
		}
	}
}
