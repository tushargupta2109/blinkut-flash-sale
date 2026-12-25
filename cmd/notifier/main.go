// Command notifier runs the notification worker.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/notifier"
)

func main() { app.Main("notifier", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	dbURL := env.Required("NOTIFICATIONS_DATABASE_URL")
	token := env.Required("INTERNAL_TOKEN")
	bus := events.Bus{Brokers: strings.Split(env.Required("KAFKA_BROKERS"), ",")}
	addr := env.String("NOTIFIER_ADDR", ":8085")
	if env.Err != nil {
		return env.Err
	}
	db, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	n := notifier.New(db, log)
	if err := n.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	go func() {
		if bus.WaitReady(ctx, log) != nil {
			return
		}
		if err := bus.Consume(ctx, "notifier", events.Orders, n.Apply, log); err != nil && ctx.Err() == nil {
			log.Error("notifier stopped following events", "error", err)
		}
	}()
	return app.Serve(ctx, addr, n.Handler(token), log)
}
