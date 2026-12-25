// Command payments runs the mock payment provider.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/payments"
)

func main() { app.Main("payments", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	dbURL := env.Required("PAYMENTS_DATABASE_URL")
	token := env.Required("INTERNAL_TOKEN")
	addr := env.String("PAYMENTS_ADDR", ":8084")
	cfg := payments.Config{
		WebhookURL:    env.Required("PAYMENT_WEBHOOK_URL"),
		WebhookSecret: env.Required("PAYMENT_WEBHOOK_SECRET"),
		MinDelay:      env.Duration("PAYMENT_MIN_DELAY", 300*time.Millisecond),
		MaxDelay:      env.Duration("PAYMENT_MAX_DELAY", 1500*time.Millisecond),
		DropRate:      env.Rate("PAYMENT_DROP_RATE", 0.1),
		DuplicateRate: env.Rate("PAYMENT_DUPLICATE_RATE", 0.1),
	}
	if env.Err != nil {
		return env.Err
	}
	if cfg.MaxDelay < cfg.MinDelay {
		return fmt.Errorf("PAYMENT_MAX_DELAY is shorter than PAYMENT_MIN_DELAY")
	}
	db, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	svc := payments.New(db, cfg, log)
	if err := svc.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	go svc.Run(ctx)
	return app.Serve(ctx, addr, svc.Handler(token), log)
}
