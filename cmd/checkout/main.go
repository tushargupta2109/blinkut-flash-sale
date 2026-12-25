// Command checkout runs the checkout service and its saga workers.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/checkout"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/outbox"
)

// Every product costs the same in the flash sale: 99 rupees.
const unitPricePaise = 9900

// Shorter than a saga step, so a step can fail and be retried in good order.
const callTimeout = 3 * time.Second

func main() { app.Main("checkout", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	dbURL := env.Required("CHECKOUT_DATABASE_URL")
	token := env.Required("INTERNAL_TOKEN")
	inventoryURL := env.Required("INVENTORY_URL")
	paymentsURL := env.Required("PAYMENTS_URL")
	bus := events.Bus{Brokers: strings.Split(env.Required("KAFKA_BROKERS"), ",")}
	addr := env.String("CHECKOUT_ADDR", ":8083")
	cfg := checkout.Config{
		UnitPrice:     unitPricePaise,
		PaymentWindow: env.Duration("PAYMENT_WINDOW", 2*time.Minute),
		WebhookSecret: env.Required("PAYMENT_WEBHOOK_SECRET"),
	}
	if env.Err != nil {
		return env.Err
	}
	db, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	svc := checkout.New(db, httpx.NewClient(inventoryURL, token, callTimeout), httpx.NewClient(paymentsURL, token, callTimeout), cfg, log)
	if err := svc.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	go outbox.Start(ctx, db, bus, events.Orders, log)
	go svc.Run(ctx)
	return app.Serve(ctx, addr, svc.Handler(token), log)
}
