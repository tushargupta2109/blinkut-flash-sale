// Command gateway runs the public API.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/gateway"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

// Longer than between our own services: a customer would rather wait a little
// during the rush than get an error.
const callTimeout = 10 * time.Second

func main() { app.Main("gateway", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	token := env.Required("INTERNAL_TOKEN")
	inventoryURL := env.Required("INVENTORY_URL")
	checkoutURL := env.Required("CHECKOUT_URL")
	catalogURL := env.Required("CATALOG_URL")
	notifierURL := env.Required("NOTIFIER_URL")
	copilotURL := env.Required("COPILOT_URL")
	addr := env.String("GATEWAY_ADDR", ":8080")
	cfg := gateway.Config{
		AuthSecret:  env.Required("AUTH_SECRET"),
		EvalEnabled: env.String("EVAL_ENABLED", "false") == "true",
		TrustProxy:  env.String("TRUST_PROXY", "false") == "true",
		UserRate:    20, UserBurst: 50,
		GuestRate: 5, GuestBurst: 100,
		MaxReserves: 2000,
		FlashRate:   1000, FlashBurst: 2000,
	}
	if env.Err != nil {
		return env.Err
	}
	g := gateway.New(gateway.Services{
		Inventory: httpx.NewClient(inventoryURL, token, callTimeout),
		Checkout:  httpx.NewClient(checkoutURL, token, callTimeout),
		Catalog:   httpx.NewClient(catalogURL, token, callTimeout),
		Notifier:  httpx.NewClient(notifierURL, token, callTimeout),
		Copilot:   httpx.NewClient(copilotURL, token, 90*time.Second),
	}, cfg, log)
	return app.Serve(ctx, addr, g.Handler(), log)
}
