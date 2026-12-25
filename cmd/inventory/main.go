// Command inventory runs the inventory service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/inventory"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "inventory")
	if err := run(log); err != nil {
		log.Error("stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dbURL, token := os.Getenv("INVENTORY_DATABASE_URL"), os.Getenv("INTERNAL_TOKEN")
	if dbURL == "" || token == "" {
		return errors.New("INVENTORY_DATABASE_URL and INTERNAL_TOKEN must be set")
	}
	addr := os.Getenv("INVENTORY_ADDR")
	if addr == "" {
		addr = ":8082"
	}
	ttl := 5 * time.Minute
	if v := os.Getenv("RESERVATION_TTL"); v != "" {
		var err error
		if ttl, err = time.ParseDuration(v); err != nil || ttl <= 0 {
			return fmt.Errorf("RESERVATION_TTL %q is not a positive duration", v)
		}
	}

	stop, cancelStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelStop()
	// Workers outlive the stop signal, so requests already accepted get an answer.
	work, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	db, err := pgxpool.New(work, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	store := inventory.NewStore(db, ttl)
	if err := store.Migrate(stop); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	go expireLoop(stop, store, log)

	srv := &http.Server{
		Addr:              addr,
		Handler:           inventory.Handler(store, inventory.NewBatcher(work, store), token, log),
		ReadHeaderTimeout: 5 * time.Second,
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr, "reservation_ttl", ttl.String())

	select {
	case err := <-failed:
		return err
	case <-stop.Done():
	}
	log.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(ctx)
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
