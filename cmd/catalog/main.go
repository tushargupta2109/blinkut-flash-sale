// Command catalog runs the read side: product pages built from stock events.
package main

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/catalog"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
)

func main() { app.Main("catalog", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	token := env.Required("INTERNAL_TOKEN")
	redisURL := env.Required("REDIS_URL")
	bus := events.Bus{Brokers: strings.Split(env.Required("KAFKA_BROKERS"), ",")}
	addr := env.String("CATALOG_ADDR", ":8081")
	if env.Err != nil {
		return env.Err
	}
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return err
	}
	// Give up on Redis quickly, so that an old page is served without a long wait.
	opts.DialTimeout, opts.ReadTimeout, opts.MaxRetries = 500*time.Millisecond, 500*time.Millisecond, 1
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	c := catalog.New(rdb, bus, log)
	go func() {
		if err := c.Run(ctx); err != nil && ctx.Err() == nil {
			log.Error("catalog stopped following events", "error", err)
		}
	}()
	return app.Serve(ctx, addr, c.Handler(token), log)
}
