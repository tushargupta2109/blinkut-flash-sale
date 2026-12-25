// Command copilot runs the ops copilot and its MCP server.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/ops"
)

func main() { app.Main("copilot", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	token := env.Required("INTERNAL_TOKEN")
	sources := ops.Sources{
		// The same address that the service sends its own logs to.
		LokiURL:       env.Required("LOKI_URL"),
		PrometheusURL: env.Required("PROMETHEUS_URL"),
		HTTP:          &http.Client{Timeout: 10 * time.Second},
	}
	addr := env.String("COPILOT_ADDR", ":8086")
	if env.Err != nil {
		return env.Err
	}
	return app.Serve(ctx, addr, ops.NewCopilot(sources, os.Getenv("ANTHROPIC_API_KEY"), log).Handler(token), log)
}
