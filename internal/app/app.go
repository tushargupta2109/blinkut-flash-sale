// Package app holds what every service does to start and stop.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
)

// Main runs a service until it fails or is told to stop. Logs go to standard output,
// and also to Loki when LOKI_URL is set.
func Main(name string, run func(ctx context.Context, log *slog.Logger) error) {
	var out io.Writer = os.Stdout
	flush := func() {}
	if url := os.Getenv("LOKI_URL"); url != "" {
		loki := obs.NewLoki(url, name)
		out = io.MultiWriter(os.Stdout, loki)
		flush = func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			loki.Close(ctx)
		}
	}
	log := obs.NewLogger(name, out)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	err := run(ctx, log)
	if err != nil {
		log.Error("stopped", "error", err)
	}
	flush()
	if err != nil {
		os.Exit(1)
	}
}

// Serve answers requests until ctx ends, then lets open requests finish. Metrics get
// a port of their own, METRICS_ADDR, so that they are never public.
func Serve(ctx context.Context, addr string, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{Addr: addr, Handler: obs.HTTP(h, log), ReadHeaderTimeout: 5 * time.Second}
	if metricsAddr := os.Getenv("METRICS_ADDR"); metricsAddr != "" {
		metrics := &http.Server{Addr: metricsAddr, Handler: obs.MetricsHandler(), ReadHeaderTimeout: 5 * time.Second}
		defer metrics.Close()
		go func() {
			if err := metrics.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics are not available", "error", err)
			}
		}()
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(stop)
}

// Env reads settings and remembers the first problem, so a service can read them
// all and then check Err once.
type Env struct{ Err error }

func (e *Env) fail(format string, args ...any) {
	if e.Err == nil {
		e.Err = fmt.Errorf(format, args...)
	}
}

func (e *Env) Required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		e.fail("%s must be set", name)
	}
	return v
}

func (e *Env) String(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func (e *Env) Duration(name string, fallback time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		e.fail("%s %q is not a positive duration", name, v)
	}
	return d
}

// Rate reads a chance from 0 (never) to 1 (always).
func (e *Env) Rate(name string, fallback float64) float64 {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || !(f >= 0 && f <= 1) {
		e.fail("%s %q is not a number from 0 to 1", name, v)
	}
	return f
}
