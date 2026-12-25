// Package obs is how we see what the system does: logs that share one id across
// services, and metrics for every endpoint.
package obs

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// RequestIDHeader carries the id from one service to the next.
const RequestIDHeader = "X-Request-ID"

type ctxKey struct{}

func WithRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, ctxKey{}, id)
}

func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// NewLogger writes JSON lines. Each line gets the request id of its context.
func NewLogger(service string, w io.Writer) *slog.Logger {
	return slog.New(withID{slog.NewJSONHandler(w, nil)}).With("service", service)
}

type withID struct{ slog.Handler }

func (h withID) Handle(ctx context.Context, r slog.Record) error {
	if id := RequestID(ctx); id != "" {
		r.AddAttrs(slog.String("request_id", id))
	}
	return h.Handler.Handle(ctx, r)
}

func (h withID) WithAttrs(a []slog.Attr) slog.Handler { return withID{h.Handler.WithAttrs(a)} }
func (h withID) WithGroup(n string) slog.Handler      { return withID{h.Handler.WithGroup(n)} }

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total", Help: "Requests by route and status.",
	}, []string{"route", "status"})
	duration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_seconds", Help: "Time to answer, by route.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"route"})
)

func MetricsHandler() http.Handler { return promhttp.Handler() }

var safeID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// HTTP adds a request id, a log line and metrics to every request.
func HTTP(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(RequestIDHeader)
		if !safeID.MatchString(id) {
			id = "req_" + rand.Text()
		}
		w.Header().Set(RequestIDHeader, id)
		r = r.WithContext(WithRequestID(r.Context(), id))
		rec := &recorder{ResponseWriter: w, status: http.StatusOK}
		began := time.Now()
		next.ServeHTTP(rec, r)
		took := time.Since(began)

		// The route is the pattern, such as "GET /api/orders/{id}", and not the path.
		// A path has ids in it, which would make a new metric for every order.
		route := r.Pattern
		if route == "" {
			route = "unknown"
		}
		requests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
		duration.WithLabelValues(route).Observe(took.Seconds())

		if !worthLogging(route, rec.status) {
			return
		}
		level := slog.LevelInfo
		if rec.status >= 500 {
			level = slog.LevelError
		}
		log.LogAttrs(r.Context(), level, "request",
			slog.String("route", route), slog.String("path", r.URL.Path),
			slog.Int("status", rec.status), slog.Float64("ms", float64(took.Microseconds())/1000))
	})
}

// worthLogging keeps a rush from flooding the logs. Metrics still count everything.
func worthLogging(route string, status int) bool {
	if strings.HasSuffix(route, "/healthz") {
		return false
	}
	flood := status == http.StatusConflict || status == http.StatusTooManyRequests ||
		(status < 300 && strings.HasSuffix(route, "/products"))
	return !flood || mrand.IntN(100) == 0
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// Unwrap lets http.ResponseController reach the real writer, for streaming.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
