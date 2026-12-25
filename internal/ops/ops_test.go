package ops

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestPeriod(t *testing.T) {
	now := time.Date(2026, 12, 25, 21, 0, 0, 0, IST)
	for q, want := range map[string]string{
		"why did checkout errors spike at 20:03?": "25 19:58 to 25 20:09",
		"what broke at 8:03 pm":                   "25 19:58 to 25 20:09",
		"errors at 22:10":                         "24 22:05 to 24 22:16", // not yet today
		"errors at 20:03 yesterday":               "24 19:58 to 24 20:09",
		"errors at 20:58":                         "25 20:53 to 25 21:00", // the future has no logs
		"is anything wrong?":                      "25 20:45 to 25 21:00",
		"what about 99:99":                        "25 20:45 to 25 21:00",
	} {
		from, to := Period(q, now)
		if got := from.Format("02 15:04") + " to " + to.Format("02 15:04"); got != want {
			t.Errorf("%q is about %s, want %s", q, got, want)
		}
	}
}

// fakeLoki answers like Loki, from a list of lines.
func fakeLoki(t *testing.T, lines []map[string]any) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "loki") {
			w.WriteHeader(http.StatusInternalServerError) // Prometheus is down in these tests
			return
		}
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		q := r.URL.Query().Get("query")
		var values [][2]string
		for _, l := range lines {
			at := l["time"].(time.Time)
			if at.UnixNano() < start || at.UnixNano() >= end || strings.Contains(q, "order moved") != (l["msg"] == "order moved") {
				continue
			}
			raw, _ := json.Marshal(l)
			values = append(values, [2]string{strconv.FormatInt(at.UnixNano(), 10), string(raw)})
		}
		json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"result": []any{map[string]any{"values": values}}}}) //nolint:errcheck
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestExplainsASpike(t *testing.T) {
	now := time.Now()
	var lines []map[string]any
	for i := range 12 {
		lines = append(lines, map[string]any{
			"time": now.Add(-5*time.Minute + time.Duration(i)*time.Second), "level": "WARN", "service": "checkout",
			"msg": "saga step failed, will retry", "request_id": "req_" + strconv.Itoa(i),
			"error": `Post "http://payments:8084/internal/charges/ord_ABC` + strconv.Itoa(i) + `/cancel": dial tcp: connection refused`,
		})
	}
	lines = append(lines,
		map[string]any{"time": now.Add(-4 * time.Minute), "level": "INFO", "service": "checkout", "msg": "order moved", "status": "CANCELLED", "reason": "payment_timeout"},
		map[string]any{"time": now.Add(-20 * time.Minute), "level": "ERROR", "service": "catalog", "msg": "older problem"})
	srv := fakeLoki(t, lines)
	c := NewCopilot(Sources{LokiURL: srv.URL, PrometheusURL: srv.URL, HTTP: srv.Client()}, "", slog.New(slog.DiscardHandler))

	a, err := c.Ask(t.Context(), "why are there errors?")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"checkout could not reach payments", "12 errors and warnings, against 1", "12 times in checkout",
		"CANCELLED (payment_timeout): 1", "Metrics were not available", "req_0",
	} {
		if !strings.Contains(a.Answer, want) {
			t.Errorf("the answer lacks %q:\n%s", want, a.Answer)
		}
	}
	if a.Source != "rules" || len(a.Evidence.Problems) != 1 {
		t.Errorf("written by %s with %d groups, want rules and 1", a.Source, len(a.Evidence.Problems))
	}
}

func TestQuietPeriodIsNotCalledASpike(t *testing.T) {
	srv := fakeLoki(t, nil)
	c := NewCopilot(Sources{LokiURL: srv.URL, PrometheusURL: srv.URL, HTTP: srv.Client()}, "", slog.New(slog.DiscardHandler))
	a, err := c.Ask(t.Context(), "why did checkout errors spike?")
	if err != nil || !strings.Contains(a.Answer, "there was no error spike") {
		t.Fatalf("%v: %s", err, a.Answer)
	}
}

func TestTimelineRefusesQueryTricks(t *testing.T) {
	if _, err := (Sources{}).Timeline(t.Context(), `x" or {service="payments"} |= "`); err == nil {
		t.Fatal("a query was accepted as an id")
	}
}

func TestLikelyCause(t *testing.T) {
	for what, want := range map[string]string{
		`saga step failed, will retry: Post "http://payments/internal/charges": dial tcp: lookup payments on 127.0.0.11:53: server misbehaving`: "checkout could not reach payments",
		`saga step failed, will retry: Post "http://inventory/internal/reservations/rsv_…/confirm": context deadline exceeded`:                  "checkout waited too long for inventory",
		`charge step failed: webhook dropped on purpose`: "lost some webhooks on purpose",
		`something new`: "checkout kept logging this: something new",
	} {
		if got := likelyCause(Problem{Service: "checkout", What: what}); !strings.Contains(got, want) {
			t.Errorf("%s\n gave %q, want %q", what, got, want)
		}
	}
}
