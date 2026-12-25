package obs

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestIDReachesLogsAndAnswer(t *testing.T) {
	var out bytes.Buffer
	log := NewLogger("test", &out)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /things/{id}", func(w http.ResponseWriter, r *http.Request) {
		log.InfoContext(r.Context(), "inside")
		w.WriteHeader(http.StatusTeapot)
	})
	h := HTTP(mux, log)
	req := httptest.NewRequest("GET", "/things/42", nil)
	req.Header.Set(RequestIDHeader, "abc-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get(RequestIDHeader) != "abc-1" || strings.Count(out.String(), `"request_id":"abc-1"`) != 2 {
		t.Fatalf("header %q, logs:\n%s", rec.Header().Get(RequestIDHeader), out.String())
	}
	if !strings.Contains(out.String(), `"route":"GET /things/{id}"`) || !strings.Contains(out.String(), `"status":418`) {
		t.Fatalf("route or status is missing:\n%s", out.String())
	}

	// An id that could break a log line or a query is replaced.
	req.Header.Set(RequestIDHeader, "bad id\n{}")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !strings.HasPrefix(rec.Header().Get(RequestIDHeader), "req_") {
		t.Fatalf("kept the id %q", rec.Header().Get(RequestIDHeader))
	}
}

func TestLokiGetsEveryLineBeforeClose(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	l := NewLoki(srv.URL, "test")
	NewLogger("test", l).Info("last words")
	l.Close(t.Context())
	if !strings.Contains(string(body), "last words") || !strings.Contains(string(body), `"service":"test"`) {
		t.Fatalf("Loki got %s", body)
	}
}
