package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTokens(t *testing.T) {
	now := time.Now()
	good := signToken("secret", "usr_1", now.Add(time.Hour))
	if user, ok := readToken("secret", good, now); !ok || user != "usr_1" {
		t.Fatalf("a good token gave %q %v", user, ok)
	}
	for name, token := range map[string]string{
		"another user": "usr_2" + good[len("usr_1"):],
		"expired":      signToken("secret", "usr_1", now.Add(-time.Second)),
		"other secret": signToken("other", "usr_1", now.Add(time.Hour)),
		"empty":        "",
		"no parts":     "abc",
	} {
		if _, ok := readToken("secret", token, now); ok {
			t.Errorf("%s: token was accepted", name)
		}
	}
}

func TestLimiterCountsEachUserAlone(t *testing.T) {
	l, now := newLimiter(1, 3), time.Now()
	for i := range 4 {
		if got := l.allow("a", now); got != (i < 3) {
			t.Errorf("request %d of a: allowed=%v", i+1, got)
		}
	}
	if !l.allow("b", now) {
		t.Error("b was blocked by a's requests")
	}
	if !l.allow("a", now.Add(time.Second)) {
		t.Error("a was still blocked a second later")
	}
}

func TestIDsMayBeNumbers(t *testing.T) {
	var in struct{ A, B id }
	if err := json.Unmarshal([]byte(`{"A":12,"B":"s-1"}`), &in); err != nil || in.A != "12" || in.B != "s-1" {
		t.Fatalf("got %+v, %v", in, err)
	}
	if json.Unmarshal([]byte(`{"A":{}}`), &in) == nil {
		t.Error("an object was accepted as an id")
	}
}

func TestReserveShedsLoadWhenFull(t *testing.T) {
	g := New(Services{}, Config{AuthSecret: "s", UserRate: 1, UserBurst: 1, MaxReserves: 1}, nil)
	g.reserves <- struct{}{} // one reserve is already in progress
	req := httptest.NewRequest("POST", "/api/cart/reserve", nil)
	req.Header.Set("Authorization", "Bearer "+g.newLogin().Token)
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("got %d with Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

func TestSetupHookIsOffByDefault(t *testing.T) {
	rec := httptest.NewRecorder()
	New(Services{}, Config{MaxReserves: 1}, nil).Handler().ServeHTTP(rec, httptest.NewRequest("POST", "/api/eval/setup", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("got %d, want 404", rec.Code)
	}
}
