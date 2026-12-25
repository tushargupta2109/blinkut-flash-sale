package gateway

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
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
	g := New(Services{}, Config{AuthSecret: "s", UserRate: 1, UserBurst: 1, MaxReserves: 1, FlashRate: 1, FlashBurst: 1}, nil)
	g.reserves <- struct{}{} // one reserve is already in progress
	req := httptest.NewRequest("POST", "/api/cart/reserve", strings.NewReader("{}"))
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

func TestWaitingRoomIsFair(t *testing.T) {
	now := time.Now()
	w := newWaitingRoom(10, 2) // 10 people per second, 2 at once
	for i := range 2 {
		if _, ok := w.enter("p", "", "early", now); !ok {
			t.Fatalf("early visitor %d had to wait", i+1)
		}
	}
	ann, _ := w.enter("p", "", "ann", now)
	bob, _ := w.enter("p", "", "bob", now)
	if ann.Position != 1 || bob.Position != 2 || ann.RetryAfter < 1 {
		t.Fatalf("ann is %+v, bob is %+v", ann, bob)
	}
	if _, ok := w.enter("other", "", "cat", now); !ok {
		t.Fatal("a queue for one product blocked another product")
	}

	now = now.Add(100 * time.Millisecond) // time for exactly one person
	if _, ok := w.enter("p", "", "newcomer", now); ok {
		t.Fatal("a newcomer jumped the queue")
	}
	if _, ok := w.enter("p", bob.Ticket, "bob", now); ok {
		t.Fatal("bob got in before his turn")
	}
	if _, ok := w.enter("p", ann.Ticket, "thief", now); ok {
		t.Fatal("ann's ticket worked for someone else")
	}
	if p, ok := w.look(ann.Ticket, "ann", now); !ok || p.Position != 0 {
		t.Fatalf("ann should see that it is her turn, got %+v %v", p, ok)
	}
	if _, ok := w.enter("p", ann.Ticket, "ann", now); !ok {
		t.Fatal("ann was refused on her turn")
	}
	if _, ok := w.enter("p", ann.Ticket, "ann", now); ok {
		t.Fatal("ann's ticket worked twice")
	}
}

// Inventory hangs. Product pages must stay fast, and buyers must get a quick answer
// instead of piling up.
func TestCatalogStaysUpWhenInventoryHangs(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { <-release }))
	pages := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{}`)) }))
	defer pages.Close()
	defer slow.Close()
	defer close(release)
	g := New(Services{Inventory: httpx.NewClient(slow.URL, "", time.Minute), Catalog: httpx.NewClient(pages.URL, "", time.Minute)},
		Config{AuthSecret: "s", UserRate: 1, UserBurst: 1, MaxReserves: 3, FlashRate: 100, FlashBurst: 100}, slog.New(slog.DiscardHandler))
	do := func(method, path string) int {
		req := httptest.NewRequest(method, path, strings.NewReader(`{"store_id":"s","product_id":"p","qty":1}`))
		req.Header.Set("Authorization", "Bearer "+g.newLogin().Token)
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	for range 3 {
		go do("POST", "/api/cart/reserve")
	}
	for len(g.reserves) < 3 {
		time.Sleep(time.Millisecond)
	}
	began := time.Now()
	if code := do("POST", "/api/cart/reserve"); code != http.StatusTooManyRequests {
		t.Errorf("reserve gave %d, want 429", code)
	}
	if code := do("GET", "/api/stores/s/products"); code != http.StatusOK {
		t.Errorf("products gave %d, want 200", code)
	}
	if took := time.Since(began); took > time.Second {
		t.Errorf("the answers took %v", took)
	}
}

func TestSoldOutIsAnsweredWithoutInventory(t *testing.T) {
	var calls atomic.Int64
	code := "too_few_left"
	inv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		httpx.WriteError(w, http.StatusConflict, code, "")
	}))
	defer inv.Close()
	g := New(Services{Inventory: httpx.NewClient(inv.URL, "", time.Second)},
		Config{AuthSecret: "s", UserRate: 1, UserBurst: 1, MaxReserves: 3, FlashRate: 100, FlashBurst: 100}, slog.New(slog.DiscardHandler))
	do := func(key string) {
		req := httptest.NewRequest("POST", "/api/cart/reserve", strings.NewReader(`{"store_id":"s","product_id":"p","qty":5}`))
		req.Header.Set("Authorization", "Bearer "+g.newLogin().Token)
		req.Header.Set("Idempotency-Key", key)
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Errorf("got %d, want 409", rec.Code)
		}
	}
	do("")
	do("") // some are left for smaller orders, so this must ask again
	if calls.Load() != 2 {
		t.Fatalf("too_few_left was remembered as sold out")
	}
	code = "sold_out"
	do("")
	do("")
	do("")
	if calls.Load() != 3 {
		t.Fatalf("inventory was asked %d times, want 3", calls.Load())
	}
	do("a-retry")
	if calls.Load() != 4 {
		t.Fatal("a retry with a key did not reach inventory")
	}
}

func TestHomepageAndUnknownPaths(t *testing.T) {
	h := New(Services{}, Config{MaxReserves: 1}, nil).Handler()
	for path, want := range map[string]int{"/": 200, "/openapi.yaml": 200, "/nothing": 404} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != want {
			t.Errorf("%s gave %d, want %d", path, rec.Code, want)
		}
	}
}
