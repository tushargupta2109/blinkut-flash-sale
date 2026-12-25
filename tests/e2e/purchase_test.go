// Package e2e tests whole purchases, with the real services talking over HTTP.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/checkout"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/inventory"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/payments"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg/pgtest"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/signing"
)

const (
	token  = "test-token"
	secret = "test-secret"
	price  = 9900
)

type system struct {
	t                                      *testing.T
	inventoryURL, checkoutURL, paymentsURL string
	store                                  *inventory.Store
	confirmFailures                        atomic.Int64 // how many confirms still answer 503
}

func start(t *testing.T, holdTTL, payWindow time.Duration) *system {
	t.Parallel()
	s := &system{t: t}
	log := slog.New(slog.DiscardHandler)
	invDB, checkoutDB, payDB := pgtest.New(t), pgtest.New(t), pgtest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup

	s.store = inventory.NewStore(invDB, holdTTL)
	must(t, s.store.Migrate(ctx))
	inv := inventory.Handler(s.store, inventory.NewBatcher(ctx, s.store), token, log)
	invSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/confirm") && s.confirmFailures.Add(-1) >= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		inv.ServeHTTP(w, r)
	}))
	s.inventoryURL = invSrv.URL

	// Checkout and payments call each other, so checkout gets its address first.
	var checkoutHandler atomic.Value
	checkoutSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkoutHandler.Load().(http.Handler).ServeHTTP(w, r)
	}))
	s.checkoutURL = checkoutSrv.URL

	pay := payments.New(payDB, payments.Config{
		WebhookURL: checkoutSrv.URL + "/api/payments/webhook", WebhookSecret: secret,
		MinDelay: 10 * time.Millisecond, MaxDelay: 60 * time.Millisecond,
		DropRate: 0.3, DuplicateRate: 0.5,
	}, log)
	must(t, pay.Migrate(ctx))
	paySrv := httptest.NewServer(pay.Handler(token))
	s.paymentsURL = paySrv.URL

	svc := checkout.New(checkoutDB, httpx.NewClient(invSrv.URL, token, 3*time.Second), httpx.NewClient(paySrv.URL, token, 3*time.Second),
		checkout.Config{UnitPrice: price, PaymentWindow: payWindow, WebhookSecret: secret}, log)
	must(t, svc.Migrate(ctx))
	checkoutHandler.Store(svc.Handler(token))

	for _, run := range []func(context.Context){pay.Run, svc.Run} {
		workers.Add(1)
		go func() { defer workers.Done(); run(ctx) }()
	}
	t.Cleanup(func() {
		cancel()
		workers.Wait()
		for _, srv := range []*httptest.Server{checkoutSrv, paySrv, invSrv} {
			srv.Close()
		}
	})
	return s
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// call sends JSON with the internal token and returns the status and body.
func (s *system) call(method, url, key, body string) (int, map[string]any) {
	return s.callAs(token, method, url, key, body)
}

func (s *system) callAs(token, method, url, key, body string) (int, map[string]any) {
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		s.t.Error(err)
		return 0, nil
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Error(err)
		return 0, nil
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	var out map[string]any
	json.Unmarshal(raw, &out) //nolint:errcheck // checked through the fields
	return res.StatusCode, out
}

func (s *system) stock(units int64) {
	s.t.Helper()
	_, err := s.store.SetStock(s.t.Context(), inventory.SKU{StoreID: "s1", ProductID: "p1"}, units)
	must(s.t, err)
}

func (s *system) reserve() string {
	s.t.Helper()
	code, out := s.call("POST", s.inventoryURL+"/internal/reservations", "",
		`{"store_id":"s1","product_id":"p1","user_id":"u1","qty":1}`)
	if code != http.StatusCreated {
		s.t.Fatalf("reserve gave %d %v", code, out)
	}
	return out["reservation_id"].(string)
}

func (s *system) checkout(reservation, key, scenario string) (int, map[string]any) {
	return s.call("POST", s.checkoutURL+"/internal/orders", key,
		`{"user_id":"u1","reservation_id":"`+reservation+`","payment_scenario":"`+scenario+`"}`)
}

func (s *system) order(scenario string) string {
	s.t.Helper()
	code, out := s.checkout(s.reserve(), "key-"+strconv.FormatInt(time.Now().UnixNano(), 10), scenario)
	if code != http.StatusCreated {
		s.t.Fatalf("checkout gave %d %v", code, out)
	}
	return out["id"].(string)
}

func (s *system) waitFor(orderID, want string) map[string]any {
	s.t.Helper()
	var out map[string]any
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		_, out = s.call("GET", s.checkoutURL+"/internal/orders/"+orderID+"?user_id=u1", "", "")
		if out["status"] == want {
			return out
		}
	}
	s.t.Fatalf("order never became %s, last seen: %v", want, out)
	return nil
}

func (s *system) wantStock(available, reserved, sold int64) {
	s.t.Helper()
	st, err := s.store.GetStock(s.t.Context(), inventory.SKU{StoreID: "s1", ProductID: "p1"})
	must(s.t, err)
	if st.Available != available || st.Reserved != reserved || st.Sold != sold {
		s.t.Fatalf("stock is %d/%d/%d, want available/reserved/sold %d/%d/%d",
			st.Available, st.Reserved, st.Sold, available, reserved, sold)
	}
}

func (s *system) webhook(orderID, kind string, amount int64, signWith string) int {
	s.t.Helper()
	body, _ := json.Marshal(payments.Webhook{EventID: "e1", Type: kind, OrderID: orderID, Amount: amount})
	req, err := http.NewRequest("POST", s.checkoutURL+"/api/payments/webhook", bytes.NewReader(body))
	must(s.t, err)
	req.Header.Set(signing.Header, signing.Sign(signWith, body, time.Now()))
	res, err := http.DefaultClient.Do(req)
	must(s.t, err)
	res.Body.Close()
	return res.StatusCode
}

// Webhooks are dropped, retried and sent twice here, yet each order counts once.
func TestPaidOrdersAreConfirmedOnce(t *testing.T) {
	s := start(t, time.Minute, time.Minute)
	s.stock(20)
	var ids []string
	for range 15 {
		ids = append(ids, s.order("success"))
	}
	for _, id := range ids {
		s.waitFor(id, "CONFIRMED")
	}
	time.Sleep(200 * time.Millisecond) // let the duplicates arrive
	s.wantStock(5, 0, 15)
}

func TestDeclinedPaymentReturnsStock(t *testing.T) {
	s := start(t, time.Minute, time.Minute)
	s.stock(1)
	out := s.waitFor(s.order("decline"), "CANCELLED")
	if out["reason"] != "payment_declined" {
		t.Fatalf("reason is %v", out["reason"])
	}
	s.wantStock(1, 0, 0)
}

func TestPaymentThatNeverAnswersIsCancelled(t *testing.T) {
	s := start(t, time.Minute, 300*time.Millisecond)
	s.stock(1)
	out := s.waitFor(s.order("no_answer"), "CANCELLED")
	if out["reason"] != "payment_timeout" {
		t.Fatalf("reason is %v", out["reason"])
	}
	s.wantStock(1, 0, 0)
}

func TestLostWebhookStillConfirms(t *testing.T) {
	// Long enough for the customer to pay first, also on a busy machine. If the window
	// ended before that, cancelling the order would be right.
	s := start(t, time.Minute, 3*time.Second)
	s.stock(1)
	s.waitFor(s.order("lost_webhook"), "CONFIRMED")
	s.wantStock(0, 0, 1)
}

func TestPaymentAfterCancelIsRefunded(t *testing.T) {
	s := start(t, time.Minute, 200*time.Millisecond)
	s.stock(1)
	id := s.order("no_answer")
	s.waitFor(id, "CANCELLED")
	for range 2 {
		if code := s.webhook(id, "payment.succeeded", price, secret); code != http.StatusOK {
			t.Fatalf("webhook gave %d", code)
		}
	}
	s.waitFor(id, "REFUNDED")
	s.wantStock(1, 0, 0)
}

// The hold runs out, someone else takes the unit, and then the payment arrives.
func TestPaymentAfterUnitWasResoldIsRefunded(t *testing.T) {
	s := start(t, 500*time.Millisecond, time.Minute)
	s.stock(1)
	id := s.order("no_answer")
	time.Sleep(600 * time.Millisecond)
	if n, err := s.store.ExpireDue(t.Context(), 10); err != nil || n != 1 {
		t.Fatalf("expired %d holds, %v", n, err)
	}
	s.reserve()
	if code := s.webhook(id, "payment.succeeded", price, secret); code != http.StatusOK {
		t.Fatalf("webhook gave %d", code)
	}
	if out := s.waitFor(id, "REFUNDED"); out["reason"] != "stock_gone" {
		t.Fatalf("reason is %v", out["reason"])
	}
	s.wantStock(0, 1, 0)
}

func TestConfirmIsRetriedWhenInventoryFails(t *testing.T) {
	s := start(t, time.Minute, time.Minute)
	s.stock(1)
	s.confirmFailures.Store(3)
	s.waitFor(s.order("success"), "CONFIRMED")
	s.wantStock(0, 0, 1)
}

func TestRepeatedCheckoutMakesOneOrder(t *testing.T) {
	s := start(t, time.Minute, time.Minute)
	s.stock(2)
	reservation := s.reserve()
	var ids sync.Map
	var created atomic.Int64
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := "same"
			if i%2 == 1 { // a different key must not buy the same hold again either
				key = strconv.Itoa(i)
			}
			code, out := s.checkout(reservation, key, "success")
			if code == http.StatusCreated {
				created.Add(1)
			} else if code != http.StatusOK {
				t.Errorf("checkout gave %d %v", code, out)
			}
			ids.Store(out["id"], true)
		}()
	}
	wg.Wait()
	count := 0
	var id string
	ids.Range(func(k, _ any) bool { count++; id, _ = k.(string); return true })
	if count != 1 || created.Load() != 1 {
		t.Fatalf("got %d order ids and %d created, want 1 and 1", count, created.Load())
	}
	s.waitFor(id, "CONFIRMED")
	s.wantStock(1, 0, 1)

	if code, out := s.checkout(reservation, "same", "success"); code != http.StatusOK || out["id"] != id {
		t.Fatalf("a repeat after the sale gave %d %v", code, out)
	}
	if code, _ := s.checkout(s.reserve(), "same", "success"); code != http.StatusUnprocessableEntity {
		t.Fatalf("the same key for another reservation gave %d, want 422", code)
	}
}

func TestBadRequestsAreRefused(t *testing.T) {
	s := start(t, time.Minute, time.Minute)
	s.stock(5)
	reservation := s.reserve()
	if code, _ := s.checkout(reservation, "", "success"); code != http.StatusBadRequest {
		t.Errorf("no key gave %d, want 400", code)
	}
	if code, _ := s.checkout("rsv_unknown", "k", "success"); code != http.StatusNotFound {
		t.Errorf("unknown reservation gave %d, want 404", code)
	}
	code, _ := s.call("POST", s.checkoutURL+"/internal/orders", "k2", `{"user_id":"thief","reservation_id":"`+reservation+`"}`)
	if code != http.StatusNotFound {
		t.Errorf("someone else's reservation gave %d, want 404", code)
	}
	id := s.order("no_answer")
	if code, _ := s.call("GET", s.checkoutURL+"/internal/orders/"+id+"?user_id=thief", "", ""); code != http.StatusNotFound {
		t.Errorf("someone else's order gave %d, want 404", code)
	}
	if code := s.webhook(id, "payment.succeeded", price, "wrong"); code != http.StatusUnauthorized {
		t.Errorf("a bad signature gave %d, want 401", code)
	}
	if code := s.webhook(id, "payment.succeeded", 1, secret); code != http.StatusUnprocessableEntity {
		t.Errorf("a wrong amount gave %d, want 422", code)
	}
	s.wantStock(3, 2, 0)
}
