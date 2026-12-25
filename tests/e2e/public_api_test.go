package e2e

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/gateway"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

// Does what the brief says the automated tests do: seed one product, let a crowd
// reserve it at the same time, pay for every win, and count.
func TestGraderFlow(t *testing.T) {
	const units, buyers = 50, 400
	s := start(t, time.Minute, time.Minute)
	g := gateway.New(gateway.Services{
		Inventory: httpx.NewClient(s.inventoryURL, token, 10*time.Second),
		Checkout:  httpx.NewClient(s.checkoutURL, token, 10*time.Second),
	},
		gateway.Config{AuthSecret: "auth", EvalEnabled: true, UserRate: 20, UserBurst: 50, MaxReserves: 2000, FlashRate: 1000, FlashBurst: 2000}, slog.New(slog.DiscardHandler))
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)

	code, out := s.callAs("", "POST", srv.URL+"/api/eval/setup", "",
		`{"store_id":"s1","product_id":"p1","stock":`+strconv.Itoa(units)+`,"users":`+strconv.Itoa(buyers)+`}`)
	users, _ := out["users"].([]any)
	if code != http.StatusOK || len(users) != buyers {
		t.Fatalf("setup gave %d and %d users", code, len(users))
	}

	var soldOut atomic.Int64
	type win struct{ user, order string }
	wins := make(chan win, buyers)
	var wg sync.WaitGroup
	for i, u := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			user := u.(map[string]any)["token"].(string)
			code, out := s.callAs(user, "POST", srv.URL+"/api/cart/reserve", "", `{"store_id":"s1","product_id":"p1","qty":1}`)
			if code == http.StatusConflict {
				soldOut.Add(1)
				return
			}
			if code != http.StatusCreated {
				t.Errorf("reserve gave %d %v", code, out)
				return
			}
			code, out = s.callAs(user, "POST", srv.URL+"/api/checkout", "key-"+strconv.Itoa(i),
				`{"reservation_id":"`+out["reservation_id"].(string)+`"}`)
			if code != http.StatusCreated {
				t.Errorf("checkout gave %d %v", code, out)
				return
			}
			wins <- win{user, out["id"].(string)}
		}()
	}
	wg.Wait()
	close(wins)
	if len(wins) != units || soldOut.Load() != buyers-units {
		t.Fatalf("%d wins and %d sold out, want %d and %d", len(wins), soldOut.Load(), units, buyers-units)
	}
	deadline := time.Now().Add(15 * time.Second)
	for w := range wins {
		for {
			_, out := s.callAs(w.user, "GET", srv.URL+"/api/orders/"+w.order, "", "")
			if out["status"] == "CONFIRMED" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("order %s is still %v", w.order, out["status"])
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	s.wantStock(0, 0, units)

	if code, _ := s.callAs("nonsense", "POST", srv.URL+"/api/cart/reserve", "", `{}`); code != http.StatusUnauthorized {
		t.Errorf("a bad token gave %d, want 401", code)
	}
}
