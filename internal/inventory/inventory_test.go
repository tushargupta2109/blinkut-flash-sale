package inventory

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg/pgtest"
)

func newStore(t *testing.T, ttl time.Duration) *Store {
	t.Helper()
	s := NewStore(pgtest.New(t), ttl)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

// newSKU gives each test its own product, so tests cannot disturb each other.
func newSKU(t *testing.T, s *Store, units int64) SKU {
	t.Helper()
	sku := SKU{StoreID: "store-1", ProductID: "p-" + rand.Text()}
	if _, err := s.SetStock(t.Context(), sku, units); err != nil {
		t.Fatal(err)
	}
	return sku
}

func hold(t *testing.T, s *Store, sku SKU, qty int64) string {
	t.Helper()
	res, err := s.ReserveBatch(t.Context(), sku, []ReserveRequest{{UserID: "u1", Qty: qty}})
	if err != nil || res[0].Err != nil {
		t.Fatalf("reserve: %v %v", err, res)
	}
	return res[0].Reservation.ID
}

func wantStock(t *testing.T, s *Store, sku SKU, available, reserved, sold int64) {
	t.Helper()
	st, err := s.GetStock(t.Context(), sku)
	if err != nil {
		t.Fatal(err)
	}
	if st.Available != available || st.Reserved != reserved || st.Sold != sold {
		t.Fatalf("stock is available=%d reserved=%d sold=%d, want %d/%d/%d",
			st.Available, st.Reserved, st.Sold, available, reserved, sold)
	}
}

// expireNow makes a hold overdue without waiting for its TTL.
func expireNow(t *testing.T, s *Store, id string) {
	t.Helper()
	_, err := s.db.Exec(t.Context(),
		`UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
}

func spawn(wg *sync.WaitGroup, f func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		f()
	}()
}

// 3,000 buyers want 100 units, through two copies of the service at once.
func TestRushNeverOversells(t *testing.T) {
	const buyers, units = 3000, 100
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, units)
	copies := []*Batcher{NewBatcher(t.Context(), s), NewBatcher(t.Context(), s)}

	var won, soldOut atomic.Int64
	var wg sync.WaitGroup
	for i := range buyers {
		spawn(&wg, func() {
			_, err := copies[i%2].Reserve(t.Context(), sku, ReserveRequest{UserID: "u", Qty: 1})
			switch {
			case err == nil:
				won.Add(1)
			case errors.Is(err, ErrSoldOut):
				soldOut.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()

	if won.Load() != units || soldOut.Load() != buyers-units {
		t.Fatalf("won=%d soldOut=%d, want %d and %d", won.Load(), soldOut.Load(), units, buyers-units)
	}
	wantStock(t, s, sku, 0, units, 0)

	// The held rows must agree with the counter.
	var held int64
	err := s.db.QueryRow(t.Context(), `SELECT sum(qty) FROM reservations
		WHERE product_id = $1 AND status = 'HELD'`, sku.ProductID).Scan(&held)
	if err != nil || held != units {
		t.Fatalf("held rows sum to %d (%v), want %d", held, err, units)
	}
}

func TestConfirmAndReleaseAreIdempotent(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 10)
	paid, dropped := hold(t, s, sku, 2), hold(t, s, sku, 3)

	var wg sync.WaitGroup
	for range 20 {
		spawn(&wg, func() {
			if _, err := s.Confirm(t.Context(), paid); err != nil {
				t.Errorf("confirm: %v", err)
			}
		})
		spawn(&wg, func() {
			if _, err := s.Release(t.Context(), dropped); err != nil {
				t.Errorf("release: %v", err)
			}
		})
	}
	wg.Wait()
	wantStock(t, s, sku, 8, 0, 2)

	if _, err := s.Release(t.Context(), paid); !errors.Is(err, ErrConfirmed) {
		t.Fatalf("releasing a sale gave %v, want ErrConfirmed", err)
	}
	if _, err := s.Confirm(t.Context(), dropped); !errors.Is(err, ErrReleased) {
		t.Fatalf("confirming a released hold gave %v, want ErrReleased", err)
	}
}

// Payment and expiry hit the same hold together, many times. Either may go first,
// but the unit must end up sold exactly once.
func TestPaymentRacesExpiry(t *testing.T) {
	s := newStore(t, time.Minute)
	const rounds = 50
	sku := newSKU(t, s, rounds)
	for range rounds {
		id := hold(t, s, sku, 1)
		expireNow(t, s, id)
		var wg sync.WaitGroup
		spawn(&wg, func() {
			if _, err := s.Confirm(t.Context(), id); err != nil {
				t.Errorf("confirm: %v", err)
			}
		})
		spawn(&wg, func() {
			if _, err := s.expireSKU(t.Context(), sku); err != nil {
				t.Errorf("expire: %v", err)
			}
		})
		wg.Wait()
	}
	wantStock(t, s, sku, 0, 0, rounds)
}

func TestLatePaymentAfterUnitWasResold(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 1)
	late := hold(t, s, sku, 1)
	expireNow(t, s, late)
	if _, err := s.expireSKU(t.Context(), sku); err != nil {
		t.Fatal(err)
	}
	wantStock(t, s, sku, 1, 0, 0)

	hold(t, s, sku, 1) // someone else takes the unit
	if _, err := s.Confirm(t.Context(), late); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("late payment gave %v, want ErrSoldOut", err)
	}
	wantStock(t, s, sku, 0, 1, 0)
}

// Every change must leave exactly one event, in order, with no gaps.
func TestOutboxMatchesStockChanges(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 50)
	var wg sync.WaitGroup
	for range 20 {
		spawn(&wg, func() {
			id := hold(t, s, sku, 1)
			if _, err := s.Confirm(t.Context(), id); err != nil {
				t.Errorf("confirm: %v", err)
			}
		})
	}
	wg.Wait()

	rows, err := s.db.Query(t.Context(),
		`SELECT payload FROM outbox WHERE event_key = $1 ORDER BY id`, sku.StoreID+":"+sku.ProductID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := int64(1)
	for rows.Next() {
		var raw []byte
		var e Event
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &e); err != nil {
			t.Fatal(err)
		}
		if e.Stock.Version != want {
			t.Fatalf("event has version %d, want %d", e.Stock.Version, want)
		}
		want++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want != 42 { // 1 set + 20 holds + 20 confirms, and one past the end
		t.Fatalf("found %d events, want 41", want-1)
	}
}

func TestFullQueueAnswersBusy(t *testing.T) {
	b := &Batcher{} // no workers, so nothing drains the queue
	for i := range b.queues {
		b.queues[i] = make(chan job, 1)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sku := SKU{StoreID: "s", ProductID: "p"}
	b.Reserve(ctx, sku, ReserveRequest{UserID: "u", Qty: 1}) // fills the queue
	if _, err := b.Reserve(t.Context(), sku, ReserveRequest{UserID: "u", Qty: 1}); !errors.Is(err, ErrBusy) {
		t.Fatalf("got %v, want ErrBusy", err)
	}
}

// A retried reserve must return the first hold, both within a batch and later.
func TestSameKeyHoldsOnce(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 10)
	reqs := []ReserveRequest{{"u1", 1, "a"}, {"u1", 1, "a"}, {"u1", 1, "b"}, {"u2", 1, "a"}, {"u1", 1, ""}, {"u1", 1, ""}}
	first, err := s.ReserveBatch(t.Context(), sku, reqs)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.ReserveBatch(t.Context(), sku, reqs[:4])
	if err != nil {
		t.Fatal(err)
	}
	if first[0].Reservation.ID != first[1].Reservation.ID {
		t.Fatal("the same key in one batch made two holds")
	}
	for i := range again {
		if again[i].Reservation.ID != first[i].Reservation.ID {
			t.Fatalf("request %d got a new hold when repeated", i)
		}
	}
	wantStock(t, s, sku, 5, 5, 0) // a, b, u2's a, and two without a key
}

func TestSeedDemoRunsOnceAndSendsEvents(t *testing.T) {
	s := newStore(t, time.Minute)
	for i, want := range []int64{10_000, 0} {
		if n, err := s.SeedDemo(t.Context()); err != nil || n != want {
			t.Fatalf("run %d added %d (%v), want %d", i+1, n, err, want)
		}
	}
	var events, units int64
	err := s.db.QueryRow(t.Context(), `SELECT count(*), sum((payload->'stock'->>'available')::int) FROM outbox`).Scan(&events, &units)
	if err != nil || events != 10_000 || units != 50_000 {
		t.Fatalf("%d events with %d units, %v", events, units, err)
	}
}

// Paying and cancelling customers go through the same queue as new buyers.
func TestReserveConfirmAndReleaseTogether(t *testing.T) {
	s := newStore(t, time.Minute)
	b := NewBatcher(t.Context(), s)
	const units, buyers = 200, 600
	sku := newSKU(t, s, units)

	var sold, released atomic.Int64
	var wg sync.WaitGroup
	for i := range buyers {
		spawn(&wg, func() {
			r, err := b.Reserve(t.Context(), sku, ReserveRequest{UserID: "u", Qty: 1})
			if errors.Is(err, ErrSoldOut) {
				return
			}
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			finish, count, want := b.Confirm, &sold, Confirmed
			if i%4 == 0 {
				finish, count, want = b.Release, &released, Released
			}
			var twice sync.WaitGroup // a repeat at the same moment must change nothing
			for range 2 {
				spawn(&twice, func() {
					if got, err := finish(t.Context(), r.ID); err != nil || got.Status != want {
						t.Errorf("finish gave %s, %v", got.Status, err)
					}
				})
			}
			twice.Wait()
			count.Add(1)
		})
	}
	wg.Wait()
	if sold.Load()+released.Load() < units {
		t.Errorf("only %d of %d units were ever held", sold.Load()+released.Load(), units)
	}
	wantStock(t, s, sku, units-sold.Load(), 0, sold.Load())
}

func TestCloseBatchAnswersEachReservationAlone(t *testing.T) {
	s := newStore(t, time.Minute)
	sku := newSKU(t, s, 5)
	held, released := hold(t, s, sku, 2), hold(t, s, sku, 1)
	if _, err := s.Release(t.Context(), released); err != nil {
		t.Fatal(err)
	}
	got, err := s.CloseBatch(t.Context(), sku, Confirmed, []string{held, released, "rsv_unknown", held})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []error{nil, ErrReleased, ErrNotFound, nil} {
		if !errors.Is(got[i].Err, want) {
			t.Errorf("answer %d is %v, want %v", i, got[i].Err, want)
		}
	}
	wantStock(t, s, sku, 3, 0, 2)
}
