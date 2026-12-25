package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"crypto/rand"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/catalog"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/inventory"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/notifier"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/outbox"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg/pgtest"
)

// newBus gives a test its own topics, and removes them at the end.
func newBus(t *testing.T) events.Bus {
	t.Helper()
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("TEST_KAFKA_BROKERS is not set; run make test")
	}
	bus := events.Bus{Brokers: strings.Split(brokers, ","), Prefix: "test-" + strings.ToLower(rand.Text()) + "-"}
	must(t, bus.CreateTopics(t.Context()))
	t.Cleanup(func() {
		cl, err := bus.Client()
		if err != nil {
			return
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		adm := kadm.NewClient(cl)
		adm.DeleteTopics(ctx, bus.Topic(events.Stock), bus.Topic(events.Orders), bus.Topic(events.DeadLetters)) //nolint:errcheck
		adm.DeleteGroups(ctx, bus.Prefix+"catalog", bus.Prefix+"notifier", bus.Prefix+"dead-letters-done")      //nolint:errcheck
	})
	return bus
}

func newRedis(t *testing.T) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(os.Getenv("TEST_REDIS_URL"))
	must(t, err)
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

// background runs f until the test ends, and waits for it to stop.
func background(t *testing.T, f func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func send(t *testing.T, bus events.Bus, topic, key string, values ...string) {
	t.Helper()
	cl, err := bus.Client()
	must(t, err)
	defer cl.Close()
	for _, v := range values {
		must(t, cl.ProduceSync(t.Context(), &kgo.Record{Topic: bus.Topic(topic), Key: []byte(key), Value: []byte(v)}).FirstErr())
	}
}

func available(t *testing.T, c *catalog.Catalog, product string) int64 {
	t.Helper()
	body, _, err := c.Page(t.Context(), "s1")
	must(t, err)
	var page struct{ Products []catalog.Product }
	must(t, json.Unmarshal(body, &page))
	for _, p := range page.Products {
		if p.ProductID == product {
			return p.Available
		}
	}
	return -1
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never happened: %s", what)
}

func TestCatalogFollowsInventoryAndCanBeRebuilt(t *testing.T) {
	t.Parallel()
	bus, rdb, log := newBus(t), newRedis(t), slog.New(slog.DiscardHandler)
	db := pgtest.New(t)
	store := inventory.NewStore(db, time.Minute)
	must(t, store.Migrate(t.Context()))
	c := catalog.New(rdb, bus, log)
	stopRelay := background(t, func(ctx context.Context) { outbox.Start(ctx, db, bus, events.Stock, log) })
	background(t, func(ctx context.Context) { c.Run(ctx) }) //nolint:errcheck // ends with ctx

	for i := range 5 {
		_, err := store.SetStock(t.Context(), inventory.SKU{StoreID: "s1", ProductID: fmt.Sprint("p", i)}, 100)
		must(t, err)
	}
	eventually(t, "all products are listed", func() bool { return available(t, c, "p4") == 100 && available(t, c, "p0") == 100 })

	sku := inventory.SKU{StoreID: "s1", ProductID: "p1"}
	for range 30 {
		_, err := store.ReserveBatch(t.Context(), sku, []inventory.ReserveRequest{{UserID: "u", Qty: 1}})
		must(t, err)
	}
	began := time.Now()
	eventually(t, "the catalog shows 70 left", func() bool { return available(t, c, "p1") == 70 })
	t.Logf("the catalog caught up in %v", time.Since(began))

	// Pretend the relay crashed before it marked anything: it sends everything again.
	stopRelay()
	_, err := db.Exec(t.Context(), `UPDATE outbox SET published_at = NULL`)
	must(t, err)
	background(t, func(ctx context.Context) { outbox.Start(ctx, db, bus, events.Stock, log) })
	eventually(t, "the outbox is empty again", func() bool {
		var left int
		must(t, db.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&left))
		return left == 0
	})
	time.Sleep(300 * time.Millisecond)
	if got := available(t, c, "p1"); got != 70 {
		t.Fatalf("after repeated events the catalog shows %d, want 70", got)
	}

	// Damage the copy, then replay. Only the events can bring back the right number.
	must(t, rdb.HSet(t.Context(), bus.Prefix+"catalog:store:s1", "p1", `{"product_id":"p1","available":9999}`).Err())
	n, err := c.Rebuild(t.Context())
	must(t, err)
	if n == 0 {
		t.Fatal("the rebuild read no events")
	}
	eventually(t, "the rebuilt catalog is right", func() bool { return available(t, c, "p1") == 70 && available(t, c, "p0") == 100 })
}

func stockEvent(available, version int) []byte {
	return fmt.Appendf(nil, `{"stock":{"store_id":"s1","product_id":"p1","available":%d,"version":%d}}`, available, version)
}

func TestCatalogIgnoresOldEventsAndSurvivesRedis(t *testing.T) {
	t.Parallel()
	bus, rdb := events.Bus{Prefix: "test-" + rand.Text() + "-"}, newRedis(t)
	c := catalog.New(rdb, bus, slog.New(slog.DiscardHandler))
	for _, e := range [][]byte{stockEvent(10, 1), stockEvent(7, 3), stockEvent(8, 2), stockEvent(7, 3)} {
		must(t, c.Apply(t.Context(), e))
	}
	if got := available(t, c, "p1"); got != 7 {
		t.Fatalf("got %d, want 7 from the newest version", got)
	}
	must(t, rdb.Del(t.Context(), bus.Prefix+"catalog:store:s1", bus.Prefix+"catalog:store:s1:versions").Err())
	rdb.Close() // Redis is gone
	time.Sleep(1100 * time.Millisecond)
	body, source, err := c.Page(t.Context(), "s1")
	if err != nil || source != "stale" || !strings.Contains(string(body), `"available":7`) {
		t.Fatalf("without Redis: %s %q %v", body, source, err)
	}
	if _, _, err := c.Page(t.Context(), "never-seen"); err == nil {
		t.Fatal("a page we never had was served without Redis")
	}
}

func TestNotifierSendsOnceAndSetsBadEventsAside(t *testing.T) {
	t.Parallel()
	bus, db, log := newBus(t), pgtest.New(t), slog.New(slog.DiscardHandler)
	n := notifier.New(db, log)
	must(t, n.Migrate(t.Context()))
	good := func(id string) string {
		return `{"event_id":"` + id + `","type":"order.confirmed","order":{"id":"o1","user_id":"u1"}}`
	}
	// The same key keeps them in order, so e2 can only arrive if the bad one did not block it.
	send(t, bus, events.Orders, "o1", good("e1"), good("e1"), "this is not JSON", good("e2"))
	background(t, func(ctx context.Context) { bus.Consume(ctx, "notifier", events.Orders, n.Apply, log) }) //nolint:errcheck

	count := func(where string) (c int) {
		must(t, db.QueryRow(t.Context(), `SELECT count(*) FROM notifications `+where).Scan(&c))
		return c
	}
	eventually(t, "e2 was handled", func() bool { return count(`WHERE event_id = 'e2'`) == 1 })
	if got := count(""); got != 2 {
		t.Fatalf("%d messages, want 2", got)
	}
	var dead []string
	_, err := bus.ReadAll(t.Context(), events.DeadLetters, func(_ context.Context, v []byte) error {
		dead = append(dead, string(v))
		return nil
	})
	must(t, err)
	if len(dead) != 1 || dead[0] != "this is not JSON" {
		t.Fatalf("dead letters are %q", dead)
	}
}

// A consumer that stops halfway must leave nothing out when the next one starts.
func TestConsumerCrashLosesNothing(t *testing.T) {
	t.Parallel()
	bus, log := newBus(t), slog.New(slog.DiscardHandler)
	const total = 300
	cl, err := bus.Client()
	must(t, err)
	defer cl.Close()
	var records []*kgo.Record
	for i := range total {
		records = append(records, &kgo.Record{Topic: bus.Topic(events.Orders), Key: fmt.Append(nil, i%20), Value: fmt.Append(nil, i)})
	}
	must(t, cl.ProduceSync(t.Context(), records...).FirstErr())

	var mu sync.Mutex
	seen := map[string]int{}
	var handled atomic.Int64
	half := make(chan struct{})
	first := func(ctx context.Context, v []byte) error {
		if handled.Add(1) > total/2 {
			select {
			case half <- struct{}{}:
			case <-ctx.Done():
			}
			<-ctx.Done() // stuck in the middle of its work
			return ctx.Err()
		}
		mu.Lock()
		seen[string(v)]++
		mu.Unlock()
		return nil
	}
	stop := background(t, func(ctx context.Context) { bus.Consume(ctx, "notifier", events.Orders, first, log) }) //nolint:errcheck
	<-half
	stop()
	background(t, func(ctx context.Context) { //nolint:errcheck
		bus.Consume(ctx, "notifier", events.Orders, func(_ context.Context, v []byte) error {
			mu.Lock()
			seen[string(v)]++
			mu.Unlock()
			return nil
		}, log)
	})
	eventually(t, "every event was handled", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == total })
}

// An event fails because of a bug in the consumer. After the fix it is sent again.
func TestDeadLettersCanBeSentAgain(t *testing.T) {
	t.Parallel()
	bus, log := newBus(t), slog.New(slog.DiscardHandler)
	var fixed atomic.Bool
	var handled atomic.Int64
	send(t, bus, events.Orders, "o1", "first", "second")
	background(t, func(ctx context.Context) {
		bus.Consume(ctx, "notifier", events.Orders, func(_ context.Context, v []byte) error { //nolint:errcheck
			if !fixed.Load() {
				return events.Permanent(errors.New("a bug"))
			}
			handled.Add(1)
			return nil
		}, log)
	})
	var letters []events.DeadLetter
	eventually(t, "both are dead letters", func() bool {
		var err error
		letters, err = bus.DeadLetters(t.Context())
		must(t, err)
		return len(letters) == 2
	})
	if l := letters[0]; l.Topic != events.Orders || l.Key != "o1" || string(l.Value) != "first" || l.Error != "a bug" {
		t.Fatalf("dead letter is %+v", l)
	}

	fixed.Store(true)
	for _, l := range letters {
		must(t, bus.Resend(t.Context(), l))
	}
	must(t, bus.FinishDeadLetters(t.Context(), letters))
	eventually(t, "both were handled", func() bool { return handled.Load() == 2 })
	letters, err := bus.DeadLetters(t.Context())
	must(t, err)
	if len(letters) != 0 {
		t.Fatalf("%d dead letters are still waiting", len(letters))
	}
	if bus.Resend(t.Context(), events.DeadLetter{Topic: events.Stock}) == nil {
		t.Fatal("an old stock event was sent again")
	}
}
