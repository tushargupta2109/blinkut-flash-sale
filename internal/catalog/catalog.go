// Package catalog answers "what can I buy in this store?". It keeps its own copy of
// the stock numbers, built only from events, and never calls inventory. So it stays
// fast, and stays up, when inventory is slow. The price is that it can be a moment
// behind: inventory has the last word when someone reserves.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

const (
	// maxAge limits how old a cached answer can be. Events normally clear it sooner.
	maxAge     = time.Second
	maxCached  = 5000
	pricePaise = 9900
)

var lag = promauto.NewHistogram(prometheus.HistogramOpts{
	Name: "catalog_lag_seconds", Help: "Time from a stock change to the catalog showing it.",
	Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
})

type Product struct {
	ProductID string    `json:"product_id"`
	Name      string    `json:"name"`
	Price     int64     `json:"price"` // in paise
	Available int64     `json:"available"`
	InStock   bool      `json:"in_stock"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Catalog struct {
	redis  *redis.Client
	bus    events.Bus
	prefix string
	log    *slog.Logger

	loads singleflight.Group
	mu    sync.Mutex
	cache map[string]*page
}

// page is the ready-made answer for one store.
type page struct {
	body    []byte
	loaded  time.Time
	changes int // goes up when an event changes the store
	fresh   bool
}

func New(rdb *redis.Client, bus events.Bus, log *slog.Logger) *Catalog {
	return &Catalog{redis: rdb, bus: bus, prefix: bus.Prefix + "catalog:", log: log, cache: make(map[string]*page)}
}

// saveIfNewer keeps an event only if its version is higher than the one we have.
// Redis runs it as one step. It makes repeated and late events harmless.
var saveIfNewer = redis.NewScript(`
local have = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or '0')
if tonumber(ARGV[2]) <= have then return 0 end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1`)

// Apply handles one stock event.
func (c *Catalog) Apply(ctx context.Context, value []byte) error {
	var e struct {
		Stock struct {
			StoreID   string `json:"store_id"`
			ProductID string `json:"product_id"`
			Available int64  `json:"available"`
			Version   int64  `json:"version"`
		} `json:"stock"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	if err := json.Unmarshal(value, &e); err != nil {
		return events.Permanent(err)
	}
	s := e.Stock
	if s.StoreID == "" || s.ProductID == "" || s.Version < 1 {
		return events.Permanent(errors.New("not a stock event"))
	}
	product, err := json.Marshal(Product{
		ProductID: s.ProductID, Name: productName(s.ProductID), Price: pricePaise,
		Available: s.Available, InStock: s.Available > 0, Version: s.Version, UpdatedAt: e.OccurredAt,
	})
	if err != nil {
		return err
	}
	key := c.prefix + "store:" + s.StoreID
	if err := saveIfNewer.Run(ctx, c.redis, []string{key, key + ":versions"}, s.ProductID, s.Version, product).Err(); err != nil {
		return err
	}
	lag.Observe(time.Since(e.OccurredAt).Seconds())
	// Clear the cache only after Redis has the new number. The other way round, a
	// reader could load the old one again and keep it.
	c.mu.Lock()
	if p := c.cache[s.StoreID]; p != nil {
		p.changes++
		p.fresh = false
	}
	c.mu.Unlock()
	return nil
}

// Page returns the products of a store as JSON. The second value says where it came
// from: "hit", "miss", or "stale" when Redis failed and we had an older answer.
func (c *Catalog) Page(ctx context.Context, storeID string) ([]byte, string, error) {
	c.mu.Lock()
	if p := c.cache[storeID]; p != nil && p.fresh && time.Since(p.loaded) < maxAge {
		defer c.mu.Unlock()
		return p.body, "hit", nil
	}
	c.mu.Unlock()

	// When a busy page goes out of date, one request loads it and the rest wait.
	body, err, _ := c.loads.Do(storeID, func() (any, error) {
		return c.load(context.WithoutCancel(ctx), storeID)
	})
	if err == nil {
		return body.([]byte), "miss", nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.cache[storeID]; p != nil && p.body != nil {
		c.log.Warn("serving an old page", "store_id", storeID, "error", err)
		return p.body, "stale", nil
	}
	return nil, "", err
}

func (c *Catalog) load(ctx context.Context, storeID string) ([]byte, error) {
	c.mu.Lock()
	p := c.cache[storeID]
	if p == nil {
		if len(c.cache) >= maxCached {
			clear(c.cache) // rare; it only costs a few reloads
		}
		p = &page{}
		c.cache[storeID] = p
	}
	before := p.changes
	c.mu.Unlock()

	raw, err := c.redis.HVals(ctx, c.prefix+"store:"+storeID).Result()
	if err != nil {
		return nil, err
	}
	products := make([]Product, len(raw))
	for i, v := range raw {
		if err := json.Unmarshal([]byte(v), &products[i]); err != nil {
			return nil, err
		}
	}
	sort.Slice(products, func(i, j int) bool { return products[i].ProductID < products[j].ProductID })
	body, err := json.Marshal(map[string]any{"store_id": storeID, "products": products})
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	p.body, p.loaded = body, time.Now()
	// If an event came while we were loading, this page may already be out of date.
	p.fresh = p.changes == before
	return body, nil
}

// Rebuild throws the copy away and makes it again from every event in the topic.
// Live events may arrive meanwhile. The version check sorts out who is newer.
func (c *Catalog) Rebuild(ctx context.Context) (int, error) {
	it := c.redis.Scan(ctx, 0, c.prefix+"*", 1000).Iterator()
	for it.Next(ctx) {
		if err := c.redis.Del(ctx, it.Val()).Err(); err != nil {
			return 0, err
		}
	}
	if err := it.Err(); err != nil {
		return 0, err
	}
	n, err := c.bus.ReadAll(ctx, events.Stock, c.Apply)
	if err != nil {
		return n, err
	}
	return n, c.redis.Set(ctx, c.prefix+"ready", "1", 0).Err()
}

// Run keeps the copy up to date until ctx ends. If Redis came back empty, it
// rebuilds first, because the consumer group only knows about new events.
func (c *Catalog) Run(ctx context.Context) error {
	if err := c.bus.WaitReady(ctx, c.log); err != nil {
		return err
	}
	for {
		ready, err := c.redis.Exists(ctx, c.prefix+"ready").Result()
		if err == nil && ready == 0 {
			var n int
			n, err = c.Rebuild(ctx)
			c.log.Info("rebuilt from events", "events", n, "error", err)
		}
		if err == nil {
			break
		}
		c.log.Error("catalog cannot start yet", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return c.bus.Consume(ctx, "catalog", events.Stock, c.Apply, c.log)
}

func (c *Catalog) Handler(token string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("GET /internal/stores/{store}/products", func(w http.ResponseWriter, r *http.Request) {
		body, source, err := c.Page(r.Context(), r.PathValue("store"))
		if err != nil {
			c.log.Error("no page to serve", "error", err)
			httpx.WriteError(w, http.StatusServiceUnavailable, "unavailable", "please try again")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Cache", source)
		w.Write(body) //nolint:errcheck // the client went away
	})
	api.HandleFunc("POST /internal/rebuild", func(w http.ResponseWriter, r *http.Request) {
		n, err := c.Rebuild(r.Context())
		if err != nil {
			c.log.Error("rebuild failed", "error", err)
			httpx.WriteError(w, http.StatusInternalServerError, "internal", "the rebuild failed")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]int{"events": n})
	})
	root := http.NewServeMux()
	// Healthy even without Redis, because we can still serve old pages.
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}
