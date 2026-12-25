// Package gateway is the public face of the system. It checks who is calling,
// limits how much they may send, and passes requests on to the right service.
package gateway

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/signing"
)

//go:embed web
var web embed.FS

const maxEvalUsers = 20_000

type Config struct {
	AuthSecret string
	// EvalEnabled turns on POST /api/eval/setup, which anyone can call.
	EvalEnabled bool
	// TrustProxy reads the caller's address from X-Forwarded-For. Turn it on only
	// behind our own proxy, because anyone else can write what they like there.
	TrustProxy bool
	// UserRate and UserBurst limit each user; GuestRate and GuestBurst limit how
	// fast one address can create new users.
	UserRate   float64
	UserBurst  int
	GuestRate  float64
	GuestBurst int
	// MaxReserves is how many reserve calls may be in progress at once.
	MaxReserves int
	// FlashRate and FlashBurst limit how many people may try to buy one product.
	// The others get a place in its waiting room.
	FlashRate, FlashBurst float64
}

type Gateway struct {
	cfg       Config
	inventory *httpx.Client
	checkout  *httpx.Client
	catalog   *httpx.Client
	notifier  *httpx.Client
	copilot   *httpx.Client
	log       *slog.Logger
	users     *limiter
	guests    *limiter
	reserves  chan struct{} // one slot for each reserve in progress
	room      *waitingRoom
	gone      soldOut
}

// Services are the clients for the services behind the gateway.
type Services struct {
	Inventory, Checkout, Catalog, Notifier, Copilot *httpx.Client
}

func New(to Services, cfg Config, log *slog.Logger) *Gateway {
	return &Gateway{
		cfg: cfg, log: log,
		inventory: to.Inventory, checkout: to.Checkout, catalog: to.Catalog, notifier: to.Notifier, copilot: to.Copilot,
		users:    newLimiter(cfg.UserRate, cfg.UserBurst),
		guests:   newLimiter(cfg.GuestRate, cfg.GuestBurst),
		reserves: make(chan struct{}, cfg.MaxReserves),
		room:     newWaitingRoom(cfg.FlashRate, cfg.FlashBurst),
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, web, "web/index.html") })
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8") // so that browsers show it
		http.ServeFileFS(w, r, web, "web/openapi.yaml")
	})
	mux.HandleFunc("POST /api/auth/guest", g.guest)
	mux.HandleFunc("GET /api/stores/{store}/products", g.products)
	mux.HandleFunc("POST /api/ops/ask", g.user(g.ask))
	mux.HandleFunc("POST /mcp", g.user(g.mcp))
	mux.HandleFunc("GET /api/notifications", g.user(g.notifications))
	mux.HandleFunc("GET /api/waiting-room/{ticket}", g.user(g.waitingPlace))
	mux.HandleFunc("POST /api/cart/reserve", g.user(g.reserve))
	mux.HandleFunc("POST /api/cart/reserve-nearest", g.user(g.reserveNearest))
	mux.HandleFunc("GET /api/ops/restock", g.user(g.restock))
	mux.HandleFunc("POST /api/checkout", g.user(g.postCheckout))
	mux.HandleFunc("GET /api/orders/{id}", g.user(g.getOrder))
	mux.HandleFunc("POST /api/payments/webhook", g.webhook)
	if g.cfg.EvalEnabled {
		mux.HandleFunc("POST /api/eval/setup", g.evalSetup)
	}
	return mux
}

type login struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

func (g *Gateway) newLogin() login {
	id := newUserID()
	return login{ID: id, Token: signToken(g.cfg.AuthSecret, id, time.Now().Add(tokenLife))}
}

// guest creates a user, so that anyone can try the API without signing up.
func (g *Gateway) guest(w http.ResponseWriter, r *http.Request) {
	if !g.guests.allow(g.address(r), time.Now()) {
		tryLater(w, "rate_limited", "too many new users from this address")
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, g.newLogin())
}

func (g *Gateway) address(r *http.Request) string {
	if g.cfg.TrustProxy {
		// Our proxy adds the real address at the end. Earlier ones may be made up.
		all := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
		if last := strings.TrimSpace(all[len(all)-1]); last != "" {
			return last
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// user lets a request through if it has a valid login and is within its limit.
func (g *Gateway) user(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		userID, ok := readToken(g.cfg.AuthSecret, token, time.Now())
		if !ok {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthorized", "send a valid token as Authorization: Bearer <token>")
			return
		}
		if !g.users.allow(userID, time.Now()) {
			tryLater(w, "rate_limited", "you are sending requests too fast")
			return
		}
		next(w, r, userID)
	}
}

// id is an identifier that a caller may send as text or as a number.
type id string

func (v *id) UnmarshalJSON(raw []byte) error {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		*v = id(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return err
	}
	*v = id(n.String())
	return nil
}

func (g *Gateway) reserve(w http.ResponseWriter, r *http.Request, userID string) {
	var in struct {
		StoreID   id    `json:"store_id"`
		ProductID id    `json:"product_id"`
		Qty       int64 `json:"qty"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	product := productKey(in.StoreID, in.ProductID)
	// Nobody should wait in line for something that is gone. A repeat with a key may
	// be about a hold that the customer already has, so that one always goes through.
	if r.Header.Get("Idempotency-Key") == "" && g.gone.is(product, time.Now()) {
		refused.WithLabelValues("sold_out").Inc()
		httpx.WriteError(w, http.StatusConflict, "sold_out", "sold out")
		return
	}
	leave, ok := g.admit(w, r, product, userID)
	if !ok {
		return
	}
	defer leave()
	status, answer := g.pass(w, r, g.inventory, "/internal/reservations", map[string]any{
		"store_id": in.StoreID, "product_id": in.ProductID, "qty": in.Qty, "user_id": userID,
	})
	if status == http.StatusConflict && errorCode(answer) == "sold_out" {
		g.gone.mark(product, time.Now())
	}
}

// admit lets a buyer in, or answers with a place in line. The caller must call leave
// when the purchase is done.
func (g *Gateway) admit(w http.ResponseWriter, r *http.Request, product, userID string) (leave func(), ok bool) {
	if p, ok := g.room.enter(product, r.Header.Get(ticketHeader), userID, time.Now()); !ok {
		refused.WithLabelValues("waiting_room").Inc()
		w.Header().Set("Retry-After", strconv.Itoa(p.RetryAfter))
		httpx.WriteJSON(w, http.StatusTooManyRequests, map[string]any{
			"error": "waiting_room", "message": "you are in line; try again with your ticket in " + ticketHeader,
			"ticket": p.Ticket, "position": p.Position, "retry_after": p.RetryAfter,
		})
		return nil, false
	}
	select {
	case g.reserves <- struct{}{}:
		return func() { <-g.reserves }, true
	default:
		tryLater(w, "busy", "too many people are buying right now")
		return nil, false
	}
}

// reserveNearest holds units in the closest store that has them.
func (g *Gateway) reserveNearest(w http.ResponseWriter, r *http.Request, userID string) {
	var in struct {
		StoreID   id       `json:"store_id"`
		Lat       *float64 `json:"lat"`
		Lng       *float64 `json:"lng"`
		ProductID id       `json:"product_id"`
		Qty       int64    `json:"qty"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	leave, ok := g.admit(w, r, "nearest/"+productKey("", in.ProductID), userID)
	if !ok {
		return
	}
	defer leave()
	r.Header.Del("Idempotency-Key") // a repeat may pick another store, so a key cannot work here
	g.pass(w, r, g.inventory, "/internal/reservations/nearest", map[string]any{
		"store_id": in.StoreID, "lat": in.Lat, "lng": in.Lng, "product_id": in.ProductID, "qty": in.Qty, "user_id": userID,
	})
}

func (g *Gateway) restock(w http.ResponseWriter, r *http.Request, _ string) {
	g.pass(w, r, g.inventory, "/internal/restock?store_id="+url.QueryEscape(r.URL.Query().Get("store_id")), nil)
}

const ticketHeader = "X-Queue-Ticket"

func productKey(store, product id) string {
	return url.PathEscape(string(store)) + ":" + url.PathEscape(string(product))
}

func errorCode(body []byte) string {
	var e struct {
		Error string `json:"error"`
	}
	json.Unmarshal(body, &e) //nolint:errcheck // an unreadable body has no code
	return e.Error
}

func (g *Gateway) waitingPlace(w http.ResponseWriter, r *http.Request, userID string) {
	p, ok := g.room.look(r.PathValue("ticket"), userID, time.Now())
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "not_found", "this ticket was used, or is not yours")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, p)
}

func (g *Gateway) postCheckout(w http.ResponseWriter, r *http.Request, userID string) {
	var in struct {
		ReservationID string `json:"reservation_id"`
		Scenario      string `json:"payment_scenario"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	g.pass(w, r, g.checkout, "/internal/orders", map[string]any{
		"reservation_id": in.ReservationID, "payment_scenario": in.Scenario, "user_id": userID,
	})
}

func (g *Gateway) getOrder(w http.ResponseWriter, r *http.Request, userID string) {
	g.pass(w, r, g.checkout, "/internal/orders/"+url.PathEscape(r.PathValue("id"))+"?user_id="+url.QueryEscape(userID), nil)
}

// products is open to everyone. It never touches inventory.
func (g *Gateway) products(w http.ResponseWriter, r *http.Request) {
	g.pass(w, r, g.catalog, "/internal/stores/"+url.PathEscape(r.PathValue("store"))+"/products", nil)
}

func (g *Gateway) ask(w http.ResponseWriter, r *http.Request, _ string) {
	var in struct {
		Question string `json:"question"`
	}
	if httpx.ReadJSON(w, r, &in) {
		g.pass(w, r, g.copilot, "/internal/ask", in)
	}
}

// mcp lets an AI assistant use the copilot's tools.
func (g *Gateway) mcp(w http.ResponseWriter, r *http.Request, _ string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "could not read the body")
		return
	}
	g.send(w, r, g.copilot, "/internal/mcp", "Accept", body)
}

func (g *Gateway) notifications(w http.ResponseWriter, r *http.Request, userID string) {
	g.pass(w, r, g.notifier, "/internal/notifications?user_id="+url.QueryEscape(userID), nil)
}

// webhook passes the exact bytes on, because the signature covers them. Checkout
// checks the signature.
func (g *Gateway) webhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "could not read the body")
		return
	}
	g.send(w, r, g.checkout, "/api/payments/webhook", signing.Header, body)
}

// evalSetup seeds stock and users for the automated tests.
func (g *Gateway) evalSetup(w http.ResponseWriter, r *http.Request) {
	var in struct {
		StoreID   id     `json:"store_id"`
		ProductID id     `json:"product_id"`
		Stock     *int64 `json:"stock"`
		Users     int    `json:"users"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	if in.StoreID == "" || in.ProductID == "" || in.Stock == nil || *in.Stock < 0 || in.Users < 0 || in.Users > maxEvalUsers {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request",
			"store_id, product_id, a stock of 0 or more and up to 20000 users are required")
		return
	}
	err := g.inventory.Do(r.Context(), http.MethodPut, "/internal/stock",
		map[string]any{"store_id": in.StoreID, "product_id": in.ProductID, "stock": *in.Stock}, nil)
	if err != nil {
		g.unavailable(w, r, err)
		return
	}
	g.gone.forget(productKey(in.StoreID, in.ProductID))
	users := make([]login, in.Users)
	for i := range users {
		users[i] = g.newLogin()
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"users": users})
}

// pass sends in to a service as JSON and copies its answer back. It also returns the
// answer, with status 0 if there was none.
func (g *Gateway) pass(w http.ResponseWriter, r *http.Request, to *httpx.Client, path string, in any) (int, []byte) {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			g.unavailable(w, r, err)
			return 0, nil
		}
	}
	return g.send(w, r, to, path, "Idempotency-Key", body)
}

// send passes one request header on, along with the body.
func (g *Gateway) send(w http.ResponseWriter, r *http.Request, to *httpx.Client, path, header string, body []byte) (int, []byte) {
	headers := http.Header{}
	if v := r.Header.Get(header); v != "" {
		headers.Set(header, v)
	}
	status, answer, err := to.Raw(r.Context(), r.Method, path, headers, body)
	if err != nil {
		g.unavailable(w, r, err)
		return 0, nil
	}
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "1")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(answer) //nolint:errcheck // the client went away
	return status, answer
}

func (g *Gateway) unavailable(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return // the caller has gone, so there is nobody to answer
	}
	g.log.ErrorContext(r.Context(), "service call failed", "method", r.Method, "path", r.URL.Path, "error", err)
	w.Header().Set("Retry-After", "1")
	httpx.WriteError(w, http.StatusServiceUnavailable, "unavailable", "please try again")
}

var refused = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "gateway_refused_total", Help: "Requests refused to protect the system.",
}, []string{"why"})

func tryLater(w http.ResponseWriter, code, message string) {
	refused.WithLabelValues(code).Inc()
	w.Header().Set("Retry-After", "1")
	httpx.WriteError(w, http.StatusTooManyRequests, code, message)
}
