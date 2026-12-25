package inventory

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
)

const maxQty = 100

// Handler serves the internal API. Customers never reach it: the gateway and
// checkout call it with the shared internal token.
func Handler(store *Store, batcher *Batcher, token string, log *slog.Logger) http.Handler {
	h := &handler{store: store, batcher: batcher, log: log}
	api := http.NewServeMux()
	api.HandleFunc("PUT /internal/stock", h.setStock)
	api.HandleFunc("GET /internal/stock/{store}/{product}", h.getStock)
	api.HandleFunc("POST /internal/reservations", h.reserve)
	api.HandleFunc("POST /internal/reservations/nearest", h.reserveNearest)
	api.HandleFunc("GET /internal/restock", h.restock)
	api.HandleFunc("GET /internal/reservations/{id}", h.byID(store.GetReservation))
	api.HandleFunc("POST /internal/reservations/{id}/confirm", h.byID(batcher.Confirm))
	api.HandleFunc("POST /internal/reservations/{id}/release", h.byID(batcher.Release))

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", pg.Health(store.db))
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}

type handler struct {
	store   *Store
	batcher *Batcher
	log     *slog.Logger
}

func (h *handler) setStock(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SKU
		Units *int64 `json:"stock"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	if in.StoreID == "" || in.ProductID == "" || in.Units == nil || *in.Units < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "store_id, product_id and a stock of 0 or more are required")
		return
	}
	st, err := h.store.SetStock(r.Context(), in.SKU, *in.Units)
	h.reply(w, r, http.StatusOK, st, err)
}

func (h *handler) getStock(w http.ResponseWriter, r *http.Request) {
	st, err := h.store.GetStock(r.Context(), SKU{StoreID: r.PathValue("store"), ProductID: r.PathValue("product")})
	h.reply(w, r, http.StatusOK, st, err)
}

func (h *handler) reserve(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SKU
		UserID string `json:"user_id"`
		Qty    int64  `json:"qty"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	if in.StoreID == "" || in.ProductID == "" || in.UserID == "" || in.Qty < 1 || in.Qty > maxQty {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "store_id, product_id, user_id and a qty from 1 to 100 are required")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) > 200 {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "Idempotency-Key is longer than 200 characters")
		return
	}
	res, err := h.batcher.Reserve(r.Context(), in.SKU, ReserveRequest{UserID: in.UserID, Qty: in.Qty, Key: key})
	h.reply(w, r, http.StatusCreated, res, err)
}

// reserveNearest starts from a place, or from a store, such as one that is sold out.
func (h *handler) reserveNearest(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SKU
		Lat    *float64 `json:"lat"`
		Lng    *float64 `json:"lng"`
		UserID string   `json:"user_id"`
		Qty    int64    `json:"qty"`
	}
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	hasPlace := in.Lat != nil && in.Lng != nil && math.Abs(*in.Lat) <= 90 && math.Abs(*in.Lng) <= 180
	if in.ProductID == "" || in.UserID == "" || in.Qty < 1 || in.Qty > maxQty || hasPlace == (in.StoreID != "") {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "product_id, a qty from 1 to 100, and either lat and lng or a store_id are required")
		return
	}
	var from Place
	var err error
	if hasPlace {
		from = Place{*in.Lat, *in.Lng}
	} else if from, err = h.store.StorePlace(r.Context(), in.StoreID); err != nil {
		h.reply(w, r, 0, nil, err)
		return
	}
	res, err := h.batcher.ReserveNearest(r.Context(), from, in.ProductID, ReserveRequest{UserID: in.UserID, Qty: in.Qty})
	h.reply(w, r, http.StatusCreated, res, err)
}

func (h *handler) restock(w http.ResponseWriter, r *http.Request) {
	list, err := h.store.Restock(r.Context(), r.URL.Query().Get("store_id"))
	h.reply(w, r, http.StatusOK, map[string]any{"suggestions": list}, err)
}

func (h *handler) byID(do func(context.Context, string) (Reservation, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		res, err := do(r.Context(), r.PathValue("id"))
		h.reply(w, r, http.StatusOK, res, err)
	}
}

// reply is the one place that turns an error into a status code.
func (h *handler) reply(w http.ResponseWriter, r *http.Request, okStatus int, body any, err error) {
	switch {
	case err == nil:
		httpx.WriteJSON(w, okStatus, body)
	case errors.Is(err, ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrSoldOut):
		httpx.WriteError(w, http.StatusConflict, "sold_out", err.Error())
	case errors.Is(err, ErrTooFew):
		httpx.WriteError(w, http.StatusConflict, "too_few_left", err.Error())
	case errors.Is(err, ErrReleased):
		httpx.WriteError(w, http.StatusConflict, "released", err.Error())
	case errors.Is(err, ErrConfirmed):
		httpx.WriteError(w, http.StatusConflict, "confirmed", err.Error())
	case errors.Is(err, ErrBusy):
		w.Header().Set("Retry-After", "1")
		httpx.WriteError(w, http.StatusTooManyRequests, "busy", err.Error())
	case r.Context().Err() != nil:
		// The caller has gone, so there is nobody to answer.
	default:
		h.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		httpx.WriteError(w, http.StatusInternalServerError, "internal", "something went wrong")
	}
}
