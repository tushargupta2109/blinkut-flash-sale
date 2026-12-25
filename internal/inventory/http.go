package inventory

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"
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
	api.HandleFunc("GET /internal/reservations/{id}", h.byID(store.GetReservation))
	api.HandleFunc("POST /internal/reservations/{id}/confirm", h.byID(store.Confirm))
	api.HandleFunc("POST /internal/reservations/{id}/release", h.byID(store.Release))

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", h.health)
	root.Handle("/internal/", requireToken(token, api))
	return root
}

type handler struct {
	store   *Store
	batcher *Batcher
	log     *slog.Logger
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := h.store.db.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "database unreachable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) setStock(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SKU
		Units *int64 `json:"stock"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if in.StoreID == "" || in.ProductID == "" || in.Units == nil || *in.Units < 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "store_id, product_id and a stock of 0 or more are required")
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
	if !readJSON(w, r, &in) {
		return
	}
	if in.StoreID == "" || in.ProductID == "" || in.UserID == "" || in.Qty < 1 || in.Qty > maxQty {
		writeError(w, http.StatusBadRequest, "bad_request", "store_id, product_id, user_id and a qty from 1 to 100 are required")
		return
	}
	res, err := h.batcher.Reserve(r.Context(), in.SKU, ReserveRequest{UserID: in.UserID, Qty: in.Qty})
	h.reply(w, r, http.StatusCreated, res, err)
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
		writeJSON(w, okStatus, body)
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrSoldOut):
		writeError(w, http.StatusConflict, "sold_out", err.Error())
	case errors.Is(err, ErrReleased):
		writeError(w, http.StatusConflict, "released", err.Error())
	case errors.Is(err, ErrConfirmed):
		writeError(w, http.StatusConflict, "confirmed", err.Error())
	case errors.Is(err, ErrBusy):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "busy", err.Error())
	case r.Context().Err() != nil:
		// The caller has gone, so there is nobody to answer.
	default:
		h.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "something went wrong")
	}
}

func requireToken(token string, next http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Constant time, so response times do not leak the token.
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "a valid internal token is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func readJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(into); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "the body must be valid JSON")
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body) //nolint:errcheck // the client went away
}
