package checkout

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/payments"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/pg"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/signing"
)

// Handler serves the internal API for the gateway, and the webhook for payments.
// The webhook needs no internal token, because its signature proves who sent it.
func (s *Service) Handler(token string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("POST /internal/orders", s.postOrder)
	api.HandleFunc("GET /internal/orders/{id}", s.getOrder)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", pg.Health(s.db))
	root.HandleFunc("POST /api/payments/webhook", s.webhook)
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}

func (s *Service) postOrder(w http.ResponseWriter, r *http.Request) {
	var in Request
	if !httpx.ReadJSON(w, r, &in) {
		return
	}
	in.Key = r.Header.Get("Idempotency-Key")
	if in.Scenario == "" {
		in.Scenario = payments.Success
	}
	switch {
	case in.Key == "" || len(in.Key) > 200:
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "an Idempotency-Key header of up to 200 characters is required")
		return
	case in.UserID == "" || in.ReservationID == "":
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "reservation_id is required")
		return
	case !payments.ValidScenario(in.Scenario):
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "unknown payment_scenario")
		return
	}
	o, created, err := s.Checkout(r.Context(), in)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.reply(w, r, status, o, err)
}

func (s *Service) getOrder(w http.ResponseWriter, r *http.Request) {
	o, err := s.Get(r.Context(), r.PathValue("id"), r.URL.Query().Get("user_id"))
	s.reply(w, r, http.StatusOK, o, err)
}

func (s *Service) webhook(w http.ResponseWriter, r *http.Request) {
	// The signature covers the exact bytes, so check it before reading the JSON.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "could not read the body")
		return
	}
	if err := signing.Verify(s.cfg.WebhookSecret, r.Header.Get(signing.Header), body, time.Now()); err != nil {
		httpx.WriteError(w, http.StatusUnauthorized, "bad_signature", err.Error())
		return
	}
	var in payments.Webhook
	if err := json.Unmarshal(body, &in); err != nil || in.OrderID == "" ||
		(in.Type != "payment.succeeded" && in.Type != "payment.failed") {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request",
			"order_id and a type of payment.succeeded or payment.failed are required")
		return
	}
	err = s.PaymentResult(r.Context(), in.OrderID, in.Type == "payment.succeeded", in.Amount)
	s.reply(w, r, http.StatusOK, map[string]bool{"received": true}, err)
}

func (s *Service) reply(w http.ResponseWriter, r *http.Request, okStatus int, body any, err error) {
	switch {
	case err == nil:
		httpx.WriteJSON(w, okStatus, body)
	case errors.Is(err, ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrNotHeld):
		httpx.WriteError(w, http.StatusConflict, "reservation_not_held", err.Error())
	case errors.Is(err, ErrKeyReused):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "key_reused", err.Error())
	case errors.Is(err, ErrAmountMismatch):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "amount_mismatch", err.Error())
	case r.Context().Err() != nil:
		// The caller has gone, so there is nobody to answer.
	default:
		s.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		httpx.WriteError(w, http.StatusInternalServerError, "internal", "something went wrong")
	}
}
