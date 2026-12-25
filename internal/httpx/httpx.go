// Package httpx holds the small HTTP helpers that every service shares.
package httpx

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/obs"
)

const maxBody = 16 << 10

func ReadJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(into); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request", "the body must be valid JSON")
		return false
	}
	return true
}

func WriteError(w http.ResponseWriter, status int, code, message string) {
	WriteJSON(w, status, map[string]string{"error": code, "message": message})
}

func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body) //nolint:errcheck // the client went away
}

// RequireToken lets a request through only if it carries our internal token.
func RequireToken(token string, next http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Constant time, so response times do not leak the token.
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "a valid internal token is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Client calls another of our services.
type Client struct {
	base, token string
	http        *http.Client
}

func NewClient(base, token string, timeout time.Duration) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The default keeps only 2 idle connections per host, which would mean a new
	// connection for almost every call during a rush.
	transport.MaxIdleConnsPerHost = 256
	transport.MaxIdleConns = 512
	return &Client{base: base, token: token, http: &http.Client{Timeout: timeout, Transport: transport}}
}

// StatusError is an answer other than 2xx. Code is the "error" field of the body.
type StatusError struct {
	Status int
	Code   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("status %d (%s)", e.Status, e.Code) }

// Raw sends a body as it is and returns the answer, whatever its status. An error
// means that there was no answer.
func (c *Client) Raw(ctx context.Context, method, path string, header http.Header, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	for name, values := range header {
		req.Header[name] = values
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	if id := obs.RequestID(ctx); id != "" {
		req.Header.Set(obs.RequestIDHeader, id)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return res.StatusCode, raw, err
}

// Do sends in as JSON and decodes the answer into out. Either may be nil. A status
// other than 2xx is a StatusError.
func (c *Client) Do(ctx context.Context, method, path string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	status, raw, err := c.Raw(ctx, method, path, nil, body)
	if err != nil {
		return err
	}
	if status/100 != 2 {
		var e struct {
			Error string `json:"error"`
		}
		json.Unmarshal(raw, &e) //nolint:errcheck // an unreadable body leaves the code empty
		return &StatusError{Status: status, Code: e.Error}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}
