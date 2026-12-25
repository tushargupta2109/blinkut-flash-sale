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

func NewClient(base, token string) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The default keeps only 2 idle connections per host, which would mean a new
	// connection for almost every call during a rush.
	transport.MaxIdleConnsPerHost = 256
	transport.MaxIdleConns = 512
	return &Client{base: base, token: token, http: &http.Client{Timeout: 3 * time.Second, Transport: transport}}
}

// StatusError is an answer other than 2xx. Code is the "error" field of the body.
type StatusError struct {
	Status int
	Code   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("status %d (%s)", e.Status, e.Code) }

// Do sends in as JSON and decodes the answer into out. Either may be nil.
func (c *Client) Do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return err
	}
	if res.StatusCode/100 != 2 {
		var e struct {
			Error string `json:"error"`
		}
		json.Unmarshal(raw, &e) //nolint:errcheck // an unreadable body leaves the code empty
		return &StatusError{Status: res.StatusCode, Code: e.Error}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}
