// Package signing signs payment webhooks and checks the signature.
//
// The header is "t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>".
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	Header = "X-Signature"
	// maxAge limits how long a copied webhook could be sent again by someone else.
	maxAge = 5 * time.Minute
)

var ErrInvalid = errors.New("invalid webhook signature")

func Sign(secret string, body []byte, at time.Time) string {
	t := strconv.FormatInt(at.Unix(), 10)
	return fmt.Sprintf("t=%s,v1=%s", t, hex.EncodeToString(mac(secret, t, body)))
}

func Verify(secret, header string, body []byte, now time.Time) error {
	var t, v1 string
	for part := range strings.SplitSeq(header, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch name {
		case "t":
			t = value
		case "v1":
			v1 = value
		}
	}
	sec, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return ErrInvalid
	}
	if age := now.Sub(time.Unix(sec, 0)); age > maxAge || age < -maxAge {
		return ErrInvalid
	}
	got, err := hex.DecodeString(v1)
	if err != nil || !hmac.Equal(got, mac(secret, t, body)) {
		return ErrInvalid
	}
	return nil
}

func mac(secret, t string, body []byte) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(t + "."))
	h.Write(body)
	return h.Sum(nil)
}
