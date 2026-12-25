package gateway

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
	"strings"
	"time"
)

const tokenLife = 60 * 24 * time.Hour

func newUserID() string { return "usr_" + rand.Text() }

// signToken makes a login token: "<user id>.<expiry>.<signature>". The signature
// proves that we made it, so checking a token needs no database.
func signToken(secret, userID string, expires time.Time) string {
	body := userID + "." + strconv.FormatInt(expires.Unix(), 10)
	return body + "." + signature(secret, body)
}

func readToken(secret, token string, now time.Time) (userID string, ok bool) {
	i := strings.LastIndexByte(token, '.')
	if i < 0 || !hmac.Equal([]byte(token[i+1:]), []byte(signature(secret, token[:i]))) {
		return "", false
	}
	userID, expiry, _ := strings.Cut(token[:i], ".")
	sec, err := strconv.ParseInt(expiry, 10, 64)
	if err != nil || now.Unix() >= sec {
		return "", false
	}
	return userID, true
}

func signature(secret, body string) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(body))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}
