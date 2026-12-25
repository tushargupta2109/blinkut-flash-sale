package signing

import (
	"testing"
	"time"
)

func TestVerify(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"order_id":"o1"}`)
	good := Sign("secret", body, now)
	for name, c := range map[string]struct {
		secret, header, body string
		at                   time.Time
		ok                   bool
	}{
		"valid":           {"secret", good, string(body), now, true},
		"changed body":    {"secret", good, `{"order_id":"o2"}`, now, false},
		"wrong secret":    {"other", good, string(body), now, false},
		"too old":         {"secret", good, string(body), now.Add(6 * time.Minute), false},
		"from the future": {"secret", good, string(body), now.Add(-6 * time.Minute), false},
		"changed time":    {"secret", "t=1800000001" + good[len("t=1800000000"):], string(body), now, false},
		"no header":       {"secret", "", string(body), now, false},
		"no signature":    {"secret", "t=1800000000", string(body), now, false},
	} {
		if err := Verify(c.secret, c.header, []byte(c.body), c.at); (err == nil) != c.ok {
			t.Errorf("%s: got %v, want ok=%v", name, err, c.ok)
		}
	}
}
