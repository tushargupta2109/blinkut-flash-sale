package checkout

import "testing"

func TestParseWebhook(t *testing.T) {
	for body, want := range map[string]struct{ paid, ok bool }{
		`{"type":"payment.succeeded","order_id":"o1","amount":9900}`:    {true, true},
		`{"type":"payment.failed","order_id":"o1"}`:                     {false, true},
		`{"event":"payment.success","orderId":"o1"}`:                    {true, true},
		`{"order_id":"o1","status":"SUCCESS"}`:                          {true, true},
		`{"type":"payment","data":{"order_id":"o1","status":"failed"}}`: {false, true},
		`{"type":"payment.pending","order_id":"o1"}`:                    {false, false},
		`{"type":"payment.succeeded"}`:                                  {false, false},
		`{"order_id":"o1"}`:                                             {false, false},
		`not json`:                                                      {false, false},
	} {
		got, err := parseWebhook([]byte(body))
		if (err == nil) != want.ok || (want.ok && (got.paid != want.paid || got.orderID != "o1")) {
			t.Errorf("%s gave %+v, %v", body, got, err)
		}
	}
}
