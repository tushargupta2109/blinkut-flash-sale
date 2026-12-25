package checkout

import (
	"encoding/json"
	"errors"
	"strings"
)

type paymentResult struct {
	orderID string
	paid    bool
	amount  *int64 // nil when the webhook does not say
}

type webhookFields struct {
	OrderID  string `json:"order_id"`
	OrderID2 string `json:"orderId"`
	Type     string `json:"type"`
	Event    string `json:"event"`
	Status   string `json:"status"`
	Amount   *int64 `json:"amount"`
}

// parseWebhook reads our provider's format, and close variants of it, because the
// brief fixes the signature but not the body. The fields may also be inside "data".
func parseWebhook(body []byte) (paymentResult, error) {
	var in struct {
		webhookFields
		Data webhookFields `json:"data"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return paymentResult{}, errors.New("the body must be valid JSON")
	}
	d := in.Data
	out := paymentResult{amount: in.Amount}
	if out.amount == nil {
		out.amount = d.Amount
	}
	for _, id := range []string{in.OrderID, in.OrderID2, d.OrderID, d.OrderID2} {
		if out.orderID == "" {
			out.orderID = id
		}
	}
	if out.orderID == "" {
		return out, errors.New("order_id is required")
	}
	for _, word := range []string{in.Type, in.Event, in.Status, d.Type, d.Event, d.Status} {
		word = strings.ToLower(word)
		word = strings.TrimPrefix(strings.TrimPrefix(word, "payment."), "payment_")
		switch word {
		case "succeeded", "success", "successful", "paid", "captured", "completed":
			out.paid = true
			return out, nil
		case "failed", "failure", "declined":
			return out, nil
		}
	}
	return out, errors.New("a type of payment.succeeded or payment.failed is required")
}
