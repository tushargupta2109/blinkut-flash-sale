# Events

Events go through Redpanda as JSON. Every event is first saved in the outbox of the
service that made it, in the same transaction as the change itself.

An event can arrive more than once. Events with the same key arrive in order.

| Topic | Key | Made by | Read by | Kept |
|---|---|---|---|---|
| `stock-events` | `store_id:product_id` | inventory | catalog | at least the newest event of each product |
| `order-events` | order id | checkout | notifier | for ever |
| `dead-letters` | the original key | any consumer | people | for ever |

## stock.changed

Sent once for every change to the stock of one product in one store. It has the full
numbers and not a difference. So reading an event twice, or reading them all again from
the start, gives the same result.

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Unique |
| `type` | string | `stock.changed` |
| `reason` | string | `stock_set`, `reserved`, `confirmed`, `released` or `expired` |
| `stock.store_id`, `stock.product_id` | string | What changed |
| `stock.total` | integer | `available + reserved + sold` |
| `stock.available`, `stock.reserved`, `stock.sold` | integer | The numbers after the change |
| `stock.version` | integer | One higher with each change. Ignore an event whose version is not higher than the one you have. |
| `reservation_ids` | array of string | The reservations behind the change, if any |
| `occurred_at` | RFC 3339 time | When it happened |

```json
{
  "event_id": "evt_7Q…", "type": "stock.changed", "reason": "reserved",
  "stock": {"store_id": "store-1", "product_id": "p4", "total": 5, "available": 3, "reserved": 2, "sold": 0, "version": 3},
  "reservation_ids": ["rsv_K2…"], "occurred_at": "2026-12-25T14:33:10.120Z"
}
```

## order.created, order.confirmed, order.cancelled, order.refunded

Sent when an order is placed and when it is finished. The steps in between are not
events, because no other service needs them.

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Unique. The notifier uses it to send each message once. |
| `type` | string | One of the four above |
| `order` | object | The whole order, as in `GET /api/orders/{id}` |
| `order.reason` | string | Why it failed: `payment_declined`, `payment_timeout`, `stock_gone` or `paid_after_cancel` |
| `order.request_id` | string | Finds the purchase in the logs of every service |
| `occurred_at` | RFC 3339 time | When it happened |

```json
{
  "event_id": "evt_M4…", "type": "order.confirmed",
  "order": {"id": "ord_9A…", "user_id": "usr_3F…", "reservation_id": "rsv_K2…", "store_id": "store-1", "product_id": "p4",
            "qty": 1, "amount": 9900, "status": "CONFIRMED", "request_id": "req_5T…",
            "created_at": "2026-12-25T14:33:11Z", "updated_at": "2026-12-25T14:33:12Z"},
  "occurred_at": "2026-12-25T14:33:12.402Z"
}
```

## Dead letters

An event that can never be handled, such as one that is not valid JSON, moves to
`dead-letters` unchanged. Its headers `topic` and `error` say where it came from and what
was wrong. An event that fails for a passing reason, such as a database that is down, is
tried again and never skipped.

On the server, in `deploy/`:

```sh
docker compose exec notifier /app/deadletters list     # show them
docker compose exec notifier /app/deadletters resend   # after a fix, handle them again
docker compose exec notifier /app/deadletters skip     # mark them as done without sending
```
