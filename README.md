# Blinkut Flash Sale

The backend for a festival sale: 500 stores, 50,000 units of 20 products, and everyone
buying at 8 PM. It never sells a unit twice, it stays up during the rush, and customers see
fresh stock.

Built for India AI Open Round 2, Software Engineer (Backend), Scale.

- **Live demo:** not deployed yet
- **How it works and why:** [ARCHITECTURE.md](ARCHITECTURE.md)
- **API:** [openapi.yaml](internal/gateway/web/openapi.yaml), also at `/openapi.yaml` on the running app
- **Events:** [docs/events.md](docs/events.md)

## Run it

You need Docker with about 4 GB of memory. Nothing else.

```sh
cp deploy/.env.example deploy/.env    # then fill in the secrets; or skip this step,
deploy/up.sh                          # and this makes them for you
```

Open http://localhost for the shop, and http://localhost/grafana/ for the dashboard. If port
80 is taken, change `HTTP_PORT` in `deploy/.env`. For a server with HTTPS, set
`SITE_ADDRESS` there to its public name.

### Logins

There are no passwords. Every call to `POST /api/auth/guest` makes a new user and returns a
token. The homepage does this by itself.

```sh
B=http://localhost
TOKEN=$(curl -s -X POST $B/api/auth/guest | sed 's/.*"token":"\([^"]*\)".*/\1/')

curl -s $B/api/stores/store-1/products
curl -s -X POST $B/api/cart/reserve -H "Authorization: Bearer $TOKEN" \
  -d '{"store_id":"store-1","product_id":"p1","qty":1}'
curl -s -X POST $B/api/checkout -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: my-order-1" \
  -d '{"reservation_id":"<from the last answer>"}'
curl -s $B/api/orders/<id> -H "Authorization: Bearer $TOKEN"
```

Add `"payment_scenario"` to the checkout to see a payment go wrong: `decline`, `no_answer`
or `lost_webhook`.

### Settings

Every setting is explained in [deploy/.env.example](deploy/.env.example) for a server and in
[.env.example](.env.example) for development. No secret is in this repository.

## Test it

```sh
make test     # needs Go 1.25 and Docker; runs with the race detector
```

Tests of one package are next to its code. Tests across services are in `tests/e2e`. Some
that matter most:

| Test | Shows |
|---|---|
| `TestRushNeverOversells` | 3,000 buyers, 100 units, exactly 100 sold |
| `TestReserveConfirmAndReleaseTogether` | Buying, paying and cancelling at once keeps the count right |
| `TestPaymentRacesExpiry` | A payment and an expiry in the same moment, 50 times |

## Load test

```sh
k6 run -e BASE_URL=http://localhost tests/load/flash_sale.js
```

It opens a new product with 500 units. Some users browse while others fight for the
product, pay, and wait until the order is confirmed. It fails if a unit is oversold, if 1% of
the answers are wrong, or if nothing was sold.

| Where | Requests/s | p95, all requests | p95, reserve | Wrong answers | Sold / stock | Oversold |
|---|---|---|---|---|---|---|
| Laptop, run 1 | 488 | 694 ms | 379 ms | 0% | 500 / 500 | 0 |
| Laptop, run 2 | 517 | 267 ms | 138 ms | 0% | 500 / 500 | 0 |
| Deployment | not run yet | | | | | |

On the laptop, k6 and all 14 containers shared 2 processors and 4 GB. The test asks for 300
page views and 200 purchases per second. It could not start all of them: 1,458 in run 1 and
347 in run 2 were left out.

This test also found our worst problem. Before that fix, the p95 of a reserve was over 4
seconds. See [ARCHITECTURE.md](ARCHITECTURE.md#never-selling-a-unit-twice).

## What is done

| Feature | Status |
|---|---|
| Services, API contract, event schemas, logins | Done |
| Inventory with holds that expire | Done |
| Checkout saga: refunds, repeats, crashes, lost webhooks | Done |
| Outbox, ordered events, safe repeats, replay | Done |
| Rate limit, waiting room, load shedding, caching | Done |
| Metrics, logs, dashboard | Done |
| Ops copilot, on the homepage and as an MCP server at `/mcp` | Done. Its answers written by Claude need an API key; without one it uses rules. |
| Load test | Done on a laptop, not yet on the deployment |
| Dead-letter queue | Bad events are kept. There is no tool to send them again yet. |
| Chaos test | Tests crash a consumer and check that nothing is lost. There is no script for a live system yet. |
| Nearest store, restock suggestions, Kubernetes | Not done |

## AI usage log

This project was built with Claude Code, Anthropic's coding assistant.

| Part | How AI was used |
|---|---|
| Design | Claude proposed the services, the saga and the locking, and explained them before any code was written |
| Code, tests and these documents | Written by Claude, step by step, as I approved each step |
| Checks | Claude ran the tests, crash tests and load tests, and fixed what they found |
| In the product | The ops copilot can use Claude to put its evidence into words |
