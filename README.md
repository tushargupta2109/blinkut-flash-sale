# Blinkut Flash Sale

The backend for a festival sale: 500 stores, 50,000 units of 20 products, and everyone
buying at 8 PM. It never sells a unit twice, it stays up during the rush, and customers see
fresh stock.

Built for India AI Open Round 2, Software Engineer (Backend), Scale.

- **Live demo:** https://13-200-232-171.sslip.io, with its [dashboard](https://13-200-232-171.sslip.io/grafana/)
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
| **Deployment, 300/s asked** | **323** | **282 ms** | **315 ms** | **0%** | **500 / 500** | **0** |
| Deployment, 600/s asked | 145 | 6.1 s | 6.8 s | 0.03% | 500 / 500 | 0 |
| Deployment, 1,000/s asked | 228 | 5.9 s | 6.1 s | 0.04% | 500 / 500 | 0 |
| Deployment, 3,000/s asked | 86 | 19.7 s | 19.1 s | 9% | 500 / 500 | 0 |

The deployment is one small server with 2 shared processors and 4 GB. The tests came over the
internet from a laptop, on 26 December 2026. At 300 requests per second it answers fast.
Above that it gets slow, but it never oversells, and every order was confirmed.

The limit there is the server's plan. It gives full processor speed only in short bursts. In
the runs at 600 and 3,000 per second the cloud provider held back 65% to 83% of the processor
time (`st` in `top`), and compiling on the server had used up part of the burst before.

On the laptop, k6 and all 14 containers shared 2 processors and 4 GB. The test asks for 300
page views and 200 purchases per second. It could not start all of them: 1,458 in run 1 and
347 in run 2 were left out.

This test also found our worst problem. Before that fix, the p95 of a reserve was over 4
seconds. See [ARCHITECTURE.md](ARCHITECTURE.md#never-selling-a-unit-twice).

## Chaos test

```sh
python3 tests/chaos/chaos.py http://localhost    # on the machine that runs the system
```

It kills one part without warning while 60 people try to buy 40 units, and starts it again.
Then it checks that exactly 40 were sold, every order was confirmed, every buyer got one
message, and the product page is right. All six passed, on
a laptop and on the deployment:

| Killed | Down for | All settled after its return: laptop | Deployment |
|---|---|---|---|
| notifier | 5 s | 4.5 s | 6.2 s |
| catalog | 5 s | 4.5 s | 2.5 s |
| checkout | 5 s | 2.4 s | 12.0 s |
| inventory | 5 s | 7.3 s | 7.5 s |
| payments | 5 s | 2.6 s | 11.2 s |
| Redpanda | 8 s | 12.2 s | 6.3 s |

In the first run the notifier and the catalog needed 39 seconds, because the broker waited
45 seconds before it gave up on a dead consumer. Now it waits 10.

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
| Load test | Done, on the deployment |
| Dead-letter queue | Done, with a [tool](docs/events.md#dead-letters) to list events and send them again |
| Chaos test | Done, on the deployment |
| Nearest store | Done. `POST /api/cart/reserve-nearest`, or the button on a sold out product |
| Restock suggestions | Done. `GET /api/ops/restock`, also on the homepage |
| Kubernetes | Not done |

## AI usage log

This project was built with Claude Code, Anthropic's coding assistant.

| Part | How AI was used |
|---|---|
| Design | Claude proposed the services, the saga and the locking, and explained them before any code was written |
| Code, tests and these documents | Written by Claude, step by step, as I approved each step |
| Checks | Claude ran the tests, crash tests and load tests, and fixed what they found |
| In the product | The ops copilot can use Claude to put its evidence into words |
