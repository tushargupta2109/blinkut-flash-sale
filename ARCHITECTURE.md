# Architecture

Blinkut has 500 stores and sells 50,000 units of 20 products in a few minutes. Three
things went wrong last year: it sold units that it did not have, checkout fell over, and
the app showed old stock. This design answers each of them.

## The services

```mermaid
flowchart LR
  user([Customer]) -->|HTTPS| proxy[Caddy] --> gw[gateway]
  gw -->|product pages| cat[catalog]
  gw -->|reserve| inv[inventory]
  gw -->|checkout, orders| chk[checkout]
  gw -->|messages| ntf[notifier]
  gw -->|questions, MCP| cop[copilot]
  chk -->|confirm, release| inv
  chk -->|charge, cancel, refund| pay[payments mock]
  pay -.->|signed webhook| gw
  inv --> idb[(inventory DB)]
  chk --> cdb[(checkout DB)]
  pay --> pdb[(payments DB)]
  inv -.->|outbox| rp{{Redpanda}}
  chk -.->|outbox| rp
  rp -.->|stock-events| cat --> redis[(Redis)]
  rp -.->|order-events| ntf --> ndb[(notifications DB)]
  cop --> obs[(Loki, Prometheus)]
```

Solid lines are calls that wait for an answer. Dotted lines happen in the background.

| Service | Owns | Job |
|---|---|---|
| gateway | nothing on disk | Logins, limits, waiting room, load shedding |
| inventory | stock and reservations | The only truth about stock |
| checkout | orders | Runs the saga: reserve, pay, confirm |
| payments | charges | A mock provider: late, lost and repeated webhooks |
| catalog | a copy in Redis | Fast product pages, built only from events |
| notifier | messages | One message for each finished order |
| copilot | nothing | Explains problems from logs and metrics |

Each service has its own database. On our one small server they share one Postgres
process, but no service reads the tables of another.

## Never selling a unit twice

`stock` has one row per store and product. Every change follows the same steps in one
transaction: lock the row, decide, save the new numbers, the reservation and the event.
Because the row is locked, changes to one product happen one after the other.

- **The lock order is always the same:** stock first, then reservations. This prevents
  deadlocks.
- **The database checks too:** `available >= 0` and `available + reserved + sold = total`.
  If our code were wrong, the sale would fail instead of overselling.
- **Batching makes it fast.** One lock per request would limit a hot product to a few
  hundred sales per second. So requests that wait for the same product are saved together,
  up to 256 in one transaction. Batches grow only when there is a queue. Correctness does
  not depend on batching, so several copies of the service can run.
- **Payments are batched as well.** At first only reserves were. Our load test showed the
  problem: each paid order took the row lock alone, and the waiting ones used up all
  database connections, so new buyers got timeouts. Batching confirms and releases brought
  the p95 of a reserve from more than 4 seconds to less than 0.4 on the same machine.

A reservation holds units for 5 minutes and then expires.

```mermaid
stateDiagram-v2
  [*] --> HELD
  HELD --> CONFIRMED: paid
  HELD --> RELEASED: payment failed
  HELD --> EXPIRED: 5 minutes passed
  EXPIRED --> CONFIRMED: paid late, and units are still there
  EXPIRED --> RELEASED: paid late, but units are gone
```

## Checkout is a saga

No transaction can cover our database and a payment provider. So checkout works in steps,
and each step can be repeated and has a way back. The status of an order says what to do
next.

```mermaid
stateDiagram-v2
  [*] --> CREATED
  CREATED --> AWAITING_PAYMENT: charge requested
  AWAITING_PAYMENT --> PAID: webhook, or found when asking
  PAID --> CONFIRMED: stock confirmed
  AWAITING_PAYMENT --> CANCELLING: declined or too late
  CANCELLING --> CANCELLED: stock given back
  PAID --> REFUNDING: stock is gone
  CANCELLED --> REFUNDING: payment came after all
  REFUNDING --> REFUNDED: money given back
```

- **After a crash** the next start reads the table and carries on.
- **When two things happen at once**, such as a payment and a timeout, each one says which
  status it expects: `UPDATE … WHERE status = …`. The first wins. The other changes nothing.
- **When a webhook is lost**, checkout does not simply cancel after 2 minutes. It asks
  payments to cancel the charge. If the customer had already paid, payments says so and the
  order goes on.
- **When payments is down**, orders wait and are tried again. Stock is not stuck, because
  the hold expires by itself.

### Doing everything only once

| Repeated | What stops a second effect |
|---|---|
| Reserve, with an `Idempotency-Key` | Unique index on store, product, user and key; checked under the stock lock |
| Checkout, same key or another key | One order per reservation, and one reservation per key |
| Charge | One charge per order (primary key) |
| Webhook | The status of the order no longer matches |
| Confirm and release | The status of the reservation |
| Stock event | The catalog ignores a version that is not newer |
| Order event | The event id is the primary key of the message |

## Events

Saving to a database and sending to a broker are two writes, and a crash between them
would lose an event. So the event is saved in an `outbox` table in the same transaction. A
relay sends it afterwards, and marks it only once the broker has it. An event can so be
sent twice, but never lost, and every consumer can handle repeats.

Events have a key, and events with the same key keep their order. A consumer saves its
position only after the work is done. If an event fails, it is tried again and not
skipped. Only an event that can never work goes to `dead-letters`. See
[docs/events.md](docs/events.md).

A consumer that crashes is noticed after 10 seconds, and then its work goes on. During
that time selling continues, but product pages can be old.

**Dead letters:** once the cause is fixed, `deadletters resend` sends the events again. It
does not do this for stock events. Their topic keeps only the newest event of each product,
so an old one at the end could replace the right numbers. For those it rebuilds the catalog,
because the event is still in its topic.

**Replay:** a stock event has the full numbers, so the catalog can be thrown away and built
again from the topic. It does this by itself when Redis comes back empty.

### Why Redpanda

We need order per product and the ability to replay. That calls for a log, like Kafka.
RabbitMQ's normal queues forget a message once it is handled. Redis Streams could work, but
then order per product and long storage are ours to build. Redpanda speaks the Kafka
protocol and is one program without Java, which suits one small server. The code would work
with Kafka as well.

## Consistency

- **Reserving and selling is strongly consistent.** One row decides.
- **Product pages are eventually consistent.** They are usually well under a second
  behind. A page may say "1 left" when the unit is gone. Then the reserve call says
  `sold_out`. The page can be wrong, but the sale cannot.
- **An order becomes consistent across services through the saga.** While it runs, money
  may be taken for an order that is not confirmed yet. It always ends as confirmed,
  cancelled or refunded.

## Surviving the rush

Each layer stops what the next one should not have to handle:

1. **Limit per user:** 20 requests per second, in bursts of 50. It is per user and not per
   address, because many people can share one.
2. **Sold out shortcut:** once a product is gone, the gateway remembers it for 0.3 seconds
   and answers by itself.
3. **Waiting room:** up to 1,000 people per second may try for one product. The others get a
   ticket and are let in by turn. It exists only while there is a queue.
4. **Load shedding:** at most 2,000 reserve calls at once. After that, `429` right away.
5. **Full queue:** inventory answers "busy" when 2,000 requests wait for one worker.

The catalog never calls inventory, so pages stay up when inventory is slow. It keeps ready
answers in memory for at most a second and clears them when an event arrives. If Redis
fails too, it serves the last page it had.

## Seeing what happens

A request gets an id at the gateway. The id is saved with the order, sent to payments and
put into events. One search shows a whole purchase, even the parts that run later. The
flood of "sold out" answers is logged 1 time in 100, and metrics count every one.

The copilot works in two steps. Plain code collects the evidence: grouped errors, the
minutes before for comparison, and failed orders with their reasons. Then Claude may
explain it, from that evidence only. The evidence comes with every answer. Without an API
key, fixed rules write the answer.

## Nearest store and restocking

**Nearest store:** if a product is sold out, inventory lists the closest stores within 10 km
that have it, and tries them in turn. The list is read without a lock, so it can be out of
date. That is fine, because each try is a normal reserve, and the row lock decides. The demo
stores have made-up places in 10 cities.

**Restocking:** the speed of sales comes from paid orders of the last 30 minutes. We suggest
enough units for the next hour. A sold out product stops selling because it is empty, not
because nobody wants it. So for those we count only the time from the first to the last sale.

## Trade-offs and limits

| Choice | What it costs |
|---|---|
| Limits and the waiting room live in the gateway's memory | With two gateways, each would count alone. Redis would be the next step. |
| Everything runs on one server | If it stops, everything stops. The services are ready to be spread out, but Postgres and Redpanda have one copy each. |
| One row per product decides | One product can never use more than one database. That is fine at our numbers. |
| The setup hook needs no login | The tests need it that way. It is behind a setting, which must be off in a real shop. |
| Replay empties the catalog first | Pages are incomplete for the seconds that it takes. |
| Restocking looks at 30 minutes only | It does not know about time of day or festivals. Buyers who found nothing are not counted either. |
| The nearest store call has no idempotency key | A repeat may hold a second unit, which expires after 5 minutes. A checkout is still charged once. |
| Every product costs ₹99 | The brief has no prices, so a price list was left out. |

## What breaks first at 10 times the load

1. **The single server.** All services share its 2 processors, and the load test showed that
   these are the first limit: above 300 requests per second, answers get slow. The gateway and catalog keep
   almost no state, so they would move out first.
2. **Commits in Postgres.** Every batch waits for the disk. Stores are independent, so stock
   can be split over several databases by `store_id`.
3. **One very hot product.** Batches fill up, and the queue grows. Its units could be split
   over several rows, at the cost of a harder "sold out" check. Until then the waiting room
   lets people in at the speed that the row can take.

## The hardest race

A payment arrives in the same moment as the hold expires. Both want to change the same
reservation. Both must lock the stock row first, so one goes before the other:

- **Payment first:** the hold is confirmed, and the expiry finds nothing to do.
- **Expiry first:** the units go back on sale. The payment then takes them again if they are
  still there. If someone else has them, checkout refunds the customer.

`TestPaymentRacesExpiry` in `internal/inventory` runs both at once, 50 times.
