// A flash sale in small: a crowd browses while others fight for one product.
//
//   k6 run -e BASE_URL=https://… tests/load/flash_sale.js
//
// Settings, with -e: STOCK units on sale, USERS buyers, BROWSE and BUY requests per
// second at the peak, HOLD seconds at the peak.
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const env = (name, fallback) => Number(__ENV[name] || fallback);
const BASE = (__ENV.BASE_URL || 'http://localhost').replace(/\/$/, '');
const STOCK = env('STOCK', 500);
const USERS = env('USERS', 1000);
const BROWSE = env('BROWSE', 200);
const BUY = env('BUY', 100);
const HOLD = env('HOLD', 30);

const unitsHeld = new Counter('units_held');
const soldOut = new Counter('answers_sold_out');
const askedToWait = new Counter('answers_try_later');
const confirmed = new Counter('orders_confirmed');
const unfinished = new Counter('orders_not_confirmed');
const wrong = new Rate('wrong_answers');
const reserveTime = new Trend('reserve_time', true);
const browseTime = new Trend('browse_time', true);
const orderTime = new Trend('order_time', true);

const peak = rate => ({
  executor: 'ramping-arrival-rate', startRate: Math.ceil(rate / 10), timeUnit: '1s',
  preAllocatedVUs: Math.min(Math.ceil(rate / 2) + 20, 600), maxVUs: 1200, gracefulStop: '45s',
  stages: [{ target: rate, duration: '5s' }, { target: rate, duration: `${HOLD}s` }],
});

export const options = {
  scenarios: {
    browse: { ...peak(BROWSE), exec: 'browse' },
    buy: { ...peak(BUY), exec: 'buy' },
  },
  // Sold out (409) and try later (429) are right answers in a flash sale.
  // A run that sells nothing proves nothing, so it fails too.
  thresholds: { wrong_answers: ['rate<0.01'], units_held: ['count>0', `count<=${STOCK}`] },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  setupTimeout: '60s',
};

const json = { 'Content-Type': 'application/json' };
const ok = http.expectedStatuses(200, 201, 409, 429);

export function setup() {
  // Chosen here because k6 runs the top of this file once for every virtual user.
  const store = __ENV.STORE || `load-${Date.now()}`;
  const res = http.post(`${BASE}/api/eval/setup`,
    JSON.stringify({ store_id: store, product_id: 'p1', stock: STOCK, users: USERS }), { headers: json });
  if (res.status !== 200) throw new Error(`setup gave ${res.status}: ${res.body}`);
  return { store, tokens: res.json('users').map(u => u.token) };
}

export function browse(data) {
  const res = http.get(`${BASE}/api/stores/${data.store}/products`, { responseCallback: ok, tags: { name: 'products' } });
  browseTime.add(res.timings.duration);
  wrong.add(res.status !== 200);
}

export function buy(data) {
  const headers = { ...json, Authorization: `Bearer ${data.tokens[Math.floor(Math.random() * data.tokens.length)]}` };
  const send = (method, path, body, extra) => http.request(method, BASE + path, body && JSON.stringify(body),
    { headers: { ...headers, ...extra }, responseCallback: ok, tags: { name: path.startsWith('/api/orders') ? 'order' : path } });

  const held = send('POST', '/api/cart/reserve', { store_id: data.store, product_id: 'p1', qty: 1 });
  reserveTime.add(held.timings.duration);
  wrong.add(![201, 409, 429].includes(held.status));
  if (held.status === 409) soldOut.add(1);
  if (held.status === 429) askedToWait.add(1);
  if (held.status !== 201) return;
  unitsHeld.add(1);

  const id = held.json('reservation_id');
  const began = Date.now();
  let order;
  for (let i = 0; i < 10; i++) { // the same key, so trying again is safe
    order = send('POST', '/api/checkout', { reservation_id: id }, { 'Idempotency-Key': id });
    if (order.status === 200 || order.status === 201) break;
    sleep(1);
  }
  wrong.add(order.status !== 200 && order.status !== 201);
  if (order.status !== 200 && order.status !== 201) return unfinished.add(1);
  while (Date.now() - began < 40000) {
    sleep(0.5);
    const now = send('GET', `/api/orders/${order.json('id')}`);
    if (now.status === 200 && now.json('status') === 'CONFIRMED') {
      confirmed.add(1);
      return orderTime.add(Date.now() - began);
    }
  }
  unfinished.add(1);
}

export function handleSummary({ metrics: m, state }) {
  const count = name => (m[name] ? m[name].values.count : 0);
  const p95 = name => (m[name] ? Math.round(m[name].values['p(95)']) : null);
  const held = count('units_held');
  const result = {
    target: BASE,
    seconds: Math.round(state.testRunDurationMs / 1000),
    peak_requests_per_second_asked: BROWSE + BUY,
    requests: m.http_reqs.values.count,
    requests_per_second_average: Math.round(m.http_reqs.values.rate),
    requests_not_started: count('dropped_iterations'),
    p95_ms_all: p95('http_req_duration'),
    p95_ms_browse: p95('browse_time'),
    p95_ms_reserve: p95('reserve_time'),
    p95_ms_until_order_confirmed: p95('order_time'),
    wrong_answers_percent: Number((m.wrong_answers.values.rate * 100).toFixed(3)),
    stock: STOCK, units_held: held,
    OVERSOLD: Math.max(0, held - STOCK),
    answers_sold_out: count('answers_sold_out'),
    answers_try_later: count('answers_try_later'),
    orders_confirmed: count('orders_confirmed'),
    orders_not_confirmed: count('orders_not_confirmed'),
  };
  const text = JSON.stringify(result, null, 2) + '\n';
  return __ENV.OUT ? { stdout: text, [__ENV.OUT]: text } : { stdout: text };
}
