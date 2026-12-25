#!/usr/bin/env python3
"""Kills parts of the running system while people are buying, and checks that every
purchase still ends right.

    python3 tests/chaos/chaos.py http://localhost

Run it on the machine that runs deploy/up.sh. It needs only Python and Docker. It uses
new stores of its own, and starts everything again that it stopped.
"""
import json
import pathlib
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://localhost").rstrip("/")
DEPLOY = pathlib.Path(__file__).resolve().parents[2] / "deploy"
BUYERS, UNITS = 60, 40


def call(method, path, body=None, token="", key=""):
    """Returns the status and the answer. A status of 0 means no answer at all."""
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}
    if key:
        headers["Idempotency-Key"] = key
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data, headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=15) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {}
    except (OSError, ValueError):
        return 0, {}


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=DEPLOY, check=True, capture_output=True)


def insist(*args, **kwargs):
    """Tries again while the system is down, as an app would. The key makes it safe."""
    deadline = time.time() + 60
    while True:
        status, body = call(*args, **kwargs)
        if (status != 0 and status != 429 and status < 500) or time.time() > deadline:
            return status, body
        time.sleep(0.5)


def buy(store, token):
    """Returns the order id, or None if the product was sold out."""
    want = {"store_id": store, "product_id": "p1", "qty": 1}
    status, hold = insist("POST", "/api/cart/reserve", want, token, key="chaos")
    if status == 409:
        return None
    if status != 201:
        raise RuntimeError(f"reserve gave {status} {hold}")
    status, order = insist("POST", "/api/checkout", {"reservation_id": hold["reservation_id"]}, token, key="chaos")
    if status not in (200, 201):
        raise RuntimeError(f"checkout gave {status} {order}")
    return order["id"]


def wait_for(check, seconds=90):
    """Waits until check returns nothing, and returns what is still wrong."""
    deadline = time.time() + seconds
    while (problem := check()) and time.time() < deadline:
        time.sleep(0.5)
    return problem


def experiment(service, down_for):
    print(f"\nKill {service} for {down_for} seconds while {BUYERS} people buy {UNITS} units")
    store = f"chaos-{service}-{time.time_ns()}"
    status, body = call("POST", "/api/eval/setup", {"store_id": store, "product_id": "p1", "stock": UNITS, "users": BUYERS})
    if status != 200:
        raise RuntimeError(f"setup gave {status} {body}")
    tokens = [u["token"] for u in body["users"]]

    with ThreadPoolExecutor(BUYERS) as pool:
        # People arrive over about two seconds, and the kill comes in the middle.
        def arrive(i):
            time.sleep(i / BUYERS * 2)
            return buy(store, tokens[i])
        purchases = [pool.submit(arrive, i) for i in range(BUYERS)]
        time.sleep(0.8)
        try:
            compose("kill", service)
            time.sleep(down_for)
        finally:
            compose("start", service)
        back = time.time()
        orders = [(token, p.result()) for token, p in zip(tokens, purchases)]
    bought = [(token, order) for token, order in orders if order]

    def unfinished():
        states = [call("GET", "/api/orders/" + o, token=t)[1].get("status") for t, o in bought]
        return [s for s in states if s != "CONFIRMED"]

    def wrong_messages():
        counts = [len(call("GET", "/api/notifications", token=t)[1].get("notifications") or []) for t, _ in bought]
        return [c for c in counts if c != 1]

    def wrong_page():
        products = call("GET", f"/api/stores/{store}/products")[1].get("products") or [{}]
        left = products[0].get("available")
        return None if left == UNITS - len(bought) else f"the page shows {left} left"

    results = [
        (f"{len(bought)} of {UNITS} units sold", None if len(bought) == UNITS else "wrong number"),
        ("every order confirmed", wait_for(unfinished)),
        ("one message for each order", wait_for(wrong_messages)),
        ("product page shows the right stock", wait_for(wrong_page)),
    ]
    for name, problem in results:
        print(f"  {'FAIL' if problem else 'ok  '} {name}{f': {problem}' if problem else ''}")
    print(f"  All settled {time.time() - back:.1f} seconds after {service} came back.")
    return not any(problem for _, problem in results)


good = [experiment(service, down_for) for service, down_for in
        [("notifier", 5), ("catalog", 5), ("checkout", 5), ("inventory", 5), ("payments", 5), ("redpanda", 8)]]
print(f"\n{sum(good)} of {len(good)} experiments passed.")
sys.exit(0 if all(good) else 1)
