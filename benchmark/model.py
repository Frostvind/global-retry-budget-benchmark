# Global Retry Budget Benchmark
# File: model.py
# Description: Holds the definitions shared by the validator and the metrics:
# the expected calls of one workflow, outcome classes and log helpers.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import collections
import gzip
import json
import os
import re
from datetime import datetime


NODES = ("frontend", "checkout", "recommendation", "shipping")
ALLOW = {
    "frontend": {"currency.GetSupportedCurrencies", "cart.GetCart", "recommendation.ListRecommendations",
                 "productcatalog.GetProduct", "shipping.GetQuote", "currency.Convert"},
    "checkout": {"cart.GetCart", "productcatalog.GetProduct", "currency.Convert", "shipping.GetQuote"},
    "recommendation": {"productcatalog.ListProducts"},
    "shipping": {"productcatalog.GetProduct"},
}
PATH_OF = {
    "currency.GetSupportedCurrencies": "/hipstershop.CurrencyService/GetSupportedCurrencies",
    "cart.GetCart": "/hipstershop.CartService/GetCart",
    "recommendation.ListRecommendations": "/hipstershop.RecommendationService/ListRecommendations",
    "productcatalog.GetProduct": "/hipstershop.ProductCatalogService/GetProduct",
    "productcatalog.ListProducts": "/hipstershop.ProductCatalogService/ListProducts",
    "shipping.GetQuote": "/hipstershop.ShippingService/GetQuote",
    "currency.Convert": "/hipstershop.CurrencyService/Convert",
}
NEVER_FAULTED = {
    "/hipstershop.CheckoutService/PlaceOrder", "/hipstershop.PaymentService/Charge",
    "/hipstershop.ShippingService/ShipOrder", "/hipstershop.CartService/EmptyCart",
    "/hipstershop.EmailService/SendOrderConfirmation", "/hipstershop.CartService/AddItem",
}
ONCE_PER_WORKFLOW = ["/hipstershop.CheckoutService/PlaceOrder", "/hipstershop.PaymentService/Charge",
                     "/hipstershop.ShippingService/ShipOrder", "/hipstershop.EmailService/SendOrderConfirmation"]
IGNORED_BY_CHECKOUT = {"cart.EmptyCart", "email.SendOrderConfirmation"}
BUDGET_DECISIONS = {"granted", "denied", "budget_error", "canceled"}
CHECKOUT_SCOPE = "step:order>frontend/checkout.PlaceOrder/1/1"
CLASSES = ("R", "P", "X", "C", "S")


def call_model(k):
    review_recommendations, order_recommendations = min(5, 9 - k), 5
    recommendation_purpose = "recommendations"
    expected_calls = collections.Counter()
    review_scope, order_scope = "step:review", "step:order"
    expected_calls[("frontend", review_scope, "currency.GetSupportedCurrencies", "critical")] += 1
    expected_calls[("frontend", review_scope, "cart.GetCart", "critical")] += 1
    expected_calls[("frontend", review_scope, "recommendation.ListRecommendations", recommendation_purpose)] += 1
    expected_calls[("frontend", review_scope, "productcatalog.GetProduct", recommendation_purpose)] += review_recommendations
    expected_calls[("frontend", review_scope, "shipping.GetQuote", "critical")] += 1
    expected_calls[("frontend", review_scope, "currency.Convert", "critical")] += 1 + k
    expected_calls[("frontend", review_scope, "productcatalog.GetProduct", "critical")] += k
    expected_calls[("frontend", order_scope, "checkout.PlaceOrder", "critical")] += 1
    expected_calls[("frontend", order_scope, "recommendation.ListRecommendations", recommendation_purpose)] += 1
    expected_calls[("frontend", order_scope, "productcatalog.GetProduct", recommendation_purpose)] += order_recommendations
    expected_calls[("frontend", order_scope, "currency.GetSupportedCurrencies", "critical")] += 1
    checkout_scope = CHECKOUT_SCOPE
    for edge, n in [("cart.GetCart", 1), ("productcatalog.GetProduct", k), ("currency.Convert", k + 1),
                    ("shipping.GetQuote", 1), ("payment.Charge", 1), ("shipping.ShipOrder", 1),
                    ("cart.EmptyCart", 1), ("email.SendOrderConfirmation", 1)]:
        expected_calls[("checkout", checkout_scope, edge, "critical")] += n
    expected_calls[("recommendation", "step:review>frontend/recommendation.ListRecommendations/1/1", "productcatalog.ListProducts", recommendation_purpose)] += 1
    expected_calls[("recommendation", "step:order>frontend/recommendation.ListRecommendations/1/1", "productcatalog.ListProducts", recommendation_purpose)] += 1

    expected_calls[("shipping", "step:review>frontend/shipping.GetQuote/1/1", "productcatalog.GetProduct", "critical")] += k
    expected_calls[("shipping", checkout_scope + ">checkout/shipping.GetQuote/1/1", "productcatalog.GetProduct", "critical")] += k
    return expected_calls


def container_env(path, container):
    deployment = json.load(open(path))
    for c in deployment["spec"]["template"]["spec"]["containers"]:
        if c["name"] == container:
            return {e["name"]: e.get("value", "") for e in c.get("env", [])}
    raise SystemExit(f"container {container} not in {path}")


def parse_rates(s):
    rates_by_edge = {}
    for pair in (s or "").split(","):
        if pair.strip():
            e, _, probability = pair.strip().partition("=")
            rates_by_edge[e] = float(probability)
    return rates_by_edge


def ts(s):
    if not s.endswith("Z"):
        raise ValueError(f"expected a UTC timestamp ending in Z: {s!r}")
    s = s[:-1]
    if "." in s:
        head, fractional_seconds = s.split(".", 1)
        s = f"{head}.{(fractional_seconds + '000000')[:6]}"
    return datetime.fromisoformat(s + "+00:00")


class Report:
    def __init__(self):
        self.rows = []

    def check(self, cid, desc, ok, detail=""):
        self.rows.append({"id": cid, "check": desc, "result": "PASS" if ok else "FAIL", "detail": detail})

    def info(self, cid, desc, detail):
        self.rows.append({"id": cid, "check": desc, "result": "INFO", "detail": detail})

    @property
    def failed(self):
        return [r for r in self.rows if r["result"] == "FAIL"]


def akey(r):
    return (r["node"], r["wf"], r.get("scope", ""), r["edge"], int(r["call"]), int(r["attempt"]))


def classify(k6, orders, charged):
    workflow_classes = {}
    for workflow_id, client_record in k6.items():
        if client_record["review_status"] != 200:
            workflow_classes[workflow_id] = "R"
            continue
        order_record = orders.get(workflow_id)
        if order_record is not None and order_record["ok"]:
            workflow_classes[workflow_id] = "S" if (client_record["order_status"] == 200 and client_record["order_id"] == order_record.get("order_id")) else "C"
        else:
            workflow_classes[workflow_id] = "X" if workflow_id in charged else "P"
    return workflow_classes


ERROR_KINDS = {"timeout", "connection", "http", "decode"}
SAME_ACROSS_NODES = ["RB_SEED", "RB_RETRY_MAX_ATTEMPTS", "RB_BUDGET_MODE", "RB_COORDINATOR_URL", "RB_COORDINATOR_TIMEOUT_MS",
                     "RB_BACKOFF_BASE_MS", "RB_BACKOFF_MULTIPLIER", "RB_BACKOFF_MAX_MS", "RB_BACKOFF_JITTER",
                     "RB_ATTEMPT_TIMEOUT_MS", "RB_REPORT_MS", "RB_REPORT_TIMEOUT_MS", "RB_FAULT_SWITCH_AT", "RB_RUN_ID"]
TOL = 1e-9

RATE_GAP = 0.05


def log_path(d, name):
    p = os.path.join(d, name)
    if os.path.exists(p):
        return p
    if os.path.exists(p + ".gz"):
        return p + ".gz"
    return None


def ts_ns(s):
    head, _, fractional_seconds = s[:-1].partition(".")
    whole_seconds = int(datetime.fromisoformat(head + "+00:00").timestamp())
    return whole_seconds * 1_000_000_000 + int((fractional_seconds + "000000000")[:9])


def workflow_index(wf):
    index_match = re.search(r"-(\d+)$", wf or "")
    return int(index_match.group(1)) if index_match else -1


def fault_rates(cfg):
    initial_rates = {n: parse_rates(cfg[n].get("RB_FAULT_RATES")) for n in NODES}
    later_rates = {n: parse_rates(cfg[n].get("RB_FAULT_RATES_2")) for n in NODES}
    switch_indices = {n: int(cfg[n]["RB_FAULT_SWITCH_AT"]) if cfg[n].get("RB_FAULT_SWITCH_AT") else -1 for n in NODES}

    def rate(n, wf, edge):
        if switch_indices[n] >= 0 and workflow_index(wf) >= switch_indices[n]:
            return later_rates[n].get(edge, 0.0)
        return initial_rates[n].get(edge, 0.0)
    return initial_rates, later_rates, switch_indices, rate


def adaptive_shares(nodes, obs, a, eps, m):
    total_attempts = total_failures = 0
    rows = []
    for n in nodes:
        node_attempts = sum(e["attempts"] for e in obs.get(n, []))
        node_failures = sum(e["failures"] for e in obs.get(n, []))
        total_attempts += node_attempts
        total_failures += node_failures
        rows.append({"node": n, "attempts": node_attempts, "failures": node_failures})
    overall_failure_rate = total_failures / total_attempts if total_attempts > 0 else 0.0
    total_weight = 0.0
    for r in rows:
        r["raw"] = r["failures"] / r["attempts"] if r["attempts"] > 0 else None
        r["smoothed"] = (r["failures"] + a * overall_failure_rate) / (r["attempts"] + a)
        r["weight"] = eps + r["smoothed"]
        total_weight += r["weight"]
    unreserved_share = 1 - len(nodes) * m
    for r in rows:
        r["share"] = m + unreserved_share * r["weight"] / total_weight
    return overall_failure_rate, rows


def cpu_samples(d, label):
    p = log_path(d, f"cpu-samples-{label}.txt")
    if p is None:
        return []
    samples_by_timestamp = collections.defaultdict(dict)
    with (gzip.open(p, "rt") if p.endswith(".gz") else open(p)) as f:
        for line in f:
            parts = line.split()
            if len(parts) < 3:
                continue
            try:
                whole_seconds, _, fractional_seconds = parts[0].partition(".")
                timestamp_ns = int(whole_seconds) * 1_000_000_000 + int((fractional_seconds + "000000000")[:9])
            except ValueError:
                continue
            key = parts[1]
            if key.startswith(("pressure_", "node_pressure_")):
                total_fields = [x for x in parts[2:] if x.startswith("total=")]
                if total_fields:
                    samples_by_timestamp[timestamp_ns][key + "_total"] = int(total_fields[0][6:])
            else:
                try:
                    samples_by_timestamp[timestamp_ns][key] = int(parts[2])
                except ValueError:
                    pass
    return sorted(samples_by_timestamp.items())
