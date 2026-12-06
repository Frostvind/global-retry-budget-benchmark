# Global Retry Budget Benchmark
# File: faults.py
# Description: Is the reference implementation of the deterministic fault
# decision and backoff, identical to the Go and Python retry libraries.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import hashlib
import json
import os


def uniform(key: str) -> float:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") / 2**64


def build_hash_key(kind, seed, workflow, scope, edge, call, attempt):
    if scope == "":
        return f"{kind}|{seed}|{workflow}|{edge}|{call}|{attempt}"
    return f"{kind}|{seed}|{workflow}|{scope}|{edge}|{call}|{attempt}"


def fault_key(seed: int, workflow: str, edge: str, call: int, attempt: int) -> str:
    return build_hash_key("fault", seed, workflow, "", edge, call, attempt)


def inject_fault(seed: int, workflow: str, edge: str, call: int, attempt: int, p: float) -> bool:
    return inject_fault_scoped(seed, workflow, "", edge, call, attempt, p)


def fault_key_scoped(seed, workflow, scope, edge, call, attempt):
    return build_hash_key("fault", seed, workflow, scope, edge, call, attempt)


def inject_fault_scoped(seed, workflow, scope, edge, call, attempt, p):
    if p <= 0:
        return False
    return uniform(fault_key_scoped(seed, workflow, scope, edge, call, attempt)) < p


def backoff_ns(base_ms, multiplier, max_ms, jitter, seed, workflow, scope, edge, call, attempt):
    delay_ms = float(base_ms * 1_000_000)
    for _ in range(2, attempt):
        delay_ms *= multiplier
    if delay_ms > float(max_ms * 1_000_000):
        delay_ms = float(max_ms * 1_000_000)
    if jitter > 0:
        delay_ms *= 1 - jitter * uniform(build_hash_key("jitter", seed, workflow, scope, edge, call, attempt))
    return int(delay_ms)


SCOPES = ["", "step:review", "step:order>frontend/checkout.PlaceOrder/1/1",
          "step:review>frontend/recommendation.ListRecommendations/1/2"]
EDGES = ["cart.GetCart", "productcatalog.GetProduct", "currency.Convert", "shipping.GetQuote",
         "currency.GetSupportedCurrencies", "productcatalog.ListProducts"]


def conformance_digest(n: int) -> str:
    lines = []
    for i in range(n):
        seed = i % 7 + 1
        workflow_id = f"wf-{i % 97}"
        scope = SCOPES[i % len(SCOPES)]
        edge = EDGES[i % len(EDGES)]
        call, attempt = 1 + i % 5, 1 + i % 3
        p = (i % 11) / 10
        fault_injected = 1 if inject_fault_scoped(seed, workflow_id, scope, edge, call, attempt, p) else 0
        backoff_delay = backoff_ns(25, 1.5, 1000, 0.5, seed, workflow_id, scope, edge, call, attempt + 1)
        lines.append(f"{i},{fault_injected},{backoff_delay}")
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def check_vectors(path):
    v = json.load(open(path))
    for k in v["keys"]:
        assert fault_key_scoped(k["seed"], k["wf"], k["scope"], k["edge"], k["call"], k["attempt"]) == k["key"], k
        assert uniform(k["key"]) == k["uniform"], k
        assert inject_fault_scoped(k["seed"], k["wf"], k["scope"], k["edge"], k["call"], k["attempt"], k["p"]) == k["inject"], k
    for b in v["backoffs"]:
        got = backoff_ns(b["base_ms"], b["multiplier"], b["max_ms"], b["jitter"], b["seed"],
                         b["wf"], b["scope"], b["edge"], b["call"], b["attempt"])
        assert got == b["backoff_ns"], (b, got)
    assert conformance_digest(v["conformance_n"]) == v["conformance_digest"], "conformance digest differs"
    return len(v["keys"]), len(v["backoffs"]), v["conformance_n"]


if __name__ == "__main__":

    vectors = {
        "fault|1|p1c-0000|cart.GetCart|1|1": 0.9651993151895799,
        "fault|1|p1c-0007|currency.Convert|3|2": 0.24142223341458907,
        "fault|42|wf-a|productcatalog.GetProduct|2|1": 0.6233566570221999,
        "jitter|7|wf-b|shipping.GetQuote|1|2": 0.7280725029633375,
        "": 0.8894159948913374,
    }
    for k, want in vectors.items():
        assert abs(uniform(k) - want) < 1e-15, (k, uniform(k), want)
    here = os.path.dirname(os.path.abspath(__file__))
    shared = os.path.join(here, "..", "services", "rbclient", "testdata", "vectors.json")
    nk, nb, nc = check_vectors(shared)
    print(f"faults: reference vectors OK; shared vectors OK ({nk} keys, {nb} backoffs, "
          f"conformance digest over {nc} attempts identical to Go)")
