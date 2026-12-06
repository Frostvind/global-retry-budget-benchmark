# Global Retry Budget Benchmark
# File: metrics.py
# Description: Computes the metrics of one run: makespans, outcome classes,
# retry yield, amplification, budget utilization, latency and CPU.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import collections
import math

CLASSES = ("R", "P", "X", "C", "S")
STATUSES = ("complete", "not_reached", "time_limited", "invalid", "interrupted")
TOKEN_DECISIONS = ("granted", "canceled")
BUDGET_DECISIONS = ("granted", "denied", "budget_error", "canceled")


def nearest_rank(values, q):
    v = sorted(values)
    if not v:
        return None
    k = max(1, math.ceil(q * len(v) - 1e-12))
    return v[min(k, len(v)) - 1]


def summary(values):
    v = list(values)
    return {"n": len(v), "p50": nearest_rank(v, .5), "p95": nearest_rank(v, .95), "p99": nearest_rank(v, .99),
            "max": max(v) if v else None}


def classify(k6, orders, charged):
    classes_by_workflow = {}
    for workflow_id, client_record in k6.items():
        if client_record["review_status"] != 200:
            classes_by_workflow[workflow_id] = "R"
            continue
        order_record = orders.get(workflow_id)
        if order_record is not None and order_record["ok"]:
            classes_by_workflow[workflow_id] = "S" if (client_record["order_status"] == 200 and client_record["order_id"] == order_record.get("order_id")) else "C"
        else:
            classes_by_workflow[workflow_id] = "X" if workflow_id in charged else "P"
    return classes_by_workflow


def unfinished(k6, server_workflows):
    return sorted(set(server_workflows) - set(k6))


def makespan(t0, event_times, n, deadline, valid, time_limited, t_end):
    sorted_event_times = sorted(event_times)
    result = {"status": None, "value_s": None, "censored_s": None, "events": len(sorted_event_times), "n": n}
    if not valid:
        result["status"] = "invalid"
        return result
    if len(sorted_event_times) >= n and sorted_event_times[n - 1] <= deadline:
        result["status"], result["value_s"] = "complete", (sorted_event_times[n - 1] - t0) / 1e9
    elif time_limited or (len(sorted_event_times) >= n and sorted_event_times[n - 1] > deadline):
        result["status"], result["censored_s"] = "time_limited", (deadline - t0) / 1e9
    else:
        result["status"], result["censored_s"] = "not_reached", (t_end - t0) / 1e9
    return result


def group_calls(attempts):
    calls = collections.defaultdict(list)
    for r in attempts:
        calls[(r["node"], r["wf"], r["scope"], r["edge"], r["call"])].append(r)
    for rs in calls.values():
        rs.sort(key=lambda r: r["attempt"])
    return calls


def retry_yield(calls, allow, wf_class):
    tok = collections.Counter()
    resc = collections.Counter()
    tok_by_class = collections.Counter()
    for (node, workflow_id, scope, edge, call), rs in calls.items():
        if edge not in allow[node]:
            continue
        purpose = rs[0]["purpose"]
        t = sum(1 for r in rs if r["decision"] in TOKEN_DECISIONS)
        rescued = rs[0]["code"] != "OK" and rs[-1]["code"] == "OK"
        for key in ("all", node, f"{node}/{purpose}", f"purpose:{purpose}"):
            tok[key] += t
            resc[key] += rescued
        tok_by_class[wf_class.get(workflow_id, "U")] += t
    out = {k: {"tokens": tok[k], "rescued": resc[k], "yield": (resc[k] / tok[k]) if tok[k] else None} for k in sorted(tok)}
    return out, dict(tok_by_class)


def own_attempt(scope):
    own = scope.rpartition(">")[2].split("/")
    if len(own) == 4 and own[3].isdigit():
        return int(own[3])
    return 1


def amplification(attempts, n_finished, s_workflows, r_ff):
    total = len(attempts)
    in_s = sum(1 for r in attempts if r["wf"] in s_workflows)
    retries = collections.Counter(r["node"] for r in attempts if r["attempt"] >= 2)
    subtree = collections.Counter(r["node"] for r in attempts
                                  if r["node"] in ("shipping", "recommendation") and own_attempt(r["scope"]) >= 2)
    first_exec_first = sum(1 for r in attempts if r["attempt"] == 1 and not (
        r["node"] in ("shipping", "recommendation") and own_attempt(r["scope"]) >= 2))
    return {
        "attempts": total, "r_ff": r_ff, "finished": n_finished,
        "A": total / (n_finished * r_ff) if n_finished and r_ff else None,
        "A_S": in_s / (len(s_workflows) * r_ff) if s_workflows and r_ff else None,
        "first_attempts_first_execution": first_exec_first,
        "retry_attempts": dict(retries), "retry_attempts_total": sum(retries.values()),
        "subtree_attempts": dict(subtree), "subtree_attempts_total": sum(subtree.values()),
    }


def utilization(snapshots, acquires, t_from, t_to, ts):
    snaps = sorted(snapshots, key=lambda s: ts(s["ts"]))
    s0 = max((s for s in snaps if ts(s["ts"]) <= t_from), key=lambda s: ts(s["ts"]), default=None)
    s1 = min((s for s in snaps if ts(s["ts"]) >= t_to), key=lambda s: ts(s["ts"]), default=None)
    if s0 is None or s1 is None:
        return None
    a, b = ts(s0["ts"]), ts(s1["ts"])
    win = [e for e in acquires if a < ts(e["ts"]) <= b]
    b0 = {x["name"]: x for x in s0["buckets"]}
    per = {}
    for x in s1["buckets"]:
        y = b0[x["name"]]
        held, refill, over = y["tokens"], x["refill"] - y["refill"], x["overflow"] - y["overflow"]
        g = sum(1 for e in win if e.get("bucket") == x["name"] and e["granted"])
        d = sum(1 for e in win if e.get("bucket") == x["name"] and not e["granted"])
        per[x["name"]] = {"held_at_start": held, "refill": refill, "overflow": over, "granted": g, "denied": d,
                          "available": held + refill, "utilization": g / (held + refill) if held + refill > 0 else None}
    tot = {k: sum(p[k] for p in per.values()) for k in ("held_at_start", "refill", "overflow", "granted", "denied", "available")}
    errors = sum(1 for e in win if e.get("error"))
    tot["requests"] = len(win)
    tot["utilization"] = tot["granted"] / tot["available"] if tot["available"] > 0 else None
    tot["denial_rate"] = tot["denied"] / tot["requests"] if tot["requests"] else None
    tot["ledger_errors"] = errors
    return {"window_s": (b - a) / 1e9, "total": tot, "buckets": per}


def compute(D, valid):
    from model import ALLOW, call_model
    ts = D["ts"]
    run = D["run"]
    n, limit = run["target_n"], run["time_limit_s"]
    k6 = {r["wf"]: r for r in D["k6"]}
    orders = {}
    for o in D["orders"]:
        orders.setdefault(o["wf"], o)
    attempts = D["attempts"]
    charged = {r["wf"] for r in attempts if r["node"] == "checkout" and r["edge"] == "payment.Charge" and r["code"] == "OK"}
    workflow_classes = classify(k6, orders, charged)
    server_wfs = {r["wf"] for r in attempts if r["wf"] != "none"} | {p["wf"] for p in D["pages"]}


    client_starts = D.get("starts", [])
    started_wfs = {r["wf"] for r in client_starts} if client_starts else server_wfs
    unfinished_workflows = unfinished(k6, started_wfs)
    counts = collections.Counter(workflow_classes.values())

    starts = ([ts(r["start"]) for r in client_starts] if client_starts else
              [ts(k["start"]) for k in k6.values()] +
              [ts(r["ts"]) - int(r["latency_ms"] * 1e6) for r in attempts if r["wf"] in unfinished_workflows])
    t0 = min(starts) if starts else None
    ends = [ts(k["end"]) for k in k6.values()]
    t_end = max(ends) if ends else t0
    deadline = t0 + int(limit * 1e9) if t0 is not None else None
    time_limited = bool(D["meta"].get("time_limited"))
    if time_limited and deadline is not None:
        t_end = deadline
    order_times = [ts(o["end"]) for o in orders.values() if o["ok"]]
    wf_times = [ts(k6[workflow_id]["order_end"]) for workflow_id, c in workflow_classes.items() if c == "S"]
    m_order = makespan(t0, order_times, n, deadline, valid, time_limited, t_end) if t0 is not None else None
    m_wf = makespan(t0, wf_times, n, deadline, valid, time_limited, t_end) if t0 is not None else None
    if D["meta"].get("status") == "interrupted":
        for metric in (m_order, m_wf):
            if metric:
                metric.update(status="interrupted", value_s=None, censored_s=None)

    calls = group_calls(attempts)
    retry_yield_metrics, tok_by_class = retry_yield(calls, ALLOW, workflow_classes)
    r_ff = sum(call_model(run["items"]).values())
    amplification_metrics = amplification(attempts, len(k6), {workflow_id for workflow_id, c in workflow_classes.items() if c == "S"}, r_ff)
    snaps = [e for e in D["ledger"] if e.get("rb") == "snapshot"]
    acquisitions = [e for e in D["ledger"] if e.get("rb") == "acquire"]
    util = utilization(snaps, acquisitions, t0, t_end, ts) if t0 is not None else None

    order_lat = [k["order_ms"] for k in k6.values() if k.get("order_ms") is not None]
    wf_lat = [(ts(k["end"]) - ts(k["start"])) / 1e6 for k in k6.values()]
    wf_lat_s = [(ts(k6[workflow_id]["end"]) - ts(k6[workflow_id]["start"])) / 1e6 for workflow_id, c in workflow_classes.items() if c == "S"]


    fa = collections.defaultdict(collections.Counter)
    for (node, workflow_id, scope, edge, call), rs in calls.items():
        if edge in ALLOW[node]:
            f = fa[f"{node}/{edge}"]
            f["first_attempts"] += 1
            f["first_failures"] += rs[0]["code"] != "OK"
            f["injected_first"] += bool(rs[0]["fault_injected"])
    for r in attempts:
        f = fa[f"{r['node']}/{r['edge']}"]
        f["attempts"] += 1
        f["injected"] += bool(r["fault_injected"])
        if r["code"] != "OK":
            f["non_ok:" + r["code"]] += 1
    failures = {k: dict(v, first_failure_rate=(v["first_failures"] / v["first_attempts"]) if v.get("first_attempts") else None)
                for k, v in sorted(fa.items())}
    tokens = collections.defaultdict(collections.Counter)
    for r in attempts:
        if r["decision"] in BUDGET_DECISIONS:
            t = tokens[f"{r['node']}/{r['purpose']}"]
            t["requests"] += 1
            t[r["decision"] if r["decision"] != "budget_error" else "error:" + r.get("budget_error_kind", "?")] += 1
    shares = [{"t_s": (ts(a["ts"]) - t0) / 1e9, "update": a["update"], "p0": a["p0"],
               "shares": {x["node"]: x["share"] for x in a["nodes"]}} for a in D["ledger"] if a.get("rb") == "alloc"] if t0 else []
    latencies = {node: summary([r["acquire_ms"] for r in attempts if r["node"] == node and "acquire_ms" in r]) for node in ALLOW}
    srv = summary([e["server_us"] for e in acquisitions if "server_us" in e])
    return {
        "t0": t0, "t_end": t_end, "deadline": deadline, "time_limited": time_limited,
        "classes": {c: counts.get(c, 0) for c in CLASSES}, "unfinished": len(unfinished_workflows),
        "unfinished_ids": unfinished_workflows, "started": len(started_wfs), "finished": len(k6),
        "t0_source": "k6start" if client_starts else "legacy_finished_or_server_fallback",
        "makespan_order": m_order, "makespan_wf": m_wf,
        "retry_yield": retry_yield_metrics, "tokens_by_final_class": tok_by_class,
        "amplification": amplification_metrics, "utilization": util,
        "latency_ms": {"order": summary(order_lat), "workflow": summary(wf_lat), "workflow_S": summary(wf_lat_s)},
        "failures": failures, "budget_requests": {k: dict(v) for k, v in sorted(tokens.items())},
        "adaptive_shares": shares, "budget_latency_ms": latencies, "coordinator_server_us": srv,
    }
