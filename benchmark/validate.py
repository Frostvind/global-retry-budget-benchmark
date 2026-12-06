# Global Retry Budget Benchmark
# File: validate.py
# Description: Validates one run against independent evidence (service, Envoy,
# coordinator and client records) and writes the run's metrics.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import collections
import gzip
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import data as run_data
import metrics as run_metrics
from faults import inject_fault_scoped
from model import (ALLOW, BUDGET_DECISIONS, CHECKOUT_SCOPE, CLASSES, IGNORED_BY_CHECKOUT,
                         NEVER_FAULTED, NODES, ONCE_PER_WORKFLOW, PATH_OF, Report, akey, call_model,
                         classify, container_env, ts, ERROR_KINDS, SAME_ACROSS_NODES, TOL,
                         RATE_GAP, ts_ns, workflow_index, fault_rates,
                         adaptive_shares, cpu_samples)


pct = run_metrics.nearest_rank
DEPLOYMENTS = {"frontend": "frontend", "checkout": "checkoutservice", "shipping": "shippingservice",
               "recommendation": "recommendationservice", "coordinator": "retry-budget-coordinator"}


STEP_MIN_MS = 1.0
STEP_MAX_MS = 100.0
SLEW_MAX_MS = 10.0


def clock_monitor(ledger):
    configuration = next((e for e in ledger if e.get("rb") == "config"), None)
    snaps = sorted((e for e in ledger if e.get("rb") == "snapshot"), key=lambda e: ts_ns(e["ts"]))
    res = {"available": False, "steps": [], "max_step_ms": 0.0, "sum_abs_steps_ms": 0.0, "slew_ms": 0.0,
           "consecutive_steps": 0, "oversized_steps": 0, "snapshots": len(snaps)}
    if configuration is None or not snaps or not configuration.get("beta", 0) > 0:
        return res
    t_cfg, beta = ts_ns(configuration["ts"]), configuration["beta"]
    prev_t, prev_dev, prev_step = t_cfg, 0.0, False
    for e in snaps:
        t = ts_ns(e["ts"])
        dev = (e["sum_refill"] / beta - (t - t_cfg) / 1e9) * 1000
        delta = dev - prev_dev
        if abs(delta) > STEP_MIN_MS:
            res["steps"].append({"from_ns": prev_t, "to_ns": t, "t_s": round((t - t_cfg) / 1e9, 3), "ms": delta})
            res["consecutive_steps"] += prev_step
            res["oversized_steps"] += abs(delta) > STEP_MAX_MS
            prev_step = True
        else:
            res["slew_ms"] += delta
            prev_step = False
        prev_t, prev_dev = t, dev
    res["available"] = True
    res["max_step_ms"] = max((abs(x["ms"]) for x in res["steps"]), default=0.0)
    res["sum_abs_steps_ms"] = sum(abs(x["ms"]) for x in res["steps"])
    return res


def step_slack_ns(clock, a, b):
    if not clock or not clock.get("steps"):
        return 0
    lo, hi = min(a, b), max(a, b)
    return int(sum(abs(x["ms"]) for x in clock["steps"] if x["from_ns"] < hi and x["to_ns"] >= lo) * 1e6)


def makespan_clock(clock, t0, value_s):
    if not clock or not clock.get("available") or t0 is None or value_s is None:
        return {"uncertainty_s": None, "note": "no clock monitor available"}
    end = t0 + int(round(value_s * 1e9))
    s_max = max(clock["max_step_ms"], STEP_MIN_MS)
    lo, hi = t0 - 10**9, end + 10**9
    overlapping = [x for x in clock["steps"] if x["from_ns"] < hi and x["to_ns"] >= lo]
    inside = [x for x in clock["steps"] if x["from_ns"] >= t0 and x["to_ns"] <= end]
    u_ms = sum(abs(x["ms"]) for x in overlapping) + 2 * s_max + 2.0
    return {"uncertainty_s": u_ms / 1000, "relative_uncertainty": u_ms / 1000 / value_s if value_s > 0 else None,
            "monotonic_s": value_s + sum(x["ms"] for x in inside) / 1000,
            "steps_overlapping": len(overlapping), "steps_inside": len(inside), "s_max_ms": s_max}


def steps_until_ns(clock, t):
    if not clock or not clock.get("steps"):
        return 0.0
    return sum(abs(x["ms"]) for x in clock["steps"] if x["from_ns"] < t) / 1000


def scientific_checks(D, rep):
    d = D["dir"]
    run, run_identifier, configuration, ccfg = D["run"], D["rid"], D["cfg"], D["coord_cfg"]
    n_want, k_items = run["workflows"], run["items"]
    seeds = {n: int(configuration[n].get("RB_SEED", "0")) for n in NODES}
    rates1, rates2, switch, rate = fault_rates(configuration)
    maxatt = {n: int(configuration[n].get("RB_RETRY_MAX_ATTEMPTS", "1")) for n in NODES}
    mode = {n: configuration[n].get("RB_BUDGET_MODE", "coordinator") for n in NODES}
    attempts, envoy, ledger = D["attempts"], D["envoy"], D["ledger"]
    k6 = {r["wf"]: r for r in D["k6"]}
    orders_by_wf = collections.defaultdict(list)
    for o in D["orders"]:
        orders_by_wf[o["wf"]].append(o)
    orders = {workflow_id: os_[0] for workflow_id, os_ in orders_by_wf.items()}
    cfgrec = next((e for e in ledger if e.get("rb") == "config"), None)
    policy = cfgrec["policy"] if cfgrec else ccfg.get("RB_POLICY")
    out = {"run": run_identifier, "policy": policy, "think_ms": D["meta"].get("think_ms"), "frontend_cpu_limit": D["meta"].get("frontend_cpu_limit")}


    rep.info("CFG", "effective configuration", "; ".join(
        f"{n}: seed={seeds[n]} rates={rates1[n] or '{}'}" + (f" -> {rates2[n]} from wf {switch[n]}" if switch[n] >= 0 else "")
        + f" max_attempts={maxatt[n]}" for n in NODES))
    diff = {k: {n: configuration[n].get(k) for n in NODES} for k in SAME_ACROSS_NODES if len({configuration[n].get(k) for n in NODES}) > 1}
    rep.check("C1", "retry rules, budget client, report and fault-switch settings identical in all four nodes", not diff,
              f"timeout {configuration['frontend'].get('RB_COORDINATOR_TIMEOUT_MS')} ms, max attempts {maxatt['frontend']}, "
              f"backoff {configuration['frontend'].get('RB_BACKOFF_BASE_MS')} ms x{configuration['frontend'].get('RB_BACKOFF_MULTIPLIER')}, "
              f"report every {configuration['frontend'].get('RB_REPORT_MS')} ms" + (f"; differences {diff}" if diff else ""))
    fault_vars = [k for k in ccfg if "FAULT" in k]
    adapt_ok = cfgrec is not None and (policy != "adaptive" or (
        cfgrec.get("adapt", {}).get("window_ms") == int(ccfg.get("RB_ADAPT_WINDOW_MS", "0"))
        and cfgrec["adapt"].get("update_ms") == int(ccfg.get("RB_ADAPT_UPDATE_MS", "0"))
        and abs(cfgrec["adapt"].get("prior", -1) - float(ccfg.get("RB_ADAPT_PRIOR", "nan"))) < TOL
        and abs(cfgrec["adapt"].get("epsilon", -1) - float(ccfg.get("RB_ADAPT_EPSILON", "nan"))) < TOL
        and abs(cfgrec["adapt"].get("min_share", -1) - float(ccfg.get("RB_ADAPT_MIN_SHARE", "nan"))) < TOL))
    rep.check("C2", "coordinator: no fault settings at all; config record matches its deployment (policy, beta, C, nodes, adaptive parameters)",
              not fault_vars and adapt_ok and cfgrec is not None and cfgrec["policy"] == ccfg.get("RB_POLICY")
              and abs(cfgrec["beta"] - float(ccfg["RB_BETA"])) < TOL and abs(cfgrec["capacity"] - float(ccfg["RB_CAPACITY"])) < TOL
              and cfgrec["nodes"] == ccfg["RB_NODES"].split(","),
              f"policy {policy}, beta {cfgrec and cfgrec['beta']}, C {cfgrec and cfgrec['capacity']}, nodes {cfgrec and cfgrec['nodes']}"
              + (f", adaptive {cfgrec.get('adapt')}" if cfgrec and policy == "adaptive" else "") + (f"; fault variables {fault_vars}" if fault_vars else ""))
    fe_dep = json.load(open(os.path.join(d, "k8s", "deploy-frontend.json")))
    fe_lim = next(c for c in fe_dep["spec"]["template"]["spec"]["containers"] if c["name"] == "server")["resources"]["limits"]["cpu"]
    millicores = lambda q: int(q[:-1]) if q.endswith("m") else int(float(q) * 1000)
    rep.check("C3", "frontend CPU limit as stated in the run (default: the unchanged ECSA value 500m)",
              millicores(fe_lim) == millicores(run["frontend_cpu_limit"]) == millicores(run["frontend_cpu_limit"]),
              f"limit {fe_lim}; GOMAXPROCS frontend '{configuration['frontend'].get('GOMAXPROCS', '')}', coordinator '{ccfg.get('GOMAXPROCS', '')}'")
    out["config"] = {"timeout_ms": configuration["frontend"].get("RB_COORDINATOR_TIMEOUT_MS"), "frontend_cpu_limit": fe_lim,
                     "gomaxprocs": configuration["frontend"].get("GOMAXPROCS", ""), "propagation": configuration["shipping"].get("RB_PROPAGATION"),
                     "beta": cfgrec and cfgrec["beta"], "capacity": cfgrec and cfgrec["capacity"], "adapt": cfgrec and cfgrec.get("adapt")}


    expected_wfs = {f"{run['wf_prefix']}-{i:04d}" for i in range(n_want)}
    started = {r["wf"] for r in D.get("starts", [])}
    unfinished = started - set(k6)
    rep.check("W1", "every planned cart independently reconstructed and verified before measurement",
              len(D["prep"]) == n_want and {p["wf"] for p in D["prep"]} == expected_wfs
              and all(p["ok"] and not p["errors"] and p["cart_seed"] == run["cart_seed"]
                      and p["want"] == p["items"] == cart(run["cart_seed"], workflow_index(p["wf"]), k_items)
                      for p in D["prep"]), f"{len(D['prep'])} carts, expected {n_want}")
    rep.check("W2", "finished and started workflow IDs are unique, planned, and match the k6 summary",
              len(k6) == len(D["k6"]) and len(started) == len(D.get("starts", []))
              and set(k6) <= started <= expected_wfs,
              f"{len(k6)} finished, {len(started)} started, {len(unfinished)} unfinished")
    rep.check("WU", "only a time-limited run has started unfinished workflows",
              not unfinished or bool(D["meta"].get("time_limited")), sorted(unfinished))
    dup_orders = [workflow_id for workflow_id, os_ in orders_by_wf.items() if len(os_) > 1]
    reviewed = {workflow_id for workflow_id, k in k6.items() if k["review_status"] == 200}
    order_issue = [workflow_id for workflow_id in k6 if (workflow_id in reviewed) != (workflow_id in orders)] + dup_orders
    rep.check("W3", "finished workflows: order record exactly when review succeeded; never duplicate orders",
              not order_issue and set(orders) <= started, f"reviewed {len(reviewed)}, order records {len(orders)}, problems {len(order_issue)}")
    charged = {r["wf"] for r in attempts if r["node"] == "checkout" and r["edge"] == "payment.Charge" and r["code"] == "OK"}
    workflow_classes = classify(k6, orders, charged)
    counts = collections.Counter(workflow_classes.values())
    rep.info("CLS", "finished workflow classes and unfinished workflows", dict(counts, U=len(unfinished)))
    if D.get("k6_cut_at_limit"):
        rep.info("W7", "finished k6 lines reclassified as U: last request aborted at the time limit (status 0)",
                 D["k6_cut_at_limit"])
    out["k6_cut_at_limit"] = D.get("k6_cut_at_limit", [])
    out["classes"] = {c: counts.get(c, 0) for c in CLASSES}
    out["unfinished"] = sorted(unfinished)
    pages = collections.defaultdict(dict)
    page_counts = collections.Counter((p["wf"], p["scope"]) for p in D["pages"])
    for p in D["pages"]:
        pages[p["wf"]][p["scope"]] = p
    page_err = [(workflow_id, scope, "duplicate") for (workflow_id, scope), n in page_counts.items() if n != 1]
    for workflow_id, k in k6.items():
        pr = pages[workflow_id].get("step:review")
        if pr is None or pr["status"] != k["review_status"]:
            page_err.append((workflow_id, "review"))
        if k["order_status"] is not None:
            po = pages[workflow_id].get("step:order")
            if po is None or po["status"] != k["order_status"]:
                page_err.append((workflow_id, "order"))
        elif "step:order" in pages[workflow_id]:
            page_err.append((workflow_id, "order page without order step"))
    rep.check("W4", "frontend pages unique and agree with finished k6 workflow steps", not page_err and set(pages) <= started,
              f"{len(page_err)} mismatches")
    cls_err = []
    for workflow_id, c in workflow_classes.items():
        k, o = k6[workflow_id], orders.get(workflow_id)
        if c == "R" and (o is not None or k["order_status"] is not None):
            cls_err.append(workflow_id)
        if c == "S" and not (o and o["ok"] and k["order_status"] == 200 and k["order_id"] == o["order_id"]):
            cls_err.append(workflow_id)
        if c == "C" and not (o and o["ok"] and k["order_status"] != 200):
            cls_err.append(workflow_id)
        if c in ("P", "X") and not (k["order_status"] != 200 and (o is None or not o["ok"])):
            cls_err.append(workflow_id)
    rep.check("W5", "each finished workflow has exactly one consistent R/P/X/C/S class",
              not cls_err and sum(counts.values()) == len(k6), f"{len(cls_err)} inconsistent")


    no_wf = [r for r in attempts if r["wf"] not in started]
    rep.check("P1", "every attempt of every node carries a known workflow ID", not no_wf,
              f"{len(attempts)} attempts ({dict(collections.Counter(r['node'] for r in attempts))}), {len(no_wf)} unknown")
    fe_keys = {akey(r) for r in attempts if r["node"] == "frontend"}
    caller_keys = {akey(r) for r in attempts if r["node"] in ("frontend", "checkout")}
    scope_err = []
    for r in attempts:
        s = r.get("scope", "")
        if r["node"] == "frontend" and s not in ("step:review", "step:order"):
            scope_err.append((r["node"], s))
        elif r["node"] == "checkout" and s != CHECKOUT_SCOPE:
            scope_err.append((r["node"], s))
        elif r["node"] in ("shipping", "recommendation"):
            parent, sep, own = s.rpartition(">")
            parts = own.split("/")
            if r["node"] == "shipping":
                ok = sep and len(parts) == 4 and parts[0] in ("frontend", "checkout") and parts[1] == "shipping.GetQuote" \
                    and (parts[0], r["wf"], parent, parts[1], int(parts[2]), int(parts[3])) in caller_keys
            else:
                ok = sep and len(parts) == 4 and parts[0] == "frontend" and parts[1] == "recommendation.ListRecommendations" \
                    and ("frontend", r["wf"], parent, parts[1], int(parts[2]), int(parts[3])) in fe_keys
            if not ok:
                scope_err.append((r["node"], s))
    dup = [k for k, v in collections.Counter(akey(r) for r in attempts).items() if v > 1]
    rep.check("P2", "scopes well formed; every recommendation/shipping scope points to an existing caller attempt; no duplicate attempt keys",
              not scope_err and not dup, f"bad scopes {len(scope_err)}, duplicate keys {len(dup)}")
    purp_err = [r for r in attempts if
                (r["node"] == "recommendation" and r["purpose"] != "recommendations")
                or (r["node"] in ("checkout", "shipping") and r["purpose"] != "critical")
                or (r["node"] == "frontend" and r["edge"] == "recommendation.ListRecommendations" and r["purpose"] != "recommendations")
                or (r["node"] == "frontend" and r["edge"] not in ("recommendation.ListRecommendations", "productcatalog.GetProduct") and r["purpose"] != "critical")]
    rep.check("P4", "purpose labels: recommendation path non-critical, everything else (incl. shipping) critical",
              not purp_err, f"{len(purp_err)} wrong labels")
    calls = collections.defaultdict(list)
    for r in attempts:
        calls[(r["node"], r["wf"], r["scope"], r["edge"], r["call"])].append(r)
    for rs in calls.values():
        rs.sort(key=lambda r: r["attempt"])
    finals_by_wf = collections.defaultdict(list)
    for (n, w, s, e, c), rs in calls.items():
        finals_by_wf[w].append((n, s, e, rs[-1]))
    crit_err = []
    for workflow_id, k in k6.items():
        fin = finals_by_wf[workflow_id]
        rv = [f for n, s, e, f in fin if n == "frontend" and s == "step:review" and f["purpose"] == "critical"]
        if (k["review_status"] == 200) != all(f["code"] == "OK" for f in rv):
            crit_err.append((workflow_id, "review"))
        if k["order_status"] is not None:
            ov = [f for n, s, e, f in fin if n == "frontend" and s == "step:order" and f["purpose"] == "critical"]
            if (k["order_status"] == 200) != all(f["code"] == "OK" for f in ov):
                crit_err.append((workflow_id, "order page"))
        o = orders.get(workflow_id)
        if o is not None:
            cv = [f for n, s, e, f in fin if n == "checkout" and e not in IGNORED_BY_CHECKOUT]
            if o["ok"] != all(f["code"] == "OK" for f in cv):
                crit_err.append((workflow_id, "order"))
    rep.check("P5", "a page/order succeeded <=> all its CRITICAL calls finally succeeded (non-critical failures never decide)",
              not crit_err, f"{len(crit_err)} contradictions" + (f": {crit_err[:3]}" if crit_err else ""))


    wrong = [akey(r) for r in attempts if (r["edge"] in ALLOW[r["node"]] and inject_fault_scoped(
        seeds[r["node"]], r["wf"], r["scope"], r["edge"], r["call"], r["attempt"], rate(r["node"], r["wf"], r["edge"]))) != r["fault_injected"]]
    n_inj = sum(1 for r in attempts if r["fault_injected"])
    rep.check("F1", "every fault decision (Go and Python nodes, both fault phases) reproduced by rbhash.py", not wrong,
              f"{n_inj} injected of {len(attempts)} attempts; {len(wrong)} disagreements")
    node_envoy = [e for e in envoy if e["node"] in NODES]
    ek = collections.Counter((e["node"], e["wf"], e["scope"], e["edge"], int(e["call"]), int(e["attempt"])) for e in node_envoy)


    limited = bool(D["meta"].get("time_limited"))
    unsent = {akey(r) for r in attempts if limited and r["wf"] in unfinished and r["code"] == "Canceled" and not ek[akey(r)]}
    wk = collections.Counter(akey(r) for r in attempts if akey(r) not in unsent)
    rep.check("F2", "every attempt of every node appears exactly once in the callee's Envoy log, and vice versa "
              "(except Canceled, unsent calls of workflows cut by the time limit)",
              ek == wk, f"attempts {sum(wk.values())} (+{len(unsent)} cancelled unsent in U workflows), envoy {sum(ek.values())}, "
              f"only-attempts {len(wk - ek)}, only-envoy {len(ek - wk)}")
    out["cancelled_unsent_attempts"] = len(unsent)
    fi = [e for e in envoy if "FI" in e["flags"]]
    fi_keys = {(e["node"], e["wf"], e["scope"], e["edge"], int(e["call"]), int(e["attempt"])) for e in fi if e["node"] in NODES}
    inj_keys = {akey(r) for r in attempts if r["fault_injected"] and akey(r) not in unsent}
    rep.check("F3", "Envoy FI aborts == fault decisions of all nodes, one to one", fi_keys == inj_keys and len(fi) == len(fi_keys),
              f"FI {len(fi)}, decisions {len(inj_keys)}")
    bad_fi = [e for e in fi if e["node"] not in NODES or e["edge"] not in ALLOW[e["node"]] or e["path"] != PATH_OF.get(e["edge"])
              or e["fault_hdr"] != "14" or e["grpc"].upper() != "UNAVAILABLE"]
    rep.check("F4", "FI only on allowlisted (node, edge), header 14, gRPC UNAVAILABLE", not bad_fi,
              f"FI per node: {dict(collections.Counter(e['node'] for e in fi)) or '{}'}; bad {len(bad_fi)}")
    never = [e for e in envoy if e["path"] in NEVER_FAULTED]
    rep.check("F5", "PlaceOrder, Charge, ShipOrder, EmptyCart, email, AddItem never faulted, never carry the header",
              not [e for e in never if "FI" in e["flags"] or e["fault_hdr"] != ""], f"{len(never)} such calls")
    other = [e for e in envoy if e["node"] not in NODES]
    rep.check("F6", "calls without a node header never faulted", not [e for e in other if "FI" in e["flags"]], f"{len(other)} such calls")
    if any(sw >= 0 for sw in switch.values()):
        ph = collections.defaultdict(collections.Counter)
        for (n, workflow_id, s, e, c), rs in calls.items():
            if e in ALLOW[n]:
                p = 2 if workflow_index(workflow_id) >= switch[n] >= 0 else 1
                ph[(n, p)]["first"] += 1
                ph[(n, p)]["inj"] += rs[0]["fault_injected"]
        rep.info("F7", "injected share of first attempts per node and fault phase",
                 {f"{n}/phase{p}": f"{c['inj']}/{c['first']}={c['inj'] / c['first']:.3f}" for (n, p), c in sorted(ph.items()) if c["first"]})


    struct_err = []
    for (n, workflow_id, s, e, c), rs in calls.items():
        nums = [r["attempt"] for r in rs]
        limit = maxatt[n] if e in ALLOW[n] else 1
        if nums != list(range(1, len(rs) + 1)) or len(rs) > limit:
            struct_err.append((n, e, "numbering/limit"))
        if any(r["decision"] != "granted" for r in rs[:-1]) or rs[-1]["decision"] == "granted":
            struct_err.append((n, e, "retry without grant"))
    rep.check("R1", "per node: attempts 1..n, n <= max attempts, retry only after a granted token, never on other edges",
              not struct_err, f"{len(calls)} calls, max attempt {max((r['attempt'] for r in attempts), default=0)}; errors {len(struct_err)}")
    po = [r for r in attempts if r["edge"] == "checkout.PlaceOrder"]
    po_env = [e for e in envoy if e["path"] == "/hipstershop.CheckoutService/PlaceOrder"]
    rep.check("S1", "PlaceOrder: never retried, never faulted, never sent to the budget",
              all(r["attempt"] == 1 and not r["fault_injected"] and r["decision"] == "final" for r in po)
              and all(e["attempt"] in ("", "1") for e in po_env), f"{len(po)} PlaceOrder attempts")
    once = collections.Counter((e["wf"], e["path"]) for e in envoy if e["path"] in ONCE_PER_WORKFLOW)
    rep.check("S2", "at most one PlaceOrder, Charge, ShipOrder and SendOrderConfirmation per workflow",
              all(v == 1 for v in once.values()), f"max per workflow {max(once.values(), default=0)}")
    additem = [e for e in envoy if e["path"] == "/hipstershop.CartService/AddItem"]
    fe_cart_writes = [e for e in envoy if e["path"] in ("/hipstershop.CartService/AddItem", "/hipstershop.CartService/EmptyCart") and e["node"] == "frontend"]
    rep.check("S3", "measured window: no AddItem at all, no EmptyCart from the frontend",
              not fe_cart_writes and not additem, f"AddItem {len(additem)}, frontend cart writes {len(fe_cart_writes)}")
    pe = D["prep_envoy"]
    pe_count = collections.Counter(e["path"].split("/")[-1] for e in pe)
    pe_bad = [e for e in pe if e["node"] or e["fault_hdr"] or "FI" in e["flags"] or e["wf"]]
    rep.check("S4", "preparation: exactly ITEMS x ITERATIONS AddItem and ITERATIONS GetCart, none faulted, none with experiment headers",
              pe_count == collections.Counter({"AddItem": n_want * k_items, "GetCart": n_want}) and not pe_bad,
              f"prep calls {dict(pe_count)}; with headers or faulted {len(pe_bad)}")


    quotes = D["quotes"]
    q_by_scope = collections.defaultdict(list)
    for q in quotes:
        q_by_scope[(q["wf"], q["scope"])].append(q)
    sh_calls = collections.defaultdict(dict)
    for (n, workflow_id, s_, e, c), rs in calls.items():
        if n == "shipping":
            sh_calls[(workflow_id, s_)][c] = rs
    look_err = []
    for key, qs in q_by_scope.items():
        if len(qs) != 1:
            look_err.append(key)
            continue
        q, cs = qs[0], sh_calls.get(key, {})
        idx = sorted(cs)
        fin = [cs[c][-1]["code"] == "OK" for c in idx]
        if idx != list(range(1, len(idx) + 1)):
            look_err.append(key)
        elif q["ok"] and (len(idx) != q["items"] or not all(fin)):
            look_err.append(key)
        elif not q["ok"] and not (1 <= len(idx) <= q["items"] and all(fin[:-1]) and not fin[-1]):
            look_err.append(key)
    orphan = [k for k in sh_calls if k not in q_by_scope]
    rep.check("M1", "every GetQuote invocation looks up its k cart lines once each, in order, stopping at the first final failure",
              not look_err and not orphan, f"{len(quotes)} invocations; errors {len(look_err) + len(orphan)}")
    propagation = configuration["shipping"].get("RB_PROPAGATION", "")
    prop_err, propagated = [], []
    for r in attempts:
        if r["edge"] != "shipping.GetQuote":
            continue
        own = f"{r['node']}/shipping.GetQuote/{r['call']}/{r['attempt']}"
        inv = q_by_scope.get((r["wf"], f"{r['scope']}>{own}" if r["scope"] else own), [])
        if akey(r) in unsent and not inv:
            continue
        if r["fault_injected"]:
            if inv:
                prop_err.append(r["wf"])
            continue
        if len(inv) != 1 or r["code"] != inv[0]["code"]:
            prop_err.append(r["wf"])
        elif not inv[0]["ok"]:
            propagated.append(r)
    rep.check("M3", f"propagation '{propagation}' (passthrough in both experiments): callers see exactly what shipping returned",
              not prop_err and propagation == "passthrough",
              f"shipping failures seen by callers {len(propagated)}, retried upstream "
              f"{sum(1 for r in propagated if r['decision'] in ('granted', 'canceled'))}; errors {len(prop_err)}")


    asks = [r for r in attempts if r["decision"] in BUDGET_DECISIONS]
    acquires = [e for e in ledger if e.get("rb") == "acquire"]
    coord_nodes = [n for n in NODES if mode[n] == "coordinator"]
    key_of = lambda r: (r["node"], r["wf"], r["scope"], r["edge"], r["call"], r["attempt"] + 1)
    lkey = lambda e: (e["node"], e["wf"], e.get("scope", ""), e["edge"], e.get("call"), e["attempt"])
    ask_by_key = {key_of(r): r for r in asks if r["node"] in coord_nodes}
    led_k = collections.Counter(lkey(e) for e in acquires)
    answered = {k for k, r in ask_by_key.items() if r["decision"] != "budget_error"}
    errors = {k for k, r in ask_by_key.items() if r["decision"] == "budget_error"}
    err_reached = {k for k in errors if k in led_k}
    rep.check("B1", "every answered budget request has exactly one ledger entry; every ledger entry belongs to a request "
              "(a request that timed out may or may not have reached the coordinator)",
              all(led_k[k] == 1 for k in answered) and set(led_k) <= set(ask_by_key) and all(v == 1 for v in led_k.values()),
              f"requests {len(ask_by_key)} (answered {len(answered)}, budget errors {len(errors)}, of which reached the coordinator "
              f"{len(err_reached)}), ledger {len(acquires)}")
    led_g = {lkey(e) for e in acquires if e["granted"]}
    co_g = {k for k, r in ask_by_key.items() if r["decision"] in ("granted", "canceled")}
    lost = led_g & errors
    rep.check("B2", "each grant charged to the node that asked and matching its retry; grants whose answer came too late are counted as lost tokens",
              led_g - lost == co_g, f"granted ledger {len(led_g)}, retries after a grant {len(co_g)}, tokens lost to late answers {len(lost)}")
    purpose_by_key = {k: r["purpose"] for k, r in ask_by_key.items()}
    rep.check("B3", "ledger purpose equals the requesting attempt's purpose",
              not [e for e in acquires if purpose_by_key.get(lkey(e)) != e.get("purpose")], "")
    kind_err = [r for r in asks if (r["decision"] == "budget_error") != (r.get("budget_error_kind") in ERROR_KINDS)
                or (r["decision"] != "budget_error" and ("budget_error_kind" in r or "budget_error" in r))]
    by_outcome = collections.Counter((r["node"], r["decision"] if r["decision"] != "budget_error" else "error:" + r.get("budget_error_kind", "?"))
                                     for r in asks)
    rep.check("B5", "denials and budget errors kept apart: every budget error has a kind (timeout/connection/http/decode), no denial has one",
              not kind_err, {f"{n}:{o}": c for (n, o), c in sorted(by_outcome.items())} or "no budget requests")
    out["outcomes"] = {f"{n}:{o}": c for (n, o), c in sorted(by_outcome.items())}
    out["budget_errors"] = {"total": len(errors), "timeout": sum(1 for k in errors if ask_by_key[k].get("budget_error_kind") == "timeout"),
                            "reached_coordinator": len(err_reached), "lost_tokens": len(lost)}


    snaps = [e for e in ledger if e.get("rb") == "snapshot"]
    reallocs = [e for e in ledger if e.get("rb") == "realloc"]
    allocs = [e for e in ledger if e.get("rb") == "alloc"]
    inv = collections.Counter()
    for e in acquires:
        if e.get("error"):
            inv["acquire error"] += 1
            continue
        b, a = e["tokens_before"], e["tokens_after"]
        if e["granted"] != (b >= 1) or abs((b - a) - (1 if e["granted"] else 0)) > TOL or a < -TOL:
            inv["token arithmetic"] += 1
    detail = "no config record"
    if cfgrec:
        nodes, beta, capacity = cfgrec["nodes"], cfgrec["beta"], cfgrec["capacity"]
        t_cfg = ts_ns(cfgrec["ts"])
        initial = capacity if cfgrec.get("initial_full") else 0.0
        clock = D["clock"]
        for s in snaps:
            el = (ts_ns(s["ts"]) - t_cfg) / 1e9
            if abs(s["sum_rate"] - beta) > TOL or abs(s["sum_cap"] - capacity) > TOL:
                inv["sum rate/cap"] += 1
            if s["sum_tokens"] > capacity + TOL or any(b["tokens"] < -TOL or b["tokens"] > b["cap"] + TOL for b in s["buckets"]):
                inv["bucket range"] += 1
            if abs(s["sum_tokens"] - (s["initial"] + s["sum_refill"] - s["sum_overflow"] - s["granted"])) > 1e-6:
                inv["accounting identity"] += 1
            if s["granted"] > initial + beta * (el + SLEW_MAX_MS / 1000 + steps_until_ns(clock, ts_ns(s["ts"]))) + TOL:
                inv["grants > C + beta*T"] += 1
            if policy == "equal" and any(abs(b["rate"] - beta / len(nodes)) > TOL or abs(b["cap"] - capacity / len(nodes)) > TOL for b in s["buckets"]):
                inv["equal shares changed"] += 1
        g = sum(1 for e in acquires if e["granted"])
        last = max([ts_ns(e["ts"]) for e in acquires + snaps] or [t_cfg])
        if g > initial + beta * ((last - t_cfg) / 1e9 + SLEW_MAX_MS / 1000 + steps_until_ns(clock, last)) + TOL:
            inv["grants > C + beta*T"] += 1
        buckets_used = collections.Counter((e["node"], e.get("bucket")) for e in acquires if not e.get("error"))
        if policy in ("fcfs", "shared"):
            struct_ok = all(b == "global" for (_, b) in buckets_used) and all(len(s["buckets"]) == 1 for s in snaps) and not reallocs and not allocs
            struct = "one shared bucket 'global', no reallocation"
        elif policy in ("equal", "adaptive"):
            struct_ok = all(n == b for (n, b) in buckets_used) and all(sorted(b["name"] for b in s["buckets"]) == sorted(nodes) for s in snaps)
            if policy == "equal":
                struct_ok = struct_ok and not reallocs and not allocs
                struct = "one bucket per node, each charged only to its own bucket, fixed beta/N and C/N, no reallocation"
            else:
                struct_ok = struct_ok and len(reallocs) == len(allocs) and all(r.get("reason") == "adaptive" for r in reallocs)
                struct = "one bucket per node, each charged only to its own bucket, one reallocation per update"
        else:


            names = {b["name"] for s in snaps for b in s["buckets"]}
            struct_ok = bool(snaps) and all(b in names for (_, b) in buckets_used)
            struct = "every grant charged to a bucket listed in the snapshots (strategy-specific layout not checked)"
        rep.check("B6", f"policy {policy}: {struct}", struct_ok, f"buckets used {dict(collections.Counter(b for _, b in buckets_used))}; "
                  f"{len(allocs)} updates, {len(reallocs)} reallocations")
        detail = f"granted {g} <= C + beta*T = {initial + beta * (last - t_cfg) / 1e9:.1f}"
        if beta > 0:
            rep.check("B4c", "clock quality: refill matches wall time between steps (slew <= 10 ms in total); "
                      "steps isolated and <= 100 ms",
                      clock["available"] and abs(clock["slew_ms"]) <= SLEW_MAX_MS and not clock["consecutive_steps"]
                      and not clock["oversized_steps"],
                      {"steps": len(clock["steps"]), "max_step_ms": round(clock["max_step_ms"], 3),
                       "sum_abs_steps_ms": round(clock["sum_abs_steps_ms"], 3), "slew_ms": round(clock["slew_ms"], 3),
                       "consecutive": clock["consecutive_steps"], "oversized": clock["oversized_steps"]})
    rep.check("B4", "ledger invariants at every acquire and snapshot: token arithmetic, sum rate = beta, sum cap = C, 0 <= tokens <= cap, "
              "tokens = initial + refill - overflow - grants, grants <= C + beta*T (T on the wall clock, + 10 ms + measured steps)",
              cfgrec is not None and not inv, f"{len(acquires)} acquires, {len(snaps)} snapshots; {detail}; violations {dict(inv) or 0}")


    use = collections.defaultdict(collections.Counter)
    for e in acquires:
        use[e["node"]][("granted" if e["granted"] else "denied") + ("" if e.get("purpose") == "critical" else "_noncrit")] += 1
    out["tokens"] = {n: dict(use[n]) for n in NODES}
    rep.info("B7", "coordinator decisions per node (critical / non-critical)", {n: dict(use[n]) for n in NODES})


    t0n, t1n = ts_ns(D["meta"]["t0"]), ts_ns(D["meta"]["t1"])
    s0 = max((s for s in snaps if ts_ns(s["ts"]) <= t0n), key=lambda s: ts_ns(s["ts"]), default=None)
    s1 = min((s for s in snaps if ts_ns(s["ts"]) >= t1n), key=lambda s: ts_ns(s["ts"]), default=snaps[-1] if snaps else None)
    if s0 and s1:
        b0 = {b["name"]: b for b in s0["buckets"]}
        win = (ts_ns(s1["ts"]) - ts_ns(s0["ts"])) / 1e9
        out["buckets"] = {b["name"]: {k: b[k] - b0[b["name"]][k] for k in ("granted", "denied", "refill", "overflow")} for b in s1["buckets"]}
        out["window_s"] = win
        rep.info("B8", f"per bucket over the measurement window ({win:.0f} s): granted, denied, refill credited, overflow (wasted refill)",
                 {n: f"g={b['granted']} d={b['denied']} refill={b['refill']:.1f} overflow={b['overflow']:.1f}" for n, b in out["buckets"].items()})

    acct = collections.defaultdict(collections.Counter)
    for (n, workflow_id, s, e, c), rs in calls.items():
        if e not in ALLOW[n]:
            continue
        a = acct[(n, rs[0]["purpose"])]
        a["first_attempts"] += 1
        a["first_failures"] += rs[0]["code"] != "OK"
        for r in rs:
            if r["decision"] in BUDGET_DECISIONS:
                a["requests"] += 1
                a[r["decision"]] += 1
            if r["attempt"] > 1:
                a["retries"] += 1
                a["retry_successes"] += r["code"] == "OK"
        a["calls_ok"] += rs[-1]["code"] == "OK"
    acct_rows = {f"{n}/{p}": dict(c) for (n, p), c in sorted(acct.items())}
    rep.info("B9", "retry accounting per node and purpose", acct_rows or "none")


    sent = D["sent"]
    recv = [e for e in ledger if e.get("rb") == "report"]
    sent_ok = {(r["node"], r["seq"]) for r in sent if r["ok"]}
    recv_ok = {(r["node"], r["seq"]) for r in recv if r["accepted"]}
    dup_seq = [k for k, v in collections.Counter((r["node"], r["seq"]) for r in sent).items() if v > 1]
    rep.check("O1", "observation reports: every report sent OK was received and accepted, and nothing else was",
              sent_ok == recv_ok and not dup_seq and not [r for r in recv if not r["accepted"]],
              f"sent {len(sent)} (failed {sum(1 for r in sent if not r['ok'])}), received {len(recv)}, accepted {len(recv_ok)}, "
              f"per node {dict(collections.Counter(r['node'] for r in sent))}")
    rep_sum = collections.Counter()
    for r in sent:
        for e in r["edges"]:
            rep_sum[(r["node"], e["edge"], "a")] += e["attempts"]
            rep_sum[(r["node"], e["edge"], "f")] += e["failures"]
    att_sum = collections.Counter()
    for (n, workflow_id, s, e, c), rs in calls.items():
        if e in ALLOW[n]:
            att_sum[(n, e, "a")] += 1
            att_sum[(n, e, "f")] += rs[0]["code"] != "OK"
    diffs = {f"{k[0]}/{k[1]}/{k[2]}": (rep_sum.get(k, 0), att_sum.get(k, 0)) for k in set(rep_sum) | set(att_sum) if rep_sum.get(k, 0) != att_sum.get(k, 0)}
    rep.check("O2", "reported first attempts and failures per node and edge == first attempts and non-OK first attempts in the attempt records",
              not diffs, f"{sum(v for k, v in att_sum.items() if k[2] == 'a')} first attempts, "
              f"{sum(v for k, v in att_sum.items() if k[2] == 'f')} failed" + (f"; differences {diffs}" if diffs else ""))
    obs_rate = {}
    for n in NODES:
        a = sum(v for k, v in att_sum.items() if k[0] == n and k[2] == "a")
        f = sum(v for k, v in att_sum.items() if k[0] == n and k[2] == "f")
        obs_rate[n] = f / a if a else None
    rep.info("O3", "observed first-attempt failure rate per node (whole run)",
             {n: f"{obs_rate[n]:.3f}" if obs_rate[n] is not None else "none" for n in NODES})
    out["observed_rate"] = obs_rate


    share_series = {}
    if policy == "adaptive" and cfgrec:
        ad = cfgrec["adapt"]
        W = ad["window_ms"] * 1_000_000
        by_id = {(r["node"], r["seq"]): r for r in recv if r["accepted"]}
        recv_t = {k: ts_ns(r["ts"]) for k, r in by_id.items()}
        win_err, boundary, calc_err = [], 0, []
        for al in allocs:
            t = ts_ns(al["ts"])
            mine = {k for k, rt in recv_t.items() if t - W < rt <= t}
            logged = {(i["node"], i["seq"]) for i in (al.get("included") or [])}
            for k in mine ^ logged:
                if abs(recv_t.get(k, 0) - (t - W)) <= 1_000_000 or abs(recv_t.get(k, 0) - t) <= 1_000_000:
                    boundary += 1
                else:
                    win_err.append((al["update"], k))
            observations = collections.defaultdict(dict)
            for k in logged:
                r = by_id.get(k)
                if r is None:
                    calc_err.append((al["update"], "unknown report", k))
                    continue
                for e in r["edges"]:
                    c = observations[r["node"]].setdefault(e["edge"], {"edge": e["edge"], "attempts": 0, "failures": 0})
                    c["attempts"] += e["attempts"]
                    c["failures"] += e["failures"]
            obs_l = {n: sorted(v.values(), key=lambda e: e["edge"]) for n, v in observations.items()}
            p0, rows = adaptive_shares(nodes, obs_l, ad["prior"], ad["epsilon"], ad["min_share"])
            if abs(p0 - al["p0"]) > TOL:
                calc_err.append((al["update"], "p0"))
            for want, got in zip(rows, al["nodes"]):
                if (want["node"], want["attempts"], want["failures"]) != (got["node"], got["attempts"], got["failures"]) \
                        or (want["raw"] is None) != (got["raw"] is None) \
                        or (want["raw"] is not None and abs(want["raw"] - got["raw"]) > TOL) \
                        or any(abs(want[f] - got[f]) > TOL for f in ("smoothed", "weight", "share")) \
                        or sorted((e["edge"], e["attempts"], e["failures"]) for e in (got["edges"] or [])) != \
                        sorted((e["edge"], e["attempts"], e["failures"]) for e in obs_l.get(want["node"], [])):
                    calc_err.append((al["update"], want["node"]))
            if abs(sum(r["share"] for r in al["nodes"]) - 1) > 1e-12 or min(r["share"] for r in al["nodes"]) < ad["min_share"] - TOL:
                calc_err.append((al["update"], "shares"))
        rep.check("A1", "every adaptive update recomputed from the logged reports alone (window (t-W, t], counts, p0, smoothed rates, "
                  "weights, shares; sum 1, each >= m)", bool(allocs) and not win_err and not calc_err,
                  f"{len(allocs)} updates; window disagreements {len(win_err)} (+{boundary} within 1 ms of a boundary); "
                  f"calculation errors {len(calc_err)}" + (f": {calc_err[:3]}" if calc_err else ""))
        realloc_err = []
        ra_by_t = {r["ts"]: r for r in reallocs}
        for al in allocs:
            r = ra_by_t.get(al["ts"])
            if r is None:
                realloc_err.append((al["update"], "missing"))
                continue
            shares = {x["node"]: x["share"] for x in al["nodes"]}
            if any(abs(r["shares"][n] - shares[n]) > TOL for n in nodes) or abs(r["total_after"] - r["total_tokens"]) > TOL:
                realloc_err.append((al["update"], "shares/conservation"))
            before = {b["name"]: b for b in r["before"]}
            for b in r["after"]:
                s = shares[b["name"]]
                if abs(b["rate"] - s * beta) > TOL or abs(b["cap"] - s * capacity) > TOL or b["tokens"] > b["cap"] + TOL \
                        or b["tokens"] < min(before[b["name"]]["tokens"], b["cap"]) - TOL:
                    realloc_err.append((al["update"], b["name"]))
            if r["moved"] == 0 and any(abs(b["tokens"] - before[b["name"]]["tokens"]) > TOL for b in r["after"]):
                realloc_err.append((al["update"], "moved without excess"))
        rep.check("A2", "every reallocation: shares as computed, rate = s*beta, cap = s*C, tokens conserved, a bucket loses tokens "
                  "only down to its new capacity", bool(allocs) and not realloc_err,
                  f"{len(reallocs)} reallocations, tokens moved in {sum(1 for r in reallocs if r['moved'] > 0)}, "
                  f"total moved {sum(r['moved'] for r in reallocs):.2f}; errors {len(realloc_err)}")
        gaps = [(ts_ns(b["ts"]) - ts_ns(a["ts"])) / 1e6 for a, b in zip(allocs, allocs[1:])]
        rep.info("A3", "update interval (ms)", f"n={len(gaps)} p50={pct(gaps, .5):.1f} max={max(gaps):.1f}" if gaps else "fewer than 2 updates")
        t0n, t1n = ts_ns(D["meta"]["t0"]), ts_ns(D["meta"]["t1"])
        meas = [al for al in allocs if t0n <= ts_ns(al["ts"]) <= t1n]
        share_series = {n: [(ts_ns(al["ts"]), next(x["share"] for x in al["nodes"] if x["node"] == n)) for al in meas] for n in nodes}
        mean = {n: sum(s for _, s in v) / len(v) for n, v in share_series.items() if v}
        rep.info("A4", "share per node during the measurement: mean [min, max]",
                 {n: f"{mean[n]:.3f} [{min(s for _, s in v):.3f}, {max(s for _, s in v):.3f}]" for n, v in share_series.items() if v})
        out["shares_mean"] = mean

        sw = max(switch.values())
        if sw >= 0 and meas:
            starts = [ts_ns(k["start"]) for workflow_id, k in k6.items() if workflow_index(workflow_id) >= sw]
            t_sw = min(starts) if starts else t1n
            settle = W + ad["update_ms"] * 1_000_000
            p1 = {n: [s for t, s in v if t < t_sw] for n, v in share_series.items()}
            p2 = {n: [s for t, s in v if t >= t_sw + settle] for n, v in share_series.items()}
            ph_rate = collections.defaultdict(lambda: [0, 0, 0, 0])
            for (n, workflow_id, s, e, c), rs in calls.items():
                if e in ALLOW[n]:
                    i = 0 if workflow_index(workflow_id) < sw else 2
                    ph_rate[n][i] += 1
                    ph_rate[n][i + 1] += rs[0]["code"] != "OK"
            rows, wrong_dir = {}, []
            for n in nodes:
                a1, f1, a2, f2 = ph_rate[n]
                r1, r2 = (f1 / a1 if a1 else 0), (f2 / a2 if a2 else 0)
                m1 = sum(p1[n]) / len(p1[n]) if p1[n] else float("nan")
                m2 = sum(p2[n]) / len(p2[n]) if p2[n] else float("nan")
                rows[n] = f"rate {r1:.3f} -> {r2:.3f}, share {m1:.3f} -> {m2:.3f}"
                if abs(r2 - r1) > RATE_GAP and not ((r2 - r1) * (m2 - m1) > 0):
                    wrong_dir.append(n)
            out["phases"] = rows
            rep.info("A5", "fault-profile switch: observed first-attempt failure rate and mean share per node, before the switch "
                     f"and from W+U after it", rows)
            out["direction_ok"] = not wrong_dir and all(p1[n] and p2[n] for n in nodes)
    else:
        rep.check("A0", f"policy {policy}: no adaptive updates", not allocs, f"{len(allocs)} alloc records")


    latencies = {}
    for n in NODES:
        v = [r["acquire_ms"] for r in asks if r["node"] == n and "acquire_ms" in r]
        if v:
            latencies[n] = {"n": len(v), "p50": pct(v, .5), "p95": pct(v, .95), "p99": pct(v, .99), "max": max(v),
                      "over_25ms": sum(1 for x in v if x > 25), "timeouts": sum(1 for r in asks if r["node"] == n and r.get("budget_error_kind") == "timeout")}
    rep.info("T1", "budget request latency at the node (ms), incl. HTTP and scheduling",
             {n: f"n={x['n']} p50={x['p50']:.2f} p95={x['p95']:.2f} p99={x['p99']:.2f} max={x['max']:.2f} >25ms={x['over_25ms']} timeouts={x['timeouts']}"
              for n, x in latencies.items()} or "no budget requests")
    srv = [e["server_us"] for e in acquires if "server_us" in e]
    rep.info("T2", "coordinator time from receipt to decision (us), incl. lock wait",
             f"n={len(srv)} p50={pct(srv, .5)} p99={pct(srv, .99)} max={max(srv)}" if srv else "none")
    out["latency"] = latencies
    out["server_us"] = {"n": len(srv), "p50": pct(srv, .5), "p99": pct(srv, .99), "max": max(srv) if srv else None}
    cs = cpu_snapshots(d)
    if cs and "t0" in cs and "t1" in cs:
        duration = (ts_ns(D["meta"]["t1"]) - ts_ns(D["meta"]["t0"])) / 1e9
        cpu = {}
        for label, a in cs["t1"].items():
            b = cs["t0"].get(label, {})
            dd = {k: a[k] - b.get(k, 0) for k in ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec", "pressure_some_total") if k in a}
            if dd.get("nr_periods"):
                cpu[label] = {"quota": a.get("quota"), "cores_used": dd["usage_usec"] / 1e6 / duration,
                              "throttled_periods": f"{dd['nr_throttled']}/{dd['nr_periods']}",
                              "throttled_share": dd["nr_throttled"] / dd["nr_periods"], "throttled_ms": dd["throttled_usec"] / 1e3,
                              "cpu_pressure_ms": dd.get("pressure_some_total", 0) / 1e3}
        rep.info("T3", f"CPU during the measurement ({duration:.0f} s): cores used, throttled CFS periods, throttled time, CPU pressure (waiting)",
                 {k: f"quota {v['quota']} used {v['cores_used']:.2f} throttled {v['throttled_periods']} ({v['throttled_share']:.1%}) "
                     f"{v['throttled_ms']:.0f} ms, pressure {v['cpu_pressure_ms']:.0f} ms" for k, v in cpu.items()})
        out["cpu"] = cpu

    corr = {}
    for label, node in (("frontend", "frontend"), ("coordinator", None)):
        smp = cpu_samples(d, label)
        if len(smp) < 2:
            continue
        inc = []
        for (ta, a), (tb, b) in zip(smp, smp[1:]):
            inc.append((ta, tb, b.get("nr_throttled", 0) - a.get("nr_throttled", 0), b.get("pressure_some_total", 0) - a.get("pressure_some_total", 0),
                        b.get("node_pressure_some_total", 0) - a.get("node_pressure_some_total", 0)))
        tos = [ts_ns(r["ts"]) for r in asks if r.get("budget_error_kind") == "timeout" and (node is None or r["node"] == node)]
        slow = [ts_ns(r["ts"]) for r in asks if r.get("acquire_ms", 0) > 25 and (node is None or r["node"] == node)]
        thr_secs = sum(1 for x in inc if x[2] > 0)

        def hit(times):
            h = 0
            for t in times:

                for ta, tb, thr, _, _ in inc:
                    if ta - 1_000_000_000 <= t <= tb and thr > 0:
                        h += 1
                        break
            return h
        corr[label] = {"intervals": len(inc), "intervals_throttled": thr_secs, "timeouts": len(tos), "timeouts_in_throttled": hit(tos),
                       "slow": len(slow), "slow_in_throttled": hit(slow)}
    if corr:
        rep.info("T4", "budget timeouts and slow (>25 ms) requests falling in (or right after) a 1 s interval in which the container was throttled",
                 {k: f"throttled in {v['intervals_throttled']}/{v['intervals']} intervals; timeouts {v['timeouts_in_throttled']}/{v['timeouts']}, "
                     f"slow {v['slow_in_throttled']}/{v['slow']}" for k, v in corr.items()})
        out["throttle_correlation"] = corr

    out["correlation_offsets_ms"] = correlations(D, rep)
    extra_invariants(D, rep, calls, orders, charged)
    out.update(accounting=acct_rows)
    return out

def cpu_snapshots(d):
    out = collections.defaultdict(lambda: collections.defaultdict(dict))
    p = os.path.join(d, "cpu-snapshots.txt")
    if not os.path.exists(p):
        return None
    with open(p) as f:
        for line in f:
            parts = line.split()
            if len(parts) < 4:
                continue
            tag, label, key, rest = parts[0], parts[1], parts[2], parts[3:]
            if key == "timestamp":
                out[tag][label]["timestamp"] = rest[0]
            elif key.startswith(("pressure_", "node_pressure_")):
                total = [x for x in rest if x.startswith("total=")]
                if total:
                    out[tag][label][key + "_total"] = int(total[0][6:])
            elif key == "cpu.max":
                out[tag][label]["quota"] = rest[0]
                out[tag][label]["period"] = int(rest[1])
            else:
                out[tag][label][key] = int(rest[0])
    return out


PRODUCTS = ('0PUK6V6EV0', '1YMWWN1N4O', '2ZYFJ3GM2N', '66VCHSJNUP', '6E92ZMYYFZ',
            '9SIQT8TOJO', 'L9ECAV7KIM', 'LS4PSXUNUM', 'OLJCESPC7Z')


def cart(seed, idx, items):
    if seed == 0:
        return [{'product': PRODUCTS[(idx + j) % 9], 'quantity': 1 + (idx + j) % 3} for j in range(items)]
    state = (seed * 1000003 + idx) & 0xffffffff

    def rnd():
        nonlocal state
        state = (state + 0x6D2B79F5) & 0xffffffff
        t = ((state ^ (state >> 15)) * (1 | state)) & 0xffffffff
        t ^= (t + (((t ^ (t >> 7)) * (61 | t)) & 0xffffffff)) & 0xffffffff
        return ((t ^ (t >> 14)) & 0xffffffff) / 4294967296

    pool, out = list(PRODUCTS), []
    for j in range(items):
        k = j + math.floor(rnd() * (len(pool) - j))
        pool[j], pool[k] = pool[k], pool[j]
        out.append({'product': pool[j], 'quantity': 1 + math.floor(rnd() * 3)})
    return out


def log_text(d, sub, name):
    path = Path(d) / sub / (name + '.log')
    compressed = path.with_suffix('.log.gz')
    if path.exists() and compressed.exists():
        raise ValueError(f'ambiguous plain and compressed copies: {path}')
    if path.exists():
        return path.read_text()
    if compressed.exists():
        with gzip.open(compressed, 'rt') as f:
            return f.read()
    raise FileNotFoundError(path)


def json_records(text):
    out, bad = [], []
    for i, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line.startswith('{'):
            if re.search(r'"rb"\s*:', line):
                bad.append(i)
            continue
        try:
            record = json.loads(line, parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x)))
            if not isinstance(record, dict):
                raise ValueError('record is not an object')
        except (ValueError, TypeError):
            bad.append(i)
            continue
        out.append(record)
    if text and not text.endswith('\n'):
        bad.append('unterminated final line')
    return out, bad


def is_subsequence(want, have):
    it = iter(have)
    return all(any(line == candidate for candidate in it) for line in want)


def _check_structure(records, name, rid):
    errors = []
    allowed = ({'config', 'snapshot', 'acquire', 'report', 'alloc', 'realloc'} if name == 'coordinator'
               else {'attempt', 'report_sent', 'mark', 'page', 'order', 'quote'})
    for idx, r in enumerate(records):
        if 'rb' not in r:
            continue
        try:
            kind = r['rb']
            assert kind in allowed, f'unknown record kind {kind!r}'
            assert r['run'] == rid, 'foreign run ID'
            assert type(r['lseq']) is int and r['lseq'] > 0, 'invalid lseq'
            assert re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z', r['ts']), 'invalid timestamp'
            ts_ns(r['ts'])
            if name != 'coordinator':
                assert r['node'] == name, 'wrong node'
            if kind == 'attempt':
                for f in ('wf', 'scope', 'purpose', 'edge', 'code', 'decision'):
                    assert isinstance(r[f], str) and r[f], f'invalid {f}'
                assert r['purpose'] in ('critical', 'recommendations'), 'unknown purpose'
                assert r['decision'] in ('final', 'max_attempts', *BUDGET_DECISIONS), 'unknown decision'
                assert all(type(r[f]) is int and r[f] >= 1 for f in ('call', 'attempt')), 'invalid attempt key'
                assert all(type(r[f]) is bool for f in ('eligible', 'fault_injected')), 'invalid fault flag'
                assert math.isfinite(r['latency_ms']) and r['latency_ms'] >= 0, 'invalid latency'
                if r['decision'] in BUDGET_DECISIONS:
                    assert math.isfinite(r['acquire_ms']) and r['acquire_ms'] >= 0, 'invalid acquire latency'
            if kind in ('page', 'order', 'quote'):
                assert isinstance(r['wf'], str) and isinstance(r['scope'], str), 'invalid workflow/scope'
                if kind in ('order', 'quote'):
                    assert type(r['ok']) is bool, 'invalid outcome'
                if kind in ('order', 'page'):
                    assert ts_ns(r['start']) <= ts_ns(r['end']), 'backwards handler timestamps'
                if kind == 'order' and r['ok']:
                    assert isinstance(r['order_id'], str) and r['order_id'], 'missing order ID'
        except (AssertionError, KeyError, TypeError, ValueError) as e:
            errors.append(f'{idx + 1}: {e}')
    return errors


def integrity(D, rep):
    stats = {}
    names = (*NODES, 'coordinator', *(f'envoy-{s}' for s in run_data.SIDECARS), 'k6', 'prep')
    raw = {}
    run_identifier, d = D['rid'], D['dir']
    end = ts_ns(D['meta']['t1']) + int((D['meta']['flush_s'] - 2) * 1e9)
    for name in names:
        try:
            text = log_text(d, 'logs', name)
            parsed_records, bad = json_records(text)
            raw[name] = parsed_records
            rep.check('L0', f'{name}: complete, parseable log file', not bad, bad[:8])
            records = [r for r in parsed_records if 'rb' in r]
            if name in (*NODES, 'coordinator'):
                sequence_number = [r.get('lseq') for r in records]
                rep.check('L1', f'{name}: lseq exactly 1..max in file order',
                          bool(sequence_number) and sequence_number == list(range(1, len(sequence_number) + 1)), f'{len(sequence_number)} records, last={sequence_number[-1:] or None}')
                shape = _check_structure(records, name, run_identifier)
                rep.check('Lschema', f'{name}: recognized records with run, node, types and timestamps', not shape, shape[:8])
                marks = [r for r in records if r.get('rb') == ('snapshot' if name == 'coordinator' else 'mark')]
                last = max((ts_ns(r['ts']) for r in marks), default=0)
                rep.check('L2', f'{name}: end heartbeat covers measurement and flush', last >= end,
                          {'last_ns': last, 'required_ns': end, 'slack_s': (last - end) / 1e9})
            try:
                node_text = log_text(d, 'logs-node', name)
                node_recs, node_bad = json_records(node_text)
                node_lines, stream_lines = node_text.splitlines(), text.splitlines()
                rep.check('L3', f'{name}: node copy is an in-order subsequence of stream',
                          not node_bad and is_subsequence(node_lines, stream_lines),
                          {'stream_lines': len(stream_lines), 'node_lines': len(node_lines), 'bad': node_bad[:8]})
                if name in (*NODES, 'coordinator'):
                    sequence_number = [r.get('lseq') for r in node_recs if 'rb' in r]
                    consecutive = not sequence_number or (type(sequence_number[0]) is int and sequence_number == list(range(sequence_number[0], sequence_number[0] + len(sequence_number))))
                    rep.check('L3seq', f'{name}: retained node sequence has no internal gaps/duplicates', consecutive,
                              {'first': sequence_number[:1], 'last': sequence_number[-1:]})
                stats[name] = {'stream_bytes': len(text.encode()), 'node_bytes': len(node_text.encode()),
                               'stream_lines': len(stream_lines), 'node_lines': len(node_lines),
                               'stream_only_lines': len(stream_lines) - len(node_lines)}
            except (OSError, ValueError, EOFError) as e:
                rep.check('L3', f'{name}: node copy readable', False, str(e))
        except (OSError, ValueError, EOFError, KeyError, TypeError) as e:
            rep.check('L0', f'{name}: readable complete evidence', False, str(e))
    summaries = [r for r in raw.get('k6', []) if r.get('rb') == 'k6summary']
    finishes = [r for r in raw.get('k6', []) if r.get('rb') == 'k6']
    starts = [r for r in raw.get('k6', []) if r.get('rb') == 'k6start']
    summ = summaries[0] if len(summaries) == 1 else {}
    started, finished = len(starts), len(finishes)
    counters_ok = all(type(summ.get(f)) is int and summ[f] >= 0 for f in ('started', 'finished', 'iterations', 'dropped'))
    limited_run = bool(D['meta'].get('time_limited')) and summ.get('duration_ms', 0) >= D['run']['time_limit_s'] * 1000 - 100
    load = D['run']['load']
    concurrency = load.get('vus') if load['model'] == 'closed' else load.get('max_vus')

    def agree(lines, counter):
        return type(counter) is int and (lines == counter or (limited_run and 0 <= lines - counter <= concurrency))


    if load['model'] == 'open' and counters_ok:
        guard = max(0, summ['iterations'] + summ['dropped'] - D['run']['workflows'])
        iterations_ok = (summ['iterations'] - guard <= finished
                         and (limited_run or summ['iterations'] - guard == finished))
    else:
        guard = 0
        iterations_ok = summ.get('iterations', started + 1) <= finished
    rep.check('L4', 'one k6 summary reconciles unique start/finish records and counters (guard iterations)',
              len(summaries) == 1 and counters_ok and agree(finished, summ.get('finished'))
              and agree(started, summ.get('started')) and iterations_ok and finished <= started
              and len({r.get('wf') for r in starts}) == started and len({r.get('wf') for r in finishes}) == finished,
              {'summaries': len(summaries), 'started_lines': started, 'finished_lines': finished, 'guard_iterations': guard,
               'summary': summ})
    dropped = summ.get('dropped', 0)
    total = started + dropped
    run, meta = D['run'], D['meta']
    limited = bool(meta.get('time_limited'))


    rep.check('L5', 'workload counts distinguish unfinished, never-started and dropped arrivals',
              total <= run['workflows']
              and (limited or (total == run['workflows'] and started == finished
                               and (run['load']['model'] == 'open' or dropped == 0))),
              {'planned': run['workflows'], 'started': started, 'finished': finished, 'dropped': dropped,
               'never_started': run['workflows'] - total, 'time_limited': limited})
    rep.check('L6', 'summary matches the runner metadata and planned model',
              summ == meta.get('k6summary') and summ.get('model') == run['load']['model'], '')
    return stats


def correlations(D, rep):
    offsets = collections.defaultdict(list)
    errors = collections.defaultdict(list)
    k6 = {r['wf']: r for r in D['k6']}
    pending = 0
    for o in D['orders']:
        if not o['ok']:
            continue
        k = k6.get(o['wf'])
        if k is None:
            pending += 1
            continue
        a, b, c, e = map(ts_ns, (k['order_start'], o['start'], o['end'], k['order_end']))
        offsets['K1_start'].append((b - a) / 1e6)
        offsets['K1_end'].append((e - c) / 1e6)
        x = 2_000_000 + step_slack_ns(D.get('clock'), a, e)
        if not a - x <= b <= c <= e + x:
            errors['K1'].append(o['wf'])
    for p in D['pages']:
        k = k6.get(p['wf'])
        if k is None:
            continue
        first, last = ('start', 'review_end') if p['scope'] == 'step:review' else ('order_start', 'order_end')
        if k.get(first) is None or k.get(last) is None:
            errors['K2'].append((p['wf'], p['scope']))
            continue
        a, b, c, e = map(ts_ns, (k[first], p['start'], p['end'], k[last]))
        offsets['K2_start'].append((b - a) / 1e6)
        offsets['K2_end'].append((e - c) / 1e6)
        x = 2_000_000 + step_slack_ns(D.get('clock'), a, e)
        if not a - x <= b <= c <= e + x:
            errors['K2'].append((p['wf'], p['scope']))
    by_attempt = {akey(r): r for r in D['attempts']}
    for e in D['ledger']:
        if e.get('rb') != 'acquire':
            continue
        key = akey(e)
        prev = by_attempt.get((*key[:-1], key[-1] - 1))
        if prev is None:
            errors['K3'].append((key, 'no requesting attempt'))
            continue
        a, b = ts_ns(prev['ts']), ts_ns(e['ts'])
        c = a + int(round(prev.get('acquire_ms', 0) * 1e6))
        suffix = '_budget_error' if prev['decision'] == 'budget_error' else ''
        offsets['K3_decision' + suffix].append((b - a) / 1e6)
        offsets['K3_response_margin' + suffix].append((c - b) / 1e6)


        x = 1_000_000 + step_slack_ns(D.get('clock'), min(a, b), max(b, c))
        if b < a - x or (not suffix and b > c + x):
            errors['K3'].append((key, 'decision outside request'))
        nxt = by_attempt.get(key)
        if nxt:
            start = ts_ns(nxt['ts']) - int(round(nxt['latency_ms'] * 1e6))
            offsets['K3_retry_after_decision'].append((start - b) / 1e6)
            if start < b - 1_000_000 - step_slack_ns(D.get('clock'), start, b):
                errors['K3'].append((key, 'retry before grant'))
    for e in D['envoy']:
        if e['node'] not in NODES:
            continue
        key = akey(e)
        r = by_attempt.get(key)
        if r is None:
            errors['K4'].append((key, 'no attempt'))
            continue
        a = ts_ns(r['ts']) - int(round(r['latency_ms'] * 1e6))
        b, c = ts_ns(e['ts']), ts_ns(r['ts'])
        offsets['K4_arrival_after_start'].append((b - a) / 1e6)
        offsets['K4_end_after_arrival'].append((c - b) / 1e6)


        x = 2_000_000 + step_slack_ns(D.get('clock'), a, c)
        if not a - x <= b <= c + x:
            errors['K4'].append(key)
    for cid, desc in [('K1', 'created orders within completed k6 order requests (2 ms + measured clock steps)'),
                      ('K2', 'frontend pages within completed k6 steps (2 ms + measured clock steps)'),
                      ('K3', 'coordinator decisions within answered requests; retries after grant (1 ms + measured clock steps)'),
                      ('K4', 'Envoy request start within client attempt (2 ms + measured clock steps)')]:
        rep.check(cid, desc, not errors[cid], {'violations': len(errors[cid]), 'examples': errors[cid][:5]})
    if pending:
        rep.info('K1U', 'created orders with unfinished client workflows: K1 has no client end bound', pending)
    return {k: dict(run_metrics.summary(v), min=min(v) if v else None) for k, v in sorted(offsets.items())}


def extra_invariants(D, rep, calls, orders, charged):
    prep = {p['wf']: p['want'] for p in D['prep']}
    fixture = Path(__file__).with_name('products.json')
    prices = {p['id']: p['priceUsd']['units'] * 1_000_000_000 + p['priceUsd'].get('nanos', 0)
              for p in json.loads(fixture.read_text())['products']}
    errors, values = [], collections.defaultdict(set)
    for q in D['quotes']:
        if not q['ok']:
            continue
        lines = [{'product': ln['product'], 'quantity': ln['quantity']} for ln in q['lines']]
        if lines != prep.get(q['wf']) or any(ln['price_nanos'] != prices.get(ln['product']) for ln in q['lines']):
            errors.append(q['wf'])
        total = 8_990_000_000 + sum(ln['quantity'] * prices.get(ln['product'], 0) * 2 // 100 for ln in q['lines'])
        cents = (total + 5_000_000) // 10_000_000
        if (q['dollars'], q['cents']) != (cents // 100, cents % 100):
            errors.append(q['wf'])
        values[q['wf']].add((q['dollars'], q['cents']))
    rep.check('M2', 'quote values independently recomputed from seeded carts and catalog fixture',
              not errors and all(len(v) == 1 for v in values.values()), f'{len(errors)} mismatches')
    attempts = D['attempts']
    by_key = {akey(r): r for r in attempts}
    charge_seq = {r['wf']: r['_seq'] for r in attempts if r['node'] == 'checkout' and r['edge'] == 'payment.Charge'}
    late = [r['wf'] for r in attempts if r['node'] == 'checkout' and r['wf'] in charge_seq
            and r['edge'] in ALLOW['checkout'] and r['_seq'] > charge_seq[r['wf']]]
    for r in attempts:
        if r['node'] != 'shipping' or r['wf'] not in charge_seq or not r['scope'].startswith(CHECKOUT_SCOPE + '>'):
            continue
        parent, _, own = r['scope'].rpartition('>')
        caller, _, c, a = own.split('/')
        upstream = by_key.get(('checkout', r['wf'], parent, 'shipping.GetQuote', int(c), int(a)))
        if upstream is None or upstream['_seq'] > charge_seq[r['wf']] or ts_ns(r['ts']) > ts_ns(upstream['ts']):
            late.append(r['wf'])
    rep.check('M6', 'checkout retryable calls and shipping catalog subtree finish before Charge', not late, late[:8])
    successful = [o for o in D['orders'] if o['ok']]
    rep.check('S5', 'created orders have unique nonempty IDs and successful payment evidence',
              len({o['order_id'] for o in successful}) == len(successful)
              and all(o['order_id'] and o['wf'] in charged for o in successful), f'{len(successful)} created orders')
    temporal = []
    starts = {r['wf']: r for r in D.get('starts', [])}
    for k in D['k6']:
        times = [ts_ns(k[f]) for f in ('start', 'review_end', 'order_start', 'order_end', 'end') if k.get(f) is not None]
        if times != sorted(times) or ('order_start' in k and ((k['order_start'] is None) != (k['order_status'] is None))):
            temporal.append(k['wf'])
        marker = starts.get(k['wf'])
        if marker is None or not 0 <= ts_ns(k['start']) - ts_ns(marker['start']) <= 100_000_000:
            temporal.append(k['wf'])
    rep.check('K0', 'k6 times ordered and every workflow follows its independent start record', not temporal, temporal[:8])
    if starts:
        metrics = run_metrics.compute(D, valid=False)
        rep.check('K0meta', 'runner measurement endpoints equal endpoints independently reconstructed from client evidence',
                  ts_ns(D['meta']['t0']) == metrics['t0'] and ts_ns(D['meta']['t1']) == metrics['t_end'],
                  {'meta_t0': D['meta']['t0'], 'meta_t1': D['meta']['t1'], 'computed_t0': metrics['t0'], 'computed_t1': metrics['t_end']})


def evidence(D, rep):
    d, run = Path(D['dir']), D['run']
    preflight = json.loads((d / 'preflight.json').read_text())
    checks = preflight.get('checks', [])
    rep.check('E1', 'fresh-state preflight completed with all recorded checks passing',
              bool(checks) and all(c.get('ok') is True for c in checks), f'{len(checks)} preflight checks')
    manifest = json.loads((d / 'manifest.json').read_text())
    required = ('images', 'kubernetes', 'kind', 'docker', 'python')
    source = manifest.get('code_sha256') or manifest.get('git_commit', '')
    rep.check('E2', 'reproducibility manifest contains source revision, image digests and tool/host versions',
              all(k in manifest for k in required) and bool(re.fullmatch('[0-9a-f]{64}|[0-9a-f]{40}', source))
              and all(v.get('imageID') for v in manifest.get('images', {}).values())
              and bool(manifest.get('images')), '')
    mismatches = []
    for node, deployment in DEPLOYMENTS.items():
        container = 'coordinator' if node == 'coordinator' else 'server'
        configuration = container_env(str(d / 'k8s' / f'deploy-{deployment}.json'), container)
        expected = dict(run['env'][node], RB_RUN_ID=D['rid'])


        actual = {k: v for k, v in configuration.items() if k.startswith('RB_') or k in expected}
        if actual != expected:
            mismatches.append((node, 'deployment env'))
        pod = json.loads((d / 'k8s' / f'pod-{deployment}.json').read_text())
        pc = next(c for c in pod['spec']['containers'] if c['name'] == container)
        pe = {e['name']: e.get('value', '') for e in pc.get('env', [])}
        if {k: v for k, v in pe.items() if k.startswith('RB_') or k in expected} != expected:
            mismatches.append((node, 'pod env'))
        if pc['image'] != run['images'][deployment]:
            mismatches.append((node, 'image tag'))
        st = next(c for c in pod['status']['containerStatuses'] if c['name'] == container)
        if not st.get('ready') or st.get('restartCount') != 0 or not st.get('imageID'):
            mismatches.append((node, 'pod readiness/restarts/image digest'))
        mi = manifest.get('images', {}).get(f'{deployment}/{container}', {})
        if mi.get('imageID') != st.get('imageID'):
            mismatches.append((node, 'manifest digest'))
    rep.check('E3', 'deployment and running pod settings equal plan; ready unchanged containers have recorded digests',
              not mismatches, mismatches)
    state = json.loads((d / 'k8s' / 'coordinator-state-before.json').read_text())
    cc = run['env']['coordinator']
    rep.check('E4', 'coordinator started with configured policy, rates, capacities and full unspent buckets',
              state.get('policy') == cc['RB_POLICY'] and state.get('beta') == float(cc['RB_BETA'])
              and state.get('capacity') == float(cc['RB_CAPACITY']) and state.get('granted') == state.get('denied') == 0
              and abs(state.get('sum_tokens', -1) - float(cc['RB_CAPACITY'])) < 1e-6
              and all(b['granted'] == b['denied'] == 0 and abs(b['tokens'] - b['cap']) < 1e-6 for b in state['buckets']), '')


def validate(d):
    rep, out, metrics = Report(), {}, None
    D = None
    try:
        D = run_data.load(d)
        D['cfg'] = {n: container_env(os.path.join(d, 'k8s', f'deploy-{DEPLOYMENTS[n]}.json'), 'server') for n in NODES}
        D['coord_cfg'] = container_env(os.path.join(d, 'k8s', 'deploy-retry-budget-coordinator.json'), 'coordinator')
        out['run'] = D['rid']
        D['clock'] = clock_monitor(D['ledger'])
        out['integrity'] = integrity(D, rep)


        rep.check('E0', 'run completed normally (interruptions excluded from measurement analysis)',
                  D['meta'].get('status') in ('completed', 'valid', 'invalid') and not D['meta'].get('error'),
                  D['meta'].get('status'))
        evidence(D, rep)


        if not any(r['result'] == 'FAIL' and r['id'] in ('L0', 'Lschema') for r in rep.rows):
            out.update(scientific_checks(D, rep))
        metrics = run_metrics.compute(D, valid=not rep.failed)
        if D['meta'].get('status') == 'interrupted':
            for key in ('makespan_order', 'makespan_wf'):
                if metrics.get(key):
                    metrics[key].update(status='interrupted', value_s=None, censored_s=None)
        if 'cpu' in out:
            metrics['cpu'] = out['cpu']
        clock = D['clock']
        t0m, t1m = metrics.get('t0'), metrics.get('t_end')
        metrics['clock'] = {
            'steps': [{'t_s': x['t_s'], 'ms': round(x['ms'], 3)} for x in clock['steps']],
            'max_step_ms': clock['max_step_ms'], 'sum_abs_steps_ms': clock['sum_abs_steps_ms'], 'slew_ms': clock['slew_ms'],
            'steps_in_measurement': sum(1 for x in clock['steps'] if t0m is not None and x['from_ns'] < t1m and x['to_ns'] >= t0m),
            'note': 'wall-clock steps of the VM; makespans are wall-clock differences, '
                    'each with its uncertainty bound'}
        for key in ('makespan_order', 'makespan_wf'):
            m = metrics.get(key)
            if m and m.get('status') == 'complete':
                m['clock'] = makespan_clock(clock, metrics['t0'], m['value_s'])
        metrics['valid'] = not rep.failed

        metrics['overloaded'] = D['run']['load']['model'] == 'open' and bool((D.get('k6summary') or {}).get('dropped'))
    except (OSError, ValueError, KeyError, TypeError, IndexError, StopIteration, AssertionError, ZeroDivisionError, EOFError) as e:
        rep.check('DATA', 'complete evidence has the required schema and can be evaluated', False, f'{type(e).__name__}: {e}')
    out.update(ok=not rep.failed, verdict='PASS' if not rep.failed else 'FAIL', checks=rep.rows)
    if metrics is None:
        status = 'interrupted' if D is not None and D.get('meta', {}).get('status') == 'interrupted' else 'invalid'
        metrics = {'valid': False, 'makespan_order': {'status': status, 'value_s': None, 'censored_s': None},
                   'makespan_wf': {'status': status, 'value_s': None, 'censored_s': None}}
    elif rep.failed:
        metrics['valid'] = False
        for key in ('makespan_order', 'makespan_wf'):
            if metrics.get(key) and metrics[key]['status'] != 'interrupted':
                metrics[key].update(status='invalid', value_s=None, censored_s=None)
    return out, metrics


def render(report):
    rows = [f"Validation of run {report.get('run', '?')}"]
    for r in report['checks']:
        detail = r['detail'] if isinstance(r['detail'], str) else json.dumps(r['detail'], sort_keys=True)
        rows.append(f"  {r['result']:4} {r['id']:7} {r['check']}  {detail}")
    rows.append(f"Overall: {report['verdict']}")
    return '\n'.join(rows) + '\n'


def write_outputs(d, report, metrics):
    d = Path(d)
    for name in ('validation.txt', 'validation.json', 'metrics.json'):
        p = d / name
        if p.exists():
            stem, ext = p.stem, p.suffix
            archive = d / f'{stem}-at-run-time{ext}'
            if archive.exists():
                i = 1
                while (d / f'{stem}-before-revalidation-{i:03d}{ext}').exists():
                    i += 1
                archive = d / f'{stem}-before-revalidation-{i:03d}{ext}'
            shutil.copyfile(p, archive)
    (d / 'validation.json').write_text(json.dumps(report, indent=2, allow_nan=False) + '\n')
    (d / 'validation.txt').write_text(render(report))
    (d / 'metrics.json').write_text(json.dumps(metrics, indent=2, allow_nan=False) + '\n')


def main():
    argument_parser = argparse.ArgumentParser(description=(
        'Validate one measured run against independent evidence (standard library only).\n'
        '\n'
        '  validate.py RUN_DIR [--check-only]\n'
        '\n'
        'Every scientific claim of a run is checked from at least two independent\n'
        "records: the services' attempt logs, the Envoy access logs of every callee, the\n"
        "coordinator's ledger, the k6 client records and the Kubernetes specs. Checks:\n"
        'log integrity (sequence numbers, marks, schema), configuration (identical\n'
        'settings in all nodes, no fault settings in the coordinator), workflow outcome\n'
        'classes, fault decisions recomputed from the seeds, retry and budget rules,\n'
        'ledger accounting, observation reports, the adaptive allocation recomputed from\n'
        'the logged reports, clock quality, CPU throttling and the preflight evidence.\n'
        'Writes RUN_DIR/validation.json, validation.txt and metrics.json (earlier\n'
        'outputs are kept as *-at-run-time.*); exits 1 if any check fails.\n'
    ))
    argument_parser.add_argument('run_dir')
    argument_parser.add_argument('--check-only', action='store_true', help='read-only validation; write no result files')
    args = argument_parser.parse_args()
    report, metrics = validate(args.run_dir)
    print(render(report), end='')
    if not args.check_only:
        write_outputs(args.run_dir, report, metrics)
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    sys.exit(main())
