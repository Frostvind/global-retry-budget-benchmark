# Global Retry Budget Benchmark
# File: data.py
# Description: Loads the logs and records of one run directory for the validator
# and the metrics.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import json
import os
import re

from model import log_path, ts_ns, workflow_index

NODES = ("frontend", "checkout", "recommendation", "shipping")
SIDECARS = ("adservice", "cartservice", "checkoutservice", "currencyservice", "emailservice", "paymentservice",
            "productcatalogservice", "recommendationservice", "shippingservice")


def read_lines(path):
    import gzip
    resolved_path = log_path(*os.path.split(path))
    if resolved_path is None:
        return None
    with (gzip.open(resolved_path, "rt") if resolved_path.endswith(".gz") else open(resolved_path)) as log_stream:
        return log_stream.read().splitlines()


def parse_json_lines(lines, rb=None):
    records, invalid_json_count = [], 0
    for line in lines or []:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            invalid_json_count += 1
            continue
        if rb is None or record.get("rb") == rb:
            records.append(record)
    return records, invalid_json_count


def norm(v):
    return "" if v in (None, "-") else str(v)


def load(d, logs="logs"):
    with open(os.path.join(d, "run.json")) as f:
        run = json.load(f)
    with open(os.path.join(d, "meta.json")) as f:
        meta = json.load(f)
    run_identifier = run.get("rb_run_id", run["run_id"])
    log_directory = os.path.join(d, logs)
    raw = {}
    per_node = {}
    attempts, sent, marks = [], [], {}
    bad_json = {}
    for node in NODES:
        lines = read_lines(os.path.join(log_directory, f"{node}.log"))
        raw[node] = lines
        parsed_records, bad = parse_json_lines(lines)
        bad_json[node] = bad
        parsed_records = [r for r in parsed_records if "rb" in r]
        per_node[node] = parsed_records
        node_attempts = [r for r in parsed_records if r.get("rb") == "attempt" and r.get("run") == run_identifier]
        for i, r in enumerate(node_attempts):
            r["_seq"] = i
        attempts += node_attempts
        sent += [r for r in parsed_records if r.get("rb") == "report_sent" and r.get("run") == run_identifier]
        marks[node] = [r for r in parsed_records if r.get("rb") == "mark"]
    coordinator_lines = read_lines(os.path.join(log_directory, "coordinator.log"))
    raw["coordinator"] = coordinator_lines
    all_ledger_records, bad_json["coordinator"] = parse_json_lines(coordinator_lines)
    ledger = [e for e in all_ledger_records if e.get("run") == run_identifier]
    k6_lines = read_lines(os.path.join(log_directory, "k6.log"))
    k6, _ = parse_json_lines(k6_lines, "k6")
    starts, _ = parse_json_lines(k6_lines, "k6start")


    measurement_cutoff = set()
    if meta.get("time_limited") and starts:
        deadline = min(ts_ns(r["start"]) for r in starts) + int(run["time_limit_s"] * 1e9)
        for k in k6:
            last = k["order_status"] if k.get("order_status") is not None else k["review_status"]
            if last == 0 and ts_ns(k["end"]) >= deadline - 2_000_000:
                measurement_cutoff.add(k["wf"])
        k6 = [k for k in k6 if k["wf"] not in measurement_cutoff]
    k6sum, _ = parse_json_lines(k6_lines, "k6summary")
    prep_lines = read_lines(os.path.join(log_directory, "prep.log"))
    prep, _ = parse_json_lines(prep_lines, "prep")
    t0 = ts_ns(meta["t0"])
    envoy, prep_envoy = [], []
    for s in SIDECARS:
        lines = read_lines(os.path.join(log_directory, f"envoy-{s}.log"))
        raw[f"envoy-{s}"] = lines
        parsed_records, _ = parse_json_lines(lines, "envoy")
        for e in parsed_records:
            e["svc"] = s
            for f in ("wf", "node", "edge", "call", "attempt", "scope", "purpose", "fault_hdr", "flags", "grpc"):
                e[f] = norm(e.get(f))
            (envoy if ts_ns(e["ts"]) >= t0 else prep_envoy).append(e)
    return {
        "dir": d, "run": run, "meta": meta, "rid": run_identifier, "ts": ts_ns,
        "per_node": per_node, "raw": raw, "bad_json": bad_json,
        "attempts": attempts, "sent": sent, "marks": marks,
        "orders": [r for r in per_node["checkout"] if r.get("rb") == "order" and r.get("run") == run_identifier],
        "quotes": [r for r in per_node["shipping"] if r.get("rb") == "quote" and r.get("run") == run_identifier],
        "pages": [r for r in per_node["frontend"] if r.get("rb") == "page" and r.get("run") == run_identifier],
        "ledger": ledger, "ledger_all": all_ledger_records,
        "k6": k6, "starts": starts, "k6summary": k6sum[-1] if k6sum else None, "prep": prep,
        "k6_cut_at_limit": sorted(measurement_cutoff),
        "envoy": envoy, "prep_envoy": prep_envoy,
    }


def wf_index(wf):
    index_match = re.search(r"-(\d+)$", wf or "")
    return int(index_match.group(1)) if index_match else -1
