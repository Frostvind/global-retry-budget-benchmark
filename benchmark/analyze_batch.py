# Global Retry Budget Benchmark
# File: analyze_batch.py
# Description: Analyses one batch: it checks the planned pairing and the logged
# carts, selects the valid attempt of every run and compares the strategies
# within blocks (block bootstrap).
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import collections
import gzip
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import statistics
import sys

from config import CONTROLS, POLICIES
from metrics import nearest_rank

SCHEMA_VERSION = 1
BOOTSTRAP_RESAMPLES = 10_000
BOOTSTRAP_SEED = 20261011
METRICS = ("makespan_order", "makespan_wf")
VALID_STATUSES = {"complete", "not_reached", "time_limited"}
TREATMENTS = set(POLICIES) | set(CONTROLS)
MEASURES = {
    "retry_yield": ("retry_yield", "all", "yield"),
    "amplification": ("amplification", "A"),
    "amplification_S": ("amplification", "A_S"),
    "utilization": ("utilization", "total", "utilization"),
    **{f"latency_{kind}_{percentile}_ms": ("latency_ms", kind, percentile)
       for kind in ("order", "workflow", "workflow_S") for percentile in ("p50", "p95", "p99")},
}


class AnalysisError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise AnalysisError(message)


def require_unique_json_keys(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON key: {key}")
        result[key] = value
    return result


def strict_json(text):
    return json.loads(text, object_pairs_hook=require_unique_json_keys,
                      parse_constant=lambda x: (_ for _ in ()).throw(AnalysisError(f"non-finite JSON value: {x}")))


def read_json(path):
    try:
        return strict_json(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise AnalysisError(f"{path}: {exc}") from exc


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(path):
    hasher = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def descriptive(values):
    values = list(values)
    require(all(finite(v) for v in values), "non-numeric or non-finite statistic input")
    if not values:
        return dict(n=0, median=None, q25=None, q75=None, iqr=None, mean=None, sd=None, min=None, max=None)
    q25, q75 = nearest_rank(values, .25), nearest_rank(values, .75)
    return dict(n=len(values), median=statistics.median(values), q25=q25, q75=q75, iqr=q75 - q25,
                mean=statistics.mean(values), sd=statistics.stdev(values) if len(values) > 1 else None,
                min=min(values), max=max(values))


def block_bootstrap(values, seed=BOOTSTRAP_SEED, resamples=BOOTSTRAP_RESAMPLES):
    values = list(values)
    require(all(finite(v) for v in values), "invalid bootstrap input")
    require(isinstance(resamples, int) and resamples > 0, "resamples must be positive")
    if not values:
        return {"mean": None, "median": None}
    random_generator = random.Random(seed)
    means, medians = [], []
    for _ in range(resamples):
        sample = [values[random_generator.randrange(len(values))] for _ in values]
        means.append(statistics.mean(sample))
        medians.append(statistics.median(sample))
    return {name: [nearest_rank(data, .025), nearest_rank(data, .975)]
            for name, data in (("mean", means), ("median", medians))}


def verify_environment_pair(a, b):
    require(set(a["env"]) == set(b["env"]), f"environment node set differs: {a['run_id']} / {b['run_id']}")
    allowed = {"RB_POLICY", "RB_RUN_ID"}
    if "no-retry" in (a["treatment"], b["treatment"]):
        allowed.add("RB_RETRY_MAX_ATTEMPTS")
    if "unbudgeted" in (a["treatment"], b["treatment"]):
        allowed.update(("RB_BETA", "RB_CAPACITY"))
    if a["profile"] != b["profile"]:
        allowed.update(("RB_FAULT_RATES", "RB_FAULT_RATES_2", "RB_FAULT_SWITCH_AT"))
    for node in a["env"]:
        left_environment = {k: v for k, v in a["env"][node].items() if k not in allowed}
        right_environment = {k: v for k, v in b["env"][node].items() if k not in allowed}
        require(left_environment == right_environment, f"non-treatment environment differs at {node}: {a['run_id']} / {b['run_id']}")


def verify_plan_pairing(runs):
    require(runs, "plan has no runs")
    by_block = collections.defaultdict(list)
    run_identifiers = set()
    block_seeds = {}
    for run in runs:
        required = {"run_id", "block", "block_seed", "profile", "treatment", "policy", "wf_prefix",
                    "cart_seed", "workflows", "target_n", "items", "time_limit_s", "load", "env"}
        require(required <= set(run), f"run definition missing {sorted(required - set(run))}")
        require(run["run_id"] not in run_identifiers, f"duplicate planned run ID: {run['run_id']}")
        run_identifiers.add(run["run_id"])
        require(run["treatment"] in TREATMENTS, f"unknown treatment: {run['treatment']}")
        require(run["policy"] == (run["treatment"] if run["treatment"] in POLICIES else "fcfs"),
                f"policy does not match treatment: {run['run_id']}")
        require(run["env"]["coordinator"]["RB_POLICY"] == run["policy"], f"policy/env mismatch: {run['run_id']}")
        require(run["cart_seed"] == run["block_seed"], f"cart seed not block seed: {run['run_id']}")
        for node, env in run["env"].items():
            if node != "coordinator":
                require(str(env.get("RB_SEED")) == str(run["block_seed"]), f"fault seed not block seed: {run['run_id']} {node}")
                if run["treatment"] == "no-retry":
                    require(str(env.get("RB_RETRY_MAX_ATTEMPTS")) == "1", f"no-retry control retries: {run['run_id']}")
        if run["treatment"] == "unbudgeted":
            require(all(float(run["env"]["coordinator"][k]) == 1_000_000 for k in ("RB_BETA", "RB_CAPACITY")),
                    f"unbudgeted control budget differs: {run['run_id']}")
        if run["block"] in block_seeds:
            require(block_seeds[run["block"]] == run["block_seed"], f"different seeds inside block {run['block']}")
        block_seeds[run["block"]] = run["block_seed"]
        by_block[run["block"]].append(run)
    require(len(set(block_seeds.values())) == len(block_seeds), "different blocks reuse seeds")
    factor_sets = []

    identity = {"run_id", "block", "block_seed", "profile", "treatment", "policy", "env", "order_in_block", "plan_index"}
    for block, entries in sorted(by_block.items()):
        factors = [(r["profile"], r["treatment"]) for r in entries]
        require(len(factors) == len(set(factors)), f"duplicate profile/treatment in block {block}")
        factor_sets.append(set(factors))
        for a, b in itertools.combinations(entries, 2):
            require({k: v for k, v in a.items() if k not in identity} ==
                    {k: v for k, v in b.items() if k not in identity},
                    f"non-treatment definition differs in block {block}: {a['run_id']} / {b['run_id']}")
            verify_environment_pair(a, b)
    require(all(factors == factor_sets[0] for factors in factor_sets), "blocks have different planned cells")


    baseline = {}
    for run in runs:
        cell = (run["profile"], run["treatment"])
        normalized = {k: v for k, v in run.items()
                      if k not in {"run_id", "block", "block_seed", "cart_seed", "wf_prefix", "env", "order_in_block", "plan_index"}}
        normalized["env"] = {node: {k: v for k, v in env.items() if k not in {"RB_SEED", "RB_RUN_ID"}}
                             for node, env in run["env"].items()}
        require(cell not in baseline or baseline[cell] == normalized, f"cell settings change between blocks: {cell}")
        baseline[cell] = normalized
    return {"verified": True, "blocks": len(by_block), "planned_runs": len(runs), "block_seeds": block_seeds}


def cart_signature(path, run):
    path = Path(path)
    matches = [cart_path for cart_path in (path / "logs/prep.log", path / "logs/prep.log.gz") if cart_path.exists()]
    require(len(matches) == 1, f"need exactly one preparation log: {path}")
    cart_path = matches[0]
    carts = {}
    opener = gzip.open if cart_path.suffix == ".gz" else open
    with opener(cart_path, "rt") as stream:
        for number, line in enumerate(stream, 1):
            if not line.lstrip().startswith("{"):
                continue
            try:
                record = strict_json(line)
            except ValueError as exc:
                raise AnalysisError(f"malformed preparation line {cart_path}:{number}: {exc}") from exc
            if record.get("rb") != "prep":
                continue
            workflow_id = record.get("wf")
            require(workflow_id not in carts, f"duplicate preparation workflow: {path} {workflow_id}")
            require(record.get("ok") is True and record.get("errors") == [], f"failed cart verification: {path} {workflow_id}")
            require(record.get("cart_seed") == run["cart_seed"], f"logged cart seed mismatch: {path} {workflow_id}")
            want, items = record.get("want"), record.get("items")
            require(isinstance(items, list) and items == want and len(items) == run["items"],
                    f"logged cart contents mismatch: {path} {workflow_id}")
            require(all(isinstance(x, dict) and set(x) == {"product", "quantity"} and
                        isinstance(x["product"], str) and type(x["quantity"]) is int and 1 <= x["quantity"] <= 3 for x in items),
                    f"malformed cart items: {path} {workflow_id}")
            require(len({x["product"] for x in items}) == len(items), f"duplicate cart products: {path} {workflow_id}")
            carts[workflow_id] = items
    expected = {f"{run['wf_prefix']}-{record_index:04d}" for record_index in range(run["workflows"])}
    require(set(carts) == expected, f"preparation workflow IDs/count differ from plan: {path}")
    return hashlib.sha256(canonical(carts).encode()).hexdigest(), cart_path


def read_attempt(path, planned):
    run, meta = read_json(path / "run.json"), read_json(path / "meta.json")

    added = {"rb_run_id", "attempt"}
    require({k: v for k, v in run.items() if k not in added} == planned,
            f"attempt definition differs from plan: {path}")
    attempt = meta.get("attempt", run.get("attempt"))
    require(type(attempt) is int and attempt >= 1, f"invalid attempt number: {path}")
    require(run.get("rb_run_id") == f"{run['run_id']}.a{attempt}", f"attempt run ID mismatch: {path}")
    status = meta.get("status")
    validation = read_json(path / "validation.json") if (path / "validation.json").exists() else None
    metrics = read_json(path / "metrics.json") if (path / "metrics.json").exists() else None

    valid = status in ("completed", "valid") and validation is not None and validation.get("verdict") == "PASS"
    require(not valid or not any(c.get("result") == "FAIL" for c in validation.get("checks", [])),
            f"PASS verdict contradicts failed checks: {path}")
    audit = {"run_id": run["run_id"], "attempt": attempt, "path": str(path), "meta_status": status,
             "validation_verdict": validation.get("verdict") if validation else None, "valid": valid,
             "selected": False, "failed_checks": [c for c in (validation or {}).get("checks", []) if c.get("result") == "FAIL"]}
    if not valid:
        audit["exclusion"] = "interrupted" if status == "interrupted" else "technical_or_validation_failure"
        return audit, None
    require(metrics is not None, f"validated run missing metrics: {path}")
    for metric in METRICS:
        m = metrics.get(metric)
        require(isinstance(m, dict) and m.get("status") in VALID_STATUSES, f"valid run has invalid {metric}: {path}")
        require(m.get("n") == planned["target_n"], f"metric target differs from plan: {path} {metric}")
        if m["status"] == "complete":
            require(finite(m.get("value_s")) and 0 <= m["value_s"] <= planned["time_limit_s"] and m.get("censored_s") is None,
                    f"invalid complete makespan: {path} {metric}")
        else:
            require(m.get("value_s") is None and finite(m.get("censored_s")) and m["censored_s"] >= 0,
                    f"invalid censoring bound: {path} {metric}")
    return audit, metrics


def get_nested_value(obj, path):
    for key in path:
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    require(obj is None or finite(obj), f"invalid measure {'.'.join(path)}")
    return obj


def difference_bounds(a, b):
    left_complete, right_complete = a["status"] == "complete", b["status"] == "complete"
    left_value = a["value_s"] if left_complete else a["censored_s"]
    right_value = b["value_s"] if right_complete else b["censored_s"]
    return {"lower_s": left_value - right_value if right_complete else None, "upper_s": left_value - right_value if left_complete else None,
            "lower_open": not left_complete if right_complete else False, "upper_open": not right_complete if left_complete else False,
            "lower_bound_substitution_s": left_value - right_value,
            "substitution_is_bound": left_complete or right_complete}


def compare_pairs(a, b, metric, blocks, selected, seed):
    pairs, excluded, sensitivity = [], [], []
    for block in blocks:
        left_run, right_run = selected.get((block, a)), selected.get((block, b))
        left_metric = left_run["metrics"][metric] if left_run else None
        right_metric = right_run["metrics"][metric] if right_run else None
        if left_metric and right_metric:
            sensitivity.append(dict(block=block, status_a=left_metric["status"], status_b=right_metric["status"], **difference_bounds(left_metric, right_metric)))
        if not left_metric or not right_metric or left_metric["status"] != "complete" or right_metric["status"] != "complete":
            excluded.append({"block": block, "a_status": left_metric["status"] if left_metric else "missing_or_excluded",
                             "b_status": right_metric["status"] if right_metric else "missing_or_excluded"})
            continue
        delta = left_metric["value_s"] - right_metric["value_s"]


        left_uncertainty, right_uncertainty = (left_metric.get("clock") or {}).get("uncertainty_s"), (right_metric.get("clock") or {}).get("uncertainty_s")
        u = left_uncertainty + right_uncertainty if left_uncertainty is not None and right_uncertainty is not None else None
        pairs.append({"block": block, "a_s": left_metric["value_s"], "b_s": right_metric["value_s"], "difference_s": delta,
                      "relative_difference": delta / right_metric["value_s"] if right_metric["value_s"] > 0 else None,
                      "clock_uncertainty_s": u, "within_clock_uncertainty": u is None or abs(delta) <= u})
    differences = [p["difference_s"] for p in pairs]
    relative = [p["relative_difference"] for p in pairs if p["relative_difference"] is not None]
    return {"a": a, "b": b, "metric": metric, "planned_blocks": len(blocks), "paired_blocks": len(pairs),
            "pairs": pairs, "excluded": excluded, "excluded_count": len(excluded),
            "pairs_within_clock_uncertainty": sum(p["within_clock_uncertainty"] for p in pairs),
            "pairs_without_clock_uncertainty": sum(p["clock_uncertainty_s"] is None for p in pairs),
            "difference_s": descriptive(differences), "relative_difference": descriptive(relative),
            "relative_zero_denominator_count": len(pairs) - len(relative),
            "ci95_difference_s": block_bootstrap(differences, seed), "ci95_relative_difference": block_bootstrap(relative, seed),
            "sensitivity": {"interpretation": "Censored makespans exceed their bounds. Substitution differences are scenarios, not estimates; when both sides are censored they are not bounds on the contrast.",
                            "pairs": sensitivity, "substitution_difference_s": descriptive([p["lower_bound_substitution_s"] for p in sensitivity]),
                            "mean_difference_bounds_s": {
                                "lower": statistics.mean(p["lower_s"] for p in sensitivity) if sensitivity and all(p["lower_s"] is not None for p in sensitivity) else None,
                                "upper": statistics.mean(p["upper_s"] for p in sensitivity) if sensitivity and all(p["upper_s"] is not None for p in sensitivity) else None}},
            "warning": "Few complete paired blocks; bootstrap intervals may be unstable or degenerate and do not establish policy performance." if len(pairs) < 10 else None}


def analyze(batch_dir, seed=BOOTSTRAP_SEED):
    root = Path(batch_dir).resolve()
    plan = read_json(root / "plan.json")
    require(plan.get("schema_version") == SCHEMA_VERSION, "expected a version 1 plan")
    runs = plan.get("runs", [])
    pairing = verify_plan_pairing(runs)
    require(all(r["wf_prefix"] == f"{plan['experiment']}-b{r['block']:02d}" for r in runs),
            "workflow prefixes differ from experiment/block IDs")
    by_id = {r["run_id"]: r for r in runs}
    inputs = {"plan.json": digest(root / "plan.json")}
    attempts, candidates, records = [], collections.defaultdict(list), []
    seen_attempts = set()
    for subtree in ("attempts", "interrupted"):
        for runfile in sorted((root / subtree).glob("*/run.json")):
            path = runfile.parent
            run_id = read_json(runfile).get("run_id")
            require(run_id in by_id, f"attempt not present in plan: {path}")
            audit, metrics = read_attempt(path, by_id[run_id])
            key = (run_id, audit["attempt"])
            require(key not in seen_attempts, f"duplicate attempt identity: {key}")
            seen_attempts.add(key)
            for name in ("run.json", "meta.json", "validation.json", "metrics.json"):
                p = path / name
                if p.exists():
                    inputs[str(p.relative_to(root))] = digest(p)
            audit["path"] = str(path.relative_to(root))
            attempts.append(audit)
            if metrics:
                require(subtree == "attempts", f"valid result in interrupted archive: {path}")
                candidates[run_id].append((path, audit, metrics))
    cart_hashes = {}
    for run in runs:
        matches = candidates[run["run_id"]]
        require(len(matches) <= 1, f"multiple valid attempts; selection is ambiguous: {run['run_id']}")
        if not matches:
            continue
        path, audit, metrics = matches[0]
        cart_hash, prep_path = cart_signature(path, run)
        inputs[str(prep_path.relative_to(root))] = digest(prep_path)
        block = run["block"]
        require(block not in cart_hashes or cart_hashes[block] == cart_hash, f"logged carts differ in block {block}")
        cart_hashes[block] = cart_hash
        audit["selected"] = True
        audit["cart_sha256"] = cart_hash
        records.append({"run_id": run["run_id"], "block": block, "profile": run["profile"], "treatment": run["treatment"],
                        "load": run["load"], "path": audit["path"], "metrics": metrics})
    state_path = root / "state.json"
    if state_path.exists():
        state = read_json(state_path)
        inputs["state.json"] = digest(state_path)
        selected_numbers = {a["run_id"]: a["attempt"] for a in attempts if a["selected"]}
        for run_id, entry in state.get("runs", {}).items():
            if entry.get("selected_attempt") is not None:
                require(selected_numbers.get(run_id) == entry["selected_attempt"], f"state selected attempt contradicts evidence: {run_id}")
    pairing["cart_sha256_by_block"] = cart_hashes
    pairing["selected_runs_with_verified_carts"] = len(records)
    selected_ids = {r["run_id"] for r in records}
    missing = []
    for run in runs:
        if run["run_id"] in selected_ids:
            continue
        previous = sorted((a for a in attempts if a["run_id"] == run["run_id"]), key=lambda a: a["attempt"])
        status = ("interrupted" if previous[-1]["meta_status"] == "interrupted" else "invalid") if previous else "not_run"
        missing.append({"run_id": run["run_id"], "block": run["block"], "profile": run["profile"], "treatment": run["treatment"],
                        "status": status, "latest_attempt": previous[-1]["attempt"] if previous else None})
    cells, comparisons, incomplete = [], [], []
    for profile in sorted({r["profile"] for r in runs}):
        planned = [r for r in runs if r["profile"] == profile]
        observed = [r for r in records if r["profile"] == profile]
        for treatment in sorted({r["treatment"] for r in planned}):
            rs = [r for r in observed if r["treatment"] == treatment]
            ms = {}
            for metric in METRICS:
                counts = collections.Counter(r["metrics"][metric]["status"] for r in rs)
                counts.update(r["status"] for r in missing if r["profile"] == profile and r["treatment"] == treatment)
                complete = [r["metrics"][metric] for r in rs if r["metrics"][metric]["status"] == "complete"]
                rel = [(m.get("clock") or {}).get("relative_uncertainty") for m in complete]
                ms[metric] = {"statuses": {s: counts[s] for s in sorted(VALID_STATUSES | {"invalid", "interrupted", "not_run"})},
                              "complete_only_s": descriptive(m["value_s"] for m in complete),
                              "clock_uncertainty": {"max_relative": max((x for x in rel if x is not None), default=None),
                                                    "runs_without_bound": sum(x is None for x in rel)}}
                for r in rs:
                    if r["metrics"][metric]["status"] != "complete":
                        incomplete.append({"run_id": r["run_id"], "block": r["block"], "profile": profile,
                                           "treatment": treatment, "metric": metric, **r["metrics"][metric]})
            other = {}
            for measure, metric_path in MEASURES.items():
                values = [get_nested_value(r["metrics"], metric_path) for r in rs]
                other[measure] = dict(descriptive(v for v in values if v is not None), undefined=len(values) - sum(v is not None for v in values))
            cells.append({"profile": profile, "treatment": treatment, "planned_runs": sum(r["treatment"] == treatment for r in planned),
                          "valid_runs": len(rs), "metrics": ms, "other_metrics_valid_runs": other,
                          "overloaded_runs": [r["run_id"] for r in rs if r["metrics"].get("overloaded")]})
        index = {(r["block"], r["treatment"]): r for r in observed}
        policies = [p for p in POLICIES if any(r["treatment"] == p for r in planned)]
        blocks = sorted({r["block"] for r in planned})
        for a, b in itertools.combinations(policies, 2):
            for metric in METRICS:
                comparisons.append(dict(profile=profile, **compare_pairs(a, b, metric, blocks, index, seed)))
    label = plan["definition"]["label"]
    first_warning = "The design and plan were fixed before execution; every planned run, exclusion and censored outcome is reported."
    return {"schema_version": SCHEMA_VERSION, "label": label, "experiment": plan["experiment"],
            "bootstrap": {"unit": "block", "resamples": BOOTSTRAP_RESAMPLES, "seed": seed, "interval": "nearest-rank percentile 95%"},
            "statistics": {"median": "midpoint for an even sample", "quartiles": "nearest rank", "sd": "sample, denominator n-1"},
            "pairing": pairing, "input_sha256": inputs, "attempts": attempts, "missing_or_excluded_runs": missing,
            "incomplete_makespans": incomplete, "cells": cells, "comparisons": comparisons, "runs": records,
            "warnings": [first_warning,
                         "Small-block bootstrap intervals may be unstable or degenerate; non-completion is reported and excluded from complete-pair inference.",
                         "Invalid and interrupted attempts are never analysed. Valid censored runs contribute non-makespan metrics over their observed windows.",
                         "Subtracting two censoring lower bounds is not a bound on the paired difference.",
                         "Makespans are wall-clock differences with a measured timing uncertainty; paired differences "
                         "within the summed uncertainty are flagged and are not measured differences."]}


def report_markdown(report):
    lines = [f"# {report['label']}", "", f"Experiment: `{report['experiment']}`.", "",
             f"Selected {len(report['runs'])} validated runs from {len(report['attempts'])} retained attempts; "
             f"{len(report['missing_or_excluded_runs'])} planned runs lack a valid attempt.", "",
             "Primary: makespan to created orders. Secondary: makespan to completed workflows.", "",
             "| Profile | Treatment | Valid/planned | Primary complete | Secondary complete | Max clock uncertainty (primary, relative) |",
             "|---|---|---:|---:|---:|---:|"]
    format_percentage = lambda x: "–" if x is None else f"{100 * x:.2f}%"
    for cell in report["cells"]:
        mo = cell["metrics"]["makespan_order"]
        lines.append(f"| {cell['profile']} | {cell['treatment']} | {cell['valid_runs']}/{cell['planned_runs']} | "
                     f"{mo['statuses']['complete']} | {cell['metrics']['makespan_wf']['statuses']['complete']} | "
                     f"{format_percentage((mo.get('clock_uncertainty') or {}).get('max_relative'))} |")
    lines += ["", "Paired strategy comparisons (complete pairs only). "
              "Pairs within clock uncertainty have |difference| <= the summed timing uncertainty of both makespans "
              "and are not measured differences.", "",
              "| Profile | Comparison | Metric | Complete pairs | Mean difference (s) | 95% CI (block bootstrap) | Within clock uncertainty |",
              "|---|---|---|---:|---:|---|---:|"]
    for c in report["comparisons"]:
        mean = c["difference_s"].get("mean") if isinstance(c["difference_s"], dict) else None
        ci = (c.get("ci95_difference_s") or {}).get("mean")
        lo, hi = ci if ci else (None, None)
        mark = " †" if c["paired_blocks"] < 10 and lo is not None else ""
        lines.append(f"| {c['profile']} | {c['a']} − {c['b']} | {c['metric']} | {c['paired_blocks']}/{c['planned_blocks']} | "
                     f"{'–' if mean is None else f'{mean:.3f}'} | {'–' if lo is None else f'[{lo:.3f}, {hi:.3f}]'}{mark} | "
                     f"{c['pairs_within_clock_uncertainty']}/{c['paired_blocks']} |")
    if any(c["paired_blocks"] < 10 for c in report["comparisons"]):
        lines += ["", "† Fewer than 10 complete paired blocks: the bootstrap interval is unstable or degenerate "
                  "(with 2 blocks it is essentially the range of the two differences) and is not an inferential result."]
    lines += ["", "All statistics, individual runs, exclusions, paired differences, censoring intervals and input hashes are in `analysis.json`.", "",
              f"Bootstrap: {report['bootstrap']['resamples']:,} resamples of blocks; fixed seed {report['bootstrap']['seed']}.", ""]
    lines.extend(f"- {w}" for w in report["warnings"])
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=(
        'Auditable analysis of one batch; standard library only.\n'
        '\n'
        '  analyze_batch.py BATCH_DIR --out NEW_DIR\n'
        '\n'
        'Read a batch directory, verify the planned pairing and logged carts, retain\n'
        'every attempt in the audit, and analyse only validated selected runs. No input\n'
        'file is modified. Quartiles and bootstrap percentiles use nearest ranks; the\n'
        'median uses the usual midpoint for an even sample and SD uses n-1.\n'
    ))
    parser.add_argument("batch_dir", type=Path)
    parser.add_argument("--out", type=Path, required=True, help="new output directory; never overwrite")
    parser.add_argument("--bootstrap-seed", type=int, default=BOOTSTRAP_SEED)
    args = parser.parse_args(argv)
    try:
        require(not args.out.exists(), f"output already exists: {args.out}")
        result = analyze(args.batch_dir, args.bootstrap_seed)
        args.out.mkdir(parents=True, exist_ok=False)
        (args.out / "analysis.json").write_text(json.dumps(result, indent=2, sort_keys=True, allow_nan=False) + "\n")
        (args.out / "analysis.md").write_text(report_markdown(result))
    except (AnalysisError, OSError, KeyError, TypeError) as exc:
        print(f"analysis refused: {exc}", file=sys.stderr)
        return 1
    print(f"{result['label']}: {len(result['runs'])} validated runs; output {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
