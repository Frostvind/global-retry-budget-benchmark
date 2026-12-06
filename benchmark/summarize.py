# Global Retry Budget Benchmark
# File: summarize.py
# Description: Analyses a whole experiment: every batch, the pooled strategy
# comparisons per budget level, the budget interaction and environment flags.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import itertools
import json
import math
from pathlib import Path
import random
import shutil
import statistics
import sys
import tempfile

import analyze_batch
from analyze_batch import BOOTSTRAP_RESAMPLES, BOOTSTRAP_SEED, METRICS, compare_pairs, descriptive
from config import CONTROLS, NODES, POLICIES
from metrics import nearest_rank

EQUIVALENCE_MARGIN = 0.015
FLAG_RATIO = 1.25
FLAG_ABSOLUTE_MS = 40.0
T975 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228,
        11: 2.201, 12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110, 18: 2.101, 19: 2.093,
        20: 2.086, 21: 2.080, 22: 2.074, 23: 2.069, 24: 2.064, 25: 2.060, 26: 2.056, 27: 2.052, 28: 2.048,
        29: 2.045, 30: 2.042}


class SummaryError(ValueError):
    pass


def require(ok, message):
    if not ok:
        raise SummaryError(message)


def load(path):
    return json.loads(Path(path).read_text())


def bootstrap(values, seed=BOOTSTRAP_SEED, resamples=BOOTSTRAP_RESAMPLES):
    random_generator = random.Random(seed)
    return [statistics.mean([values[random_generator.randrange(len(values))] for _ in values]) for _ in range(resamples)]


def summarize(values, seed=BOOTSTRAP_SEED):
    values = list(values)
    out = {"n": len(values), "values": values, "mean": statistics.mean(values) if values else None,
           "sd": statistics.stdev(values) if len(values) > 1 else None,
           "ci95": None, "ci90": None, "p_bootstrap": None, "t_ci95": None}
    if len(values) >= 2:
        means = sorted(bootstrap(values, seed))
        out["ci95"] = [nearest_rank(means, .025), nearest_rank(means, .975)]
        out["ci90"] = [nearest_rank(means, .05), nearest_rank(means, .95)]
        below, above = sum(m <= 0 for m in means), sum(m >= 0 for m in means)
        out["p_bootstrap"] = min(1.0, 2 * min(below, above) / len(means))
        half = T975.get(len(values) - 1, 1.96) * out["sd"] / math.sqrt(len(values))
        out["t_ci95"] = [out["mean"] - half, out["mean"] + half]
    return out


def holm(pvalues):
    order = sorted(pvalues, key=lambda k: pvalues[k])
    comparison_count, running, adjusted_pvalues = len(order), 0.0, {}
    for i, key in enumerate(order):
        running = max(running, min(1.0, (comparison_count - i) * pvalues[key]))
        adjusted_pvalues[key] = running
    return adjusted_pvalues


def measures(m, capacity):
    request = m["budget_requests"]
    granted = sum(v.get("granted", 0) for v in request.values())
    noncrit = sum(v.get("granted", 0) for k, v in request.items() if k.endswith("/recommendations"))
    amplification_metrics = m["amplification"]
    window = m["utilization"]["window_s"]
    duration = (m["t_end"] - m["t0"]) / 1e9
    yield_ = m["retry_yield"]
    out = {"utilization": m["utilization"]["total"]["utilization"], "denial_rate": m["utilization"]["total"]["denial_rate"],
           "granted_tokens_per_s": granted / window if window else None,
           "noncritical_token_share": noncrit / granted if granted else None,
           "retry_yield_all": yield_["all"].get("yield"), "retry_yield_critical": yield_["purpose:critical"].get("yield"),
           "retry_yield_noncritical": yield_.get("purpose:recommendations", {}).get("yield"),
           "extra_rpc_per_finished_wf": (amplification_metrics["retry_attempts_total"] + amplification_metrics["subtree_attempts_total"]) / m["finished"],
           "amplification_A": amplification_metrics["A"],
           "order_fraction": (m["classes"].get("S", 0) + m["classes"].get("C", 0)) / m["finished"],
           "frontend_cpu_ms_per_finished_wf": m["cpu"]["frontend"]["cores_used"] / (m["finished"] / duration) * 1000}
    for kind in ("workflow", "order"):
        for q in ("p50", "p95", "p99"):
            out[f"latency_{kind}_{q}_ms"] = (m.get("latency_ms", {}).get(kind) or {}).get(q)
    for node in NODES:
        out[f"granted_per_s_{node}"] = sum(v.get("granted", 0) for k, v in request.items() if k.split("/")[0] == node) / window if window else None
    shares = m.get("adaptive_shares") or []
    if shares:
        out["adaptive_min_share"] = min(min(x["shares"].values()) for x in shares)
        out["adaptive_updates_below_one_token"] = sum(any(s * capacity < 1 for s in x["shares"].values()) for x in shares) / len(shares)
    return out


def contrasts(policies):
    return [(a, b) for i, a in reversed(list(enumerate(policies))) for b in policies[:i]]


def beta_contrasts(betas, reference):
    others = [b for b in betas if b != reference]
    return [(b, reference) for b in others] + list(itertools.combinations(others, 2))


def read_batches(batch_dirs, out):
    records, sources, carts, policy_units = [], {}, {}, set()
    for path in batch_dirs:
        path = Path(path)
        plan = load(path / "plan.json")
        report = analyze_batch.analyze(path)
        name = path.name if path.name not in sources else f"{path.parent.name}-{path.name}"
        target = Path(out) / "batches" / name
        target.mkdir(parents=True)
        (target / "analysis.json").write_text(json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n")
        (target / "analysis.md").write_text(analyze_batch.report_markdown(report))
        beta, capacity = float(plan["definition"]["budget"]["beta"]), float(plan["definition"]["budget"]["capacity"])
        sources[name] = {"batch": str(path), "experiment": plan["experiment"], "beta": beta, "capacity": capacity}
        for run in plan["runs"]:
            if run["treatment"] in POLICIES:
                policy_units.add(run["wf_prefix"])
        for block, cart in report["pairing"]["cart_sha256_by_block"].items():
            unit = f"{plan['experiment']}-b{int(block):02d}"
            require(carts.setdefault(unit, cart) == cart, f"{unit}: carts differ between batches of the same block")
        for r in report["runs"]:
            unit = f"{plan['experiment']}-b{r['block']:02d}"
            records.append({"unit": unit, "beta": beta, "capacity": capacity, "profile": r["profile"],
                            "treatment": r["treatment"], "run_id": r["run_id"], "path": f"{name}/{r['path']}",
                            "metrics": r["metrics"]})
    return records, sources, sorted(policy_units)


def environment_flags(records):
    cells = {}
    for r in records:
        r["measures"] = measures(r["metrics"], r["capacity"])
        cells.setdefault((r["beta"], r["profile"], r["treatment"]), []).append(r["measures"]["frontend_cpu_ms_per_finished_wf"])
    medians = {k: statistics.median(v) for k, v in cells.items()}
    flags = []
    for r in records:
        ms, median_value = r["measures"]["frontend_cpu_ms_per_finished_wf"], medians[(r["beta"], r["profile"], r["treatment"])]
        if ms > FLAG_ABSOLUTE_MS or ms > FLAG_RATIO * median_value:
            flags.append({"run_id": r["run_id"], "unit": r["unit"], "beta": r["beta"], "path": r["path"],
                          "frontend_cpu_ms_per_finished_wf": round(ms, 2), "cell_median": round(median_value, 2)})
    return flags


def analyze_pooled(records, units, reference):
    number = {u: i for i, u in enumerate(units, 1)}
    betas = sorted({r["beta"] for r in records})
    profiles = [p for p in ("homogeneous", "heterogeneous", "changing", "fault-free") if any(r["profile"] == p for r in records)]
    policies = [p for p in POLICIES if any(r["treatment"] == p for r in records)]
    treatments = policies + [c for c in CONTROLS if any(r["treatment"] == c for r in records)]
    pairs = contrasts(policies)
    blocks = [number[u] for u in units]
    index = {}
    for r in records:
        if r["unit"] in number:
            index.setdefault((r["beta"], r["profile"]), {})[(number[r["unit"]], r["treatment"])] = r
    comparisons, diffs = [], {}
    for beta in betas:
        for profile in profiles:
            sel = index.get((beta, profile), {})
            if not any(t in policies for _, t in sel):
                continue
            for a, b in pairs:
                for metric in METRICS:
                    c = compare_pairs(a, b, metric, blocks, sel, BOOTSTRAP_SEED)
                    comparisons.append({"beta": beta, "profile": profile, **c})
                    diffs[(beta, profile, a, b, metric)] = {p["block"]: p for p in c["pairs"]}
    interactions = []
    for profile in profiles:
        for a, b in pairs:
            for metric in METRICS:
                for b1, b2 in beta_contrasts(betas, reference):
                    if (b1, profile, a, b, metric) not in diffs or (b2, profile, a, b, metric) not in diffs:
                        continue
                    x, y = diffs[(b1, profile, a, b, metric)], diffs[(b2, profile, a, b, metric)]
                    common = sorted(set(x) & set(y))
                    seconds = [x[k]["difference_s"] - y[k]["difference_s"] for k in common]
                    points = [100 * (x[k]["relative_difference"] - y[k]["relative_difference"]) for k in common
                              if x[k]["relative_difference"] is not None and y[k]["relative_difference"] is not None]
                    interactions.append({"profile": profile, "a": a, "b": b, "metric": metric, "beta_1": b1, "beta_2": b2,
                                         "blocks": common, "primary": metric == "makespan_order" and b2 == reference,
                                         "difference_of_differences_s": summarize(seconds),
                                         "difference_of_relative_differences_pp": summarize(points)})
    family = {i: x["difference_of_differences_s"]["p_bootstrap"] for i, x in enumerate(interactions)
              if x["primary"] and x["difference_of_differences_s"]["p_bootstrap"] is not None}
    for i, p in holm(family).items():
        interactions[i]["holm_p"] = p
    beta_effects = []
    for profile in profiles:
        for policy in policies:
            for metric in METRICS:
                for b1, b2 in beta_contrasts(betas, reference):
                    x, y = index.get((b1, profile), {}), index.get((b2, profile), {})
                    vals = []
                    for k in blocks:
                        ra, rb = x.get((k, policy)), y.get((k, policy))
                        if ra and rb and ra["metrics"][metric]["status"] == "complete" == rb["metrics"][metric]["status"]:
                            vals.append(ra["metrics"][metric]["value_s"] - rb["metrics"][metric]["value_s"])
                    beta_effects.append({"profile": profile, "policy": policy, "metric": metric, "beta_1": b1, "beta_2": b2,
                                         "difference_s": summarize(vals)})
    cells = []
    for beta in betas:
        for profile in profiles:
            for treatment in treatments:
                cell = [r for r in records if r["beta"] == beta and r["profile"] == profile and r["treatment"] == treatment]
                if not cell:
                    continue
                entry = {"beta": beta, "profile": profile, "treatment": treatment, "valid_runs": len(cell), "metrics": {}}
                for metric in METRICS:
                    complete = [r["metrics"][metric]["value_s"] for r in cell if r["metrics"][metric]["status"] == "complete"]
                    entry["metrics"][metric] = {"complete": len(complete), **summarize(complete)}
                ms = [r["measures"] for r in cell]
                for key in sorted({k for m in ms for k in m}):
                    vals = [m[key] for m in ms if m.get(key) is not None]
                    entry.setdefault("measures", {})[key] = descriptive(vals)
                cells.append(entry)
    equivalence = []
    for c in comparisons:
        if c["metric"] != "makespan_order":
            continue
        rel = [p["relative_difference"] for p in c["pairs"] if p["relative_difference"] is not None]
        s = summarize(rel)
        equivalence.append({"beta": c["beta"], "profile": c["profile"], "a": c["a"], "b": c["b"], "margin": EQUIVALENCE_MARGIN,
                            "ci90_relative": s["ci90"],
                            "within_margin": s["ci90"] is not None and -EQUIVALENCE_MARGIN < s["ci90"][0] and s["ci90"][1] < EQUIVALENCE_MARGIN})
    return {"blocks": blocks, "units": units, "betas": betas, "reference_beta": reference, "strategies": policies,
            "comparisons": comparisons, "interactions": interactions, "beta_effects": beta_effects, "cells": cells,
            "equivalence": equivalence}


def experiment_summary(batch_dirs, out, reference=None):
    records, sources, units = read_batches(batch_dirs, out)
    require(records, "no valid runs to analyse")
    flags = environment_flags(records)
    betas = sorted({r["beta"] for r in records})
    if reference is None:
        reference = betas[(len(betas) - 1) // 2]
    require(reference in betas, f"reference beta {reference:g} is not a budget level of this experiment")
    pooled = analyze_pooled(records, units, reference)
    family = sum(1 for x in pooled["interactions"] if x["primary"])
    warnings = ["Fewer than 10 blocks: percentile intervals can be unstable; t-intervals are given as a sensitivity check."
                if len(units) < 10 else "Percentile intervals over blocks; t-intervals are given as a sensitivity check."]
    if family:
        warnings.insert(0, f"Primary family: {family} M_order interaction contrasts (every level against beta = {reference:g}), "
                           "Holm-adjusted bootstrap p-values; everything else is reported with uncorrected intervals.")
    warnings.append("Equivalence is secondary: a 90% interval inside +-1.5% is reported, not claimed.")
    if flags:
        warnings.append(f"{len(flags)} runs carry an environment flag (frontend CPU per finished workflow > {FLAG_RATIO} x its "
                        f"cell median or > {FLAG_ABSOLUTE_MS:g} ms): the host was probably busy. Consider re-running their blocks.")
    return {"label": "Experiment summary", "betas": betas, "sources": sources,
            "bootstrap": {"unit": "block", "resamples": BOOTSTRAP_RESAMPLES, "seed": BOOTSTRAP_SEED,
                          "interval": "nearest-rank percentile 95% (90% for equivalence)"},
            "environment_flags": flags, "pooled": pooled,
            "runs": [{k: v for k, v in r.items() if k != "metrics"} | {"makespan_order": r["metrics"]["makespan_order"],
                                                                      "makespan_wf": r["metrics"]["makespan_wf"]} for r in records],
            "warnings": warnings}


def fmt(x, digits=2):
    return "–" if x is None else f"{x:+.{digits}f}"


def report_markdown(res):
    p = res["pooled"]
    lines = [f"# {res['label']}", "", f"Budget levels (beta, tokens/s): {', '.join(f'{b:g}' for b in res['betas'])}. "
             f"Paired blocks: {len(p['units'])}. Strategies: {', '.join(p['strategies'])}.", ""]
    if p["interactions"]:
        lines += ["## Does the strategy difference change with the budget? (M_order, seconds)", "",
                  "Difference of paired differences d(beta1) − d(beta2), where d = first strategy − second strategy within a block. "
                  "Negative: the first strategy gains relative to the second when the budget changes from beta2 to beta1.", "",
                  "| Profile | Contrast | beta1 vs beta2 | Mean (s) | 95% CI (bootstrap) | Mean (pp) | Holm p |", "|---|---|---|---:|---|---:|---:|"]
        for x in p["interactions"]:
            if x["metric"] != "makespan_order":
                continue
            s, q = x["difference_of_differences_s"], x["difference_of_relative_differences_pp"]
            ci = "–" if not s["ci95"] else f"[{s['ci95'][0]:+.2f}, {s['ci95'][1]:+.2f}]"
            hp = "–" if "holm_p" not in x else format(x["holm_p"], ".3f")
            lines.append(f"| {x['profile']} | {x['a']} − {x['b']} | {x['beta_1']:g} vs {x['beta_2']:g} | {fmt(s['mean'])} | {ci} | "
                         f"{fmt(q['mean'])} | {hp} |")
        lines.append("")
    lines += ["## Paired strategy differences per budget level (M_order, seconds; relative in %)", "",
              "| beta | Profile | Contrast | Pairs | Mean (s) | 95% CI | Mean relative |", "|---:|---|---|---:|---:|---|---:|"]
    for c in p["comparisons"]:
        if c["metric"] != "makespan_order":
            continue
        ci = (c.get("ci95_difference_s") or {}).get("mean")
        mean, rel = c["difference_s"].get("mean"), c["relative_difference"].get("mean")
        lines.append(f"| {c['beta']:g} | {c['profile']} | {c['a']} − {c['b']} | {c['paired_blocks']} | {fmt(mean)} | "
                     f"{'–' if not ci else f'[{ci[0]:+.2f}, {ci[1]:+.2f}]'} | {'–' if rel is None else f'{100 * rel:+.1f}%'} |")
    lines += ["", "## Cells: mean M_order (s) and mechanism measures", "",
              "| beta | Profile | Treatment | Runs | M_order | Utilization | Denied | Non-critical token share | Extra RPC/wf | Order fraction | p95 workflow (ms) |",
              "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for c in p["cells"]:
        m = c.get("measures", {})
        g = lambda k, scale=1, d=2: "–" if not m.get(k) or m[k].get("mean") is None else f"{scale * m[k]['mean']:.{d}f}"
        mo = c["metrics"]["makespan_order"]["mean"]
        lines.append(f"| {c['beta']:g} | {c['profile']} | {c['treatment']} | {c['valid_runs']} | {'–' if mo is None else f'{mo:.1f}'} | "
                     f"{g('utilization', 100, 0)}% | {g('denial_rate', 100, 0)}% | {g('noncritical_token_share', 100, 0)}% | "
                     f"{g('extra_rpc_per_finished_wf')} | {g('order_fraction')} | {g('latency_workflow_p95_ms', 1, 0)} |")
    low = [c for c in p["cells"] if c["treatment"] == "adaptive" and (c.get("measures", {}).get("adaptive_updates_below_one_token") or {}).get("max")]
    if any(c["treatment"] == "adaptive" for c in p["cells"]):
        lines += ["", "## Adaptive one-token check", "",
                  "No adaptive update left a bucket below one token." if not low else
                  "Adaptive updates with a bucket below one token (share × C < 1): " + ", ".join(
                      f"beta {c['beta']:g} {c['profile']} (max {100 * c['measures']['adaptive_updates_below_one_token']['max']:.1f}% of updates)" for c in low)]
    lines += ["", "## Environment flags", ""]
    lines += [f"- {f['run_id']} (beta {f['beta']:g}): {f['frontend_cpu_ms_per_finished_wf']} ms vs cell median {f['cell_median']} ms"
              for f in res["environment_flags"]] or ["None: no run shows signs of a busy host."]
    lines += ["", "## Notes", ""] + [f"- {w}" for w in res["warnings"]]
    lines += ["", "Every number above, every paired difference and every run is in `summary.json`; the per-batch "
              "analyses (pairing, carts, attempts, exclusions) are in `batches/`."]
    return "\n".join(lines) + "\n"


def write(batch_dirs, out, reference=None):
    out = Path(out)
    temporary_path = Path(tempfile.mkdtemp(prefix=".analysis-", dir=out.parent))
    try:
        summary_result = experiment_summary(batch_dirs, temporary_path, reference)
        (temporary_path / "summary.json").write_text(json.dumps(summary_result, indent=1, sort_keys=True, allow_nan=False) + "\n")
        (temporary_path / "summary.md").write_text(report_markdown(summary_result))
        if out.exists():
            shutil.rmtree(out)
        temporary_path.rename(out)
    finally:
        if temporary_path.exists():
            shutil.rmtree(temporary_path)
    return summary_result


def batch_dirs_of(results):
    return sorted(p.parent for p in Path(results).glob("*/plan.json"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=(
        'Analysis of a whole experiment: every batch, then the pooled comparison.\n'
        '\n'
        '  summarize.py RESULTS_DIR [--out DIR] [--reference-beta BETA]\n'
        '\n'
        '1. Every batch in RESULTS_DIR (a directory with plan.json) is analysed with\n'
        '   analyze_batch.py, which checks the planned pairing and the logged carts and\n'
        '   selects the valid attempt of every run: OUT/batches/<batch>/analysis.json.\n'
        '2. Pooling. A block is identified by its workflow prefix (<experiment>-bNN):\n'
        '   runs with the same prefix reviewed and ordered identical carts with\n'
        '   identical fault draws, whatever their strategy or budget level, so they are\n'
        '   paired. Per budget level (beta) and fault profile: the paired strategy\n'
        '   comparisons (block bootstrap, 10,000 resamples, seed 20261011, nearest-rank\n'
        '   95% percentile intervals; analyze_batch.compare_pairs). With several budget\n'
        '   levels, the interaction: for every strategy contrast and pair of levels the\n'
        '   per-block difference of the paired differences, d_k(beta1) - d_k(beta2),\n'
        '   with a block-bootstrap interval, a two-sided bootstrap p-value, a\n'
        "   t-interval (sensitivity) and Holm's correction over the primary family (the\n"
        '   M_order contrasts of every level against the reference level). Also: budget\n'
        '   effects per strategy, mechanism measures per cell (utilization, denial\n'
        '   rate, non-critical token share, latency, ...), the adaptive one-token check\n'
        '   and an equivalence check (90% interval of the relative difference within\n'
        '   +-1.5%).\n'
        '3. Environment flags: a run whose frontend CPU per finished workflow exceeds\n'
        '   1.25 x its cell median or 40 ms was probably disturbed by other work on the\n'
        '   host; such runs are listed, not removed.\n'
        '\n'
        'Writes OUT/summary.json and OUT/summary.md (default OUT = RESULTS_DIR/analysis,\n'
        'replaced as a whole: it is derived data). Standard library only.\n'
    ), formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", type=Path, help="experiment results directory (one sub-directory per batch)")
    parser.add_argument("--out", type=Path, help="output directory (default RESULTS/analysis)")
    parser.add_argument("--reference-beta", type=float, help="reference budget level (default: the median level)")
    args = parser.parse_args(argv)
    try:
        batches = batch_dirs_of(args.results)
        require(batches, f"no batches (*/plan.json) in {args.results}")
        out = args.out or args.results / "analysis"
        res = write(batches, out, args.reference_beta)
    except (SummaryError, analyze_batch.AnalysisError, OSError, KeyError) as exc:
        print(f"summary refused: {exc}", file=sys.stderr)
        return 1
    print(f"summary of {len(res['sources'])} batches, {len(res['pooled']['units'])} paired blocks: {out / 'summary.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
