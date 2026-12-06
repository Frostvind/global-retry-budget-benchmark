# Global Retry Budget Benchmark
# File: experiments.py
# Description: Runs an experiment from experiments/: it plans every batch, runs
# and resumes the batches and writes the analysis.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import copy
import json
from pathlib import Path
import sys
import tomllib

from batch import Batch, capture_inventory, create_batch, read_json
from config import ConfigError, POLICIES, build_plan
import summarize

ROOT = Path(__file__).resolve().parents[1]
MINUTES_PER_RUN = 5.3
INVENTORY_KEYS = ("images", "container_images", "image_ids", "k6_image", "k6_image_id")


def batches(path, strategies=None):
    raw = tomllib.loads(Path(path).read_text())
    extra = set(raw) - {"name", "design", "batches", "sweep"}
    if extra or "name" not in raw or "design" not in raw or ("batches" in raw) == ("sweep" in raw):
        raise ConfigError(f"{path}: needs name, [design] and either [[batches]] or [sweep] (unknown: {sorted(extra)})")
    design = raw["design"]
    assembled_batches = []
    if "batches" in raw:
        for batch_settings in raw["batches"]:
            batch_definition = copy.deepcopy(design) | {block_number: v for block_number, v in batch_settings.items() if block_number != "name"}
            assembled_batches.append((batch_settings["name"], batch_definition))
    else:
        sweep = raw["sweep"]
        betas = sweep["betas"]
        for block_number, block in enumerate(sweep["blocks"], 1):
            if sorted(block["beta_order"]) != sorted(betas):
                raise ConfigError(f"{block['experiment']}: beta_order must contain every level of {betas} once")
            for beta in block["beta_order"]:
                if beta != int(beta):
                    raise ConfigError("budget levels must be whole numbers of tokens per second")
                batch_definition = copy.deepcopy(design)
                batch_definition["budget"]["beta"] = float(beta)
                batch_definition.update(experiment=block["experiment"], plan_seed=sweep["plan_seed_base"] + 100 * block_number + int(beta),
                         blocks=1, block_seeds=[block["seed"]],
                         label=sweep["label"].format(beta=f"{beta:g}", block=block_number, blocks=len(sweep["blocks"])))
                assembled_batches.append((f"{block['experiment']}-beta{int(beta):02d}", batch_definition))
    if strategies:
        unknown = [s for s in strategies if s not in POLICIES]
        if unknown:
            raise ConfigError(f"unknown strategies {unknown}; known: {list(POLICIES)} (config.POLICIES)")
        for _, batch_definition in assembled_batches:
            if batch_definition.get("treatments"):
                batch_definition["treatments"] = list(strategies)
    names = [n for n, _ in assembled_batches]
    if len(set(names)) != len(names):
        raise ConfigError("batch names must be unique")
    return raw["name"], assembled_batches


def dummy_inventory():
    pairs = {"frontend/server": "rb-frontend:benchmark", "checkoutservice/server": "rb-checkoutservice:benchmark",
             "shippingservice/server": "rb-shippingservice:benchmark",
             "recommendationservice/server": "rb-recommendation:benchmark",
             "retry-budget-coordinator/coordinator": "rb-coordinator:benchmark"}
    return {"images": {p.split("/")[0]: i for p, i in pairs.items()}, "container_images": pairs,
            "image_ids": {p: "sha256:" + "0" * 64 for p in pairs}, "k6_image": "rb-k6:1.3.0",
            "k6_image_id": "sha256:" + "0" * 64}


def check(path, strategies):
    name, batch_definitions = batches(path, strategies)
    total = 0
    for batch, batch_definition in batch_definitions:
        plan = build_plan(batch_definition, dummy_inventory())
        total += len(plan["runs"])
        print(f"  {batch:22} {len(plan['runs']):4} runs  (beta {batch_definition['budget']['beta']:g}, C {batch_definition['budget']['capacity']:g}, "
              f"{batch_definition['blocks']} block{'s' if batch_definition['blocks'] > 1 else ''}, {', '.join(batch_definition['treatments'] + batch_definition['controls'])})")
    hours = total * MINUTES_PER_RUN / 60
    print(f"{name}: {len(batch_definitions)} batches, {total} runs, about {hours:.0f} h ({MINUTES_PER_RUN} min per run, more if runs are repeated)")
    return 0


def plan_only(path, strategies, inventory, out):
    name, batch_definitions = batches(path, strategies)
    for batch, batch_definition in batch_definitions:
        create_batch(batch_definition, inventory, Path(out) / batch)
    print(f"{name}: {len(batch_definitions)} plans written to {out}")
    return 0


def run(path, strategies, out):
    name, batch_definitions = batches(path, strategies)
    out = Path(out or ROOT / "results" / name)
    out.mkdir(parents=True, exist_ok=True)
    inventory = capture_inventory()
    failed = []
    for batch_number, (batch, batch_definition) in enumerate(batch_definitions, 1):
        batch_directory = out / batch
        if not (batch_directory / "plan.json").exists():
            create_batch(batch_definition, inventory, batch_directory)
        else:

            if read_json(batch_directory / "definition.json") != json.loads(json.dumps(batch_definition)):
                raise ConfigError(f"{batch_directory}: the experiment file changed after this batch was planned; use a new --out")
            planned = read_json(batch_directory / "plan.json")["inventory"]
            if any(planned[k] != inventory[k] for k in INVENTORY_KEYS):
                raise ConfigError(f"{batch_directory}: the running images differ from the planned ones (code rebuilt?); use a new --out")
        print(f"== {name} batch {batch_number}/{len(batch_definitions)}: {batch}", flush=True)
        code = Batch(batch_directory).execute()
        if code == 130:
            print(f"interrupted; run the same command again to resume ({out})", flush=True)
            return 130
        if code == 1:
            failed.append(batch)
            print(f"{batch}: some runs failed {batch_definition['max_attempts']} times (see {batch_directory}/state.json); continuing", flush=True)
    summary_result = summarize.write([out / failed_batch for failed_batch, _ in batch_definitions], out / "analysis")
    print(f"{name} done: {len(summary_result['runs'])} valid runs; summary in {out / 'analysis' / 'summary.md'}")
    if failed:
        print(f"batches with failed runs: {', '.join(failed)}. Re-running the same command repeats them.")
    return 1 if failed else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=(
        'Run an experiment (a file in experiments/) from start to finish.\n'
        '\n'
        '  experiments.py run   EXPERIMENT.toml [--out DIR] [--strategies a,b,...]\n'
        '  experiments.py check EXPERIMENT.toml [--strategies a,b,...]\n'
        '  experiments.py plan  EXPERIMENT.toml --inventory INVENTORY.json --out DIR [--strategies ...]\n'
        '\n'
        'run    plans every batch of the experiment (once), runs it, and finally writes\n'
        '       the analysis (OUT/analysis/summary.md). Running the same command again\n'
        '       resumes: valid runs are kept, unfinished runs are repeated. Default OUT:\n'
        '       results/<experiment name>.\n'
        'check  plans every batch offline (no cluster) and prints the batches, the\n'
        '       number of runs and the expected duration. Writes nothing.\n'
        'plan   writes the plans only, for a given image inventory (no cluster).\n'
        '\n'
        '--strategies replaces the strategies (treatments) of every batch that compares\n'
        'strategies, e.g. --strategies equal,fcfs,adaptive,mystrategy. Use a new --out\n'
        'directory for a new set of strategies.\n'
        '\n'
        'An experiment file has a [design] table with every shared setting and either\n'
        '[[batches]] (each adds its identity, seeds and treatments) or a [sweep] over\n'
        'budget levels with one entry per block (see experiments/scarcity.toml).\n'
    ), formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("run", "check", "plan"))
    parser.add_argument("experiment", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--inventory", type=Path, help="plan: image inventory (JSON)")
    parser.add_argument("--strategies", help="comma-separated strategies, e.g. equal,fcfs,adaptive")
    args = parser.parse_args(argv)
    strategies = [s.strip() for s in args.strategies.split(",") if s.strip()] if args.strategies else None
    try:
        if args.command == "check":
            return check(args.experiment, strategies)
        if args.command == "plan":
            if not args.inventory or not args.out:
                parser.error("plan needs --inventory and --out")
            return plan_only(args.experiment, strategies, read_json(args.inventory), args.out)
        return run(args.experiment, strategies, args.out)
    except (ConfigError, OSError, ValueError, KeyError, tomllib.TOMLDecodeError) as e:
        print(f"experiments: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
