# Global Retry Budget Benchmark
# File: config.py
# Description: Turns a batch definition into an immutable, randomised plan with
# the complete settings of every run. POLICIES lists the budget strategies.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import copy
import math
import os
import random
import re


CLUSTER = os.environ.get("RB_CLUSTER", "retry-budget")
CONTEXT = f"kind-{CLUSTER}"
NAMESPACE = "retry-budget"
K6_IMAGE = "rb-k6:1.3.0"


POLICIES = ("equal", "fcfs", "adaptive")


CONTROLS = ("fault-free", "no-retry", "unbudgeted")
PROFILE_NAMES = ("homogeneous", "heterogeneous", "changing")
NODES = ("frontend", "checkout", "shipping", "recommendation")


EDGES = {
    "frontend": ["currency.GetSupportedCurrencies", "cart.GetCart", "recommendation.ListRecommendations",
                 "productcatalog.GetProduct", "shipping.GetQuote", "currency.Convert"],
    "checkout": ["cart.GetCart", "productcatalog.GetProduct", "currency.Convert", "shipping.GetQuote"],
    "recommendation": ["productcatalog.ListProducts"],
    "shipping": ["productcatalog.GetProduct"],
}
DEPLOYMENTS = {"frontend": ("frontend", "server"), "checkout": ("checkoutservice", "server"),
               "shipping": ("shippingservice", "server"), "recommendation": ("recommendationservice", "server"),
               "coordinator": ("retry-budget-coordinator", "coordinator")}


NODE_DEFAULTS = {
    "RB_RETRY_MAX_ATTEMPTS": "3", "RB_BUDGET_MODE": "coordinator",
    "RB_COORDINATOR_URL": "http://retry-budget-coordinator:8080", "RB_COORDINATOR_TIMEOUT_MS": "250",
    "RB_BACKOFF_BASE_MS": "25", "RB_BACKOFF_MULTIPLIER": "2", "RB_BACKOFF_MAX_MS": "1000",
    "RB_BACKOFF_JITTER": "0", "RB_ATTEMPT_TIMEOUT_MS": "0", "RB_REPORT_MS": "1000",
    "RB_REPORT_TIMEOUT_MS": "1000", "RB_MARK_MS": "1000", "GOMAXPROCS": "",
    "GRPC_MAX_ATTEMPTS": "", "GRPC_INITIAL_BACKOFF": "", "GRPC_MAX_BACKOFF": "",
    "GRPC_BACKOFF_MULTIPLIER": "", "GRPC_HEDGING_MAX_ATTEMPTS": "", "GRPC_HEDGING_DELAY": "",
}
COORD_DEFAULTS = {
    "RB_NODES": ",".join(NODES), "RB_INITIAL": "full", "RB_SNAPSHOT_MS": "1000",
    "RB_ADAPT_WINDOW_MS": "6000", "RB_ADAPT_UPDATE_MS": "1000", "RB_ADAPT_PRIOR": "20",
    "RB_ADAPT_EPSILON": "0.01", "RB_ADAPT_MIN_SHARE": "0.05", "GOMAXPROCS": "",
}

REQUIRED = ("experiment", "label", "plan_seed", "blocks", "max_attempts", "workflows", "target_n", "time_limit_s",
            "items", "restart", "frontend_cpu_limit", "treatments", "controls", "profiles",
            "load", "budget", "retry", "adaptive", "observations", "fault_profiles")
OPTIONAL = ("block_seeds", "cpu_limit_reason")
SECTIONS = {
    "load": ("model", "vus", "think_ms"),
    "budget": ("beta", "capacity"),
    "retry": ("max_attempts", "backoff_base_ms", "backoff_multiplier", "backoff_max_ms", "backoff_jitter",
              "attempt_timeout_ms", "coordinator_timeout_ms", "propagation"),
    "adaptive": ("window_ms", "update_ms", "prior", "epsilon", "min_share"),
    "observations": ("report_ms", "report_timeout_ms", "mark_ms", "snapshot_ms"),
}


class ConfigError(ValueError):
    pass


def _keys(value, allowed, name, complete=False):
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a table")
    extra = set(value) - set(allowed)
    if extra:
        raise ConfigError(f"unknown {name} setting(s): {sorted(extra)}")
    missing = set(allowed) - set(value)
    if complete and missing:
        raise ConfigError(f"{name} must state {sorted(missing)}")


def _number(value, name, low=0, high=None, integer=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ConfigError(f"{name} must be a finite number")
    if integer and not isinstance(value, int):
        raise ConfigError(f"{name} must be an integer")
    if value < low or high is not None and value > high:
        raise ConfigError(f"{name} outside [{low}, {high if high is not None else 'infinity'}]")
    return value


def _choices(value, choices, name):
    if not isinstance(value, list) or len(set(value)) != len(value) or any(x not in choices for x in value):
        raise ConfigError(f"{name} must be a list of distinct values from {choices}")
    return value


def normalize_definition(raw):
    _keys(raw, REQUIRED + OPTIONAL, "definition")
    missing = [key for key in REQUIRED if key not in raw]
    if missing:
        raise ConfigError(f"a batch definition must state {missing}")
    d = copy.deepcopy(raw)
    if not isinstance(d["experiment"], str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", d["experiment"]):
        raise ConfigError("experiment must be a lowercase identifier of at most 40 characters")
    if not isinstance(d["label"], str) or not d["label"].strip():
        raise ConfigError("label must be non-empty")
    for key in ("blocks", "workflows", "target_n", "time_limit_s", "items", "max_attempts"):
        _number(d[key], key, 1, integer=True)
    _number(d["plan_seed"], "plan_seed", integer=True)
    if d["items"] > 9:
        raise ConfigError("items must be <= 9 distinct products")
    if d["restart"] not in ("nodes", "all"):
        raise ConfigError("restart must be nodes or all")
    if not isinstance(d["frontend_cpu_limit"], str) or not re.fullmatch(r"[1-9][0-9]*m|[1-9][0-9]*(?:\.[0-9]+)?", d["frontend_cpu_limit"]):
        raise ConfigError("frontend_cpu_limit must be a positive Kubernetes CPU quantity")
    if d["frontend_cpu_limit"] != "500m" and not d.get("cpu_limit_reason", "").strip():
        raise ConfigError("CPU limit changes require cpu_limit_reason, identical across treatments")
    for key, values in (("treatments", POLICIES), ("controls", CONTROLS), ("profiles", PROFILE_NAMES)):
        _choices(d[key], values, key)
    if not d["profiles"] or not (d["treatments"] or d["controls"]):
        raise ConfigError("definition must produce at least one run")
    if "block_seeds" not in d:

        d["block_seeds"] = random.Random(d["plan_seed"]).sample(range(2**32), d["blocks"])
    if not isinstance(d["block_seeds"], list) or len(d["block_seeds"]) != d["blocks"] \
            or len(set(d["block_seeds"])) != d["blocks"]:
        raise ConfigError("block_seeds must contain one distinct seed per block")
    for value in d["block_seeds"]:
        _number(value, "block seed", 0, 2**32 - 1, integer=True)

    for section, keys in SECTIONS.items():
        _keys(d[section], keys, section, complete=True)
    if d["load"]["model"] != "closed":
        raise ConfigError("load.model must be closed")
    _number(d["load"]["vus"], "vus", 1, integer=True)
    _number(d["load"]["think_ms"], "think_ms", 0, integer=True)
    _number(d["budget"]["beta"], "budget.beta", 0)
    _number(d["budget"]["capacity"], "budget.capacity", 0)
    for section in ("retry", "adaptive", "observations"):
        for key, value in d[section].items():
            if key == "propagation":
                if value not in ("passthrough", "internal"):
                    raise ConfigError("retry.propagation must be passthrough or internal")
                continue
            integer = key.endswith("_ms") or key == "max_attempts"
            minimum = 1 if integer and key not in ("backoff_base_ms", "backoff_max_ms", "attempt_timeout_ms") else 0
            _number(value, f"{section}.{key}", minimum, integer=integer)
    _number(d["retry"]["backoff_multiplier"], "backoff_multiplier", 1)
    _number(d["retry"]["backoff_jitter"], "backoff_jitter", 0, 1)
    _number(d["adaptive"]["min_share"], "min_share", 0, 0.25)
    if d["adaptive"]["window_ms"] % d["observations"]["report_ms"]:
        raise ConfigError("adaptive.window_ms must be a multiple of observations.report_ms")

    supplied = d["fault_profiles"]
    _keys(supplied, PROFILE_NAMES, "fault_profiles")
    d["fault_profiles"] = {}
    for name in d["profiles"]:
        if name not in supplied:
            raise ConfigError(f"fault_profiles must give profile {name}")
        p = supplied[name]
        needed = ("rates", "rates2", "switch_at") if name == "changing" else ("rates",)
        _keys(p, needed, f"profile {name}", complete=True)
        for key in ("rates", "rates2") if name == "changing" else ("rates",):
            _keys(p[key], NODES, f"{name}.{key}", complete=True)
            for node, value in p[key].items():
                if isinstance(value, dict):
                    if set(value) != set(EDGES[node]):
                        raise ConfigError(f"{name}.{key}.{node} must give every retry edge")
                    for edge, rate in value.items():
                        _number(rate, f"{name}.{node}.{edge}", 0, 1)
                else:
                    _number(value, f"{name}.{key}.{node}", 0, 1)
        if name == "changing":
            _number(p["switch_at"], "switch_at", 0, integer=True)
        d["fault_profiles"][name] = p
    return d


def validate_inventory(inventory):
    for key in ("images", "image_ids", "container_images", "k6_image", "k6_image_id"):
        if not inventory.get(key):
            raise ConfigError(f"inventory requires {key}")
    for node, (deployment, container) in DEPLOYMENTS.items():
        pair = f"{deployment}/{container}"
        if deployment not in inventory["images"] or pair not in inventory["image_ids"]:
            raise ConfigError(f"inventory missing {node}: {pair}")
        if inventory["container_images"].get(pair) != inventory["images"][deployment]:
            raise ConfigError(f"inventory image tag disagrees for {pair}")
    if set(inventory["container_images"]) != set(inventory["image_ids"]):
        raise ConfigError("container_images and image_ids must cover the same containers")
    for pair, value in inventory["image_ids"].items():
        if not re.search(r"sha256:[a-f0-9]{64}$", value):
            raise ConfigError(f"invalid SHA-256 image ID for {pair}")
    if not re.search(r"sha256:[a-f0-9]{64}$", inventory["k6_image_id"]):
        raise ConfigError("invalid k6_image_id")
    return copy.deepcopy(inventory)


def _text(value):
    return format(value, ".15g") if isinstance(value, float) else str(value)


def _faults(node, rates):
    return ",".join(f"{edge}={_text(rates[node][edge] if isinstance(rates[node], dict) else rates[node])}"
                    for edge in EDGES[node])


def compose_run(d, inventory, block, profile, treatment):
    seed = d["block_seeds"][block - 1]
    prefix = f"{d['experiment']}-b{block:02d}"
    run_id = f"{prefix}-{profile}-{treatment}"
    policy = treatment if treatment in POLICIES else "fcfs"
    if treatment == "fault-free":
        faults = {"rates": dict.fromkeys(NODES, 0)}
    else:
        faults = d["fault_profiles"][profile]
    env = {}
    retry_keys = {"max_attempts": "RB_RETRY_MAX_ATTEMPTS", "coordinator_timeout_ms": "RB_COORDINATOR_TIMEOUT_MS"}
    retry_keys.update({key: "RB_" + key.upper() for key in d["retry"] if key not in (*retry_keys, "propagation")})
    for node in NODES:
        e = dict(NODE_DEFAULTS, RB_NODE=node, RB_RUN_ID=run_id, RB_SEED=str(seed),
                 RB_FAULT_RATES=_faults(node, faults["rates"]),
                 RB_FAULT_RATES_2=_faults(node, faults["rates2"]) if "rates2" in faults else "",
                 RB_FAULT_SWITCH_AT=str(faults["switch_at"]) if "switch_at" in faults else "")
        e.update({key: _text(d["retry"][name]) for name, key in retry_keys.items()})
        e.update({"RB_" + name.upper(): _text(value) for name, value in d["observations"].items() if name != "snapshot_ms"})
        if node == "shipping":
            e["RB_PROPAGATION"] = d["retry"]["propagation"]
        if treatment == "no-retry":
            e["RB_RETRY_MAX_ATTEMPTS"] = "1"
        env[node] = e
    budget = {"beta": 10**6, "capacity": 10**6} if treatment == "unbudgeted" else d["budget"]
    env["coordinator"] = dict(COORD_DEFAULTS, RB_RUN_ID=run_id, RB_POLICY=policy,
                              RB_BETA=_text(budget["beta"]), RB_CAPACITY=_text(budget["capacity"]),
                              RB_SNAPSHOT_MS=str(d["observations"]["snapshot_ms"]))
    env["coordinator"].update({"RB_ADAPT_" + name.upper(): _text(value) for name, value in d["adaptive"].items()})
    run = {key: copy.deepcopy(d[key]) for key in ("experiment", "label", "workflows", "target_n", "time_limit_s",
                                                "items", "restart", "frontend_cpu_limit", "load")}
    run.update(schema_version=1, run_id=run_id, block=block, block_seed=seed, profile=profile, treatment=treatment,
               policy=policy, wf_prefix=prefix, cart_seed=seed, env=env)
    run.update({key: copy.deepcopy(inventory[key]) for key in ("images", "image_ids", "container_images", "k6_image", "k6_image_id")})
    if "cpu_limit_reason" in d:
        run["cpu_limit_reason"] = d["cpu_limit_reason"]
    validate_run(run)
    return run


def validate_run(run):
    validate_inventory(run)
    for key in ("run_id", "wf_prefix"):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,159}", run.get(key, "")):
            raise ConfigError(f"unsafe or missing {key}")
    for key in ("workflows", "target_n", "time_limit_s", "items"):
        _number(run.get(key), key, 1, integer=True)
    if run["items"] > 9 or run.get("restart") not in ("all", "nodes"):
        raise ConfigError("bad items or restart setting")
    if run.get("frontend_cpu_limit") != "500m" and not run.get("cpu_limit_reason"):
        raise ConfigError("CPU limit changes require cpu_limit_reason")
    env = run.get("env", {})
    if set(env) != set(DEPLOYMENTS):
        raise ConfigError("env must specify exactly the four retry nodes and coordinator")
    for node in NODES:
        required = set(NODE_DEFAULTS) | {"RB_NODE", "RB_RUN_ID", "RB_SEED", "RB_FAULT_RATES", "RB_FAULT_RATES_2", "RB_FAULT_SWITCH_AT"}
        if node == "shipping":
            required.add("RB_PROPAGATION")
        if set(env[node]) != required:
            raise ConfigError(f"{node} env missing/unknown settings: {sorted(set(env[node]) ^ required)}")
        if env[node]["RB_NODE"] != node or env[node]["RB_SEED"] != str(run.get("block_seed", run.get("cart_seed"))):
            raise ConfigError(f"{node} node identity or paired seed differs")
        if env[node]["RB_BUDGET_MODE"] != "coordinator":
            raise ConfigError("every treatment and control must use the coordinator")
    required = set(COORD_DEFAULTS) | {"RB_RUN_ID", "RB_POLICY", "RB_BETA", "RB_CAPACITY"}
    if set(env["coordinator"]) != required:
        raise ConfigError(f"coordinator env missing/unknown settings: {sorted(set(env['coordinator']) ^ required)}")
    if any(not isinstance(v, str) for e in env.values() for v in e.values()):
        raise ConfigError("all environment values must be strings")
    if any("FAULT" in key for key in env["coordinator"]):
        raise ConfigError("the coordinator must never receive configured fault rates")
    return run


def build_plan(definition, inventory):
    normalized_definition = normalize_definition(definition)
    inventory = validate_inventory(inventory)
    runs = []
    for block in range(1, normalized_definition["blocks"] + 1):
        entries = []
        for profile in normalized_definition["profiles"]:
            for treatment in normalized_definition["treatments"] + [control for control in normalized_definition["controls"] if control != "fault-free"]:
                entries.append(compose_run(normalized_definition, inventory, block, profile, treatment))
        if "fault-free" in normalized_definition["controls"]:
            entries.append(compose_run(normalized_definition, inventory, block, "fault-free", "fault-free"))
        random.Random(normalized_definition["plan_seed"] * 1000 + block).shuffle(entries)
        for order, run in enumerate(entries, 1):
            run["order_in_block"] = order
            run["plan_index"] = len(runs) + 1
            runs.append(run)
    return {"schema_version": 1, "experiment": normalized_definition["experiment"], "plan_seed": normalized_definition["plan_seed"],
            "max_attempts": normalized_definition["max_attempts"], "definition": normalized_definition, "inventory": inventory, "runs": runs}
