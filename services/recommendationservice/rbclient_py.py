# Global Retry Budget Benchmark
# File: rbclient_py.py
# Description: Is the Python retry library of the recommendation service, the
# same specification as services/rbclient.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import collections
import contextvars
import hashlib
import http.client
import json
import os
import re
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timezone

import grpc

FAULT_HEADER = "x-envoy-fault-abort-grpc-request"
FAULT_STATUS = "14"

H_WORKFLOW = "x-workflow-id"
H_NODE = "x-rb-node"
H_EDGE = "x-rb-edge"
H_CALL = "x-rb-call"
H_ATTEMPT = "x-rb-attempt"
H_SCOPE = "x-rb-scope"
H_PURPOSE = "x-rb-purpose"

PURPOSE_CRITICAL = "critical"
PURPOSE_RECOMMENDATIONS = "recommendations"

BUDGET_COORDINATOR = "coordinator"
BUDGET_UNLIMITED_LOCAL = "unlimited-local"


ERROR_TIMEOUT = "timeout"
ERROR_CONNECTION = "connection"
ERROR_HTTP = "http"
ERROR_DECODE = "decode"

SCOPE_SEP = ">"


_CODE_NAMES = {
    "OK": "OK", "CANCELLED": "Canceled", "UNKNOWN": "Unknown", "INVALID_ARGUMENT": "InvalidArgument",
    "DEADLINE_EXCEEDED": "DeadlineExceeded", "NOT_FOUND": "NotFound", "ALREADY_EXISTS": "AlreadyExists",
    "PERMISSION_DENIED": "PermissionDenied", "RESOURCE_EXHAUSTED": "ResourceExhausted",
    "FAILED_PRECONDITION": "FailedPrecondition", "ABORTED": "Aborted", "OUT_OF_RANGE": "OutOfRange",
    "UNIMPLEMENTED": "Unimplemented", "INTERNAL": "Internal", "UNAVAILABLE": "Unavailable",
    "DATA_LOSS": "DataLoss", "UNAUTHENTICATED": "Unauthenticated",
}


def code_name(code):
    return _CODE_NAMES.get(code.name, code.name)


def uniform(key):
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") / 2**64


def build_hash_key(kind, seed, workflow, scope, edge, call, attempt):
    if scope == "":
        return f"{kind}|{seed}|{workflow}|{edge}|{call}|{attempt}"
    return f"{kind}|{seed}|{workflow}|{scope}|{edge}|{call}|{attempt}"


def fault_key(seed, workflow, scope, edge, call, attempt):
    return build_hash_key("fault", seed, workflow, scope, edge, call, attempt)


def inject_fault(seed, workflow, scope, edge, call, attempt, p):
    if p <= 0:
        return False
    return uniform(fault_key(seed, workflow, scope, edge, call, attempt)) < p


def workflow_index(workflow):
    m = re.search(r"-(\d+)$", workflow or "")
    return int(m.group(1)) if m else -1


def edge_from_method(method):
    method = method.lstrip("/")
    if "/" not in method:
        return method
    svc, m = method.split("/", 1)
    svc = svc.rsplit(".", 1)[-1]
    if svc.endswith("Service"):
        svc = svc[: -len("Service")]
    return svc.lower() + "." + m


class ConfigError(Exception):
    pass


class Config:
    def __init__(self, node, retry_edges, getenv=os.environ.get):
        def get(k, default=""):
            v = getenv(k)
            return default if v in (None, "") else v

        def millis(k, default):
            try:
                n = int(get(k, default))
            except ValueError:
                raise ConfigError(f"{k} must be an integer >= 0")
            if n < 0:
                raise ConfigError(f"{k} must be an integer >= 0")
            return n

        self.node = node
        self.run_id = get("RB_RUN_ID", "unset")
        self.retry_edges = frozenset(retry_edges)
        if get("RB_NODE") not in ("", node):
            raise ConfigError(f"RB_NODE={get('RB_NODE')!r} but this service is {node!r}")
        try:
            self.seed = int(get("RB_SEED", "0"))
            if self.seed < 0:
                raise ValueError
        except ValueError:
            raise ConfigError("RB_SEED must be an unsigned integer")
        try:
            self.max_attempts = int(get("RB_RETRY_MAX_ATTEMPTS", "1"))
        except ValueError:
            raise ConfigError("RB_RETRY_MAX_ATTEMPTS must be an integer >= 1")
        if self.max_attempts < 1:
            raise ConfigError("RB_RETRY_MAX_ATTEMPTS must be an integer >= 1")
        self.backoff_base_ms = millis("RB_BACKOFF_BASE_MS", "25")
        self.backoff_max_ms = millis("RB_BACKOFF_MAX_MS", "1000")
        self.attempt_timeout_ms = millis("RB_ATTEMPT_TIMEOUT_MS", "0")
        self.coordinator_timeout_ms = millis("RB_COORDINATOR_TIMEOUT_MS", "50")
        try:
            self.backoff_multiplier = float(get("RB_BACKOFF_MULTIPLIER", "2"))
        except ValueError:
            raise ConfigError("RB_BACKOFF_MULTIPLIER must be a number >= 1")
        if self.backoff_multiplier < 1:
            raise ConfigError("RB_BACKOFF_MULTIPLIER must be a number >= 1")
        try:
            self.backoff_jitter = float(get("RB_BACKOFF_JITTER", "0"))
        except ValueError:
            raise ConfigError("RB_BACKOFF_JITTER must be in [0, 1]")
        if not 0 <= self.backoff_jitter <= 1:
            raise ConfigError("RB_BACKOFF_JITTER must be in [0, 1]")

        def rates(key):
            out = {}
            for pair in get(key).split(","):
                pair = pair.strip()
                if not pair:
                    continue
                if "=" not in pair:
                    raise ConfigError(f"{key}: {pair!r} is not edge=rate")
                edge, val = pair.split("=", 1)
                if edge not in self.retry_edges:
                    raise ConfigError(f"{key}: {edge!r} is not a retry-eligible edge of {node} "
                                      f"(allowed: {', '.join(sorted(self.retry_edges))})")
                try:
                    p = float(val)
                except ValueError:
                    raise ConfigError(f"{key}: rate for {edge} must be in [0, 1]")
                if not 0 <= p <= 1:
                    raise ConfigError(f"{key}: rate for {edge} must be in [0, 1]")
                out[edge] = p
            return out

        self.fault_rates = rates("RB_FAULT_RATES")
        self.fault_rates2 = rates("RB_FAULT_RATES_2")
        self.fault_switch_at = -1
        if get("RB_FAULT_SWITCH_AT"):
            try:
                self.fault_switch_at = int(get("RB_FAULT_SWITCH_AT"))
            except ValueError:
                raise ConfigError("RB_FAULT_SWITCH_AT must be an integer >= 0")
            if self.fault_switch_at < 0:
                raise ConfigError("RB_FAULT_SWITCH_AT must be an integer >= 0")
        if bool(self.fault_rates2) != (self.fault_switch_at >= 0):
            raise ConfigError("RB_FAULT_RATES_2 and RB_FAULT_SWITCH_AT must be set together")
        self.report_interval_ms = millis("RB_REPORT_MS", "1000")
        self.report_timeout_ms = millis("RB_REPORT_TIMEOUT_MS", "1000")
        self.mark_interval_ms = millis("RB_MARK_MS", "1000")

        self.budget_mode = get("RB_BUDGET_MODE", BUDGET_COORDINATOR)
        self.coordinator_url = ""
        if self.budget_mode == BUDGET_COORDINATOR:
            self.coordinator_url = get("RB_COORDINATOR_URL")
            if not self.coordinator_url and self.max_attempts > 1:
                raise ConfigError("RB_COORDINATOR_URL is required when retries are enabled")
        elif self.budget_mode != BUDGET_UNLIMITED_LOCAL:
            raise ConfigError(f"RB_BUDGET_MODE must be {BUDGET_COORDINATOR!r} or {BUDGET_UNLIMITED_LOCAL!r}")

    def fault_rate(self, workflow, edge):
        if self.fault_switch_at >= 0 and workflow_index(workflow) >= self.fault_switch_at:
            return self.fault_rates2.get(edge, 0.0)
        return self.fault_rates.get(edge, 0.0)

    def backoff_ns(self, workflow, scope, edge, call, attempt):
        d = float(self.backoff_base_ms * 1_000_000)
        for _ in range(2, attempt):
            d *= self.backoff_multiplier
        if d > float(self.backoff_max_ms * 1_000_000):
            d = float(self.backoff_max_ms * 1_000_000)
        if self.backoff_jitter > 0:
            d *= 1 - self.backoff_jitter * uniform(build_hash_key("jitter", self.seed, workflow, scope, edge, call, attempt))
        return int(d)

    def describe(self):
        return {k: (sorted(v) if isinstance(v, frozenset) else v) for k, v in vars(self).items()}


class _Workflow:
    def __init__(self, wf_id, scope, purpose):
        self.id, self.scope, self.purpose = wf_id, scope, purpose
        self._lock = threading.Lock()
        self._counters = collections.Counter()

    def next_call(self, edge):
        with self._lock:
            self._counters[edge] += 1
            return self._counters[edge]


_WORKFLOW = contextvars.ContextVar("rb_workflow", default=None)


def enter_workflow(wf_id, scope, purpose=PURPOSE_CRITICAL):
    return _WORKFLOW.set(_Workflow(wf_id, scope, purpose))


def exit_workflow(token):
    _WORKFLOW.reset(token)


def incoming_workflow(metadata, fallback_wf="none", fallback_purpose=PURPOSE_CRITICAL):
    md = {}
    for k, v in metadata or ():
        md.setdefault(k, v)
    workflow_id = md.get(H_WORKFLOW) or fallback_wf
    scope = ""
    if md.get(H_NODE):
        own = "/".join([md.get(H_NODE, ""), md.get(H_EDGE, ""), md.get(H_CALL, ""), md.get(H_ATTEMPT, "")])
        parent = md.get(H_SCOPE, "")
        scope = parent + SCOPE_SEP + own if parent else own
    purpose = md.get(H_PURPOSE) or fallback_purpose
    return workflow_id, scope, purpose


class UnlimitedLocal:
    def acquire(self, req):
        return {"granted": True, "bucket": "unlimited-local", "tokens_left": -1}


class CoordinatorBudget:
    def __init__(self, url, timeout_ms):
        u = urllib.parse.urlparse(url)
        self.host, self.port = u.hostname, u.port or 80
        self.path = (u.path.rstrip("/") or "") + "/acquire"
        self.timeout = timeout_ms / 1000
        self._local = threading.local()

    def get_connection(self):
        connection = getattr(self._local, "conn", None)
        if connection is None:
            connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            self._local.conn = connection
        return connection

    def acquire(self, req):
        try:
            c = self.get_connection()
            c.request("POST", self.path, body=json.dumps(req), headers={"Content-Type": "application/json"})
            response = c.getresponse()
            response_body = response.read()
            if response.status != 200:
                return {"granted": False, "error": f"coordinator returned HTTP {response.status}", "error_kind": ERROR_HTTP}
            try:
                return json.loads(response_body)
            except ValueError as e:
                return {"granted": False, "error": f"decode: {e}", "error_kind": ERROR_DECODE}
        except Exception as e:
            c = getattr(self._local, "conn", None)
            if c is not None:
                c.close()
            self._local.conn = None
            kind = ERROR_TIMEOUT if isinstance(e, TimeoutError) else ERROR_CONNECTION
            return {"granted": False, "error": f"{type(e).__name__}: {e}", "error_kind": kind}


class Reporter:
    def __init__(self, cfg, log):
        self.cfg, self.log = cfg, log
        u = urllib.parse.urlparse(cfg.coordinator_url)
        self.host, self.port = u.hostname, u.port or 80
        self.path = (u.path.rstrip("/") or "") + "/report"
        self._lock = threading.Lock()
        self._counts = {}
        self._seq = 0

    def observe(self, edge, failed):
        with self._lock:
            c = self._counts.setdefault(edge, {"edge": edge, "attempts": 0, "failures": 0})
            c["attempts"] += 1
            if failed:
                c["failures"] += 1

    def take(self):
        with self._lock:
            if not self._counts:
                return 0, None
            self._seq += 1
            edges = [dict(self._counts[e]) for e in sorted(self._counts)]
            self._counts = {}
            return self._seq, edges

    def flush(self):
        sequence_number, edges = self.take()
        if edges is None:
            return
        sent_at = format_current_timestamp()
        report_record = {"rb": "report_sent", "ts": sent_at, "run": self.cfg.run_id, "node": self.cfg.node, "seq": sequence_number,
               "edges": edges, "ok": False}
        body = json.dumps({"node": self.cfg.node, "run": self.cfg.run_id, "seq": sequence_number, "sent_at": sent_at, "edges": edges})
        try:
            c = http.client.HTTPConnection(self.host, self.port, timeout=self.cfg.report_timeout_ms / 1000)
            try:
                c.request("POST", self.path, body=body, headers={"Content-Type": "application/json"})
                response = c.getresponse()
                response.read()
                if response.status != 200:
                    raise RuntimeError(f"coordinator returned HTTP {response.status}")
                report_record["ok"] = True
            finally:
                c.close()
        except Exception as e:
            report_record["error"] = f"{type(e).__name__}: {e}"
        if self.log is not None:
            self.log.write(report_record)

    def start(self):
        def loop():
            while True:
                time.sleep(self.cfg.report_interval_ms / 1000)
                self.flush()
        threading.Thread(target=loop, daemon=True, name="rb-reporter").start()


def make_budget(cfg):
    if cfg.budget_mode == BUDGET_COORDINATOR:
        return CoordinatorBudget(cfg.coordinator_url, cfg.coordinator_timeout_ms)
    return UnlimitedLocal()


def format_current_timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


class Logger:
    def __init__(self, out=None):
        self.out = out or sys.stdout
        self._lock = threading.Lock()
        self._seq = 0

    def write(self, record):
        with self._lock:
            self._seq += 1
            line = json.dumps({"lseq": self._seq, **record}, separators=(",", ":"))
            self.out.write(line + "\n")
            self.out.flush()

    def start_marks(self, cfg, every_ms):
        if every_ms <= 0:
            return

        def loop():
            while True:
                time.sleep(every_ms / 1000)
                self.write({"rb": "mark", "ts": format_current_timestamp(), "run": cfg.run_id, "node": cfg.node})
        threading.Thread(target=loop, daemon=True, name="rb-marks").start()


class _CallDetails(collections.namedtuple("_CallDetails", ("method", "timeout", "metadata", "credentials",
                                                           "wait_for_ready", "compression")),
                   grpc.ClientCallDetails):
    pass


class ClientInterceptor(grpc.UnaryUnaryClientInterceptor):
    def __init__(self, cfg, budget, log, reporter=None):
        self.cfg, self.budget, self.log, self.reporter = cfg, budget, log, reporter

    def intercept_unary_unary(self, continuation, details, request):
        configuration = self.cfg
        edge = edge_from_method(details.method)
        eligible = edge in configuration.retry_edges
        w = _WORKFLOW.get()
        if w is not None:
            workflow_id, scope, purpose, call = w.id, w.scope, w.purpose, w.next_call(edge)
        else:
            workflow_id, scope, purpose, call = "none", "", PURPOSE_CRITICAL, 0
        max_attempts = configuration.max_attempts if eligible else 1

        attempt = 1
        while True:
            inject = eligible and workflow_id != "none" and inject_fault(configuration.seed, workflow_id, scope, edge, call, attempt,
                                                               configuration.fault_rate(workflow_id, edge))
            md = list(details.metadata or [])
            md += [(H_WORKFLOW, workflow_id), (H_NODE, configuration.node), (H_EDGE, edge), (H_CALL, str(call)),
                   (H_ATTEMPT, str(attempt)), (H_PURPOSE, purpose)]
            if scope:
                md.append((H_SCOPE, scope))
            if inject:
                md.append((FAULT_HEADER, FAULT_STATUS))
            timeout = details.timeout
            if configuration.attempt_timeout_ms > 0:
                t = configuration.attempt_timeout_ms / 1000
                timeout = t if timeout is None else min(timeout, t)
            new = _CallDetails(details.method, timeout, md, details.credentials,
                               getattr(details, "wait_for_ready", None), getattr(details, "compression", None))
            start = time.monotonic()
            outcome = continuation(new, request)
            code = outcome.code()
            if self.reporter is not None and eligible and attempt == 1:
                self.reporter.observe(edge, code != grpc.StatusCode.OK)
            rec = {"rb": "attempt", "ts": format_current_timestamp(), "run": configuration.run_id, "node": configuration.node, "wf": workflow_id,
                   "scope": scope, "purpose": purpose, "edge": edge, "call": call, "attempt": attempt,
                   "eligible": eligible, "fault_injected": inject, "code": code_name(code),
                   "latency_ms": round((time.monotonic() - start) * 1000, 3)}

            if code == grpc.StatusCode.OK or not eligible or code != grpc.StatusCode.UNAVAILABLE:
                rec["decision"] = "final"
                self.log.write(rec)
                return outcome
            if attempt >= max_attempts:
                rec["decision"] = "max_attempts"
                self.log.write(rec)
                return outcome

            a0 = time.monotonic()
            res = self.budget.acquire({"node": configuration.node, "edge": edge, "workflow": workflow_id, "scope": scope,
                                       "purpose": purpose, "call": call, "attempt": attempt + 1})
            rec["acquire_ms"] = round((time.monotonic() - a0) * 1000, 3)
            rec["bucket"] = res.get("bucket", "")
            rec["tokens_left"] = res.get("tokens_left", 0)
            if res.get("error"):
                rec["budget_error"] = res["error"]
                if res.get("error_kind"):
                    rec["budget_error_kind"] = res["error_kind"]
                rec["decision"] = "budget_error"
            elif not res.get("granted"):
                rec["decision"] = "denied"
            else:
                rec["decision"] = "granted"
            if rec["decision"] != "granted":
                self.log.write(rec)
                return outcome

            wait_ns = configuration.backoff_ns(workflow_id, scope, edge, call, attempt + 1)
            rec["backoff_ms"] = wait_ns / 1e6
            time.sleep(wait_ns / 1e9)
            self.log.write(rec)
            attempt += 1


def make_node_interceptor(cfg, log):
    if log is not None:
        log.start_marks(cfg, cfg.mark_interval_ms)
    budget = make_budget(cfg)
    reporter = None
    if cfg.budget_mode == BUDGET_COORDINATOR and cfg.coordinator_url and cfg.report_interval_ms > 0:
        reporter = Reporter(cfg, log)
        reporter.start()
    return ClientInterceptor(cfg, budget, log, reporter)
