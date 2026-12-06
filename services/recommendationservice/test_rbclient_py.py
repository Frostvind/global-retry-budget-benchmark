# Global Retry Budget Benchmark
# File: test_rbclient_py.py
# Description: Tests the Python retry library and its conformance with the Go
# library.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import hashlib
import http.server
import io
import json
import os
import threading
import time
import unittest
from unittest import mock

import grpc

import rbclient_py as rb

VECTORS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "rbclient", "testdata", "vectors.json")


def env(**kw):
    return lambda k: kw.get(k)


class TestSharedVectors(unittest.TestCase):


    @classmethod
    def setUpClass(cls):
        with open(VECTORS) as f:
            cls.v = json.load(f)

    def test_keys_uniform_inject(self):
        for k in self.v["keys"]:
            self.assertEqual(rb.fault_key(k["seed"], k["wf"], k["scope"], k["edge"], k["call"], k["attempt"]), k["key"])
            self.assertEqual(rb.uniform(k["key"]), k["uniform"])
            self.assertEqual(rb.inject_fault(k["seed"], k["wf"], k["scope"], k["edge"], k["call"], k["attempt"], k["p"]), k["inject"])

    def test_backoffs(self):
        for b in self.v["backoffs"]:
            configuration = rb.Config("recommendation", [], env(RB_BACKOFF_BASE_MS=str(b["base_ms"]), RB_BACKOFF_MULTIPLIER=str(b["multiplier"]),
                                                      RB_BACKOFF_MAX_MS=str(b["max_ms"]), RB_BACKOFF_JITTER=str(b["jitter"]),
                                                      RB_SEED=str(b["seed"])))
            self.assertEqual(configuration.backoff_ns(b["wf"], b["scope"], b["edge"], b["call"], b["attempt"]), b["backoff_ns"], b)

    def test_conformance_digest_10000_attempts(self):
        scopes = ["", "step:review", "step:order>frontend/checkout.PlaceOrder/1/1",
                  "step:review>frontend/recommendation.ListRecommendations/1/2"]
        edges = ["cart.GetCart", "productcatalog.GetProduct", "currency.Convert", "shipping.GetQuote",
                 "currency.GetSupportedCurrencies", "productcatalog.ListProducts"]
        lines = []
        for i in range(self.v["conformance_n"]):
            seed = i % 7 + 1
            workflow_id, scope, edge = f"wf-{i % 97}", scopes[i % 4], edges[i % 6]
            call, attempt, p = 1 + i % 5, 1 + i % 3, (i % 11) / 10
            configuration = rb.Config("recommendation", [], env(RB_BACKOFF_BASE_MS="25", RB_BACKOFF_MULTIPLIER="1.5",
                                                      RB_BACKOFF_MAX_MS="1000", RB_BACKOFF_JITTER="0.5", RB_SEED=str(seed)))
            inj = 1 if rb.inject_fault(seed, workflow_id, scope, edge, call, attempt, p) else 0
            lines.append(f"{i},{inj},{configuration.backoff_ns(workflow_id, scope, edge, call, attempt + 1)}")
        self.assertEqual(hashlib.sha256("\n".join(lines).encode()).hexdigest(), self.v["conformance_digest"])


class TestConfig(unittest.TestCase):
    edges = ["productcatalog.ListProducts"]

    def test_defaults(self):
        c = rb.Config("recommendation", self.edges, env())
        self.assertEqual((c.max_attempts, c.seed, c.budget_mode, c.fault_rates), (1, 0, "coordinator", {}))

    def test_rejects_fault_rates_outside_allowlist(self):
        for bad in ["productcatalog.GetProduct=0.5", "cart.GetCart=1", "checkout.PlaceOrder=1"]:
            with self.assertRaises(rb.ConfigError):
                rb.Config("recommendation", self.edges, env(RB_FAULT_RATES=bad))

    def test_rejects_invalid_values(self):
        bad = [dict(RB_NODE="frontend"), dict(RB_RETRY_MAX_ATTEMPTS="0"), dict(RB_FAULT_RATES="productcatalog.ListProducts=1.5"),
               dict(RB_BACKOFF_MULTIPLIER="0.5"), dict(RB_BACKOFF_JITTER="2"), dict(RB_BUDGET_MODE="magic"),
               dict(RB_RETRY_MAX_ATTEMPTS="3")]
        for b in bad:
            with self.assertRaises(rb.ConfigError, msg=b):
                rb.Config("recommendation", self.edges, env(**b))

    def test_accepts_allowlisted_rate(self):
        c = rb.Config("recommendation", self.edges, env(RB_FAULT_RATES="productcatalog.ListProducts=0.25"))
        self.assertEqual(c.fault_rates, {"productcatalog.ListProducts": 0.25})

    def test_report_defaults(self):
        c = rb.Config("recommendation", self.edges, env())
        self.assertEqual((c.report_interval_ms, c.report_timeout_ms, c.fault_switch_at), (1000, 1000, -1))
        self.assertEqual(rb.Config("recommendation", self.edges, env(RB_REPORT_MS="0")).report_interval_ms, 0)

    def test_fault_phase_switch_by_workflow_number(self):
        c = rb.Config("recommendation", self.edges, env(RB_FAULT_RATES="productcatalog.ListProducts=0",
                                                        RB_FAULT_RATES_2="productcatalog.ListProducts=1", RB_FAULT_SWITCH_AT="5"))
        e = "productcatalog.ListProducts"
        self.assertEqual([c.fault_rate(w, e) for w in ["p5-0004", "p5-0005", "p5-0120", "none", "w"]], [0, 1, 1, 0, 0])

    def test_fault_phase_config_validation(self):
        bad = [dict(RB_FAULT_RATES_2="productcatalog.ListProducts=1"), dict(RB_FAULT_SWITCH_AT="3"),
               dict(RB_FAULT_RATES_2="cart.GetCart=1", RB_FAULT_SWITCH_AT="1"),
               dict(RB_FAULT_RATES_2="productcatalog.ListProducts=1", RB_FAULT_SWITCH_AT="-1"),
               dict(RB_FAULT_RATES_2="productcatalog.ListProducts=1", RB_FAULT_SWITCH_AT="x")]
        for b in bad:
            with self.assertRaises(rb.ConfigError, msg=b):
                rb.Config("recommendation", self.edges, env(**b))


class TestHelpers(unittest.TestCase):
    def test_workflow_index_matches_go(self):
        cases = {"p5h-0123": 123, "p1a-0000": 0, "wf": -1, "a-b": -1, "x-": -1, "none": -1}
        self.assertEqual({w: rb.workflow_index(w) for w in cases}, cases)

    def test_edge_from_method(self):
        self.assertEqual(rb.edge_from_method("/hipstershop.ProductCatalogService/ListProducts"), "productcatalog.ListProducts")
        self.assertEqual(rb.edge_from_method("/hipstershop.CartService/GetCart"), "cart.GetCart")

    def test_code_names_match_go(self):
        self.assertEqual(rb.code_name(grpc.StatusCode.UNAVAILABLE), "Unavailable")
        self.assertEqual(rb.code_name(grpc.StatusCode.OK), "OK")
        self.assertEqual(rb.code_name(grpc.StatusCode.DEADLINE_EXCEEDED), "DeadlineExceeded")

    def test_incoming_workflow(self):
        self.assertEqual(rb.incoming_workflow([], "fb"), ("fb", "", "critical"))
        md = [(rb.H_WORKFLOW, "w"), (rb.H_NODE, "frontend"), (rb.H_EDGE, "recommendation.ListRecommendations"),
              (rb.H_CALL, "1"), (rb.H_ATTEMPT, "2"), (rb.H_SCOPE, "step:review"), (rb.H_PURPOSE, "recommendations")]
        self.assertEqual(rb.incoming_workflow(md, "fb"),
                         ("w", "step:review>frontend/recommendation.ListRecommendations/1/2", "recommendations"))
        root = [(rb.H_WORKFLOW, "w"), (rb.H_NODE, "frontend"), (rb.H_EDGE, "checkout.PlaceOrder"), (rb.H_CALL, "1"), (rb.H_ATTEMPT, "1")]
        self.assertEqual(rb.incoming_workflow(root)[1], "frontend/checkout.PlaceOrder/1/1")


class _Outcome:
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code


class _Details:
    def __init__(self, method):
        self.method, self.timeout, self.metadata, self.credentials = method, None, None, None
        self.wait_for_ready, self.compression = None, None


class _Budget:
    def __init__(self, granted=True, error=None, kind=None):
        self.granted, self.error, self.kind, self.calls = granted, error, kind, []

    def acquire(self, req):
        self.calls.append(req)
        r = {"granted": self.granted, "bucket": "global", "tokens_left": 1}
        if self.error:
            r = {"granted": False, "error": self.error}
            if self.kind:
                r["error_kind"] = self.kind
        return r


class TestInterceptor(unittest.TestCase):
    def setUp(self):
        self.seen = []
        self.next_code = grpc.StatusCode.OK

    def cont(self, details, request):
        md = dict(details.metadata)
        self.seen.append(md)
        if rb.FAULT_HEADER in md:
            return _Outcome(grpc.StatusCode.UNAVAILABLE)
        return _Outcome(self.next_code)

    def run_call(self, cfg_env, budget, method="/hipstershop.ProductCatalogService/ListProducts",
                 wf="w", scope="step:review>frontend/recommendation.ListRecommendations/1/1", purpose="recommendations",
                 reporter=None):
        configuration = rb.Config("recommendation", ["productcatalog.ListProducts"], env(**cfg_env))
        out = io.StringIO()
        ic = rb.ClientInterceptor(configuration, budget, rb.Logger(out), reporter)
        token = rb.enter_workflow(wf, scope, purpose) if wf else None
        try:
            with mock.patch.object(rb.time, "sleep") as sleep:
                outcome = ic.intercept_unary_unary(self.cont, _Details(method), object())
        finally:
            if token is not None:
                rb.exit_workflow(token)
        parsed_records = [json.loads(l) for l in out.getvalue().splitlines()]
        return outcome, parsed_records, sleep

    def test_metadata_on_every_attempt(self):
        _, parsed_records, _ = self.run_call(dict(RB_RUN_ID="r"), _Budget())
        md = self.seen[0]
        self.assertEqual((md[rb.H_WORKFLOW], md[rb.H_NODE], md[rb.H_EDGE], md[rb.H_CALL], md[rb.H_ATTEMPT], md[rb.H_PURPOSE]),
                         ("w", "recommendation", "productcatalog.ListProducts", "1", "1", "recommendations"))
        self.assertEqual(md[rb.H_SCOPE], "step:review>frontend/recommendation.ListRecommendations/1/1")
        self.assertNotIn(rb.FAULT_HEADER, md)
        self.assertEqual(parsed_records[0]["decision"], "final")
        self.assertEqual(parsed_records[0]["code"], "OK")

    def test_full_fault_no_retries(self):
        outcome, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1"), _Budget())
        self.assertEqual(outcome.code(), grpc.StatusCode.UNAVAILABLE)
        self.assertEqual(len(self.seen), 1)
        self.assertTrue(parsed_records[0]["fault_injected"])
        self.assertEqual(parsed_records[0]["decision"], "max_attempts")

    def test_retry_granted_until_max_attempts_with_backoff(self):
        b = _Budget(granted=True)
        _, parsed_records, sleep = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3",
                                            RB_COORDINATOR_URL="http://x", RB_BACKOFF_BASE_MS="10"), b)
        self.assertEqual([m[rb.H_ATTEMPT] for m in self.seen], ["1", "2", "3"])
        self.assertEqual([c["attempt"] for c in b.calls], [2, 3])
        self.assertEqual({(c["scope"], c["purpose"], c["call"]) for c in b.calls},
                         {("step:review>frontend/recommendation.ListRecommendations/1/1", "recommendations", 1)})
        self.assertEqual([r["decision"] for r in parsed_records], ["granted", "granted", "max_attempts"])
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [0.01, 0.02])

    def test_denied_stops(self):
        b = _Budget(granted=False)
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3",
                                        RB_COORDINATOR_URL="http://x"), b)
        self.assertEqual((len(self.seen), len(b.calls), parsed_records[0]["decision"]), (1, 1, "denied"))

    def test_budget_error_fails_closed(self):
        b = _Budget(error="timeout")
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3",
                                        RB_COORDINATOR_URL="http://x"), b)
        self.assertEqual((len(self.seen), parsed_records[0]["decision"]), (1, "budget_error"))

    def test_budget_error_kind_recorded_separately_from_denial(self):
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3",
                                        RB_COORDINATOR_URL="http://x"), _Budget(error="slow", kind=rb.ERROR_TIMEOUT))
        self.assertEqual((parsed_records[0]["decision"], parsed_records[0]["budget_error_kind"]), ("budget_error", "timeout"))
        self.seen = []
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3",
                                        RB_COORDINATOR_URL="http://x"), _Budget(granted=False))
        self.assertEqual(parsed_records[0]["decision"], "denied")
        self.assertNotIn("budget_error_kind", parsed_records[0])

    def test_fault_phase_applies_in_interceptor(self):
        e = dict(RB_FAULT_RATES="productcatalog.ListProducts=0", RB_FAULT_RATES_2="productcatalog.ListProducts=1",
                 RB_FAULT_SWITCH_AT="120")
        for workflow_id, want in [("p5h-0119", False), ("p5h-0120", True)]:
            self.seen = []
            _, parsed_records, _ = self.run_call(e, _Budget(), wf=workflow_id)
            self.assertEqual((rb.FAULT_HEADER in self.seen[0], parsed_records[0]["fault_injected"]), (want, want), workflow_id)

    def test_reporter_counts_first_attempts_only(self):
        configuration = rb.Config("recommendation", ["productcatalog.ListProducts"], env(RB_COORDINATOR_URL="http://x"))
        rep = rb.Reporter(configuration, None)
        retrying = dict(RB_FAULT_RATES="productcatalog.ListProducts=1", RB_RETRY_MAX_ATTEMPTS="3", RB_COORDINATOR_URL="http://x")
        self.run_call(retrying, _Budget(), reporter=rep)
        self.run_call(dict(), _Budget(), reporter=rep)
        self.next_code = grpc.StatusCode.INTERNAL
        self.run_call(dict(), _Budget(), reporter=rep)
        self.run_call(dict(), _Budget(), method="/hipstershop.ProductCatalogService/GetProduct", reporter=rep)
        self.assertEqual(rep.take(), (1, [{"edge": "productcatalog.ListProducts", "attempts": 3, "failures": 2}]))
        self.assertEqual(rep.take(), (0, None))

    def test_only_unavailable_retried(self):
        for code in [grpc.StatusCode.INTERNAL, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNKNOWN]:
            self.seen, self.next_code = [], code
            b = _Budget()
            self.run_call(dict(RB_RETRY_MAX_ATTEMPTS="3", RB_COORDINATOR_URL="http://x"), b)
            self.assertEqual((len(self.seen), len(b.calls)), (1, 0), code)

    def test_non_eligible_edge_never_retried_or_faulted(self):
        self.next_code = grpc.StatusCode.UNAVAILABLE
        b = _Budget()
        self.run_call(dict(RB_RETRY_MAX_ATTEMPTS="5", RB_COORDINATOR_URL="http://x"), b,
                      method="/hipstershop.ProductCatalogService/GetProduct")
        self.assertEqual((len(self.seen), len(b.calls)), (1, 0))
        self.assertNotIn(rb.FAULT_HEADER, self.seen[0])

    def test_no_workflow_no_fault(self):
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=1"), _Budget(), wf=None)
        self.assertNotIn(rb.FAULT_HEADER, self.seen[0])
        self.assertEqual(parsed_records[0]["wf"], "none")

    def test_decision_uses_scope(self):
        _, parsed_records, _ = self.run_call(dict(RB_FAULT_RATES="productcatalog.ListProducts=0.5", RB_SEED="9"), _Budget())
        want = rb.inject_fault(9, "w", "step:review>frontend/recommendation.ListRecommendations/1/1",
                               "productcatalog.ListProducts", 1, 1, 0.5)
        self.assertEqual(parsed_records[0]["fault_injected"], want)

    def test_call_numbering_per_workflow(self):
        configuration = rb.Config("recommendation", ["productcatalog.ListProducts"], env())
        ic = rb.ClientInterceptor(configuration, _Budget(), rb.Logger(io.StringIO()))
        token = rb.enter_workflow("w", "s")
        try:
            for _ in range(3):
                ic.intercept_unary_unary(self.cont, _Details("/hipstershop.ProductCatalogService/ListProducts"), object())
        finally:
            rb.exit_workflow(token)
        self.assertEqual([m[rb.H_CALL] for m in self.seen], ["1", "2", "3"])


class _Handler(http.server.BaseHTTPRequestHandler):
    reply = {"granted": True, "bucket": "global", "tokens_left": 4}
    status = 200
    delay = 0.0
    raw = None
    received = []

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        _Handler.received.append((self.path, body))
        time.sleep(_Handler.delay)
        data = _Handler.raw if _Handler.raw is not None else json.dumps(_Handler.reply).encode()
        try:
            self.send_response(_Handler.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *a):
        pass


class TestCoordinatorBudget(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.srv.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def setUp(self):
        _Handler.reply, _Handler.status, _Handler.delay, _Handler.received = {"granted": True, "bucket": "global", "tokens_left": 4}, 200, 0.0, []
        _Handler.raw = None

    def test_grant_and_request_body(self):
        b = rb.CoordinatorBudget(self.url, 500)
        req = {"node": "recommendation", "edge": "productcatalog.ListProducts", "workflow": "w", "scope": "s",
               "purpose": "recommendations", "call": 1, "attempt": 2}
        self.assertTrue(b.acquire(req)["granted"])
        self.assertTrue(b.acquire(req)["granted"])
        self.assertEqual(_Handler.received[0], ("/acquire", req))

    def test_deny(self):
        _Handler.reply = {"granted": False, "bucket": "global", "tokens_left": 0.3}
        self.assertFalse(rb.CoordinatorBudget(self.url, 500).acquire({})["granted"])

    def test_http_error_fails_closed(self):
        _Handler.status = 500
        r = rb.CoordinatorBudget(self.url, 500).acquire({})
        self.assertFalse(r["granted"])
        self.assertIn("500", r["error"])

    def test_timeout_fails_closed(self):
        _Handler.delay = 0.3
        r = rb.CoordinatorBudget(self.url, 50).acquire({})
        self.assertFalse(r["granted"])
        self.assertIn("error", r)

    def test_unreachable_fails_closed(self):
        r = rb.CoordinatorBudget("http://127.0.0.1:1", 50).acquire({})
        self.assertFalse(r["granted"])
        self.assertIn("error", r)

    def test_error_kinds_match_go(self):
        self.assertEqual(rb.CoordinatorBudget("http://127.0.0.1:1", 50).acquire({})["error_kind"], rb.ERROR_CONNECTION)
        _Handler.delay = 0.3
        self.assertEqual(rb.CoordinatorBudget(self.url, 50).acquire({})["error_kind"], rb.ERROR_TIMEOUT)
        _Handler.delay, _Handler.status = 0.0, 500
        self.assertEqual(rb.CoordinatorBudget(self.url, 500).acquire({})["error_kind"], rb.ERROR_HTTP)
        _Handler.status, _Handler.raw = 200, b"not json"
        self.assertEqual(rb.CoordinatorBudget(self.url, 500).acquire({})["error_kind"], rb.ERROR_DECODE)
        _Handler.raw, _Handler.reply = None, {"granted": False, "bucket": "global", "tokens_left": 0.2}
        r = rb.CoordinatorBudget(self.url, 500).acquire({})
        self.assertEqual((r["granted"], "error" in r, "error_kind" in r), (False, False, False))

    def test_reporter_sends_and_logs_reports(self):
        configuration = rb.Config("recommendation", ["productcatalog.ListProducts"], env(RB_COORDINATOR_URL=self.url, RB_RUN_ID="r"))
        out = io.StringIO()
        rep = rb.Reporter(configuration, rb.Logger(out))
        rep.flush()
        rep.observe("productcatalog.ListProducts", True)
        rep.observe("productcatalog.ListProducts", False)
        rep.flush()
        self.assertEqual(len(_Handler.received), 1)
        path, body = _Handler.received[0]
        self.assertEqual((path, body["node"], body["run"], body["seq"], body["edges"]),
                         ("/report", "recommendation", "r", 1, [{"edge": "productcatalog.ListProducts", "attempts": 2, "failures": 1}]))
        lost = rb.Reporter(rb.Config("recommendation", ["productcatalog.ListProducts"],
                                     env(RB_COORDINATOR_URL="http://127.0.0.1:1", RB_REPORT_TIMEOUT_MS="100")), rb.Logger(out))
        lost.observe("productcatalog.ListProducts", False)
        lost.flush()
        self.assertEqual(lost.take(), (0, None))
        parsed_records = [json.loads(l) for l in out.getvalue().splitlines()]
        self.assertEqual([(r["rb"], r["ok"], "error" in r) for r in parsed_records], [("report_sent", True, False), ("report_sent", False, True)])

    def test_node_interceptor_starts_reporter_only_with_coordinator(self):
        e = ["productcatalog.ListProducts"]
        self.assertIsNotNone(rb.make_node_interceptor(rb.Config("recommendation", e, env(RB_COORDINATOR_URL=self.url)), None).reporter)
        self.assertIsNone(rb.make_node_interceptor(rb.Config("recommendation", e, env(RB_COORDINATOR_URL=self.url, RB_REPORT_MS="0")), None).reporter)
        self.assertIsNone(rb.make_node_interceptor(rb.Config("recommendation", e, env(RB_BUDGET_MODE="unlimited-local")), None).reporter)


class TestLogIntegrity(unittest.TestCase):
    def test_sequence_numbers_under_concurrency(self):
        out = io.StringIO()
        log = rb.Logger(out)
        threads = [threading.Thread(target=lambda g=g: [log.write({"rb": "attempt", "call": g, "attempt": i}) for i in range(100)])
                   for g in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        lines = out.getvalue().splitlines()
        self.assertEqual([json.loads(l)["lseq"] for l in lines], list(range(1, 1601)))
        self.assertTrue(all(l.startswith('{"lseq":') for l in lines))

    def test_record_content_kept(self):
        out = io.StringIO()
        rb.Logger(out).write({"rb": "quote", "ok": True})
        self.assertEqual(out.getvalue(), '{"lseq":1,"rb":"quote","ok":true}\n')

    def test_marks(self):
        out = io.StringIO()
        log = rb.Logger(out)
        configuration = rb.Config("recommendation", [], env(RB_RUN_ID="r"))
        log.start_marks(configuration, 10)
        deadline = time.time() + 2
        while time.time() < deadline and out.getvalue().count('"rb":"mark"') < 3:
            time.sleep(0.005)
        first = json.loads(out.getvalue().splitlines()[0])
        self.assertEqual((first["lseq"], first["rb"], first["run"], first["node"]), (1, "mark", "r", "recommendation"))
        rb.Logger(io.StringIO()).start_marks(configuration, 0)

    def test_mark_config(self):
        self.assertEqual(rb.Config("recommendation", [], env()).mark_interval_ms, 1000)
        self.assertEqual(rb.Config("recommendation", [], env(RB_MARK_MS="0")).mark_interval_ms, 0)
        with self.assertRaises(rb.ConfigError):
            rb.Config("recommendation", [], env(RB_MARK_MS="-1"))


if __name__ == "__main__":
    unittest.main()
