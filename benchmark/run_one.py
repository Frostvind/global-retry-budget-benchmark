# Global Retry Budget Benchmark
# File: run_one.py
# Description: Performs one measured run: it configures and restarts the
# services, prepares the carts, runs the workload, collects every log and
# validates the run.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import datetime
import fcntl
import hashlib
import gzip
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import traceback
import tempfile

from config import CLUSTER, CONTEXT as CTX, K6_IMAGE, NAMESPACE as NS

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WORKLOAD = os.path.join(ROOT, "workload")
CONTROL_PLANE = f"{CLUSTER}-control-plane"
FLUSH_S = 15

NODES = {"frontend": ("frontend", "server"), "checkout": ("checkoutservice", "server"),
         "recommendation": ("recommendationservice", "server"), "shipping": ("shippingservice", "server"),
         "coordinator": ("retry-budget-coordinator", "coordinator")}
SIDECARS = ["adservice", "cartservice", "checkoutservice", "currencyservice", "emailservice", "paymentservice",
            "productcatalogservice", "recommendationservice", "shippingservice"]
K6_FILES = ["prep-carts.js", "cart.js", "workflow.js", "load-closed.js", "summary.js"]

CODE = ("benchmark", "services", "deploy", "workload", "experiments", "run.sh", "kind-cluster.yaml")
EXIT_VALID, EXIT_INVALID, EXIT_INFRA, EXIT_INTERRUPTED = 0, 1, 2, 130


class Interrupted(Exception):
    pass


class InfraError(Exception):
    pass


def iso(t=None):
    t = t or datetime.datetime.now(datetime.timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def sh(args, check=True, timeout=120, stdin=None):
    command_result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=stdin)
    if check and command_result.returncode != 0:
        raise InfraError(f"{' '.join(args[:6])}... failed ({command_result.returncode}): {command_result.stderr.strip()[:400]}")
    return command_result.stdout


def k(*args, **kw):
    return sh(["kubectl", "--context", CTX, "-n", NS, *args], **kw)


def kjson(*args):
    return json.loads(k(*args, "-o", "json"))


def code_digest():
    files = []
    for top in CODE:
        path = os.path.join(ROOT, top)
        if os.path.isfile(path):
            files.append(top)
        for base, dirs, names in os.walk(path):
            dirs[:] = sorted(d for d in dirs if d != "__pycache__")
            files += [os.path.relpath(os.path.join(base, n), ROOT) for n in names if n != ".DS_Store"]
    hasher = hashlib.sha256()
    for rel in sorted(files):
        with open(os.path.join(ROOT, rel), "rb") as code_stream:
            hasher.update(f"{rel}\0{hashlib.sha256(code_stream.read()).hexdigest()}\n".encode())
    return hasher.hexdigest(), len(files)


class Run:
    def __init__(self, run_path, out, attempt):
        with open(run_path) as f:
            self.run = json.load(f)
        self.run["rb_run_id"] = f"{self.run['run_id']}.a{attempt}"
        self.rid = self.run["rb_run_id"]
        self.out = os.path.abspath(out)
        self.jobs = []
        self.pod = {}
        self.lock = None
        self.last_monitor = 0
        self.job_containers = []
        if os.path.exists(out):
            raise SystemExit(f"refusing to overwrite {out}")
        os.makedirs(out, exist_ok=False)
        for sub in ("logs", "logs-node", "k8s"):
            os.mkdir(os.path.join(out, sub))
        self.meta = {"run_id": self.run["run_id"], "rb_run_id": self.rid, "attempt": attempt, "status": "started",
                     "flush_s": FLUSH_S, "steps": {}}
        self.streams, self.samplers, self.cgroups = [], [], []
        self.preflight = {"checks": []}
        self.write("run.json", self.run)
        self.write("meta.json", self.meta)


    def log(self, msg):
        line = f"[{iso()[11:19]}] {msg}"
        print(line, flush=True)
        with open(os.path.join(self.out, "runner.log"), "a") as f:
            f.write(line + "\n")

    def write(self, name, obj):
        target = os.path.join(self.out, name)
        with open(target + ".tmp", "w") as f:
            json.dump(obj, f, indent=2, sort_keys=False, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(target + ".tmp", target)

    def step(self, name):
        self.meta["steps"][name] = iso()
        self.write("meta.json", self.meta)

    def check(self, name, ok, detail=""):
        self.preflight["checks"].append({"check": name, "ok": bool(ok), "detail": detail})
        self.write("preflight.json", self.preflight)
        if not ok:
            raise InfraError(f"preflight: {name}: {detail}")

    def pods(self, app):
        items = kjson("get", "pods", "-l", f"app={app}")["items"]
        return [p for p in items if not p["metadata"].get("deletionTimestamp")]


    def guard(self):
        from config import validate_run
        validate_run(self.run)
        self.lock = open(os.path.join(tempfile.gettempdir(), f"rb-benchmark-{CLUSTER}.lock"), "a+")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            raise InfraError("another runner holds the cluster lock") from e
        self.check_no_jobs()
        self.deployments = kjson("get", "deploy")["items"]
        self.before_uids = {p["metadata"]["uid"] for p in kjson("get", "pods")["items"]}
        for node, (d, container_name) in NODES.items():
            deployment = next(x for x in self.deployments if x["metadata"]["name"] == d)
            c = next(x for x in deployment["spec"]["template"]["spec"]["containers"] if x["name"] == container_name)
            self.check(f"{d} image tag", c["image"] == self.run["images"][d], c["image"])
        self.t_cfg = self.vm_time()
        self.meta["t_cfg"] = self.t_cfg

    def check_no_jobs(self):
        pending = [j["metadata"]["name"] for j in kjson("get", "jobs")["items"]
                   if j["metadata"]["name"] not in self.jobs and not any(
                       c["type"] in ("Complete", "Failed") and c["status"] == "True"
                       for c in j.get("status", {}).get("conditions", []))]
        self.check("no other unfinished job", not pending, str(pending))

    def vm_time(self):
        return sh(["docker", "exec", CONTROL_PLANE, "date", "-u", "+%Y-%m-%dT%H:%M:%S.%NZ"]).strip()

    def configure(self):
        scope = set(self.restart_scope())
        for deployment in self.deployments:
            d = deployment["metadata"]["name"]
            original = deployment["spec"]["template"]["spec"]["containers"]
            containers = json.loads(json.dumps(original))
            owner = next(((n, container_name) for n, (name, container_name) in NODES.items() if name == d), None)
            if owner:
                node, container_name = owner
                c = next(c for c in containers if c["name"] == container_name)
                c["env"] = [e for e in c.get("env", []) if not owned_env(e["name"])]
                env = dict(self.run["env"][node], RB_RUN_ID=self.rid)
                c["env"] += [{"name": a, "value": str(b)} for a, b in sorted(env.items())]
                if node == "frontend":
                    c["resources"]["limits"]["cpu"] = self.run["frontend_cpu_limit"]
            patch = [{"op": "replace", "path": "/spec/replicas", "value": 1}]
            if owner:
                patch.append({"op": "replace", "path": "/spec/template/spec/containers", "value": containers})
            if d in scope:
                annotations = dict(deployment["spec"]["template"]["metadata"].get("annotations", {}))


                annotations["rb-attempt"] = f"{self.rid}@{self.t_cfg}"
                patch.append({"op": "add", "path": "/spec/template/metadata/annotations", "value": annotations})
            k("patch", "deploy", d, "--type=json", "-p", json.dumps(patch))
        self.log(f"configured all deployments; restart scope {self.run['restart']}")
        self.wait_single_pods()

    def restart_scope(self):
        if self.run["restart"] == "all":
            return [d["metadata"]["name"] for d in self.deployments]
        return [d for d, _ in NODES.values()]

    def wait_single_pods(self):
        deadline = time.monotonic() + 360
        scope = set(self.restart_scope())
        while True:
            pods = kjson("get", "pods")["items"]
            pending = []
            for deployment in self.deployments:
                d = deployment["metadata"]["name"]
                ps = [p for p in pods if p["metadata"].get("labels", {}).get("app") == d]
                good = len(ps) == 1 and pod_ready(ps[0])
                if good and d in scope:
                    good = ps[0]["metadata"]["uid"] not in self.before_uids
                if good:
                    self.pod[d] = ps[0]
                else:
                    pending.append(d)
            if not pending:
                return
            if time.monotonic() > deadline:
                raise InfraError(f"deployments not exactly one fresh ready pod: {pending}")
            time.sleep(2)

    def verify_state(self):
        for d, p in self.pod.items():
            self.write(f"k8s/pod-{d}.json", p)
            for c in p["status"]["containerStatuses"]:
                key = f"{d}/{c['name']}"
                self.check(f"image identity {key}", c["imageID"] == self.run["image_ids"].get(key), c["imageID"])
        for node, (d, container_name) in NODES.items():
            c = next(c for c in self.pod[d]["spec"]["containers"] if c["name"] == container_name)
            have = experiment_env(c)
            want = dict(self.run["env"][node], RB_RUN_ID=self.rid)
            self.check(f"{node}: exact experiment environment", have == want, str(have))
        fe = next(c for c in self.pod["frontend"]["spec"]["containers"] if c["name"] == "server")
        self.check("frontend CPU limit", cpu_milli(fe["resources"]["limits"]["cpu"]) == cpu_milli(self.run["frontend_cpu_limit"]))
        self.verify_budget("before")
        self.check_no_jobs()
        k("exec", "deploy/redis-cart", "--", "redis-cli", "FLUSHALL")
        n = int(k("exec", "deploy/redis-cart", "--", "redis-cli", "DBSIZE").strip())
        self.check("Redis empty before preparation", n == 0, f"DBSIZE {n}")
        self.collect_specs()
        self.manifest()

    def verify_budget(self, tag):
        st = json.loads(sh(["kubectl", "--context", CTX, "get", "--raw",
                           f"/api/v1/namespaces/{NS}/services/retry-budget-coordinator:http/proxy/state"]))
        ce = self.run["env"]["coordinator"]
        self.check(f"coordinator fresh/full ({tag})", st["policy"] == ce["RB_POLICY"]
                   and abs(st["beta"] - float(ce["RB_BETA"])) < 1e-9
                   and abs(st["capacity"] - float(ce["RB_CAPACITY"])) < 1e-9
                   and st["granted"] == st["denied"] == 0
                   and all(abs(b["tokens"] - b["cap"]) < 1e-6 for b in st["buckets"]), str(st))
        self.write(f"k8s/coordinator-state-{tag}.json", st)


    def containers(self):
        restarted = set(self.restart_scope())
        out = []
        for node, (d, container_name) in NODES.items():
            out.append((node, d, container_name, None))
        for s in SIDECARS:
            out.append((f"envoy-{s}", s, "envoy", None if s in restarted else self.t_cfg))
        return out

    def start_stream(self, name, pod, ctr, since=None):
        args = ["kubectl", "--context", CTX, "-n", NS, "logs", "-f", pod, "-c", ctr,
                "--pod-running-timeout=120s"]
        if since:
            args.append(f"--since-time={since}")
        out = open(os.path.join(self.out, "logs", f"{name}.log"), "xb")
        err = open(os.path.join(self.out, "logs", f"{name}.stream-stderr.txt"), "xb")
        proc = subprocess.Popen(args, stdout=out, stderr=err, start_new_session=True)
        self.streams.append((name, proc, out, err))

    def start_streams(self):
        for name, d, container_name, since in self.containers():
            self.start_stream(name, self.pod[d]["metadata"]["name"], container_name, since)
        self.log(f"streaming {len(self.streams)} service containers")
        self.pause(2)

    def monitor(self, force=False):
        for name, p, _, _ in self.streams:
            if p.poll() is not None and name not in ("prep", "k6"):
                raise InfraError(f"log stream {name} exited unexpectedly ({p.returncode})")
        for node, p, _ in self.samplers:
            if p.poll() is not None:
                raise InfraError(f"CPU sampler on {node} exited ({p.returncode})")
        if force or time.monotonic() - self.last_monitor > 10:
            current = {p["metadata"]["name"]: p for p in kjson("get", "pods")["items"]}
            for d, old in self.pod.items():
                now = current.get(old["metadata"]["name"])
                if not now or not pod_ready(now) or now["metadata"]["uid"] != old["metadata"]["uid"]:
                    raise InfraError(f"pod changed, restarted or became unready: {d}")
            self.last_monitor = time.monotonic()

    def pause(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.monitor()
            time.sleep(min(1, max(0, deadline - time.monotonic())))

    def stop_streams(self):
        for name, p, out, err in self.streams:
            expected = p.poll() is None or (name in ("prep", "k6") and p.returncode == 0)
            if p.poll() is None:
                p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
            out.close()
            err.close()
            self.meta.setdefault("stream_exit", {})[name] = {"returncode": p.returncode, "expected": expected}
        self.streams = []

    def node_copies(self):
        all_containers = [(name, self.pod[d], container_name, since) for name, d, container_name, since in self.containers()]
        all_containers += self.job_containers
        for name, pod, container_name, since in all_containers:
            args = [sys.executable, os.path.join(HERE, "podlogs.py"),
                    pod["spec"]["nodeName"], NS, pod["metadata"]["name"], container_name]
            if since:
                args += ["--since", since]
            with open(os.path.join(self.out, "logs-node", f"{name}.log"), "xb") as f:
                subprocess.run(args, stdout=f, check=True, timeout=180)
            self.monitor()
        self.pause(3)
        self.meta["capture_end"] = self.vm_time()


    def find_cgroups(self):
        for label, (d, container_name) in NODES.items():
            p = self.pod[d]
            node = p["spec"]["nodeName"]
            cid = next(c["containerID"] for c in p["status"]["containerStatuses"] if c["name"] == container_name).split("://")[-1]
            dirs = sh(["docker", "exec", node, "sh", "-c", f"find /sys/fs/cgroup -maxdepth 8 -type d -name '*{cid}*'"]).split()
            if len(dirs) != 1:
                raise InfraError(f"no cgroup for {label}")
            self.cgroups.append((label, node, dirs[0]))
        with open(os.path.join(self.out, "cgroups.txt"), "w") as f:
            f.writelines(f"{a} {b} {c}\n" for a, b, c in self.cgroups)

    def cpu_snapshot(self, tag):
        with open(os.path.join(self.out, "cpu-snapshots.txt"), "a") as f:
            for label, node, d in self.cgroups:
                stamp = self.vm_time()
                f.write(f"{tag} {label} timestamp {stamp}\n")
                text = sh(["docker", "exec", node, "sh", "-c",
                          f"cat {d}/cpu.stat; echo cpu.max $(cat {d}/cpu.max); sed 's/^/pressure_/' {d}/cpu.pressure; "
                          "sed 's/^/node_pressure_/' /sys/fs/cgroup/cpu.pressure"])
                f.writelines(f"{tag} {label} {line}\n" for line in text.splitlines())

    def stop_file(self):
        return "/tmp/rb-stop-" + "".join(c if c.isalnum() or c in "-." else "_" for c in self.rid)

    def start_samplers(self, limit_s):
        for label, node, d in self.cgroups:
            if label not in ("frontend", "coordinator"):
                continue
            sf = self.stop_file()
            sh(["docker", "exec", node, "rm", "-f", sf])
            loop = (f"end=$(($(date +%s) + {int(limit_s) + 600})); while [ ! -e {sf} ] && [ $(date +%s) -lt $end ]; do "
                    f"t=$(date +%s.%N); sed \"s/^/$t /\" {d}/cpu.stat; sed \"s/^/$t pressure_/\" {d}/cpu.pressure; "
                    "sed \"s/^/$t node_pressure_/\" /sys/fs/cgroup/cpu.pressure; sleep 1; done")
            out = open(os.path.join(self.out, f"cpu-samples-{label}.txt"), "wb")
            self.samplers.append((node, subprocess.Popen(["docker", "exec", node, "sh", "-c", loop], stdout=out,
                                                         stderr=subprocess.STDOUT, start_new_session=True), out))

    def stop_samplers(self):
        nodes = {n for n, _, _ in self.samplers} | {n for _, n, _ in self.cgroups}
        for n in nodes:
            subprocess.run(["docker", "exec", n, "touch", self.stop_file()], capture_output=True, timeout=15)
        for n, p, out in self.samplers:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
            out.close()
        for n in nodes:
            subprocess.run(["docker", "exec", n, "rm", "-f", self.stop_file()], capture_output=True, timeout=15)
        self.samplers = []


    def configmaps(self):
        args = ["create", "configmap", "k6-scripts"] + [f"--from-file={f}={os.path.join(WORKLOAD, f)}" for f in K6_FILES]
        k("apply", "-f", "-", stdin=k(*args, "--dry-run=client", "-o", "yaml"))
        y = k("create", "configmap", "k6-protos", f"--from-file=demo.proto={os.path.join(WORKLOAD, 'demo.proto')}",
              "--dry-run=client", "-o", "yaml")
        k("apply", "-f", "-", stdin=y)

    def job(self, kind, script, env, timeout_s):
        suffix = hashlib.sha256(self.rid.encode()).hexdigest()[:16]
        name = f"rb-{kind}-{suffix}"
        env = dict(env, BASE="http://frontend", CART_ADDR="cartservice:7070", OUTPUT_PATH="out/summary.json")
        spec = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "labels": {"rb-job": suffix}},
                "spec": {"backoffLimit": 0, "activeDeadlineSeconds": int(timeout_s), "template": {
                    "metadata": {"labels": {"app": name}}, "spec": {"restartPolicy": "Never",
                    "containers": [{"name": "k6", "image": self.run.get("k6_image", K6_IMAGE), "imagePullPolicy": "IfNotPresent",
                                    "command": ["k6", "run", "--quiet", "--log-format=raw", f"/scripts/{script}"],
                                    "env": [{"name": a, "value": str(b)} for a, b in env.items()],
                                    "volumeMounts": [{"name": "scripts", "mountPath": "/scripts"},
                                        {"name": "protos", "mountPath": "/protos"}, {"name": "results", "mountPath": "/results"}]}],
                    "volumes": [{"name": "scripts", "configMap": {"name": "k6-scripts"}},
                                {"name": "protos", "configMap": {"name": "k6-protos"}},
                                {"name": "results", "emptyDir": {}}]}}}}
        self.write(f"k8s/job-{kind}.json", spec)

        existing = k("get", "job", name, "--ignore-not-found").strip()
        if existing:
            raise InfraError(f"refusing to replace existing job {name}")
        self.jobs.append(name)
        k("create", "-f", "-", stdin=json.dumps(spec))
        deadline = time.monotonic() + timeout_s + 30
        pod = None
        while True:
            self.monitor()
            ps = self.pods(name)
            if len(ps) > 1:
                raise InfraError(f"job {name} has multiple pods")
            if ps and pod is None:
                statuses = ps[0].get("status", {}).get("containerStatuses", [])
                if statuses and statuses[0].get("imageID"):
                    pod = ps[0]
                    self.check(f"{kind}: workload image identity", statuses[0]["imageID"] == self.run["k6_image_id"], statuses[0]["imageID"])
                    self.start_stream(kind, pod["metadata"]["name"], "k6")
                    self.job_containers.append((kind, pod, "k6", None))
            st = kjson("get", "job", name).get("status", {})
            terminal = any(c["type"] in ("Complete", "Failed") and c["status"] == "True" for c in st.get("conditions", []))
            if terminal:
                if pod is None:
                    raise InfraError(f"job {name} ended without a loggable container")
                self.write(f"k8s/pod-{kind}.json", kjson("get", "pod", pod["metadata"]["name"]))
                proc = next(p for n, p, _, _ in self.streams if n == kind)
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired as e:
                    raise InfraError(f"{kind} log stream did not finish") from e
                if proc.returncode:
                    raise InfraError(f"{kind} log stream failed ({proc.returncode})")
                return bool(st.get("succeeded"))
            if time.monotonic() > deadline:
                raise InfraError(f"job {name} exceeded infrastructure deadline")
            time.sleep(1)

    def prepare(self):
        r = self.run
        ok = self.job("prep", "prep-carts.js", {"WF_PREFIX": r["wf_prefix"], "ITERATIONS": r["workflows"], "VUS": 4,
                                                  "ITEMS": r["items"], "CART_SEED": r["cart_seed"]}, 1800)
        prep = records(os.path.join(self.out, "logs", "prep.log"), "prep")
        expected = {f"{r['wf_prefix']}-{i:04d}" for i in range(r["workflows"])}
        self.check("preparation: every cart created and verified", ok and len(prep) == r["workflows"]
                   and {p["wf"] for p in prep if p["ok"]} == expected, f"{len(prep)} carts")
        n = int(k("exec", "deploy/redis-cart", "--", "redis-cli", "DBSIZE").strip())
        self.check("Redis holds exactly the prepared carts", n == r["workflows"], f"DBSIZE {n}")
        self.verify_budget("prepared")

    def workload(self):
        r, load = self.run, self.run["load"]
        env = {"WF_PREFIX": r["wf_prefix"], "ITERATIONS": r["workflows"], "TIME_LIMIT_S": r["time_limit_s"],
               "VUS": load["vus"], "THINK_MS": load["think_ms"]}
        return self.job("k6", "load-closed.js", env, r["time_limit_s"] + 180)


    def collect_specs(self):
        for d in [x["metadata"]["name"] for x in kjson("get", "deploy")["items"]]:
            self.write(f"k8s/deploy-{d}.json", kjson("get", "deploy", d))
            ps = self.pods(d)
            if ps:
                self.write(f"k8s/pod-{d}.json", ps[0])
        st = json.loads(sh(["kubectl", "--context", CTX, "get", "--raw",
                            f"/api/v1/namespaces/{NS}/services/retry-budget-coordinator:http/proxy/state"]))
        self.write("k8s/coordinator-state-after.json", st)

    def manifest(self):
        images = {}
        for d, p in self.pod.items():
            for c in p["status"].get("containerStatuses", []):
                images[f"{d}/{c['name']}"] = {"image": c["image"], "imageID": c["imageID"]}
        nodes = json.loads(sh(["kubectl", "--context", CTX, "get", "nodes", "-o", "json"]))
        info = json.loads(sh(["docker", "info", "--format", "{{json .}}"]))
        code_sha256, code_files = code_digest()
        m = {
            "code_sha256": code_sha256, "code_files": code_files,
            "run": self.run, "images": images,
            "k6_image_id": sh(["docker", "image", "inspect", K6_IMAGE, "--format", "{{.Id}}"]).strip(),
            "kubernetes": {n["metadata"]["name"]: {"kubelet": n["status"]["nodeInfo"]["kubeletVersion"], "os": n["status"]["nodeInfo"]["osImage"],
                                                   "runtime": n["status"]["nodeInfo"]["containerRuntimeVersion"]} for n in nodes["items"]},
            "kind": sh(["kind", "version"]).strip(),
            "docker": {"server": info.get("ServerVersion"), "cpus": info.get("NCPU"), "memory_bytes": info.get("MemTotal"), "os": info.get("OperatingSystem")},
            "python": sys.version.split()[0],
        }
        self.write("manifest.json", m)

    def compress(self):
        for sub in ("logs", "logs-node"):
            d = os.path.join(self.out, sub)
            for name in sorted(os.listdir(d)):
                p = os.path.join(d, name)
                if name.endswith(".gz") or os.path.getsize(p) == 0 and name.endswith(".txt"):
                    continue
                with open(p, "rb") as source_path, open(p + ".gz", "wb") as raw:
                    with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as destination_path:
                        shutil.copyfileobj(source_path, destination_path)
                os.remove(p)
        for name in os.listdir(self.out):
            if name.startswith("cpu-samples-") and name.endswith(".txt"):
                p = os.path.join(self.out, name)
                with open(p, "rb") as source_path, open(p + ".gz", "wb") as raw:
                    with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as destination_path:
                        shutil.copyfileobj(source_path, destination_path)
                os.remove(p)


    def execute(self):
        r = self.run
        self.log(f"{r['label']}: {self.rid}; W={r['workflows']} N={r['target_n']}")
        self.guard()
        self.configure()
        self.step("configured")
        self.verify_state()
        self.step("verified")
        self.start_streams()
        self.configmaps()
        self.find_cgroups()
        self.meta["t_prep"] = self.vm_time()
        self.cpu_snapshot("prep")
        self.prepare()
        self.step("prepared")
        self.pause(2)
        self.cpu_snapshot("t0")
        self.start_samplers(r["time_limit_s"])
        self.meta["orchestration_start"] = iso()
        self.meta["measurement_bracket_start"] = self.vm_time()
        self.write("meta.json", self.meta)
        self.log("measurement workload starts")
        job_ok = self.workload()
        self.meta["orchestration_end"] = iso()
        self.meta["measurement_bracket_end"] = self.vm_time()
        self.cpu_snapshot("t1")
        self.stop_samplers()
        timing = measurement_timing(records(os.path.join(self.out, "logs", "k6.log")), r)
        self.meta.update(timing, k6_job_ok=job_ok)
        self.write("meta.json", self.meta)
        self.log(f"workload ended: {timing['finished']} finished, {timing['dropped']} dropped; flushing {FLUSH_S}s")
        self.pause(FLUSH_S)
        self.monitor(force=True)
        self.node_copies()
        self.stop_streams()
        self.collect_specs()
        if not job_ok:
            raise InfraError("workload job failed")
        self.meta["status"] = "completed"
        self.write("meta.json", self.meta)
        v = subprocess.run([sys.executable, os.path.join(HERE, "validate.py"), self.out], timeout=300)
        self.meta["validation_exit"] = v.returncode
        self.meta["status"] = "valid" if v.returncode == 0 else "invalid"
        self.compress()
        self.write("meta.json", self.meta)
        return EXIT_VALID if v.returncode == 0 else EXIT_INVALID

    def cleanup(self):
        errors = []

        for j in self.jobs:
            try:
                k("delete", "job", j, "--ignore-not-found", "--wait=true", "--timeout=45s", timeout=50)
            except Exception as e:
                errors.append(f"job {j}: {e}")
        for name, action in (("samplers", self.stop_samplers), ("streams", self.stop_streams)):
            try:
                action()
            except Exception as e:
                errors.append(f"{name}: {e}")
        if self.lock is not None:
            self.lock.close()
        self.meta["cleanup_errors"] = errors
        return not errors


def owned_env(name):
    return name.startswith(("RB_", "GRPC_")) or name == "GOMAXPROCS"


def experiment_env(container):
    return {e["name"]: e.get("value", "") for e in container.get("env", []) if owned_env(e["name"])}


def cpu_milli(value):
    return float(value[:-1]) if value.endswith("m") else float(value) * 1000


def pod_ready(p):
    st = p.get("status", {})
    return (not p["metadata"].get("deletionTimestamp")
            and any(c["type"] == "Ready" and c["status"] == "True" for c in st.get("conditions", []))
            and len(st.get("containerStatuses", [])) == len(p["spec"]["containers"])
            and all(c.get("ready") and c.get("restartCount") == 0 for c in st.get("containerStatuses", [])))


def records(path, kind=None):
    result = []
    with open(path) as f:
        for line in f:
            if line.lstrip().startswith("{"):
                try:
                    r = json.loads(line)
                except json.JSONDecodeError as e:
                    raise InfraError(f"malformed JSON in {path}") from e
                if kind is None or r.get("rb") == kind:
                    result.append(r)
    return result


def measurement_timing(lines, run):
    summaries = [r for r in lines if r.get("rb") == "k6summary"]
    starts = [r for r in lines if r.get("rb") == "k6start"]
    ends = [r for r in lines if r.get("rb") == "k6"]
    if len(summaries) != 1 or not starts:
        raise InfraError("missing unique k6 summary or client starts")
    summary = summaries[0]

    reached_limit = summary["duration_ms"] >= run["time_limit_s"] * 1000 - 100
    concurrency = run["load"]["vus"]

    def counts_agree(lines, counter):
        return lines == counter or (reached_limit and 0 <= lines - counter <= concurrency)
    if not counts_agree(len(starts), summary["started"]) or not counts_agree(len(ends), summary["finished"]):
        raise InfraError("k6 summary/start/finished counts disagree (log loss)")
    if len({r["wf"] for r in starts}) != len(starts) or len({r["wf"] for r in ends}) != len(ends):
        raise InfraError("duplicate workflow records")
    unfinished = {r["wf"] for r in starts} - {r["wf"] for r in ends}
    t0 = min(r["start"] for r in starts)
    dt = datetime.datetime.fromisoformat(t0.replace("Z", "+00:00"))
    deadline = dt + datetime.timedelta(seconds=run["time_limit_s"])


    dropped = summary["dropped"]
    not_started_limit = dropped
    dropped_arrivals = 0
    unscheduled = run["workflows"] - len(starts) - dropped
    if unscheduled < 0 or (unfinished or unscheduled or not_started_limit) and not reached_limit:
        raise InfraError("incomplete workflows without evidence of a time limit")
    limited = bool(unfinished or unscheduled or not_started_limit)
    t1 = iso(deadline) if limited else max(r["end"] for r in ends)
    return {"t0": t0, "t1": t1, "k6summary": summary, "started": len(starts), "finished": len(ends),
            "dropped": dropped, "never_started_time_limit": not_started_limit + unscheduled,
            "dropped_arrivals": dropped_arrivals, "unscheduled": unscheduled, "unfinished": sorted(unfinished),
            "time_limited": limited, "overloaded": dropped_arrivals > 0}


def main():
    argument_parser = argparse.ArgumentParser(description=(
        'One measured run in namespace retry-budget.\n'
        '\n'
        'Usage: run_one.py RUN_JSON OUT_DIR [--attempt K]\n'
        '\n'
        'RUN_JSON is one fully resolved entry of a batch plan (batch.py writes them).\n'
        'OUT_DIR must not exist. Steps: configure and restart the deployments; verify\n'
        "the fresh state (preflight.json); stream every container's log; prepare and\n"
        'verify the carts; run the workload with its time limit; collect the logs\n'
        '(streamed copy and node-file copy), CPU accounting, specs, image IDs and a\n'
        'manifest; validate (validate.py); compress the logs.\n'
        '\n'
        'Exit codes: 0 valid run, 1 invalid (validation failed), 2 technical failure\n'
        '(preflight or job), 130 interrupted (SIGINT/SIGTERM). On every exit the k6 jobs,\n'
        'log streams and CPU samplers are stopped. Standard library only.\n'
    ))
    argument_parser.add_argument("run_json")
    argument_parser.add_argument("out_dir")
    argument_parser.add_argument("--attempt", type=int, default=1)
    arguments = argument_parser.parse_args()
    runner = None
    code = EXIT_INFRA

    def on_signal(signum, frame):
        raise Interrupted(signal.Signals(signum).name)
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    try:
        runner = Run(arguments.run_json, arguments.out_dir, arguments.attempt)
        code = runner.execute()
    except Interrupted as e:
        code = EXIT_INTERRUPTED
        if runner:
            runner.meta.update(status="interrupted", interrupted_by=str(e))
            runner.log(f"INTERRUPTED ({e}); cleaning up")
    except Exception as e:
        if runner:
            runner.meta.update(status="infra_failed", error=str(e))
            runner.log(f"TECHNICAL FAILURE: {e}")
            with open(os.path.join(runner.out, "exception.txt"), "w") as f:

                f.write(traceback.format_exc().replace(ROOT + os.sep, "<benchmark>/"))
        else:
            print(str(e), file=sys.stderr)
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if runner:
            if not runner.cleanup() and code != EXIT_INTERRUPTED:
                code = EXIT_INFRA
                runner.meta["status"] = "infra_failed"
            runner.meta.update(exit=code, t_end=iso())
            runner.write("meta.json", runner.meta)
            runner.log(f"exit {code}")
    return code


if __name__ == "__main__":
    sys.exit(main())
