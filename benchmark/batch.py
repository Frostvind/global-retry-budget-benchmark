# Global Retry Budget Benchmark
# File: batch.py
# Description: Runs and resumes one planned batch: it starts every run, repeats
# failed runs up to max_attempts and keeps every attempt and an append-only
# journal.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

from config import CONTEXT, K6_IMAGE, NAMESPACE, ConfigError, DEPLOYMENTS, build_plan, validate_run

HERE = Path(__file__).resolve().parent
VALID_METRIC_STATUSES = {"complete", "not_reached", "time_limited"}


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def canonical(obj):
    return (json.dumps(obj, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text())


def write_new(path, value):
    with Path(path).open("xb") as f:
        f.write(canonical(value))
        f.flush()
        os.fsync(f.fileno())


def replace_json(path, value):
    path = Path(path)
    file_descriptor, temporary_path = tempfile.mkstemp(prefix=".state-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(file_descriptor, "wb") as f:
            f.write(canonical(value))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary_path, path)
        parent = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        if os.path.exists(temporary_path):
            os.unlink(temporary_path)


class BatchLock:
    def __init__(self, path):
        self.path, self.file = Path(path), None

    def __enter__(self):
        self.file = self.path.open("a+")
        try:
            fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            self.file.close()
            raise ConfigError(f"batch is already running (lock {self.path})") from e
        self.file.seek(0)
        self.file.truncate()
        self.file.write(json.dumps({"pid": os.getpid(), "started": utc_now()}))
        self.file.flush()
        return self

    def __exit__(self, *exc):
        fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
        self.file.close()


def capture_inventory():
    cmd = ["kubectl", "--context", CONTEXT, "-n", NAMESPACE]
    def query(resource):
        return json.loads(subprocess.check_output(cmd + ["get", resource, "-o", "json"], text=True, timeout=120))["items"]
    deployments, pods = query("deploy"), query("pods")
    container_images, image_ids = {}, {}
    for deployment in deployments:
        name = deployment["metadata"]["name"]
        selector = deployment["spec"]["selector"].get("matchLabels", {})
        candidates = [p for p in pods if not p["metadata"].get("deletionTimestamp")
                      and all(p["metadata"].get("labels", {}).get(k) == v for k, v in selector.items())]
        if not selector or len(candidates) != 1:
            raise ConfigError(f"inventory requires exactly one pod for {name}")
        pod = candidates[0]
        status = {c["name"]: c for c in pod.get("status", {}).get("containerStatuses", [])}
        for container in deployment["spec"]["template"]["spec"]["containers"]:
            c = status.get(container["name"], {})
            pair = name + "/" + container["name"]
            if not c.get("ready") or not c.get("imageID") or c.get("restartCount", 0):
                raise ConfigError(f"{pair} is not ready with zero restarts and a runtime image ID")
            actual = next(x for x in pod["spec"]["containers"] if x["name"] == container["name"])
            if actual["image"] != container["image"]:
                raise ConfigError(f"{pair} rollout has not applied its configured image")
            container_images[pair] = container["image"]
            image_ids[pair] = c["imageID"]
    images = {deployment: container_images[f"{deployment}/{container}"] for deployment, container in DEPLOYMENTS.values()}


    nodes = json.loads(subprocess.check_output(
        ["kubectl", "--context", CONTEXT, "get", "nodes", "-o", "json"], text=True, timeout=120))["items"]
    k6_ids, k6_config_ids = {}, {}
    for node in nodes:
        name = node["metadata"]["name"]
        info = json.loads(subprocess.check_output(
            ["docker", "exec", name, "crictl", "inspecti", K6_IMAGE], text=True, timeout=120))


        candidates = info.get("status", {}).get("repoDigests", [])
        if len(candidates) != 1 or "@sha256:" not in candidates[0]:
            raise ConfigError(f"cannot resolve one k6 runtime manifest digest on {name}: {candidates}")
        k6_ids[name] = candidates[0]
        k6_config_ids[name] = info.get("status", {}).get("id")
    if len(set(k6_ids.values())) != 1 or len(set(k6_config_ids.values())) != 1:
        raise ConfigError(f"k6 runtime images differ between nodes: {k6_ids} {k6_config_ids}")
    k6_id = next(iter(k6_ids.values()))
    return {"images": images, "container_images": container_images, "image_ids": image_ids,
            "k6_image": K6_IMAGE, "k6_image_id": k6_id, "k6_node_image_ids": k6_ids,
            "k6_config_id": next(iter(k6_config_ids.values())),
            "captured_at": utc_now(), "context": CONTEXT, "namespace": NAMESPACE}


def create_batch(definition, inventory, out):
    plan = build_plan(definition, inventory)
    out = Path(out)
    out.mkdir(parents=True, exist_ok=False)
    for name in ("runs", "attempts", "interrupted", "attempt-logs"):
        (out / name).mkdir()
    write_new(out / "definition.json", definition)
    write_new(out / "inventory.json", inventory)
    write_new(out / "plan.json", plan)
    for run in plan["runs"]:
        write_new(out / "runs" / (run["run_id"] + ".json"), run)
    state = {"schema_version": 1, "plan_sha256": digest(plan), "created_at": utc_now(),
             "runs": {r["run_id"]: {"status": "pending", "attempts": []} for r in plan["runs"]}}
    write_new(out / "state.json", state)
    (out / "README.txt").write_text(
        f"{plan['definition']['label']}\n\n"
        "The immutable plan (plan.json) was written before execution. Every attempt is retained:\n"
        "attempts/ holds completed or failed attempts, interrupted/ holds interrupted attempts.\n"
        "state.json selects the valid attempt of every run, including valid censored outcomes.\n"
        "Invalid and interrupted attempts never enter the analysis.\n")
    return plan


def load_batch(path):
    path = Path(path)
    plan, state = read_json(path / "plan.json"), read_json(path / "state.json")
    if digest(plan) != state["plan_sha256"]:
        raise ConfigError("plan.json changed after batch creation; refuse resume")
    if {r["run_id"] for r in plan["runs"]} != set(state["runs"]):
        raise ConfigError("state and plan run IDs differ")
    for run in plan["runs"]:
        validate_run(run)
        if read_json(path / "runs" / (run["run_id"] + ".json")) != run:
            raise ConfigError(f"immutable run entry changed: {run['run_id']}")
    return plan, state


def result_status(directory, exit_code):
    d = Path(directory)
    try:
        meta = read_json(d / "meta.json")
    except (OSError, ValueError):
        return "interrupted" if exit_code in (130, -signal.SIGINT, -signal.SIGTERM, None) else "infra_failed"
    if meta.get("status") == "interrupted" or exit_code in (130, -signal.SIGINT, -signal.SIGTERM):
        return "interrupted"
    if exit_code not in (0, None) or meta.get("status") not in ("completed", "valid"):
        return "invalid" if exit_code == 1 else "infra_failed"
    try:
        validation = read_json(d / "validation.json")
        metrics = read_json(d / "metrics.json")
    except (OSError, ValueError):
        return "invalid"
    if validation.get("ok") is not True:
        return "invalid"
    if any((metrics.get(key) or {}).get("status") not in VALID_METRIC_STATUSES for key in ("makespan_order", "makespan_wf")):
        return "invalid"
    return "valid"


def pid_alive(pid):
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Batch:
    def __init__(self, path, runner=None):
        self.path = Path(path).resolve()
        self.plan, self.state = load_batch(self.path)
        self.runner = list(runner or [sys.executable, str(HERE / "run_one.py")])
        self.child = None
        self.interrupted_by = None

    def save(self, event, **details):
        self.state["updated_at"] = utc_now()

        with (self.path / "events.jsonl").open("a") as f:
            f.write(json.dumps({"at": self.state["updated_at"], "event": event, **details}, sort_keys=True) + "\n")
            f.flush()
            os.fsync(f.fileno())
        replace_json(self.path / "state.json", self.state)

    def signal(self, signum, frame):
        self.interrupted_by = signal.Signals(signum).name
        if self.child is not None and self.child.poll() is None:
            try:
                self.child.send_signal(signum)
            except ProcessLookupError:
                pass

    def finish_attempt(self, run_id, attempt, exit_code, recovered=False):
        directory = self.path / attempt["path"]
        status = result_status(directory, exit_code)


        if recovered and status != "valid" and not (directory / "batch-result.json").exists():
            status = "interrupted"
        if not directory.exists():
            directory.mkdir()
            write_new(directory / "run.json", read_json(self.path / "runs" / (run_id + ".json")))
        result = {"run_id": run_id, "attempt": attempt["attempt"], "status": status,
                  "exit": exit_code, "recovered": recovered, "finished_at": utc_now()}
        evidence = directory / "batch-result.json"
        if not evidence.exists():
            write_new(evidence, result)
        else:
            recorded = read_json(evidence)
            if recorded["status"] != status:
                raise ConfigError(f"attempt evidence conflicts with its artifacts: {directory}")
        if status == "interrupted":
            destination = self.path / "interrupted" / directory.name
            if directory != destination:
                if destination.exists():
                    raise ConfigError(f"refusing to overwrite interrupted attempt {destination}")
                directory.rename(destination)
                directory = destination
            note = directory / "README-interrupted.txt"
            if not note.exists():
                note.write_text("Interrupted attempt. All artifacts are retained; this attempt is excluded from the analysis.\n"
                                "Resuming repeats this run from a fresh state with a new attempt ID.\n")
        elif status != "valid":
            note = directory / "README-failed-attempt.txt"
            if not note.exists():
                note.write_text("Failed attempt (technical failure or validation failure). All artifacts are retained;\n"
                                "this attempt is excluded from the analysis. A repeat gets a new attempt ID and directory.\n")
        attempt.update(result, path=str(directory.relative_to(self.path)))
        entry = self.state["runs"][run_id]
        entry["status"] = status if status in ("valid", "interrupted") else "pending"
        if status == "valid":
            entry["selected_attempt"] = attempt["attempt"]
        self.save("attempt_finished", **result)
        return status

    def recover(self):
        for run_id, entry in self.state["runs"].items():
            for attempt in entry["attempts"]:
                if attempt["status"] == "running":
                    if pid_alive(attempt.get("child_pid")):
                        raise ConfigError(f"child PID {attempt['child_pid']} may still run {run_id}; wait for its cleanup")


                    dest = self.path / "interrupted" / Path(attempt["path"]).name
                    if not (self.path / attempt["path"]).exists() and dest.exists():
                        attempt["path"] = str(dest.relative_to(self.path))
                    evidence = self.path / attempt["path"] / "batch-result.json"
                    code = read_json(evidence).get("exit") if evidence.exists() else None
                    self.finish_attempt(run_id, attempt, code, recovered=True)
            if entry["status"] == "valid":
                selected = next(a for a in entry["attempts"] if a["attempt"] == entry["selected_attempt"])
                if result_status(self.path / selected["path"], selected.get("exit")) != "valid":
                    raise ConfigError(f"selected valid result changed or is incomplete: {selected['path']}")

    def execute(self):
        with BatchLock(self.path / "batch.lock"):

            self.plan, self.state = load_batch(self.path)
            old_signals = {s: signal.signal(s, self.signal) for s in (signal.SIGINT, signal.SIGTERM)}
            try:
                self.recover()
                for run in self.plan["runs"]:
                    run_id = run["run_id"]
                    entry = self.state["runs"][run_id]
                    if entry["status"] == "valid":
                        continue
                    while not self.interrupted_by:
                        failures = sum(a["status"] in ("invalid", "infra_failed") for a in entry["attempts"])
                        if failures >= self.plan["max_attempts"]:
                            entry["status"] = "failed"
                            self.save("attempt_limit", run_id=run_id)
                            break
                        number = max((a["attempt"] for a in entry["attempts"]), default=0) + 1
                        name = f"{run_id}.a{number}"
                        out = self.path / "attempts" / name
                        if out.exists() or (self.path / "interrupted" / name).exists():
                            raise ConfigError(f"unindexed attempt exists; refusing to overwrite {name}")
                        attempt = {"attempt": number, "path": str(out.relative_to(self.path)), "status": "running",
                                   "started_at": utc_now(), "run_sha256": digest(run)}
                        entry["attempts"].append(attempt)
                        entry["status"] = "running"
                        self.save("attempt_reserved", run_id=run_id, attempt=number)
                        cmd = self.runner + [str(self.path / "runs" / (run_id + ".json")), str(out), "--attempt", str(number)]
                        print(f"{run_id} attempt {number}", flush=True)
                        code = 2
                        with (self.path / "attempt-logs" / (name + ".txt")).open("xb") as log:
                            try:
                                self.child = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                                attempt["child_pid"] = self.child.pid
                                self.save("child_started", run_id=run_id, attempt=number, pid=self.child.pid)
                                if self.interrupted_by:
                                    self.child.send_signal(getattr(signal, self.interrupted_by))
                                code = self.child.wait()
                            except OSError as e:
                                log.write((str(e) + "\n").encode())
                            finally:
                                self.child = None
                        status = self.finish_attempt(run_id, attempt, code)
                        print(f"{run_id} attempt {number}: {status}", flush=True)
                        if status in ("valid", "interrupted"):
                            if status == "interrupted":
                                self.interrupted_by = self.interrupted_by or "child interrupted"
                            break
                    if self.interrupted_by:
                        self.save("batch_interrupted", signal=self.interrupted_by)
                        return 130
                return 0 if all(e["status"] == "valid" for e in self.state["runs"].values()) else 1
            finally:
                for signum, previous in old_signals.items():
                    signal.signal(signum, previous)


def status(path):
    plan, state = load_batch(path)
    counts = {}
    for entry in state["runs"].values():
        counts[entry["status"]] = counts.get(entry["status"], 0) + 1
    return {"experiment": plan["experiment"], "runs": len(plan["runs"]), "states": counts,
            "attempts": sum(len(e["attempts"]) for e in state["runs"].values()),
            "details": state["runs"]}


def main():
    parser = argparse.ArgumentParser(description=(
        'Batch planning, execution, status and resume (Python standard library only).\n'
        '\n'
        '  batch.py run BATCH_DIR       # run or resume one planned batch\n'
        '  batch.py status BATCH_DIR    # show its state without changing it\n'
        '\n'
        'experiments.py creates the batches (plan) and runs them; this module does the\n'
        'work. Only the single-run child (run_one.py) changes the cluster. Plans and\n'
        'attempt artifacts are never overwritten; state.json is an atomic index with a\n'
        'durable journal (events.jsonl). A run whose attempt fails (invalid or a\n'
        'technical failure) is repeated with a new attempt ID, up to max_attempts.\n'
        'SIGINT and SIGTERM are forwarded to the active child, whose cleanup is awaited;\n'
        'running the same command again resumes the batch.\n'
    ), formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="execute or resume one batch; retains every attempt")
    run.add_argument("batch")
    view = commands.add_parser("status", help="read batch state without changing it")
    view.add_argument("batch")
    args = parser.parse_args()
    try:
        if args.command == "run":
            return Batch(args.batch).execute()
        print(json.dumps(status(args.batch), indent=2))
        return 0
    except (ConfigError, OSError, ValueError, subprocess.SubprocessError) as e:
        print(f"batch: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
