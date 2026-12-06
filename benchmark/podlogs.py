# Global Retry Budget Benchmark
# File: podlogs.py
# Description: Prints the complete log of one container from its kind node,
# including rotated log files.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)


import argparse
import gzip
import json
import re
import subprocess
import sys

from config import CONTEXT


def docker(node, *cmd):
    return subprocess.run(["docker", "exec", node, *cmd], check=True, capture_output=True).stdout


def cri_ns(t):
    head, _, fractional_seconds = t.rstrip("Z").partition(".")
    from datetime import datetime
    whole_seconds = int(datetime.fromisoformat(head + "+00:00").timestamp())
    return whole_seconds * 1_000_000_000 + int((fractional_seconds + "000000000")[:9])


def main():
    argument_parser = argparse.ArgumentParser()
    argument_parser.add_argument("node")
    argument_parser.add_argument("namespace")
    argument_parser.add_argument("pod")
    argument_parser.add_argument("container")
    argument_parser.add_argument("--since")
    arguments = argument_parser.parse_args()
    uid = json.loads(subprocess.run(["kubectl", "--context", CONTEXT, "-n", arguments.namespace, "get", "pod", arguments.pod, "-o", "json"],
                                    check=True, capture_output=True).stdout)["metadata"]["uid"]
    log_directory = f"/var/log/pods/{arguments.namespace}_{arguments.pod}_{uid}/{arguments.container}"
    names = docker(arguments.node, "ls", "-1", log_directory).decode().split()

    def order(n):
        m = re.fullmatch(r"(\d+)\.log(?:\.(\d{8}-\d{6}))?(\.gz)?", n)
        if not m:
            return None
        return (int(m.group(1)), 0 if m.group(2) else 1, m.group(2) or "")
    files = sorted((n for n in names if order(n) is not None), key=order)
    since = cri_ns(arguments.since) if arguments.since else None
    out = sys.stdout.buffer
    partial = b""
    for n in files:
        data = docker(arguments.node, "cat", f"{log_directory}/{n}")
        if n.endswith(".gz"):
            data = gzip.decompress(data)
        for line in data.split(b"\n"):
            if not line:
                continue
            parts = line.split(b" ", 3)
            if len(parts) < 3:
                continue
            timestamp, _stream, tag = parts[0], parts[1], parts[2]
            message = parts[3] if len(parts) == 4 else b""
            if since is not None and cri_ns(timestamp.decode()) < since:
                partial = b""
                continue
            if tag == b"P":
                partial += message
                continue
            out.write(partial + message + b"\n")
            partial = b""
    if partial:
        out.write(partial + b"\n")


if __name__ == "__main__":
    main()
