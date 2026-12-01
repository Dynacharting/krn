#!/usr/bin/env python3
"""ENC-1803: windows on krn_engine_server fire, on the connectors' logical clock.

The reference plugin's connectors stamp tick n with
    eventTimeNs = ORIGIN + n * tickMs      (ORIGIN = 2026-01-01T00:00:00Z, tickMs = 100)
so a window over their streams closes buckets on that grid, never on the wall
clock. This starts `krn_engine_server 0 <conf>` TWICE and, in each run,
subscribes over a real WebSocket to

  key 1: TumblingWindow(periodMs=500) -> VectorReducer(max) over SYN `counter`
  key 2: BucketTime(ms=500) sampling REF `sample`

Both connectors start at boot, so the n-th tick of a stream is tick n whatever
the machine did. Each bucket is checked against the closed form:

  bucketStartMs = ORIGIN_MS + 500 k              (on the logical grid)
  key 1 value   = 5k + 4                         (max counter = the bucket's last tick)
  key 2 value   = 100 + 5k + 4                   (sample as of the bucket's last tick)

and the (bucketStartMs -> value) pairs the two runs share must be identical.
Before ENC-1803 the connectors stamped no time and both windows were silent.

Usage: engine_server_window_test.py <path-to-krn_engine_server>
"""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from engine_server_reference_test import WsClient, free_port, strict_loads  # noqa: E402

BOOT_TIMEOUT_S = 20
READ_TIMEOUT_S = 30
WANT_PER_KEY = 4
ORIGIN_MS = 1767225600000       # LogicalClock::kDefaultOriginNs / 1e6
TICK_MS = 100                   # the connectors' default tickMs
PERIOD_MS = 500
TICKS_PER_BUCKET = PERIOD_MS // TICK_MS
REF_BASE = 100.0

REQUESTS = [
    {"key": 1, "streamKey": "SYN", "field": "counter",
     "pipeline": [{"type": "TumblingWindow", "periodMs": PERIOD_MS},
                  {"type": "VectorReducer", "fn": "max"}]},
    {"key": 2, "streamKey": "REF", "field": "sample",
     "node": {"type": "BucketTime", "ms": PERIOD_MS,
              "child": {"type": "AtomicAccessor", "streamKey": "REF", "field": "sample"}}},
]
BASE = {1: 0.0, 2: REF_BASE}


def run_once(server, label, problems):
    """One server run; returns {key: {bucketStartMs: value}}."""
    got = {1: {}, 2: {}}
    port = free_port()
    with tempfile.TemporaryDirectory() as workdir:
        conf = os.path.join(workdir, "engine_server.conf")
        with open(conf, "w") as fh:
            fh.write("wsPort=%d\nthreadPoolSize=2\nmetricsEnabled=false\n" % port)
        env = dict(os.environ)
        for key in ("FORUM_URL", "FORUM_TENANT_ID", "FORUM_AGENT_TOKEN"):
            env.pop(key, None)
        log = open(os.path.join(workdir, "server.log"), "w+b")
        argv = [server, "0", conf]
        print("[%s] $ %s" % (label, " ".join(argv)))
        proc = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT,
                                cwd=workdir, env=env)
        rc = None
        try:
            deadline = time.time() + BOOT_TIMEOUT_S
            while time.time() < deadline and proc.poll() is None:
                with open(log.name, "rb") as fh:
                    if b"listening" in fh.read():
                        break
                time.sleep(0.1)
            if proc.poll() is not None:
                problems.append("[%s] server exited during boot (rc=%s)" % (label, proc.returncode))
                return got
            ws = WsClient(port)
            ws.send_text(json.dumps({"type": "subscribe", "requests": REQUESTS}))
            deadline = time.time() + READ_TIMEOUT_S
            while time.time() < deadline and min(len(v) for v in got.values()) < WANT_PER_KEY:
                try:
                    msg = ws.recv_text()
                except (OSError, RuntimeError) as ex:
                    problems.append("[%s] reading updates failed: %s" % (label, ex))
                    break
                print("[%s] <<< %s" % (label, msg))
                try:
                    frame = strict_loads(msg)
                except ValueError as ex:
                    problems.append("[%s] not strict JSON (%s): %s" % (label, ex, msg))
                    break
                if frame.get("type") == "error":
                    problems.append("[%s] server error frame: %s" % (label, msg))
                    break
                if frame.get("type") != "update":
                    continue
                k = frame.get("key")
                if k not in got:
                    problems.append("[%s] update for unknown key: %s" % (label, msg))
                    continue
                start = frame.get("bucketStartMs")
                v = frame.get("value")
                if not isinstance(start, int) or isinstance(start, bool):
                    problems.append("[%s] key %d: no integer bucketStartMs: %s" % (label, k, msg))
                    continue
                if not isinstance(v, (int, float)) or isinstance(v, bool):
                    problems.append("[%s] key %d: non-numeric value: %s" % (label, k, msg))
                    continue
                off = start - ORIGIN_MS
                if off < 0 or off % PERIOD_MS != 0:
                    problems.append("[%s] key %d: bucketStartMs %d is not on the logical "
                                    "grid ORIGIN_MS + %d k" % (label, k, start, PERIOD_MS))
                    continue
                bucket = off // PERIOD_MS
                want = BASE[k] + bucket * TICKS_PER_BUCKET + (TICKS_PER_BUCKET - 1)
                if v != want:
                    problems.append("[%s] key %d bucket %d: value %r, closed form %r"
                                    % (label, k, bucket, v, want))
                if start in got[k]:
                    problems.append("[%s] key %d: bucket %d emitted twice" % (label, k, bucket))
                got[k][start] = v
            ws.close()
            for k in got:
                if len(got[k]) < WANT_PER_KEY:
                    problems.append("[%s] key %d: %d buckets, wanted %d"
                                    % (label, k, len(got[k]), WANT_PER_KEY))
            proc.send_signal(signal.SIGTERM)
            try:
                rc = proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                problems.append("[%s] server did not exit within 15s of SIGTERM" % label)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            log.seek(0)
            out = log.read().decode("utf-8", "replace")
            log.close()
    if rc not in (None, 0):
        problems.append("[%s] exit code after SIGTERM was %d" % (label, rc))
    if "no event time" in out:
        problems.append("[%s] a window logged that it dropped untimed values" % label)
    print("[%s] buckets: %s" % (label, {k: sorted(v.items()) for k, v in got.items()}))
    return got


def main():
    if len(sys.argv) != 2:
        print("usage: engine_server_window_test.py <krn_engine_server>", file=sys.stderr)
        return 2
    problems = []
    server = os.path.abspath(sys.argv[1])   # the server runs with cwd=workdir
    a = run_once(server, "run1", problems)
    b = run_once(server, "run2", problems)
    for k in (1, 2):
        shared = sorted(set(a[k]) & set(b[k]))
        if not shared and a[k] and b[k]:
            print("key %d: the two runs share no bucket (boot timing); closed form still checked" % k)
        for start in shared:
            if a[k][start] != b[k][start]:
                problems.append("key %d bucket %d: run1 %r != run2 %r"
                                % (k, start, a[k][start], b[k][start]))
        print("key %d: %d buckets shared by both runs, all identical unless reported" % (k, len(shared)))
    for problem in problems:
        print("FAIL: %s" % problem, file=sys.stderr)
    print("PASS" if not problems else "FAILED")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
