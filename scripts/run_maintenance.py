#!/usr/bin/env python3
"""Run Relive's maintenance job on a schedule, imitating short-lived compute.

Every round starts one JVM in a private temporary directory with a heap limit and a wall-clock limit, as a
function platform would; a round that exceeds its limit is killed. Rounds may overlap on purpose: the job's lease
and publication checks, not the scheduler, keep concurrent rounds correct. Each round appends one JSON line with
its outcome, resource use and the job's per-shard reports.
"""

import argparse
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time


def rss_bytes(pid):
    """Peak resident bytes of a process from /proc, or 0 after it exits."""
    try:
        with open(f"/proc/{pid}/status") as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def directory_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def command(args, temporary):
    launch = [args.java, f"-Xmx{args.memory_mb}m", "-jar", args.jar, args.config, "--temporary", temporary]
    for shard in args.shard:
        launch += ["--shard", shard]
    return launch + args.job_argument


def round_once(args, number, rng):
    """Run one round to completion, the time limit, an injected kill, or an oversized temporary directory."""
    record = {"round": number, "started_at": time.time()}
    temporary = tempfile.mkdtemp(prefix=f"relive-maintenance-{number}-", dir=args.work_root)
    kill_after = None
    if args.kill_probability and rng.random() < args.kill_probability:
        kill_after = rng.uniform(0, args.timeout)
    try:
        started = time.monotonic()
        process = subprocess.Popen(command(args, temporary), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                   start_new_session=True)
        streams = {}

        def drain(name, pipe):
            streams[name] = pipe.read()

        readers = [threading.Thread(target=drain, args=(name, pipe), daemon=True)
                   for name, pipe in (("stdout", process.stdout), ("stderr", process.stderr))]
        for reader in readers:
            reader.start()
        outcome = "completed"
        peak_rss = peak_temporary = 0
        while process.poll() is None:
            peak_rss = max(peak_rss, rss_bytes(process.pid))
            peak_temporary = max(peak_temporary, directory_bytes(temporary))
            elapsed = time.monotonic() - started
            if elapsed > args.timeout:
                outcome = "timeout"
            elif kill_after is not None and elapsed > kill_after:
                outcome = "injected_kill"
            elif args.temporary_mb and peak_temporary > args.temporary_mb << 20:
                outcome = "temporary_limit"
            if outcome != "completed":
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                break
            time.sleep(args.poll)
        for reader in readers:
            reader.join(timeout=10)
        process.stdout.close()
        process.stderr.close()
        record.update(outcome=outcome, exit_code=process.returncode, seconds=time.monotonic() - started,
                      peak_rss_bytes=peak_rss, peak_temporary_bytes=max(peak_temporary, directory_bytes(temporary)))
        record["shards"] = [json.loads(line) for line in streams.get("stdout", "").splitlines() if line.startswith("{")]
        if outcome == "completed" and process.returncode != 0:
            record["outcome"] = "failed"
        if record["outcome"] != "completed":
            errors = streams.get("stderr", "")
            # The exception message leads and the innermost cause trails a Java stack trace.
            record["stderr"] = errors if len(errors) <= 4000 else errors[:2000] + "\n...\n" + errors[-2000:]
    except OSError as error:
        record.update(outcome="start_failed", error=str(error))
    finally:
        shutil.rmtree(temporary, ignore_errors=True)
    return record


def parse(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jar", required=True, help="relive-compactor.jar")
    parser.add_argument("--config", required=True, help="client.yaml naming the index, storage and maintenance limits")
    parser.add_argument("--java", default="java")
    parser.add_argument("--shard", action="append", default=[], help="limit rounds to a shard, as an event source would")
    parser.add_argument("--interval", type=float, default=30, help="seconds between round starts")
    parser.add_argument("--runs", type=int, default=0, help="stop after this many rounds; 0 runs until interrupted")
    parser.add_argument("--timeout", type=float, default=900, help="seconds before a round is killed")
    parser.add_argument("--memory-mb", type=int, default=2048)
    parser.add_argument("--temporary-mb", type=int, default=0, help="kill rounds whose temporary directory exceeds this; 0 disables")
    parser.add_argument("--max-concurrent", type=int, default=1, help="rounds allowed to overlap")
    parser.add_argument("--kill-probability", type=float, default=0, help="chance that a round is killed at a random time")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--poll", type=float, default=0.2, help="seconds between resource samples")
    parser.add_argument("--work-root", default=None, help="parent of per-round temporary directories; defaults to TMPDIR")
    parser.add_argument("--log", required=True, help="JSON lines, one per round")
    parser.add_argument("--job-argument", action="append", default=[], help="extra argument for the maintenance job")
    args = parser.parse_args(argv)
    if args.interval < 0 or args.timeout <= 0 or args.memory_mb < 64 or args.max_concurrent < 1 or not 0 <= args.kill_probability <= 1:
        parser.error("invalid interval, timeout, memory, concurrency or probability")
    return args


def main(argv=None):
    args = parse(argv if argv is not None else sys.argv[1:])
    if args.work_root is not None:
        os.makedirs(args.work_root, exist_ok=True)
    rng = random.Random(args.seed)
    lock = threading.Lock()
    slots = threading.Semaphore(args.max_concurrent)
    stopping = threading.Event()
    failures = []

    def execute(number, round_rng):
        try:
            record = round_once(args, number, round_rng)
            with lock:
                with open(args.log, "a") as log:
                    log.write(json.dumps(record, sort_keys=True) + "\n")
                if record["outcome"] not in ("completed", "injected_kill", "timeout", "temporary_limit"):
                    failures.append(record)
        finally:
            slots.release()

    # SIGTERM or SIGINT stops scheduling; rounds already started run to completion or their limit.
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(stop_signal, lambda *_: stopping.set())
    threads = []
    number = 0
    next_start = time.monotonic()
    try:
        while not stopping.is_set() and (args.runs == 0 or number < args.runs):
            wait = next_start - time.monotonic()
            if wait > 0 and stopping.wait(wait):
                break
            next_start += args.interval
            if not slots.acquire(blocking=False):
                # A scheduler skips a tick rather than queueing rounds; the next tick compensates.
                continue
            number += 1
            thread = threading.Thread(target=execute, args=(number, random.Random(rng.getrandbits(64))), daemon=True)
            thread.start()
            threads.append(thread)
    except KeyboardInterrupt:
        stopping.set()
    for thread in threads:
        thread.join()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
