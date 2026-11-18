#!/usr/bin/env python3
"""Bounded real-CFS/COS process-loss checks with fixed independent historical answers."""

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import os
from pathlib import Path
import signal
import subprocess
import threading
import time
from urllib.parse import urlparse

CASES = [("pause-prefix", "prefix", "journal", 0, True),
         ("kill-prefix", "prefix", "journal", 0, False),
         ("kill-end-before", "before", "journal.end", 0, False),
         ("kill-end-after", "after", "journal.end", 0, False),
         ("pause-compaction-output", "unlink", "compaction", 0, True),
         ("kill-layout-after", "after", "layout", 0, False),
         ("kill-compaction-before", "before", "layout", 1, False),
         ("kill-compaction-after", "after", "layout", 1, False)]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def call(address, path, body=None):
    target = urlparse(address)
    connection = http.client.HTTPConnection(target.hostname, target.port, timeout=15)
    try:
        connection.request("GET" if body is None else "POST", path,
                           None if body is None else json.dumps(body), {"Content-Type": "application/json"})
        response = connection.getresponse()
        payload = response.read(8 * 1024 * 1024 + 1)
        if len(payload) > 8 * 1024 * 1024:
            raise AssertionError("Oversized probe response")
        if path == "/stream" and response.status == 200:
            return response.status, point_result(payload, body["ts"])
        return response.status, json.loads(payload)
    finally:
        connection.close()


def checked(address, path, body=None):
    status, result = call(address, path, body)
    if status != 200:
        raise AssertionError((path, status, result))
    return result


def query(ts):
    return {"ts": ts, "scans": [{"lower": "100001", "lowerInclusive": True,
            "upper": "100001", "upperInclusive": True, "descending": False, "limit": 1}]}


def point_result(payload, ts):
    """Collect one point result; the probe compares the exact row with its historical oracle."""
    if not payload.endswith(b"\n"):
        raise AssertionError("Unterminated Relive stream frame")
    frames = [json.loads(line) for line in payload.decode("utf-8").split("\n")[:-1]]
    if not 2 <= len(frames) <= 3:
        raise AssertionError(("Incomplete or oversized point stream", frames))
    header, end = frames[0], frames[-1]
    if (header != {"ts": ts, "scans": 1} or type(header["ts"]) is not int
            or type(header["scans"]) is not int):
        raise AssertionError(("Wrong point stream header", header))
    entries = []
    if len(frames) == 3:
        row = frames[1]
        if (not isinstance(row, dict) or set(row) != {"scan", "entry"}
                or type(row["scan"]) is not int or row["scan"] != 0):
            raise AssertionError(("Wrong point stream row", row))
        entries.append(row["entry"])
    if (end != {"done": True, "counts": [len(entries)]} or end["done"] is not True
            or type(end["counts"][0]) is not int):
        raise AssertionError(("Wrong point stream completion", end))
    return {"ts": ts, "scans": [entries]}


def history(address, published=False):
    # Explicit answers, not a second implementation of timestamp selection or Trace replay.
    answers = [(15, 10, "aa"), (25, 25 if published else 20, "ff" if published else "bb"),
               (35, None, None), (45, 40, "")]
    for snapshot, version, value in answers:
        expected = [] if version is None else [{"key": "100001", "ts": version, "value": value}]
        actual = checked(address, "/stream", query(snapshot))
        if actual != {"ts": snapshot, "scans": [expected]}:
            raise AssertionError((snapshot, expected, actual))


def case(args, name, mode, target, skip, resume):
    maintenance = target in ("layout", "compaction")
    output = args.output / name
    output.mkdir()
    (output / "tmp").mkdir()
    settings = dict(args.settings, cfs_directory=str(output / "state"),
                    l1_uri=args.settings["l1_uri"].rstrip("/") + "/" + args.output.name + "/" + name + "/")
    config = output / "config.json"
    save(config, settings)
    state = output / "state"
    report = {"status": "failed", "case": name, "settings": settings, "config_sha256": digest(config),
              "fault_mode": mode, "fault_target": target, "skip_renames": skip, "resume": resume,
              "resources": [], "commands": [], "secondary_errors": []}
    processes, logs = [], []
    stop = threading.Event()
    start = time.monotonic()

    def sample():
        ticks = os.sysconf("SC_CLK_TCK")
        while not stop.wait(0.5):
            entries = []
            for pid in [os.getpid()] + [process.pid for process in list(processes) if process.poll() is None]:
                try:
                    fields = Path(f"/proc/{pid}/stat").read_text().split()
                    entries.append({"pid": pid, "state": fields[2],
                                    "rss": int(fields[23]) * os.sysconf("SC_PAGE_SIZE"),
                                    "cpu_seconds": (int(fields[13]) + int(fields[14])) / ticks})
                except FileNotFoundError:
                    pass
            owned = {str(entry["pid"]) for entry in entries}
            locks = [line for line in Path("/proc/locks").read_text().splitlines()
                     if any(pid in line.split() for pid in owned)]
            report["resources"].append({"elapsed_seconds": time.monotonic() - start,
                                       "processes": entries, "owned_posix_locks": locks})
            if time.monotonic() - start > 180 or sum(p["rss"] for p in entries) > 1024**3:
                report["watchdog"] = "180-second execution or 1-GiB aggregate RSS limit exceeded"
                for process in list(processes):
                    if process.poll() is None:
                        process.kill()
                return

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)

    def launch(label, fault=False):
        env = os.environ.copy()
        env["TMPDIR"] = str(output / "tmp")
        env["JAVA_TOOL_OPTIONS"] = ("-XX:-UsePerfData -XX:ActiveProcessorCount=8 -Djava.io.tmpdir="
                                    + str(output / "tmp") + " -XX:ErrorFile=" + str(output / "hs_err_pid%p.log"))
        if fault:
            env.update(LD_PRELOAD=str(args.injector), RELIVE_TEST_MODE=mode,
                       RELIVE_TEST_JOURNAL=str(state / "journal"), RELIVE_TEST_RENAME=str(state / target),
                       RELIVE_TEST_UNLINK_PARENT=str(state),
                       RELIVE_TEST_SKIP=str(skip), RELIVE_TEST_ARM=str(output / "arm"),
                       RELIVE_TEST_RESUME=str(output / "resume"),
                       RELIVE_TEST_PAUSED=str(output / "paused"))
        command = ["java", "-Xmx256m", "-Drelive.memtable.bytes=4194304", "-Drelive.block.cache.bytes=0",
                   "-jar", str(args.jar), str(config), "0"]
        report["commands"].append({"label": label, "command": command, "fault_injection": fault})
        path = output / (label + ".log")
        log = path.open("x"); logs.append(log)
        process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for line in path.read_text().splitlines():
                if line.startswith("LISTENING "):
                    return process, line[10:]
            if process.poll() is not None:
                raise AssertionError((label, process.returncode, path.read_text()))
            time.sleep(0.05)
        raise TimeoutError("30-second startup budget exceeded")

    def await_level_one():
        deadline = time.monotonic() + 45
        while True:
            envelope = json.loads((state / "layout").read_text())
            inventory = json.loads(envelope["body"])
            if inventory["runs"] and all(run["level"] == 1 for run in inventory["runs"]):
                return
            if time.monotonic() > deadline:
                raise TimeoutError("Idle survivor did not resume compaction within 45 seconds")
            time.sleep(0.1)

    try:
        (output / "mountstats-before.txt").write_text(Path("/proc/self/mountstats").read_text())
        writer, a = launch("writer", True)
        survivor, b = launch("survivor")
        for index, (ts, value) in enumerate([(40, ""), (30, None), (20, "bb"), (10, "aa")]):
            checked(a, "/write", {"rows": [{"key": "100001", "ts": ts, "value": value}]})
            if maintenance and index < 3:
                checked(a, "/flush", {})
        history(a); history(b)
        report["writer_before"] = checked(a, "/stats")
        report["survivor_before"] = checked(b, "/stats")
        (output / "journal-before.bin").write_bytes((state / "journal").read_bytes())
        (output / "end-before.json").write_bytes((state / "journal.end").read_bytes())
        (output / "arm").write_text("armed\n")
        request = pool.submit(call, a, "/flush" if maintenance else "/write",
                              {} if maintenance else {"rows": [{"key": "100001", "ts": 25, "value": "ff"}]})
        deadline = time.monotonic() + 30
        while not (output / "paused").exists() or Path(f"/proc/{writer.pid}/stat").read_text().split()[2] != "T":
            if writer.poll() is not None or time.monotonic() > deadline:
                raise AssertionError("Injector did not reach the required boundary")
            time.sleep(0.05)
        report["pause_stage"] = (output / "paused").read_text()
        report["journal_at_pause_bytes"] = (state / "journal").stat().st_size
        (output / "end-at-pause.json").write_bytes((state / "journal.end").read_bytes())
        if not maintenance:
            end_before = json.loads((output / "end-before.json").read_text())["body"]
            end_paused = json.loads((output / "end-at-pause.json").read_text())["body"]
            if (mode == "after") != (int(end_paused) > int(end_before)):
                raise AssertionError("Injector failed to hold the intended journal publication boundary")
        if target == "journal":
            before = time.monotonic()
            status, body = call(b, "/stream", query(25))
            report["paused_reader"] = {"status": status, "body": body, "seconds": time.monotonic() - before}
            if status != 503 or "lock" not in str(body).lower():
                raise AssertionError("Paused lock holder was bypassed")
        recovered_at = time.monotonic()
        if target == "compaction":
            await_level_one()
            report["takeover_while_original_paused_seconds"] = time.monotonic() - recovered_at
            history(b)
            winning_publication = {name: (state / name).read_bytes() for name in ("layout", "journal", "journal.end")}
            report["winning_publication_sha256"] = {name: hashlib.sha256(data).hexdigest()
                                                    for name, data in winning_publication.items()}
        if resume:
            (output / "resume").write_text("continue\n")
            writer.send_signal(signal.SIGCONT)
        else:
            writer.kill(); writer.wait(timeout=10)
        try:
            status, body = request.result(timeout=20)
            report["interrupted_request"] = {"status": status, "body": body}
            if resume and not maintenance and status != 200 or not resume and not skip and status == 200:
                raise AssertionError("Unexpected ACK at the selected syscall boundary")
        except (OSError, http.client.HTTPException) as error:
            report["interrupted_request"] = {"unknown_outcome": repr(error)}
            if resume and not maintenance:
                raise
        if maintenance:
            await_level_one()
            report["automatic_maintenance_seconds"] = time.monotonic() - recovered_at
        if target == "compaction":
            deadline = time.monotonic() + 15
            while True:
                stats = checked(a, "/stats")
                if not stats["backgroundCompacting"]:
                    report["superseded_compactor_after"] = stats
                    if stats["objectStorage"]["callsByOperation"].get("DeleteObject", 0) < 1:
                        raise AssertionError("Superseded compactor did not discard its unpublished COS output")
                    if stats["supersededCompactionReadBytes"] <= 0 or stats["supersededCompactionWriteBytes"] <= 0:
                        raise AssertionError("Superseded compaction cost was not recorded")
                    for artifact, data in winning_publication.items():
                        if (state / artifact).read_bytes() != data:
                            raise AssertionError("Superseded compactor republished " + artifact)
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("Resumed superseded compactor did not finish")
                time.sleep(0.1)
        published = not maintenance and (resume or mode == "after")
        history(b, published)
        report["survivor_after"] = checked(b, "/stats")
        if not maintenance and not published:
            if (state / "journal").read_bytes() != (output / "journal-before.bin").read_bytes():
                raise AssertionError("Recovery did not preserve exactly the acknowledged prefix")
        survivor.kill(); survivor.wait(timeout=10)
        if writer.poll() is None:
            writer.kill(); writer.wait(timeout=10)
        replacement, c = launch("replacement")
        history(c, published)
        checked(c, "/write", {"rows": [{"key": "100001", "ts": 50, "value": "cc"}]})
        history(c, published)
        if checked(c, "/stream", query(50))["scans"] != [[{"key": "100001", "ts": 50, "value": "cc"}]]:
            raise AssertionError("Replacement cannot continue writing")
        report["replacement_after"] = checked(c, "/stats")
        if "watchdog" in report:
            raise AssertionError(report["watchdog"])
        report["status"] = "passed"
    except BaseException as error:
        report["first_error"] = repr(error)
        report["first_error_elapsed_seconds"] = time.monotonic() - start
        (output / "locks-at-failure.txt").write_text(Path("/proc/locks").read_text())
        diagnostic = time.monotonic()
        for process in processes:
            if process.poll() is None:
                process.send_signal(signal.SIGQUIT)
        time.sleep(8)
        report["failure_diagnostic_seconds"] = time.monotonic() - diagnostic
        report["post_failure_observations"] = []
        # Diagnostic reads never turn the failed case into a pass or retry an unknown write.
        for label, address in [("writer", locals().get("a")), ("survivor", locals().get("b"))]:
            if address is None:
                continue
            try:
                status, body = call(address, "/stats")
                report["post_failure_observations"].append({"instance": label, "status": status, "body": body})
            except Exception as observation:
                report["post_failure_observations"].append({"instance": label, "error": repr(observation)})
        raise
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired as error:
                report["secondary_errors"].append(repr(error))
        stop.set(); sampler.join(timeout=2)
        pool.shutdown(wait=False, cancel_futures=True)
        for log in logs:
            log.close()
        report["elapsed_seconds"] = time.monotonic() - start
        report["cfs_bytes_at_end"] = sum(p.stat().st_size for p in output.rglob("*") if p.is_file())
        if report["secondary_errors"] or report["cfs_bytes_at_end"] > 16 * 1024**2:
            report["status"] = "failed"
        (output / "mountstats-after.txt").write_text(Path("/proc/self/mountstats").read_text())
        save(output / "report.json", report)
    if report["status"] != "passed":
        raise AssertionError("Case cleanup or CFS size bound failed; see report.json")
    return {"case": name, "status": report["status"], "elapsed_seconds": report["elapsed_seconds"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "injector", "config", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--case", choices=[case[0] for case in CASES], help="Run one failure diagnostic; default: all cases")
    args = parser.parse_args()
    for name in ("jar", "injector", "config", "output"):
        setattr(args, name, getattr(args, name).resolve())
    mount = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", str(args.output.parent)], text=True).strip()
    if mount not in ("nfs", "nfs4"):
        raise ValueError("Probe output and runtime state require NFS; no local fallback")
    args.output.mkdir()
    args.settings = json.loads(args.config.read_text())
    runtime = (args.config.parent / args.settings["runtime_config"]).resolve()
    (args.output / "runtime.yaml").write_bytes(runtime.read_bytes())
    args.settings["runtime_config"] = str(args.output / "runtime.yaml")
    cases = [case for case in CASES if args.case is None or case[0] == args.case]
    report = {"status": "failed", "jar_sha256": digest(args.jar), "injector_sha256": digest(args.injector),
              "script_sha256": digest(Path(__file__)), "config_sha256": digest(args.config),
              "runtime_sha256": digest(runtime), "selected_cases": [case[0] for case in cases],
              "cases": [], "cpu_affinity": sorted(os.sched_getaffinity(0)),
              "bounds": {"case_seconds": 180, "setup_seconds_per_process": 30, "shutdown_seconds_per_process": 10,
                         "aggregate_rss_bytes": 1024**3, "heap_per_process_mib": 256, "block_cache_bytes": 0,
                         "cfs_bytes_per_case": 16 * 1024**2, "planned_cos_bytes_per_case": 1024**2,
                         "planned_cos_requests_per_case": 1000},
              "scope": "One host/NFS client, actual cloud state, controlled syscall pauses and process loss; no host loss, lease revocation, power loss, autoscaling, Trace replay or performance certification",
              "io_counters": "SDK Stats omit activity after the last sample of killed processes; mountstats are host-wide, not billed requests"}
    save(args.output / "scope.json", report)
    try:
        for spec in cases:
            report["active_case"] = spec[0]
            result = case(args, *spec)
            if result["case"] != spec[0]:
                raise AssertionError("Case report identity differs from the selected case")
            report["cases"].append(result)
            del report["active_case"]
        report["status"] = "passed"
    except BaseException as error:
        report["first_error"] = repr(error)
        raise
    finally:
        save(args.output / "summary.json", report)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
