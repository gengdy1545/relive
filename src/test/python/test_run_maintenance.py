import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import run_maintenance  # noqa: E402


class RunMaintenanceTest(unittest.TestCase):
    """The launcher against a stand-in for the JVM that records its arguments and misbehaves on request."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = self.directory.name
        self.log = os.path.join(self.root, "rounds.jsonl")

    def java(self, body):
        path = os.path.join(self.root, "java")
        with open(path, "w") as script:
            script.write("#!%s\nimport os, sys, time\n%s\n" % (sys.executable, textwrap.dedent(body)))
        os.chmod(path, stat.S_IRWXU)
        return path

    def run_rounds(self, java, *extra):
        return run_maintenance.main(["--jar", "job.jar", "--config", "client.yaml", "--java", java, "--log", self.log,
                                     "--work-root", os.path.join(self.root, "work"), "--interval", "0.05", "--poll", "0.02", *extra])

    def records(self):
        with open(self.log) as log:
            return [json.loads(line) for line in log]

    def test_each_round_reports_and_gets_its_own_temporary_directory(self):
        java = self.java("""
            assert sys.argv[1] == "-Xmx512m" and sys.argv[2:5] == ["-jar", "job.jar", "client.yaml"]
            temporary = sys.argv[sys.argv.index("--temporary") + 1]
            open(os.path.join(temporary, "probe"), "w").write("x" * 1000)
            print('{"shard": "a", "leased": true, "args": %s}' % str(len(sys.argv)))
            print("not json")
            """)
        self.assertEqual(0, self.run_rounds(java, "--runs", "3", "--memory-mb", "512", "--shard", "a", "--job-argument=--no-lower"))
        records = self.records()
        self.assertEqual(3, len(records))
        for record in records:
            self.assertEqual("completed", record["outcome"])
            self.assertEqual([{"shard": "a", "leased": True, "args": 10}], record["shards"])
            self.assertGreaterEqual(record["peak_temporary_bytes"], 1000)
        self.assertEqual([], os.listdir(os.path.join(self.root, "work")))

    def test_failures_and_time_limits_are_reported_not_retried(self):
        java = self.java("""
            if "--fail" in sys.argv:
                sys.stderr.write("broken input\\n")
                sys.exit(1)
            time.sleep(30)
            """)
        self.assertEqual(1, self.run_rounds(java, "--runs", "1", "--job-argument=--fail"))
        failed = self.records()[0]
        self.assertEqual(("failed", 1), (failed["outcome"], failed["exit_code"]))
        self.assertIn("broken input", failed["stderr"])
        started = time.monotonic()
        self.assertEqual(0, self.run_rounds(java, "--runs", "1", "--timeout", "0.5"))
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual("timeout", self.records()[1]["outcome"])

    def test_injected_kills_and_temporary_limits_end_the_round(self):
        java = self.java("""
            temporary = sys.argv[sys.argv.index("--temporary") + 1]
            if "--fill" in sys.argv:
                open(os.path.join(temporary, "big"), "wb").write(b"0" * (2 << 20))
            time.sleep(30)
            """)
        self.assertEqual(0, self.run_rounds(java, "--runs", "1", "--kill-probability", "1", "--timeout", "1", "--seed", "3"))
        self.assertEqual("injected_kill", self.records()[0]["outcome"])
        self.assertEqual(0, self.run_rounds(java, "--runs", "1", "--temporary-mb", "1", "--timeout", "20", "--job-argument=--fill"))
        self.assertEqual("temporary_limit", self.records()[1]["outcome"])

    def test_overlapping_rounds_run_together_and_a_busy_scheduler_skips_ticks(self):
        java = self.java("time.sleep(0.6)")
        self.assertEqual(0, self.run_rounds(java, "--runs", "2", "--max-concurrent", "2"))
        starts = sorted(record["started_at"] for record in self.records())
        self.assertLess(starts[1] - starts[0], 0.5)
        open(self.log, "w").close()
        self.assertEqual(0, self.run_rounds(java, "--runs", "2", "--max-concurrent", "1"))
        starts = sorted(record["started_at"] for record in self.records())
        self.assertGreater(starts[1] - starts[0], 0.55)

    def test_a_termination_signal_stops_scheduling_and_waits_for_the_running_round(self):
        java = self.java("time.sleep(1)")
        launcher = subprocess.Popen([sys.executable, os.path.join(ROOT, "scripts", "run_maintenance.py"), "--jar", "job.jar",
                                     "--config", "client.yaml", "--java", java, "--log", self.log, "--interval", "0.1",
                                     "--poll", "0.02"], start_new_session=True)
        time.sleep(0.5)
        launcher.send_signal(signal.SIGTERM)
        self.assertEqual(0, launcher.wait(timeout=20))
        records = self.records()
        self.assertEqual(["completed"], [record["outcome"] for record in records])

    def test_invalid_settings_are_rejected(self):
        for bad in (["--timeout", "0"], ["--max-concurrent", "0"], ["--kill-probability", "2"], ["--memory-mb", "1"]):
            with self.assertRaises(SystemExit):
                run_maintenance.parse(["--jar", "j", "--config", "c", "--log", "l", *bad])


if __name__ == "__main__":
    unittest.main()
