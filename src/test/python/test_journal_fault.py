"""Test-only local syscall checks for the cloud recovery injector."""
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest


class JournalFaultTest(unittest.TestCase):
    def test_stops_at_the_selected_boundary_and_requires_explicit_continuation(self):
        source = Path(__file__).resolve().parents[1] / "native"
        with tempfile.TemporaryDirectory(prefix="relive-fault-") as temporary:
            root = Path(temporary)
            injector, check = root / "fault.so", root / "check"
            flags = ["cc", "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror"]
            subprocess.run(flags + ["-shared", "-fPIC", str(source / "journal_fault.c"), "-ldl", "-o", str(injector)],
                           check=True, capture_output=True, timeout=30)
            subprocess.run(flags + [str(source / "journal_fault_check.c"), "-o", str(check)],
                           check=True, capture_output=True, timeout=30)
            for mode, operation in [("prefix", "prefix"), ("before", "rename"), ("after", "rename"),
                                    ("before", "renameat"), ("after", "renameat"), ("unlink", "unlink")]:
                with self.subTest(mode=mode, operation=operation):
                    state = root / (mode + "-" + operation); state.mkdir()
                    (state / "journal").write_bytes(b"HEADHEAD")
                    (state / "journal.end").write_bytes(b"old")
                    (state / "pending").write_bytes(b"new")
                    (state / "output.sst").write_bytes(b"uploaded")
                    (state / "arm").touch()
                    env = dict(os.environ, LD_PRELOAD=str(injector), RELIVE_TEST_MODE=mode,
                               RELIVE_TEST_JOURNAL=str(state / "journal"),
                               RELIVE_TEST_RENAME=str(state / "journal.end"), RELIVE_TEST_UNLINK_PARENT=str(state),
                               RELIVE_TEST_ARM=str(state / "arm"), RELIVE_TEST_PAUSED=str(state / "paused"),
                               RELIVE_TEST_RESUME=str(state / "resume"), RELIVE_TEST_SKIP="0")
                    child = subprocess.Popen([str(check), str(state), operation], env=env,
                                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    try:
                        deadline = time.monotonic() + 5
                        while not (state / "paused").exists() or Path(f"/proc/{child.pid}/stat").read_text().split()[2] != "T":
                            self.assertIsNone(child.poll(), "Injector exited before stopping")
                            self.assertLess(time.monotonic(), deadline, "Injector did not stop")
                            time.sleep(.01)
                        self.assertFalse((state / "done").exists())
                        if mode == "prefix":
                            self.assertEqual(b"HEADHEADabcdefgh", (state / "journal").read_bytes())
                        elif mode == "unlink":
                            self.assertTrue((state / "output.sst").exists())
                        else:
                            self.assertEqual(b"new" if mode == "after" else b"old", (state / "journal.end").read_bytes())
                        before = {name: (state / name).read_bytes() for name in ("journal", "journal.end", "output.sst")}
                        child.send_signal(signal.SIGCONT); time.sleep(.05)
                        self.assertFalse((state / "done").exists(), "SIGCONT alone must not release the boundary")
                        for name, data in before.items(): self.assertEqual(data, (state / name).read_bytes())
                        (state / "resume").touch(); child.send_signal(signal.SIGCONT)
                        self.assertEqual(0, child.wait(timeout=5))
                        self.assertTrue((state / "done").exists())
                        if mode == "prefix": self.assertEqual(b"HEADHEADabcdefghijklmnop", (state / "journal").read_bytes())
                        elif mode == "unlink": self.assertFalse((state / "output.sst").exists())
                        else: self.assertEqual(b"new", (state / "journal.end").read_bytes())
                    finally:
                        if child.poll() is None: child.kill()
                        child.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
