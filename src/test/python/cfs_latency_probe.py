#!/usr/bin/env python3
"""Bounded syscall latency diagnostic on an existing NFS mount, with no local fallback."""

import fcntl
import json
import os
from pathlib import Path
import statistics
import sys
import time


def main():
    output = Path(sys.argv[1]).resolve()
    mounts = [line for line in Path('/proc/self/mountinfo').read_text().splitlines()
              if ' - nfs' in line and output.is_relative_to(line.split()[4])]
    if not mounts:
        raise ValueError('Output must be on a mounted NFS filesystem')
    output.mkdir(exist_ok=False)
    started = time.monotonic()
    report = {'mounts': mounts, 'rounds': 32, 'timeout_seconds': 60,
              'max_payload_bytes': 4096, 'load_before': os.getloadavg(),
              'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
              'status': 'failed', 'samples_ms': {}}
    before = Path('/proc/self/mountstats').read_text()
    path = output / 'payload'
    payload = bytes(range(256)) * 16
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    try:
        assert os.write(fd, payload) == len(payload)
        os.fsync(fd)

        def read_open():
            assert path.read_bytes() == payload

        def read_fd():
            assert os.pread(fd, len(payload), 0) == payload

        def force_write():
            assert os.pwrite(fd, payload, 0) == len(payload)
            os.fsync(fd)

        def lock_unlock():
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.lockf(fd, fcntl.LOCK_UN)

        actions = {'stat': lambda: path.stat(), 'fstat': lambda: os.fstat(fd),
                   'open_read_close': read_open, 'pread_open_fd': read_fd,
                   'write_fsync': force_write, 'lock_unlock': lock_unlock}
        for _ in range(report['rounds']):
            for name, action in actions.items():
                if time.monotonic() - started > report['timeout_seconds']:
                    raise TimeoutError('CFS diagnostic exceeded 60 seconds')
                begin = time.monotonic_ns()
                action()
                report['samples_ms'].setdefault(name, []).append((time.monotonic_ns() - begin) / 1e6)
        report['status'] = 'passed'
    except BaseException as error:
        report['first_error'] = str(error)
        raise
    finally:
        os.close(fd)
        after = Path('/proc/self/mountstats').read_text()
        report['seconds'] = time.monotonic() - started
        report['load_after'] = os.getloadavg()
        report['latency_ms'] = {name: {'p50': statistics.median(values),
                                     'max': max(values), 'mean': statistics.mean(values)}
                                for name, values in report['samples_ms'].items()}
        (output / 'mountstats-before.txt').write_text(before)
        (output / 'mountstats-after.txt').write_text(after)
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report['latency_ms']))


if __name__ == '__main__':
    main()
