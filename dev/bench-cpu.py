#!/usr/bin/env python3
"""Pin the whole application, not just its processing threads. Linux, one process.

    python3 dev/bench-cpu.py 4,5,6,7 target/release/orders --threads 4 run ...
"""

import os
import select
import subprocess
import sys
import time
from pathlib import Path


def run(cpus, command):
    n = len(set(map(int, cpus.split(','))))
    ticks = os.sysconf('SC_CLK_TCK')
    samples = [(0., 0.)]
    start = time.monotonic()
    with subprocess.Popen(['taskset', '-c', cpus, *command]) as p:
        fd = os.pidfd_open(p.pid)
        try:
            # /proc/PID/stat adds up all threads. The name can contain spaces and parentheses.
            stat = Path(f'/proc/{p.pid}/stat')
            while not select.select([fd], [], [], 0.1)[0]:
                fields = stat.read_text().rsplit(')', 1)[1].split()
                cpu = (int(fields[11]) + int(fields[12])) / ticks
                samples.append((time.monotonic() - start, cpu))
            _, status, usage = os.wait4(p.pid, 0)
            p.returncode = os.waitstatus_to_exitcode(status)
            wall = time.monotonic() - start
        finally:
            os.close(fd)
    if p.returncode:
        sys.exit(p.returncode)

    # Include startup and shutdown in the totals. For saturation, use a fixed window,
    # including any stalls, not just the samples where the CPUs were busy.
    cpu = usage.ru_utime + usage.ru_stime
    print(f'{wall:.3f} s wall, {cpu:.3f} s CPU ({usage.ru_stime:.3f} s kernel), '
          f'{cpu / wall / n:.1%} of {n} CPUs')
    samples.append((wall, cpu))
    a, b = [min(samples, key=lambda x: abs(x[0] - wall * f)) for f in (0.25, 0.75)]
    if b[0] > a[0]:
        print(f'middle half: {(b[1] - a[1]) / (b[0] - a[0]) / n:.1%} of {n} CPUs')


if __name__ == '__main__':
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    run(sys.argv[1], sys.argv[2:])
