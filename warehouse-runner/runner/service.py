"""The warehouse-runner container's two processes (U16, U17; KTD2, KTD72): the 60-second schedule
(metrics on 9101) and the SLO sampler (metrics on 9102). When either exits, the other is stopped
and the container exits with the first one's status, so a dead sampler is never hidden behind a
running schedule; a bounded window (the reference run) ends the service when its last sample is
taken. SIGTERM and SIGINT are passed on to both.

The sampler's window comes from SRP_SLO_WINDOW (a file under quality/windows/, default
continuous.json), SRP_SLO_WINDOW_ID and SRP_SLO_FIRST_SAMPLE_AT (the reference run sets them).
"""

import os
import signal
import subprocess
import sys
import time


def commands(env):
    """[(name, argv)] of the two processes."""
    sampler = [sys.executable, "-m", "quality.sampler", "--metrics-port", "9102"]
    for flag, var in (("--window", "SRP_SLO_WINDOW"), ("--window-id", "SRP_SLO_WINDOW_ID"),
                      ("--first-sample-at", "SRP_SLO_FIRST_SAMPLE_AT")):
        if env.get(var):
            sampler += [flag, env[var]]
    return [("schedule", [sys.executable, "-m", "runner.cli", "schedule", "--input",
                          env.get("SRP_RUNNER_INPUT", "live"), "--metrics-port", "9101"]),
            ("sampler", sampler)]


def main():
    named = commands(os.environ)
    procs = [subprocess.Popen(argv) for _, argv in named]
    names = {p.pid: name for p, (name, _) in zip(procs, named)}

    def forward(signum, frame):
        for p in procs:
            if p.poll() is None:
                p.send_signal(signum)

    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)
    while all(p.poll() is None for p in procs):
        time.sleep(1)
    first = next(p for p in procs if p.poll() is not None)
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            p.kill()
    print(f"service: the {names[first.pid]} exited {first.returncode}", file=sys.stderr, flush=True)
    return first.returncode   # a reference window's sampler ends with 0 after its last sample


if __name__ == "__main__":
    sys.exit(main())
