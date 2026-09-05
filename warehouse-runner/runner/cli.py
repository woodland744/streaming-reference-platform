"""The warehouse runner's command line (U13-U15).

  python -m runner.cli run [--mode full|incremental] [--input fixture|live] [--rebuild]
  python -m runner.cli backfill --from YYYY-MM-DD --to YYYY-MM-DD [--input ...]
  python -m runner.cli tick [--input ...]        one scheduled tick
  python -m runner.cli schedule [--input ...] [--ticks N] [--metrics-port P]
                                                 the 60-second fixed-rate schedule (U15); N ticks, or forever;
                                                 Prometheus metrics on port P (U16)
  python -m runner.cli rollback --to RUN_ID [--reason TEXT]
  python -m runner.cli clear-hold [--reason TEXT]
  python -m runner.cli prune --run RUN_ID [--keep N]

Connects as warehouse_runner (password SRP_WAREHOUSE_RUNNER_PASSWORD) to PGHOST/SRP_DBNAME. On
start, it marks every run still recorded as running failed/abandoned (KTD10). Exit 0 when the run
published (or the command succeeded), 3 when it was skipped, 1 otherwise.
"""

import argparse
import os
import sys
import time
from datetime import date

import psycopg

from runner import core, schedule


def runner_from_env(input_mode):
    hooks = {}
    pause = os.environ.get("SRP_RUNNER_TEST_PAUSE")   # tests only: "stage:seconds", a sleep before that stage
    if pause:
        stage, seconds = pause.split(":")
        hooks[stage] = lambda run_id, attempt: time.sleep(float(seconds))
    return core.Runner(core.dsn(os.environ.get("SRP_DBNAME", "booking")), input_mode=input_mode, hooks=hooks)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "backfill", "tick", "schedule"):
        p = sub.add_parser(name)
        p.add_argument("--input", choices=("fixture", "live"), default="live")
        if name == "run":
            p.add_argument("--mode", choices=("full", "incremental"), default="full")
            p.add_argument("--rebuild", action="store_true")
        if name == "schedule":
            p.add_argument("--ticks", type=int, help="stop after N ticks (a bounded run); default forever")
            p.add_argument("--metrics-port", type=int, help="serve the runner's Prometheus metrics (U16)")
        if name == "backfill":
            p.add_argument("--from", dest="from_", type=date.fromisoformat, required=True)
            p.add_argument("--to", type=date.fromisoformat, required=True)
    p = sub.add_parser("rollback")
    p.add_argument("--to", required=True)
    p.add_argument("--reason", default="operator rollback")
    p = sub.add_parser("clear-hold")
    p.add_argument("--reason", default="cleared by operator")
    p = sub.add_parser("prune")
    p.add_argument("--run", required=True)
    p.add_argument("--keep", type=int, default=3)
    args = parser.parse_args(argv)

    runner = runner_from_env(getattr(args, "input", "live"))
    try:
        # Only a lock taken at once proves no other writer is running; a busy lock leaves the
        # abandoned runs to that writer's own next start instead of waiting here too.
        if runner.acquire():
            with runner.connect() as conn:
                runner.abandon_unfinished(conn)
            runner.release()
        if args.command == "run":
            run_id, state = runner.one_shot(args.mode, rebuild=args.rebuild)
        elif args.command == "backfill":
            run_id, state = runner.one_shot("backfill", (args.from_, args.to))
        elif args.command == "tick":
            run_id, state = runner.tick()
        elif args.command == "schedule":
            on_tick = None
            if args.metrics_port:
                from runner import metrics

                metrics.serve(args.metrics_port)
                with runner.connect() as conn:
                    metrics.refresh(conn, runner.now())

                def on_tick(outcome):
                    try:
                        with runner.connect() as conn:
                            metrics.observe(conn, outcome, runner.now())
                    except psycopg.Error as exc:   # metrics never stop the schedule; the gap shows in Grafana
                        print(f"metrics: not refreshed ({type(exc).__name__})", file=sys.stderr, flush=True)
            schedule.Scheduler(runner, on_tick=on_tick).run_ticks(args.ticks)
            return 0
        elif args.command == "rollback":
            runner.rollback(args.to, args.reason)
            run_id, state = args.to, "rolled_back"
        elif args.command == "clear-hold":
            runner.clear_hold(args.reason)
            run_id, state = None, "cleared"
        else:
            rows = runner.prune(args.run, args.keep)
            run_id, state = args.run, f"pruned ({rows} rows)"
    finally:
        runner.close()
    print(f"{run_id or '-'}: {state}")
    return 0 if state in ("published", "rolled_back", "cleared", "no_change") or state.startswith("pruned") else \
        3 if state == "skipped" else 1


if __name__ == "__main__":
    sys.exit(main())
