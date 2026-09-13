"""Container-side steps of the M3 recovery runs (U8, KTD48), called by scripts/scenario.sh.

  refs SCENARIO                           shell assignments for the fixture's recovery points
  merge-manifests OUT IN...               one emission manifest from a run produced in segments
  job-args SCENARIO [--fault on|off]      the job's settings from the scenario's effective config
  wait-count DB N                         wait until N distinct Kafka coordinates have attempts
  wait-checkpoint JOB                     wait for a checkpoint triggered after now; print its facts
  wait-job JOB STATE                      wait until the job reaches STATE (e.g. FINISHED)
  sample-metrics JOB SECONDS              print sink retries and source backpressure every 2 s (JSON lines)
  replay-record DB TOPIC MANIFEST ID      publish the mart baseline and record a full replay of the
                                          topic (R11); print its offsets
  replay-verify DB ID JOB REPORT          the replay was all no-ops, moved no digest, and a check
                                          run rebuilds the baseline's marts (KTD64)
  wait-ticks DB N                         wait until the schedule has recorded N ticks
  schedule-check DB COUNT TICKS REPORT    the live scheduled run (U15): aligned ticks, a full and an
                                          incremental publication, then no_change and blocked_stale
  check-generated DB SEED COUNT MANIFEST REPORT SAMPLES OUTAGE
                                          outage run (R13): no event lost, loader digests equal,
                                          sink retries and source backpressure seen during the outage

recovery_checks() holds the per-scenario recovery assertions that stream_scenario.py check runs.
"""

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime
import urllib.request
import uuid
from pathlib import Path

import psycopg

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from producer import canonical, credentials, scenarios  # noqa: E402
from stream_scenario import Report, attempted_coordinates, create_db, drop_db, observer  # noqa: E402

REST = "http://flink-jobmanager:8081"
DIGESTS = "SELECT ledger_digest, rejection_digest, state_digest FROM ingest.digests()"
NOOPS = ("noop_retry", "noop_rejected")


def read_json(path, allow_floats=False):
    """Files this run wrote (manifests, facts, samples) go through the safe parser too (KTD50)."""
    return canonical.parse(Path(path).read_bytes(), canonical.MAX_FILE_BYTES, allow_floats=allow_floats)


def group_offsets(group, topic):
    """The consumer group's committed offsets for the topic, {partition: offset}, as JSON."""
    from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": "kafka:9092"})
    partitions = [TopicPartition(topic, p) for p in range(3)]
    future = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, partitions)])[group]
    result = future.result(30)
    print(json.dumps({str(tp.partition): tp.offset for tp in result.topic_partitions}))


def rest(path):
    with urllib.request.urlopen(REST + path, timeout=10) as r:
        return canonical.parse(r.read(), canonical.MAX_FILE_BYTES, allow_floats=True)


def refs(name):
    """Prints `key=value` lines for scenario.sh: each recovery point's emission ref and its index
    (the number of emissions before it), and the total. Refs are fixture identifiers ([a-z0-9-])."""
    s = scenarios.load(name)
    order = [e["ref"] for e in s["emissions"]]
    rec = s["expected"].get("recovery", {})
    print(f"total={len(order)}")
    for key in ("checkpoint_before", "restart_before"):
        if key in rec:
            print(f"{key}={rec[key]}")
            print(f"{key}_index={order.index(rec[key])}")


def merge_manifests(out, paths):
    manifests = [read_json(p) for p in paths]
    merged = {**manifests[0], "segments": len(manifests),
              "emissions": [e for m in manifests for e in m["emissions"]],
              "barriers": [b for m in manifests for b in m["barriers"]],
              "final_emission_at": max(m["final_emission_at"] for m in manifests)}
    Path(out).write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    print(f"merge-manifests: {len(merged['emissions'])} emissions from {len(paths)} segments")


def job_args(name, fault):
    cfg = scenarios.config(scenarios.load(name))
    args = ["--window-size-ms", cfg["window_size_ms"], "--watermark-delay-ms", cfg["watermark_delay_ms"],
            "--allowed-lateness-ms", cfg["allowed_lateness_ms"], "--idle-timeout-ms", cfg["idle_timeout_ms"],
            "--checkpoint-interval-ms", cfg["checkpoint_interval_ms"]]
    if fault == "on" and cfg.get("fault_halt_after_commits"):
        args += ["--fault-halt-after-commits", cfg["fault_halt_after_commits"]]
    print(" ".join(str(a) for a in args))


def wait_count(db, want, timeout):
    deadline, got = time.monotonic() + timeout, set()
    with observer(db) as conn:
        while time.monotonic() < deadline:
            got = attempted_coordinates(conn)
            if len(got) >= want:
                print(f"wait-count: {len(got)} distinct coordinates (wanted {want})")
                return 0
            time.sleep(1)
    print(f"wait-count: timed out with {len(got)}/{want}", file=sys.stderr)
    return 1


def wait_checkpoint(job, timeout):
    """Waits for a checkpoint triggered after this call; prints its id and timestamps (ms) as JSON.
    Output goes to stdout because the producer container's repo mount is read-only."""
    since = int(time.time() * 1000)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        latest = (rest(f"/jobs/{job}/checkpoints").get("latest") or {}).get("completed")
        if latest and latest["trigger_timestamp"] >= since:
            facts = {"id": latest["id"], "trigger_timestamp_ms": latest["trigger_timestamp"],
                     "latest_ack_timestamp_ms": latest["latest_ack_timestamp"], "waited_from_ms": since}
            print(json.dumps(facts))
            print(f"wait-checkpoint: checkpoint {latest['id']} completed", file=sys.stderr)
            return 0
        time.sleep(1)
    print(f"wait-checkpoint: no checkpoint within {timeout} s", file=sys.stderr)
    return 1


def wait_job(job, state, timeout):
    deadline, seen = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        seen = rest(f"/jobs/{job}")["state"]
        if seen == state:
            print(f"wait-job: {job} is {state}")
            return 0
        time.sleep(1)
    print(f"wait-job: {job} is {seen}, not {state}, after {timeout} s", file=sys.stderr)
    return 1


def vertex_metric(job, vertex, suffix):
    """Sum over subtasks of the vertex metric whose name ends with suffix (None when absent)."""
    names = [m["id"] for m in rest(f"/jobs/{job}/vertices/{vertex}/metrics") if m["id"].endswith(suffix)]
    if not names:
        return None
    return sum(float(v["value"]) for v in rest(f"/jobs/{job}/vertices/{vertex}/metrics?get=" + ",".join(names)))


def sample_metrics(job, seconds):
    """Samples the ledger sink's retry counter and the source's backpressure (U8 outage)."""
    vertices = {v["name"]: v["id"] for v in rest(f"/jobs/{job}")["vertices"]}
    source = next(i for n, i in vertices.items() if n.startswith("Source"))
    sink = next(i for n, i in vertices.items() if "ledger-sink" in n)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        sample = {"at_ms": int(time.time() * 1000)}
        try:
            sample["ledger_retries"] = vertex_metric(job, sink, "ledgerRetries")
            sample["source_back_pressured_ms_per_s"] = vertex_metric(job, source, "backPressuredTimeMsPerSecond")
            sample["job_state"] = rest(f"/jobs/{job}")["state"]
        except Exception as exc:  # the job may be restarting; the gap stays in the record
            sample["error"] = f"{type(exc).__name__}: {exc}"
        print(json.dumps(sample), flush=True)
        time.sleep(2)
    print("sample-metrics: done", file=sys.stderr)


def manifest_offsets(manifest, partitions=3):
    """Start (0) and stop (exclusive) offsets per partition covering an emission manifest."""
    stop = {p: 0 for p in range(partitions)}
    for e in manifest["emissions"]:
        stop[e["partition"]] = max(stop[e["partition"]], e["offset"] + 1)
    return {p: 0 for p in range(partitions)}, stop


def warehouse():
    """The runner's core module. Imported on use: only dev mounts the runner code, and the
    producer container runs this script's other steps (KTD58)."""
    sys.path.insert(0, str(REPO / "warehouse-runner"))
    from runner import core

    return core


def runner(db):
    """The warehouse runner on the scenario database. The stream is live input (KTD59)."""
    core = warehouse()
    return core.Runner(core.dsn(db), input_mode="live")


def mart_boundary(db):
    """Publishes a full run over the ledger as it is (the marts a replay must leave unchanged)
    and returns its run ID, manifest hash and per-table logical checksums."""
    core = warehouse()
    r = runner(db)
    try:
        run_id, state = r.one_shot("full", rebuild=True)
    finally:
        r.close()
    if state != "published":
        raise SystemExit(f"replay-record: the mart baseline run {run_id} ended {state}")
    with psycopg.connect(dbname=db, autocommit=True) as conn:
        digest = core.manifest_hash(conn, run_id)
        tables = {t: core.checksum(rows) for t, rows in core.logical_output(conn, run_id).items()}
    return {"run_id": run_id, "manifest_hash": digest, "tables": tables}


def mart_check(db, marts):
    """R11's mart check: a check run over the replayed ledger must seal the baseline's manifest
    and build, table by table, the logical rows recorded for the baseline and still published
    under its run ID. Returns (failures, facts)."""
    core = warehouse()
    r = runner(db)
    try:
        check_run, state = r.check()
    finally:
        r.close()
    if state != "checked":
        return [f"the check run ended {state}"], {"base_run": marts["run_id"], "check_run": check_run}
    with psycopg.connect(dbname=db, autocommit=True) as conn:
        digest = core.manifest_hash(conn, check_run)
        built = core.logical_output(conn, check_run)
        published = core.logical_output(conn, marts["run_id"])
    tables = {t: {"rows": len(rows), "checksum": core.checksum(rows)} for t, rows in built.items()}
    differ = sorted(t for t in set(built) | set(published) | set(marts["tables"])
                    if built.get(t) != published.get(t) or tables.get(t, {}).get("checksum") != marts["tables"].get(t))
    failures = []
    if digest != marts["manifest_hash"]:
        failures.append("the check run's manifest is not the baseline's")
    if differ:
        failures.append(f"marts differ from the baseline in: {', '.join(differ)}")
    return failures, {"base_run": marts["run_id"], "check_run": check_run, "tables": tables, "differ": differ}


def replay_record(db, topic, manifest_path, replay_id):
    """Records the replay (R11): range, contract version, input manifest and the boundary the
    ledger, rejections, state and marts must still have afterwards."""
    raw = Path(manifest_path).read_bytes()
    start, stop = manifest_offsets(canonical.parse(raw, canonical.MAX_FILE_BYTES))
    marts = mart_boundary(db)
    with psycopg.connect(dbname=db, autocommit=True) as conn:
        boundary = dict(zip(("ledger", "rejection", "state"), conn.execute(DIGESTS).fetchone()))
        boundary["marts"] = marts
        conn.execute(
            "INSERT INTO ops.replay (replay_id, topic, start_offsets, stop_offsets, contract_version, input_manifest, "
            "expected_boundary) VALUES (%s, %s, %s::jsonb, %s::jsonb, 1, %s, %s::jsonb)",
            (replay_id, topic, json.dumps(start), json.dumps(stop), hashlib.sha256(raw).hexdigest(),
             json.dumps(boundary)))

    def spec(d):
        return ",".join(f"{p}:{o}" for p, o in sorted(d.items()))

    print(f"--start-offsets {spec(start)} --stop-offsets {spec(stop)}")


def replay_verify(db, replay_id, job, report_path, mart_check=mart_check):
    """Marks the replay complete only if it re-applied every record as a no-op, no digest moved,
    and the mart check passed (R11)."""
    with psycopg.connect(dbname=db, autocommit=True) as conn:
        boundary, stop = conn.execute("SELECT expected_boundary, stop_offsets FROM ops.replay WHERE replay_id = %s",
                                      (replay_id,)).fetchone()
        marts = boundary.pop("marts", None)
        now = dict(zip(("ledger", "rejection", "state"), conn.execute(DIGESTS).fetchone()))
        outcomes = dict(conn.execute("SELECT outcome, count(*) FROM ingest.ingest_attempt WHERE job_id = %s "
                                     "GROUP BY outcome", (job,)).fetchall())
        records = sum(stop.values())
        failures = []
        if now != boundary:
            failures.append(f"digests moved: {boundary} -> {now}")
        if set(outcomes) - set(NOOPS):
            failures.append(f"replay attempts were not all no-ops: {outcomes}")
        if sum(outcomes.values()) != records:
            failures.append(f"replay made {sum(outcomes.values())} attempts for {records} records")
        mart_facts = None
        if marts is None:
            failures.append("the replay record has no mart baseline")
        else:
            mart_failures, mart_facts = mart_check(db, marts)
            failures += mart_failures
        outcome = {"status": "failed" if failures else "passed", "failures": failures, "attempts": outcomes,
                   "records": records, "digests": now, "marts": mart_facts, "replay_job": job}
        conn.execute("UPDATE ops.replay SET completed_at = CASE WHEN %s THEN clock_timestamp() END, "
                     "outcome = %s::jsonb WHERE replay_id = %s", (not failures, json.dumps(outcome), replay_id))
    Path(report_path).write_text(json.dumps(outcome, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(outcome, indent=2))
    return 1 if failures else 0


def wait_ticks(db, want, timeout):
    deadline, got = time.monotonic() + timeout, 0
    with observer(db) as conn:
        while time.monotonic() < deadline:
            got = conn.execute("SELECT count(*) FROM ops.tick").fetchone()[0]
            if got >= want:
                print(f"wait-ticks: {got} ticks (wanted {want})")
                return 0
            time.sleep(1)
    print(f"wait-ticks: timed out with {got}/{want}", file=sys.stderr)
    return 1


def schedule_facts(conn):
    """What the scheduled run left: every tick with its state (a sealed run's final state, or the
    tick's own unsealed no_change or blocked_stale, KTD68) and build mode, the number of sealed
    runs, the pointer and its manifest size, the ledger size and the dashboard's status inputs."""
    ticks = [dict(zip(("scheduled_at", "outcome", "reason", "run_id", "state", "build_mode"), r)) for r in conn.execute(
        "SELECT t.scheduled_at, t.outcome, t.reason, t.run_id, "
        "CASE WHEN t.outcome IN ('no_change', 'blocked_stale') THEN t.outcome ELSE l.state END, m.build_mode FROM ops.tick t "
        "LEFT JOIN LATERAL (SELECT state FROM ops.run_event e WHERE e.run_id = t.run_id ORDER BY event_id DESC LIMIT 1) l "
        "ON true LEFT JOIN ops.run_meta m ON m.run_id = t.run_id ORDER BY t.scheduled_at")]
    for t in ticks:
        t["scheduled_at"] = t["scheduled_at"].isoformat()
    pointer = conn.execute("SELECT run_id FROM ops.published_pointer").fetchone()[0]
    status = dict(zip(("run_id", "last_state", "input_mode", "age_s"), conn.execute(
        "SELECT run_id, last_state, input_mode, extract(epoch FROM clock_timestamp() - source_cutoff)::int "
        "FROM published.status").fetchone()))
    return {"ticks": ticks, "pointer": pointer, "runs": conn.execute("SELECT count(*) FROM ops.run").fetchone()[0],
            "pointer_events": conn.execute("SELECT count(*) FROM ops.manifest_ledger WHERE run_id = %s",
                                           (pointer,)).fetchone()[0],
            "ledger_events": conn.execute("SELECT count(*) FROM ingest.ledger").fetchone()[0], "status": status}


FRESHNESS_S = 120   # the runner's live freshness limit (warehouse-runner/runner/core.py)


def judge_schedule(facts, count, n_ticks):
    """The scheduled run's rules (U15, KTD62, KTD68); an AssertionError names the first rule broken."""
    ticks = facts["ticks"]
    assert len(ticks) == n_ticks, f"{len(ticks)} ticks recorded, not {n_ticks}"
    times = [datetime.fromisoformat(t["scheduled_at"]) for t in ticks]
    assert all(t.second == 0 and t.microsecond == 0 for t in times), f"ticks not minute-aligned: {times}"
    assert all((b - a).total_seconds() == 60 for a, b in zip(times, times[1:])), "ticks are not 60 s apart"
    for t in ticks:
        assert t["outcome"] != "skipped" or t["reason"] == "lock_held", f"a tick was skipped for {t['reason']}"
    states = [t["state"] if t["outcome"] != "skipped" else "skipped" for t in ticks]
    ran = [t for t in ticks if t["outcome"] == "ran"]
    assert (ran[0]["state"], ran[0]["build_mode"]) == ("published", "full"), "the first tick did not publish a full run"
    for t in ran:
        assert t["state"] == "published", f"a sealed run ended {t['state']}: an idle tick sealed a manifest"
    assert facts["runs"] == len(ran), f"{facts['runs']} runs sealed for {len(ran)} ticks that ran"
    published = [t for t in ran if t["state"] == "published"]
    assert any(t["build_mode"] == "incremental" for t in published[1:]), "no incremental run was published"
    assert states[-1] == "blocked_stale", f"the last tick is {states[-1]}, not blocked_stale"
    stale = states.index("blocked_stale")
    later = {s for s in states[stale:]} - {"blocked_stale", "skipped"}
    assert not later, f"{', '.join(sorted(later))} after blocked_stale: the input age only grows"
    assert facts["pointer"] == published[-1]["run_id"], \
        f"the pointer is {facts['pointer']}, not the last published run {published[-1]['run_id']}"
    assert facts["pointer_events"] == facts["ledger_events"] == count, \
        (f"the published manifest holds {facts['pointer_events']} events, the ledger {facts['ledger_events']}, "
         f"the stream {count}")
    st = facts["status"]
    assert (st["run_id"], st["input_mode"]) == (facts["pointer"], "live"), f"the status line shows {st}"
    assert st["last_state"] == "blocked_stale", "the status line shows no blocked run"
    assert st["age_s"] > FRESHNESS_S, f"the input age {st['age_s']} s is not past the {FRESHNESS_S} s limit"
    return {"states": states, "pointer": facts["pointer"], "events": count, "age_s": st["age_s"]}


def schedule_check(db, count, n_ticks, report_path):
    report = Report(scenario="scheduled", db=db)
    with psycopg.connect(dbname=db, autocommit=True) as conn:
        facts = schedule_facts(conn)
    report.data["facts"] = facts
    report.record("schedule", lambda: judge_schedule(facts, count, n_ticks))
    return report.write(report_path)


def coordinates(rows):
    return {(r["partition"], r["offset"]) for r in rows}


def assert_resumed(before, later, ack_s, resume, rec):
    """The restart resumed exactly where it should (U8, CLAUDE.md two-sided assertions).

    before: the first job attempt's (or job's) attempts; later: the restarted attempt's (or the
    resubmitted job's). Every event applied after the checkpoint was acknowledged must have been
    re-applied as a no-op, and `resume(row)` must hold for every later attempt: nothing older
    than the resume point was read again."""
    exposed = [r for r in before if r["outcome"] in ("applied", "ledger_only") and r["at"] > ack_s]
    reapplied = [r for r in later if r["outcome"] in NOOPS]
    assert len(exposed) >= rec["min_noop_reapplications"], \
        f"only {len(exposed)} events applied after the checkpoint: the failure did not land as planned"
    missing = coordinates(exposed) - coordinates(reapplied)
    assert not missing, f"{len(missing)} events past the checkpoint were not re-applied: {sorted(missing)[:5]}"
    too_early = [r for r in later if not resume(r)]
    assert not too_early, f"{len(too_early)} attempts re-read records before the resume point: " \
                          f"{sorted(coordinates(too_early))[:5]}"
    return {"applied_after_checkpoint": len(exposed), "reapplied_as_noops": len(reapplied),
            "later_attempts": len(later)}


def recovery_checks(conn, s, facts, fault):
    """The scenario's recovery assertions (U8, AE5, KTD48, KTD50)."""
    rec = s["expected"]["recovery"]
    rows = [dict(zip(("job", "attempt", "outcome", "at", "partition", "offset"), (j, a, o, t.timestamp(), p, off)))
            for j, a, o, t, p, off in conn.execute(
                "SELECT job_id, job_attempt, outcome, attempted_at, kafka_partition, kafka_offset "
                "FROM ingest.ingest_attempt WHERE source = 'stream'").fetchall()]
    faults = conn.execute("SELECT job_id, job_attempt, commits FROM ingest.fault_log").fetchall()
    out = {"attempts": len(rows), "noops": sum(r["outcome"] in NOOPS for r in rows), "faults": [list(f) for f in faults]}
    if rec["kind"] == "full_replay":
        replay = facts["replay"]
        assert replay["status"] == "passed", f"replay failed: {replay['failures']}"
        replayed = sum(replay["attempts"].values())
        assert replayed >= rec["min_noop_reapplications"], f"only {replayed} replayed no-ops"
        out.update({"replayed_noops": replayed, "replay_job": replay["replay_job"]})
        return out
    ack_s = facts["checkpoint"]["latest_ack_timestamp_ms"] / 1000
    if rec["kind"] == "taskmanager_halt":
        trigger_s = facts["checkpoint"]["trigger_timestamp_ms"] / 1000
        before = [r for r in rows if r["attempt"] == 0]
        later = [r for r in rows if r["attempt"] and r["attempt"] > 0]
        # Read before the checkpoint was triggered, so covered by it: never read again.
        covered = coordinates([r for r in before if r["at"] < trigger_s])
        resume = lambda r: (r["partition"], r["offset"]) not in covered  # noqa: E731
        if fault == "off":
            # Negative control: no fault, no restart, no no-op; and the resume assertion itself
            # must fail on this run, not an earlier precondition (CLAUDE.md).
            assert not faults, f"fault log not empty: {faults}"
            assert facts["taskmanager_restarts"] == 0, f"TaskManager restarted {facts['taskmanager_restarts']} time(s)"
            assert not out["noops"], f"{out['noops']} no-op re-applications without a fault"
            assert not later, "a task attempt other than 0 wrote without a fault"
            try:
                assert_resumed(before, later, ack_s, resume, rec)
            except AssertionError as exc:
                # Only the re-application assertion is the expected failure; a precondition
                # failing (too few events after the checkpoint) proves nothing and is re-raised.
                if "were not re-applied" not in str(exc):
                    raise
                out["resume_assertion_fails_as_expected"] = str(exc)
            else:
                raise AssertionError("the resume assertion passed on a run without a restart")
            return out
        assert len(faults) == 1 and faults[0][1] == 0 and faults[0][2] == rec["halt_after_commits"], \
            f"expected one halt after {rec['halt_after_commits']} commits on attempt 0, got {faults}"
        assert facts["taskmanager_restarts"] == 1, f"TaskManager restarted {facts['taskmanager_restarts']} time(s), not once"
    else:  # jobmanager_restart: a resubmitted job must start at the group's committed offsets
        first, second = facts["jobs"]
        committed = {int(p): o for p, o in facts["committed_offsets"].items()}
        before = [r for r in rows if r["job"] == first]
        later = [r for r in rows if r["job"] == second]
        resume = lambda r: r["offset"] >= committed[r["partition"]]  # noqa: E731
        starts = {p: min(r["offset"] for r in later if r["partition"] == p) for p in {r["partition"] for r in later}}
        wrong_start = {p: (o, committed[p]) for p, o in starts.items() if o != committed[p]}
        assert not wrong_start, f"the resubmitted job did not start at the committed offsets: {wrong_start}"
        out["committed_offsets"] = committed
    out.update(assert_resumed(before, later, ack_s, resume, rec))
    return out


def outage_evidence(pre, samples):
    """The outage against the samples before the stop request, not against zero (KTD50). The
    retry counter is per task attempt, so the outage's retries are its rise from the last
    pre-stop value; when retries run out the task fails and restarts (RESTARTING)."""
    assert pre, "no sample before the stop request: no baseline"
    assert samples, "no sample during the outage"
    base_pressure = max((x.get("source_back_pressured_ms_per_s") or 0) for x in pre)
    base_retries = pre[-1].get("ledger_retries") or 0
    pressure = max((x.get("source_back_pressured_ms_per_s") or 0) for x in samples)
    retries = max((x.get("ledger_retries") or 0) for x in samples)
    assert retries - base_retries > 0, f"ledgerRetries did not rise during the outage ({base_retries} -> {retries})"
    assert pressure > base_pressure, f"backpressure {pressure} ms/s is not above the pre-stop {base_pressure}"
    states = [x.get("job_state") for x in samples]
    return {"pre_stop_samples": len(pre), "outage_samples": len(samples),
            "pre_stop_max_back_pressured_ms_per_s": base_pressure, "max_back_pressured_ms_per_s": pressure,
            "pre_stop_ledger_retries": base_retries, "max_ledger_retries": retries,
            "ledger_retries_delta": retries - base_retries,
            "restarting_samples": states.count("RESTARTING"), "sample_errors": sum("error" in x for x in samples)}


def check_generated(db, seed, count, manifest_path, report_path, samples_path, outage_path):
    """Outage run (R13): every generated event is in the ledger, the stream equals a loader run of
    the same events, and the sink retried and the source was backpressured during the outage."""
    from loader import load
    from producer import generator

    emissions = generator.generate(seed, count)
    manifest = read_json(manifest_path)
    outage = read_json(outage_path)
    every = [canonical.parse(line, canonical.MAX_FILE_BYTES, allow_floats=True)
             for line in Path(samples_path).read_bytes().split(b"\n") if line.strip()]
    # Before the stop request is the baseline; [stop request, PostgreSQL back] is the outage.
    pre = [x for x in every if x["at_ms"] < outage["stop_requested_ms"]]
    samples = [x for x in every if outage["stop_requested_ms"] <= x["at_ms"] <= outage["started_ms"]]
    report = Report(generated={"seed": seed, "count": count}, stream_db=db, outage=outage)
    record = report.record
    digests = {}

    with psycopg.connect(dbname=db, autocommit=True) as conn:
        def no_event_lost():
            want = {e["event"]["event_id"] for e in emissions}
            got = {r for (r,) in conn.execute("SELECT event_id FROM ingest.ledger").fetchall()}
            assert got == want, f"missing {len(want - got)}, unexpected {len(got - want)}"
            coords = attempted_coordinates(conn)
            assert coords == {(e["partition"], e["offset"]) for e in manifest["emissions"]}, "coordinates differ"
            digests["stream"] = conn.execute(DIGESTS).fetchone()
            return {"ledger_rows": len(got), "distinct_coordinates": len(coords)}

        record("no_event_lost", no_event_lost)
        record("retries_and_backpressure_during_outage", lambda: outage_evidence(pre, samples))

    loader_db = "srp_loader_" + uuid.uuid4().hex[:12]
    loader_run = "loader-" + loader_db
    create_db(loader_db, loader_run)
    try:
        def same():
            with psycopg.connect(dbname=loader_db, user="loader", password=credentials.password("loader"),
                                 autocommit=True) as lconn, psycopg.connect(dbname=loader_db, autocommit=True) as su:
                load.load_emissions(lconn, emissions)
                digests["loader"] = su.execute(DIGESTS).fetchone()
            assert tuple(digests["loader"]) == tuple(digests.get("stream", ())), \
                f"loader {digests['loader']} != stream {digests.get('stream')}"
            return {"digests": dict(zip(("ledger", "rejection", "state"), digests["loader"]))}

        record("loader_and_stream_digests_identical", same)
    finally:
        drop_db(loader_db, loader_run)
    return report.write(report_path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("refs").add_argument("scenario", choices=scenarios.names())
    p = sub.add_parser("group-offsets")
    p.add_argument("group")
    p.add_argument("topic")
    p = sub.add_parser("merge-manifests")
    p.add_argument("out")
    p.add_argument("inputs", nargs="+")
    p = sub.add_parser("job-args")
    p.add_argument("scenario", choices=scenarios.names())
    p.add_argument("--fault", choices=("on", "off"), default="on")
    p = sub.add_parser("wait-count")
    p.add_argument("db")
    p.add_argument("n", type=int)
    p.add_argument("--timeout", type=float, default=300)
    p = sub.add_parser("wait-checkpoint")
    p.add_argument("job")
    p.add_argument("--timeout", type=float, default=180)
    p = sub.add_parser("wait-job")
    p.add_argument("job")
    p.add_argument("state")
    p.add_argument("--timeout", type=float, default=300)
    p = sub.add_parser("sample-metrics")
    p.add_argument("job")
    p.add_argument("seconds", type=float)
    p = sub.add_parser("replay-record")
    for a in ("db", "topic", "manifest", "replay_id"):
        p.add_argument(a)
    p = sub.add_parser("replay-verify")
    for a in ("db", "replay_id", "job", "report"):
        p.add_argument(a)
    p = sub.add_parser("wait-ticks")
    p.add_argument("db")
    p.add_argument("n", type=int)
    p.add_argument("--timeout", type=float, default=180)
    p = sub.add_parser("schedule-check")
    p.add_argument("db")
    p.add_argument("count", type=int)
    p.add_argument("ticks", type=int)
    p.add_argument("report")
    p = sub.add_parser("check-generated")
    p.add_argument("db")
    p.add_argument("seed", type=int)
    p.add_argument("count", type=int)
    for a in ("manifest", "report", "samples", "outage"):
        p.add_argument(a)
    args = parser.parse_args(argv)
    if args.command == "group-offsets":
        group_offsets(args.group, args.topic)
        return 0
    if args.command == "refs":
        refs(args.scenario)
        return 0
    if args.command == "merge-manifests":
        merge_manifests(args.out, args.inputs)
        return 0
    if args.command == "job-args":
        job_args(args.scenario, args.fault)
        return 0
    if args.command == "wait-count":
        return wait_count(args.db, args.n, args.timeout)
    if args.command == "wait-checkpoint":
        return wait_checkpoint(args.job, args.timeout)
    if args.command == "wait-job":
        return wait_job(args.job, args.state, args.timeout)
    if args.command == "sample-metrics":
        sample_metrics(args.job, args.seconds)
        return 0
    if args.command == "replay-record":
        replay_record(args.db, args.topic, args.manifest, args.replay_id)
        return 0
    if args.command == "replay-verify":
        return replay_verify(args.db, args.replay_id, args.job, args.report)
    if args.command == "wait-ticks":
        return wait_ticks(args.db, args.n, args.timeout)
    if args.command == "schedule-check":
        return schedule_check(args.db, args.count, args.ticks, args.report)
    return check_generated(args.db, args.seed, args.count, args.manifest, args.report, args.samples, args.outage)


if __name__ == "__main__":
    sys.exit(main())
