#!/usr/bin/env python3
"""
Chaos test: proves the scheduler's guarantees instead of claiming them.

1. Starts N workers and submits J jobs (each records its result and one side-effect ledger row).
2. Every few seconds SIGKILLs a random worker container (docker kill: no graceful shutdown)
   and starts a fresh one.
3. Optionally restarts the Kafka broker once mid-run, and adds PostgreSQL latency via Toxiproxy.
4. At the end checks: every job SUCCEEDED or DEAD (with a reason), exactly one result and one
   ledger row per succeeded job, none for the others, and how long recovery took after each kill.

Exit code 1 if anything was lost or duplicated. Standard library only.

    python chaos/chaos_test.py --jobs 10000 --workers 5 --kill-interval 5 --kafka-restart
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TERMINAL = ("SUCCEEDED", "DEAD", "CANCELLED")


def log(msg: str) -> None:
    print(f"[{dt.datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


class Compose:
    def __init__(self, files: list[str], env: dict[str, str]):
        self.base = ["docker", "compose"]
        for f in files:
            self.base += ["-f", str(ROOT / f)]
        self.env = {**os.environ, **env}

    def run(self, *args: str, check: bool = True, capture: bool = True) -> str:
        p = subprocess.run(self.base + list(args), cwd=ROOT, env=self.env, text=True,
                           capture_output=capture, check=False)
        if check and p.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed: {p.stderr or p.stdout}")
        return (p.stdout or "").strip()

    def psql(self, sql: str) -> str:
        return self.run("exec", "-T", "postgres", "psql", "-U", "scheduler", "-d", "scheduler",
                        "-v", "ON_ERROR_STOP=1", "-tA", "-F", "|", "-c", sql)

    def running_workers(self) -> list[str]:
        out = self.run("ps", "-q", "--status", "running", "worker")
        return [c for c in out.splitlines() if c]


def docker(*args: str) -> str:
    p = subprocess.run(["docker", *args], text=True, capture_output=True, check=False)
    if p.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {p.stderr}")
    return p.stdout.strip()


def http_json(method: str, url: str, body: dict | None = None, headers: dict | None = None, timeout: float = 15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read() or b"null")


def wait_for(predicate, timeout: float, what: str, interval: float = 2.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return
        except Exception:
            pass
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {what}")


def db_epoch(c: Compose) -> float:
    return float(c.psql("SELECT extract(epoch FROM clock_timestamp())"))


# --------------------------------------------------------------------------- phases

def start_stack(c: Compose, args) -> None:
    log(f"Starting stack with {args.workers} workers (lease {args.lease}, heartbeat {args.heartbeat})")
    c.run("up", "-d", "--build" if args.build else "--no-build",
          "postgres", "kafka", "api", *(["toxiproxy"] if args.toxiproxy else []), capture=False)
    wait_for(lambda: http_json("GET", f"{args.api}/actuator/health/readiness")[0] == 200, 300, "API readiness")
    if args.toxiproxy:
        setup_toxiproxy(args)  # the proxy must exist before workers connect through it
    c.run("up", "-d", "--no-build", "--no-deps", "--scale", f"worker={args.workers}", "worker", capture=False)
    wait_for(lambda: int(c.psql(
        "SELECT count(*) FROM workers WHERE status = 'UP' AND last_heartbeat > now() - interval '10 seconds'"))
             >= args.workers, 180, f"{args.workers} workers to register")
    # Prove the whole pipeline (outbox -> Kafka -> consumer group -> claim) works before the clock starts.
    _, job = http_json("POST", f"{args.api}/jobs", {"type": "sleep", "payload": {"durationMs": 10, "ledger": False}})
    wait_for(lambda: http_json("GET", f"{args.api}/jobs/{job['id']}")[1]["job"]["status"] == "SUCCEEDED",
             300, "a warm-up job to succeed")
    log("Stack ready")


def setup_toxiproxy(args) -> None:
    base = args.toxiproxy_api
    try:
        http_json("POST", f"{base}/proxies", {"name": "postgres", "listen": "0.0.0.0:5433", "upstream": "postgres:5432"})
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise
    try:
        http_json("POST", f"{base}/proxies/postgres/toxics",
                  {"name": "latency", "type": "latency", "stream": "downstream",
                   "attributes": {"latency": args.db_latency_ms, "jitter": args.db_latency_ms // 2}})
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise
    log(f"Toxiproxy: worker -> PostgreSQL latency {args.db_latency_ms}ms ± {args.db_latency_ms // 2}ms")


def submit_jobs(args, run_id: str) -> tuple[int, int]:
    rnd = random.Random(args.seed)
    specs = []
    for i in range(args.jobs):
        r = rnd.random()
        priority = "HIGH" if r < 0.2 else "LOW" if r > 0.8 else "NORMAL"
        specs.append((i, priority, rnd.randint(args.min_ms, args.max_ms)))

    retries = 0
    lock = threading.Lock()

    def submit(spec):
        nonlocal retries
        i, priority, duration = spec
        body = {"type": "sleep", "priority": priority, "maxAttempts": args.max_attempts, "timeoutSeconds": 120,
                "payload": {"durationMs": duration, "failRate": args.fail_rate, "ledger": True,
                            "chaosRun": run_id, "n": i}}
        key = f"chaos-{run_id}-{i}"
        for attempt in range(8):
            try:
                status, _ = http_json("POST", f"{args.api}/jobs", body, {"Idempotency-Key": key})
                if status in (200, 201):
                    return
            except Exception:
                pass
            with lock:
                retries += 1
            time.sleep(0.5 * (attempt + 1))
        raise RuntimeError(f"could not submit job {i}")

    with cf.ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(submit, specs))
    return len(specs), retries


def docker_time(ts: str) -> float:
    """Parse Docker's RFC 3339 timestamp (nanoseconds, Z) to epoch seconds."""
    base, _, frac = ts.strip().rstrip("Z").partition(".")
    secs = dt.datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp()
    return secs + (float("0." + frac) if frac else 0.0)


def running_worker_containers() -> list[str]:
    out = docker("ps", "-q", "--filter", "label=com.docker.compose.project=jobsched",
                 "--filter", "label=com.docker.compose.service=worker", "--filter", "status=running")
    return [c for c in out.splitlines() if c]


class Chaos(threading.Thread):
    """
    Kills a random worker every interval. A separate thread starts replacements, so a slow
    `docker compose up` never delays the next kill. A kill only happens while at least N-1
    workers are running, so the pool is never wiped out entirely.
    """

    def __init__(self, c: Compose, args, stop: threading.Event):
        super().__init__(daemon=True)
        self.c, self.args, self.stop_event = c, args, stop
        self.kills: list[dict] = []
        self.kafka_restart_at: float | None = None
        self.errors: list[str] = []
        self.skipped = 0

    def replacer(self) -> None:
        while not self.stop_event.wait(1.0):
            try:
                running = running_worker_containers()
                if len(running) < self.args.workers:
                    dead = [d for d in docker("ps", "-aq", "--filter", "label=com.docker.compose.project=jobsched",
                                              "--filter", "label=com.docker.compose.service=worker",
                                              "--filter", "status=exited").splitlines() if d]
                    # Restarting the killed container starts a fresh JVM (new worker id) without
                    # creating a new container, which is slow on an HDD-backed Docker disk.
                    if dead:
                        docker("start", *dead)
                    if len(running) + len(dead) < self.args.workers:
                        self.c.run("up", "-d", "--no-build", "--no-recreate", "--no-deps",
                                   "--scale", f"worker={self.args.workers}", "worker")
            except Exception as e:
                self.errors.append(f"replace: {e}")

    def restart_kafka(self) -> None:
        try:
            log("Restarting the Kafka broker")
            self.kafka_restart_at = db_epoch(self.c)
            self.c.run("restart", "kafka")
            log("Kafka broker back")
        except Exception as e:
            self.errors.append(f"kafka restart: {e}")

    def run(self) -> None:
        threading.Thread(target=self.replacer, daemon=True).start()
        rnd = random.Random(self.args.seed + 1)
        while not self.stop_event.wait(self.args.kill_interval):
            if len(self.kills) >= self.args.max_kills:
                continue
            try:
                workers = running_worker_containers()
                if len(workers) < max(1, self.args.workers - 1):
                    self.skipped += 1
                    continue
                victim = rnd.choice(workers)
                hostname = docker("inspect", "-f", "{{.Config.Hostname}}", victim)
                docker("kill", "--signal", "KILL", victim)
                killed_at = db_epoch(self.c)
                # Docker's own death timestamp is exact; killedAt (read back from the DB after the
                # kill) can lag by seconds on a loaded machine. Docker and PostgreSQL share a clock.
                died_at = docker_time(docker("inspect", "-f", "{{.State.FinishedAt}}", victim))
                self.kills.append({"container": victim[:12], "hostname": hostname, "killedAt": killed_at,
                                   "diedAt": died_at})
                log(f"KILL #{len(self.kills)}: worker {hostname} (SIGKILL), {len(workers) - 1} still running")
                if (self.args.kafka_restart and self.kafka_restart_at is None
                        and len(self.kills) == max(1, self.args.max_kills // 3)):
                    threading.Thread(target=self.restart_kafka, daemon=True).start()
            except Exception as e:  # keep going: chaos should not stop because one step failed
                self.errors.append(str(e))
                log(f"chaos step failed: {e}")


def wait_until_done(c: Compose, run_id: str, timeout: float) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        row = c.psql(f"""
            SELECT count(*) FILTER (WHERE status IN ('SUCCEEDED','DEAD','CANCELLED')),
                   count(*) FILTER (WHERE status = 'RUNNING'),
                   count(*) FILTER (WHERE status IN ('QUEUED','FAILED')),
                   count(*)
              FROM jobs WHERE payload->>'chaosRun' = '{run_id}'""")
        done, running, waiting, total = (int(x) for x in row.split("|"))
        log(f"progress: {done}/{total} terminal, {running} running, {waiting} waiting")
        if total > 0 and done == total:
            return
        time.sleep(5)
    raise TimeoutError("jobs did not all reach a terminal state in time")


def verify(c: Compose, run_id: str, expected: int, kills: list[dict]) -> dict:
    where = f"j.payload->>'chaosRun' = '{run_id}'"
    q = lambda sql: c.psql(sql)
    total = int(q(f"SELECT count(*) FROM jobs j WHERE {where}"))
    by_status = dict(
        (s, int(n)) for s, n in (line.split("|") for line in q(
            f"SELECT status, count(*) FROM jobs j WHERE {where} GROUP BY status").splitlines() if line))
    results = int(q(f"SELECT count(*) FROM job_results r JOIN jobs j ON j.id = r.job_id WHERE {where}"))
    succeeded_without_result = int(q(f"""SELECT count(*) FROM jobs j WHERE {where} AND j.status = 'SUCCEEDED'
        AND NOT EXISTS (SELECT 1 FROM job_results r WHERE r.job_id = j.id)"""))
    result_without_success = int(q(f"""SELECT count(*) FROM jobs j JOIN job_results r ON r.job_id = j.id
        WHERE {where} AND j.status <> 'SUCCEEDED'"""))
    ledger_dupes = int(q(f"""SELECT count(*) FROM (SELECT l.job_id FROM side_effect_ledger l JOIN jobs j ON j.id = l.job_id
        WHERE {where} GROUP BY l.job_id HAVING count(*) > 1) d"""))
    ledger_missing = int(q(f"""SELECT count(*) FROM jobs j WHERE {where} AND j.status = 'SUCCEEDED'
        AND NOT EXISTS (SELECT 1 FROM side_effect_ledger l WHERE l.job_id = j.id)"""))
    ledger_orphans = int(q(f"""SELECT count(*) FROM side_effect_ledger l JOIN jobs j ON j.id = l.job_id
        WHERE {where} AND j.status <> 'SUCCEEDED'"""))
    dead_without_reason = int(q(f"SELECT count(*) FROM jobs j WHERE {where} AND j.status = 'DEAD' AND j.last_error IS NULL"))
    non_terminal = total - sum(by_status.get(s, 0) for s in TERMINAL)
    attempts = int(q(f"SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id WHERE {where}"))
    lease_expired = int(q(f"""SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
        WHERE {where} AND a.outcome = 'LEASE_EXPIRED'"""))
    span = q(f"""SELECT extract(epoch FROM max(finished_at) - min(created_at)) FROM jobs j WHERE {where}""")
    span_s = float(span) if span else 0.0

    def death(k: dict) -> float:
        return k.get("diedAt") or k["killedAt"]

    def worker_match(k: dict) -> str:
        # A restarted container keeps its hostname but gets a new worker id. The incarnation the
        # kill hit is the newest one that started before the kill and was still heartbeating.
        # If there is none, the kill landed on a JVM that was still booting and held no jobs.
        return f"""a.worker_id = (
            SELECT w.id FROM workers w
             WHERE w.id LIKE '{k['hostname']}-%' AND w.started_at <= to_timestamp({death(k)})
               AND w.last_heartbeat >= to_timestamp({death(k)}) - interval '10 seconds'
             ORDER BY w.started_at DESC LIMIT 1)"""

    # Recovery: from the kill to the next attempt of each job the killed worker held.
    per_kill = []
    all_recoveries = []
    all_detections = []
    for k in kills:
        # Detection: kill -> the reaper (or a direct claim) takes the expired lease back.
        det = q(f"""
            SELECT extract(epoch FROM a.ended_at) - {death(k)}
              FROM job_attempts a JOIN jobs j ON j.id = a.job_id
             WHERE {where} AND {worker_match(k)} AND a.outcome = 'LEASE_EXPIRED'""")
        all_detections += [float(v) for v in det.splitlines() if v]
        rows = q(f"""
            SELECT extract(epoch FROM nxt.started_at) - {death(k)}
              FROM job_attempts a
              JOIN jobs j ON j.id = a.job_id
              JOIN LATERAL (SELECT started_at FROM job_attempts b
                             WHERE b.job_id = a.job_id AND b.fencing_token > a.fencing_token
                             ORDER BY b.fencing_token LIMIT 1) nxt ON TRUE
             WHERE {where} AND {worker_match(k)} AND a.outcome = 'LEASE_EXPIRED'""")
        values = [float(v) for v in rows.splitlines() if v]
        all_recoveries += values
        per_kill.append({**k, "jobsInterrupted": len(values),
                         "maxRecoveryS": round(max(values), 2) if values else None,
                         "meanRecoveryS": round(statistics.mean(values), 2) if values else None})

    lost = (expected - total) + non_terminal + succeeded_without_result + ledger_missing
    duplicated = ledger_dupes + result_without_success + ledger_orphans
    return {
        "jobsSubmitted": expected, "jobsInDb": total, "byStatus": by_status, "results": results,
        "attempts": attempts, "leaseExpiredAttempts": lease_expired,
        "lost": lost, "duplicated": duplicated,
        "checks": {
            "nonTerminal": non_terminal, "succeededWithoutResult": succeeded_without_result,
            "resultWithoutSuccess": result_without_success, "ledgerDuplicates": ledger_dupes,
            "ledgerMissing": ledger_missing, "ledgerOrphans": ledger_orphans, "deadWithoutReason": dead_without_reason,
        },
        "kills": len(kills),
        "killsThatInterruptedJobs": sum(1 for k in per_kill if k["jobsInterrupted"]),
        "meanDetectionS": round(statistics.mean(all_detections), 2) if all_detections else None,
        "maxDetectionS": round(max(all_detections), 2) if all_detections else None,
        "meanRecoveryS": round(statistics.mean(all_recoveries), 2) if all_recoveries else None,
        "p95RecoveryS": round(sorted(all_recoveries)[int(0.95 * (len(all_recoveries) - 1))], 2) if all_recoveries else None,
        "maxRecoveryS": round(max(all_recoveries), 2) if all_recoveries else None,
        "wallClockS": round(span_s, 1),
        "jobsPerMinute": round(total / span_s * 60, 1) if span_s else None,
        "perKill": per_kill,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default=f"http://localhost:{os.environ.get('API_PORT', '8088')}")
    ap.add_argument("--jobs", type=int, default=10_000)
    ap.add_argument("--workers", type=int, default=5)
    ap.add_argument("--concurrency", type=int, default=8, help="jobs per worker")
    ap.add_argument("--kill-interval", type=float, default=5.0, help="seconds between kills")
    ap.add_argument("--max-kills", type=int, default=50)
    ap.add_argument("--min-ms", type=int, default=100, help="shortest job duration")
    ap.add_argument("--max-ms", type=int, default=2000, help="longest job duration")
    ap.add_argument("--fail-rate", type=float, default=0.05, help="chance an attempt throws (exercises retries)")
    ap.add_argument("--max-attempts", type=int, default=8)
    ap.add_argument("--lease", default="10s")
    ap.add_argument("--heartbeat", default="2s")
    ap.add_argument("--kafka-restart", action="store_true", help="restart the Kafka broker once mid-run")
    ap.add_argument("--toxiproxy", action="store_true", help="route worker DB traffic through Toxiproxy with latency")
    ap.add_argument("--toxiproxy-api", default="http://localhost:8474")
    ap.add_argument("--db-latency-ms", type=int, default=30)
    ap.add_argument("--async-commit", action="store_true",
                    help="run PostgreSQL with synchronous_commit=off (for slow disks; this test kills workers, not PostgreSQL)")
    ap.add_argument("--timeout", type=float, default=3600)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--build", action="store_true", help="rebuild images before starting")
    ap.add_argument("--output", default=None, help="results JSON path (default chaos/results/<run>.json)")
    ap.add_argument("--reanalyze", metavar="RESULTS_JSON",
                    help="recompute the report of an earlier run from the database (no new run)")
    args = ap.parse_args()

    files = ["docker-compose.yml"] + (["chaos/docker-compose.toxiproxy.yml"] if args.toxiproxy else [])
    c = Compose(files, {"WORKER_LEASE": args.lease, "WORKER_HEARTBEAT": args.heartbeat,
                        "WORKER_CONCURRENCY": str(args.concurrency), "WORKERS": str(args.workers),
                        "PG_SYNC_COMMIT": "off" if args.async_commit else "on"})
    if args.reanalyze:
        old = json.loads(Path(args.reanalyze).read_text())
        kills = old["perKill"]
        for k in kills:
            if not k.get("diedAt"):
                # Older runs did not record Docker's death time. Use the last heartbeat of the
                # incarnation that was alive shortly before the recorded kill: a SIGKILLed worker
                # stops heartbeating at death, so this is at most one heartbeat early (conservative).
                hb = c.psql(f"""SELECT extract(epoch FROM last_heartbeat) FROM workers
                    WHERE id LIKE '{k['hostname']}-%' AND started_at <= to_timestamp({k['killedAt']})
                      AND last_heartbeat BETWEEN to_timestamp({k['killedAt']}) - interval '30 seconds'
                                             AND to_timestamp({k['killedAt']})
                    ORDER BY started_at DESC LIMIT 1""")
                k["diedAt"] = float(hb) if hb else None
                k["diedAtSource"] = "lastHeartbeat" if hb else "unknown (kill hit a booting JVM)"
        report = verify(c, old["runId"], old["jobsSubmitted"], kills)
        old.update(report)
        Path(args.reanalyze).write_text(json.dumps(old, indent=2))
        log(f"Re-analysed {old['runId']}: detection {old['meanDetectionS']} s, restart {old['meanRecoveryS']} s")
        return 0
    run_id = dt.datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:4]
    log(f"Chaos run {run_id}: {args.jobs} jobs, {args.workers} workers, kill every {args.kill_interval}s "
        f"(max {args.max_kills}), fail rate {args.fail_rate}")

    start_stack(c, args)
    stop = threading.Event()
    chaos = Chaos(c, args, stop)
    started = time.time()
    chaos.start()
    try:
        n, client_retries = submit_jobs(args, run_id)
        log(f"Submitted {n} jobs in {time.time() - started:.1f}s ({client_retries} client retries, same Idempotency-Key)")
        wait_until_done(c, run_id, args.timeout)
    finally:
        stop.set()
        chaos.join(timeout=60)
    # Let the stack settle: replacement workers up, nothing left running.
    c.run("up", "-d", "--no-build", "--no-recreate", "--no-deps", "--scale", f"worker={args.workers}", "worker")

    report = verify(c, run_id, args.jobs, chaos.kills)
    report.update({
        "runId": run_id, "workers": args.workers, "concurrencyPerWorker": args.concurrency,
        "lease": args.lease, "heartbeat": args.heartbeat, "failRate": args.fail_rate,
        "kafkaRestarted": chaos.kafka_restart_at is not None, "toxiproxy": args.toxiproxy,
        "postgresSynchronousCommit": "off" if args.async_commit else "on",
        "clientSubmitRetries": client_retries, "chaosErrors": chaos.errors, "killsSkippedPoolLow": chaos.skipped,
    })
    out = Path(args.output) if args.output else ROOT / "chaos" / "results" / f"{run_id}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2))

    print()
    print("| Jobs | Worker kills | Kafka restart | Lost | Duplicated | Succeeded | Dead | Mean detection | Mean restart | p95 restart | Jobs/min |")
    print("|---:|---:|:---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    print(f"| {report['jobsSubmitted']:,} | {report['kills']} | {'yes' if report['kafkaRestarted'] else 'no'} "
          f"| {report['lost']} | {report['duplicated']} | {report['byStatus'].get('SUCCEEDED', 0):,} "
          f"| {report['byStatus'].get('DEAD', 0)} | {report['meanDetectionS']} s | {report['meanRecoveryS']} s "
          f"| {report['p95RecoveryS']} s | {report['jobsPerMinute']} |")
    print()
    print(json.dumps({k: report[k] for k in ("checks", "attempts", "leaseExpiredAttempts", "wallClockS")}, indent=2))
    print(f"\nFull report: {out}")

    ok = report["lost"] == 0 and report["duplicated"] == 0 and report["checks"]["deadWithoutReason"] == 0
    print("PASS: 0 lost, 0 duplicated" if ok else "FAIL: guarantees violated")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
