#!/usr/bin/env python3
"""Run the shared workload against one stack and write a result JSON.

    uv run --project bench bench/run.py --stack lgtm --services 5 --records 1000

Phases: ingest -> visibility (poll until every expected row is queryable) ->
query suite (latency, throughput, correctness against workload-derived answers).
An empty, wrong, or rejected response is counted separately and never feeds the
latency percentiles.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from backends import BACKENDS, Backend, Query
from otlp import post
from workload import Workload

HERE = Path(__file__).parent
# Equal budget for every stack, enforced on the whole compose project (one pod). Per-service
# CPU quotas throttle bursty request/response work and make the split decide the result.
POD_ARGS = "--infra=false --share= --cpus=2 --memory=3g"


def http_get(url: str, headers: Dict[str, str], timeout: float = 60) -> Tuple[int, str]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode(errors="replace")
    except Exception as err:  # connection reset, timeout
        return 0, str(err)


def percentile(values: List[float], pct: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(pct / 100 * (len(ordered) - 1))))]


def summarize(latencies: List[float]) -> Dict[str, Optional[float]]:
    if not latencies:
        return {"p50": None, "p95": None, "p99": None, "max": None, "mean": None}
    return {
        "p50": percentile(latencies, 50),
        "p95": percentile(latencies, 95),
        "p99": percentile(latencies, 99),
        "max": max(latencies),
        "mean": statistics.fmean(latencies),
    }


# ---- stack management -------------------------------------------------------


def compose(backend: Backend, *args: str) -> None:
    env_file = HERE / "versions.env"
    env = dict(
        line.split("=", 1) for line in env_file.read_text().splitlines()
        if line and not line.startswith("#")
    )
    subprocess.run(
        ["podman-compose", f"--pod-args={POD_ARGS}", "-p", backend.project, *args],
        cwd=HERE / backend.compose_dir,
        env={**__import__("os").environ, **env},
        check=True,
    )


def start_created(backend: Backend, timeout: float = 180) -> None:
    """podman-compose can start dependents before `service_healthy` holds.

    Start such containers only once every sibling with a healthcheck is healthy, which
    emulates `depends_on: condition: service_healthy`.
    """
    def ps(*filters: str) -> List[Tuple[str, str]]:
        out = subprocess.run(
            ["podman", "ps", "-a", "--filter", f"name=^{backend.project}_", *filters,
             "--format", "{{.Names}}|{{.Status}}"], capture_output=True, text=True).stdout
        return [tuple(line.split("|", 1)) for line in out.splitlines() if "|" in line]

    deadline = time.time() + timeout
    while time.time() < deadline:
        created = [name for name, _ in ps("--filter", "status=created")]
        if not created:
            return
        waiting = [n for n, status in ps() if "(starting)" in status or "(unhealthy)" in status]
        if not waiting:
            for name in created:
                subprocess.run(["podman", "start", name], capture_output=True)
        time.sleep(3)


def wait_ready(backend: Backend, timeout: float = 240) -> None:
    deadline = time.time() + timeout
    pending = list(backend.ready)
    while pending and time.time() < deadline:
        pending = [u for u in pending if http_get(u, {}, 5)[0] != 200]
        if pending:
            time.sleep(2)
    if pending:
        raise SystemExit(f"stack not ready: {pending}")


def vm_clock_skew() -> Optional[float]:
    """Seconds the Podman VM's clock is ahead of the host's (negative: behind), or None if unreadable.

    The VM's clock only runs while the VM does, and after the host sleeps it can be hours behind for
    a long while (chrony slews a large offset). The stacks judge every timestamp against that clock:
    Loki drops lines it thinks are in the future, Mimir refuses samples it thinks are too old, and
    Tempo dates its blocks by it, so a skewed VM turns into missing data and wrong answers."""
    before = time.time()
    out = subprocess.run(["podman", "machine", "ssh", "date +%s.%N"], capture_output=True, text=True)
    after = time.time()
    try:
        return float(out.stdout.strip().splitlines()[-1]) - (before + after) / 2
    except (ValueError, IndexError):
        return None


def sync_vm_clock(tolerance: float = 2.0, limit: float = 10.0) -> Optional[float]:
    """Set the VM's clock from the host's when it is off by more than `tolerance` seconds, and refuse
    to go on when it still is by more than `limit`. Returns the remaining skew."""
    skew = vm_clock_skew()
    if skew is not None and abs(skew) > tolerance:
        print(f"VM clock is {skew:+.0f}s from the host's; setting it")
        subprocess.run(["podman", "machine", "ssh", f"sudo date -u -s @{int(time.time())}"],
                       capture_output=True, text=True)
        skew = vm_clock_skew()
    if skew is None or abs(skew) > limit:
        raise SystemExit(f"the Podman VM's clock is off by {skew}s and could not be set: the stacks would "
                         "misjudge timestamps (run `podman machine ssh sudo date -u -s @<epoch>`)")
    print(f"VM clock skew {skew:+.2f}s")
    return skew


def wait_for_quiet_host(max_load: float, timeout: float) -> float:
    """Wait until the host's one-minute load average is at most `max_load`, and return it.

    The stacks run in a VM on this machine, so anything else the machine is doing (a compile, another
    benchmark) is taken out of their CPU and lands in the latencies: a loaded host made the same code
    look twice as slow. Refuses to run, rather than measuring noise, when it never gets quiet."""
    if max_load <= 0:
        return os.getloadavg()[0]
    deadline = time.time() + timeout
    while True:
        load = os.getloadavg()[0]
        if load <= max_load:
            print(f"host load {load:.1f} (at most {max_load:.1f} to start)")
            return load
        if time.time() >= deadline:
            raise SystemExit(f"the host stayed busy (load {load:.1f}, wanted at most {max_load:.1f}) for "
                             f"{timeout:.0f}s: timings would measure the other work; wait, or pass --max-host-load 0")
        print(f"host load {load:.1f} is above {max_load:.1f}; waiting", flush=True)
        time.sleep(30)


def git_revision() -> Dict[str, object]:
    def git(*args: str) -> str:
        return subprocess.run(["git", *args], cwd=HERE, capture_output=True, text=True).stdout.strip()
    return {"sha": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain", "--", "..", ":!bench/results"))}


def container_image_ids(project: str) -> Dict[str, str]:
    out = subprocess.run(["podman", "ps", "--filter", f"name=^{project}_", "--format", "{{.Names}} {{.ImageID}}"],
                         capture_output=True, text=True).stdout
    return dict(line.split(" ", 1) for line in out.splitlines() if " " in line)


def to_mb(text: str) -> float:
    """'12.3MB' / '1.2GB' / '512kB' / '3MiB' -> megabytes."""
    text = text.strip()
    for unit, scale in (("GiB", 1024), ("MiB", 1), ("kiB", 1 / 1024), ("GB", 1000),
                        ("MB", 1), ("kB", 1 / 1000), ("B", 1e-6)):
        if text.endswith(unit):
            return float(text[: -len(unit)] or 0) * scale
    return 0.0


class StatsSampler(threading.Thread):
    """Samples `podman stats` for the stack's containers until stopped."""

    def __init__(self, project: str):
        super().__init__(daemon=True)
        self.project = project
        self.samples: List[Dict[str, Tuple[float, float]]] = []
        self.background: List[float] = []  # summed CPU % of containers outside this stack
        self.load: List[float] = []  # the host's one-minute load average at each sample
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            out = subprocess.run(
                ["podman", "stats", "--no-stream", "--format", "json"],
                capture_output=True, text=True,
            )
            try:
                rows = json.loads(out.stdout)
            except ValueError:
                continue
            self.load.append(os.getloadavg()[0])
            self.samples.append({
                row["name"]: (float(str(row["cpu_percent"]).rstrip("%") or 0),
                              to_mb(str(row.get("mem_usage", "0")).split("/")[0]))
                for row in rows if row["name"].startswith(self.project)
            })
            self.background.append(sum(
                float(str(row["cpu_percent"]).rstrip("%") or 0)
                for row in rows if not row["name"].startswith(self.project)))

    def summary(self) -> Dict[str, Dict[str, float]]:
        names = {n for s in self.samples for n in s}
        return {
            name: {
                "cpu_mean_pct": statistics.fmean(s[name][0] for s in self.samples if name in s),
                "cpu_max_pct": max(s[name][0] for s in self.samples if name in s),
                "mem_max_mb": max(s[name][1] for s in self.samples if name in s),
            }
            for name in sorted(names)
        }


# ---- phases -----------------------------------------------------------------


def ingest(backend: Backend, workload: Workload, concurrency: int) -> Dict[str, dict]:
    sources = {"logs": workload.logs, "metrics": workload.metrics, "traces": workload.traces}
    results: Dict[str, dict] = {}
    for signal, make in sources.items():
        url, headers = backend.ingest[signal]
        # Batches are generated while they are sent, so memory stays flat however large the workload
        # is, and sent in lockstep: batch j of every service goes out (in parallel) before batch
        # j + 1 of any. A backend keeps one notion of "now" for all series (Mimir's head), and rejects
        # samples that are too old against it, so services that raced ahead of each other by hours of
        # timestamps would be refused. Real telemetry arrives in time order too.
        statuses: Dict[str, int] = {}
        sent = [0]
        lock = threading.Lock()

        def send(payload: dict) -> None:
            status, body = post(url, signal, payload, headers)
            with lock:
                sent[0] += 1
                statuses[str(status)] = statuses.get(str(status), 0) + 1
                if status >= 300 and statuses[str(status)] == 1:
                    print(f"  ! {signal} HTTP {status}: {body[:160]!r}")

        started = time.perf_counter()
        streams = [make([i]) for i in range(workload.services)]
        with ThreadPoolExecutor(concurrency) as pool:
            for batch in zip(*streams):
                list(pool.map(send, batch))
        elapsed = time.perf_counter() - started
        rows = {"logs": workload.total()["logs"],
                "metrics": workload.total()["gauge_points"] + workload.total()["sum_points"],
                "traces": workload.total()["spans"]}[signal]
        results[signal] = {
            "batches": sent[0],
            "statuses": statuses,
            "seconds": elapsed,
            "accepted_rows_per_s": rows / elapsed
            if sum(n for code, n in statuses.items() if code.startswith("2")) == sent[0] else None,
            "finished_at": time.time(),
        }
        print(f"ingest {signal}: {elapsed:.2f}s {statuses}")
    return results


# First failure text per query id, so a failed run says why (reset per query in query_suite).
FIRST_ERROR: Dict[str, str] = {}


def run_once(query: Query, workload: Workload, i: int) -> Tuple[str, float, Optional[float]]:
    url, headers = query.build(workload, i)
    started = time.perf_counter()
    status, body = http_get(url, headers)
    latency = (time.perf_counter() - started) * 1000
    if status != 200:
        FIRST_ERROR.setdefault(query.id, f"HTTP {status}: {body[:200]}")
        return "error", latency, None
    try:
        observed = query.parse(body)
    except Exception as err:
        FIRST_ERROR.setdefault(query.id, f"unparseable response ({err!r}): {body[:200]}")
        return "error", latency, None
    expected = query.expected(workload, i)
    return ("ok" if observed == expected else "wrong"), latency, observed


def visibility(backend: Backend, workload: Workload, ingest_done: Dict[str, dict],
               timeout: float) -> Dict[str, dict]:
    """Poll all signals together; record when each first becomes fully queryable."""
    signals = ("logs", "metrics", "traces")
    deadline = time.time() + timeout
    visible_at: Dict[str, float] = {}
    while len(visible_at) < len(signals) and time.time() < deadline:
        for signal in signals:
            if signal in visible_at:
                continue
            queries = [qy for qy in backend.queries if qy.signal == signal and qy.core]
            if all(run_once(qy, workload, i)[0] == "ok"
                   for qy in queries for i in range(workload.services)):
                visible_at[signal] = time.time()
        time.sleep(0.25)
    out = {
        signal: {
            "visible_seconds_after_accept": max(0.0, visible_at[signal] - ingest_done[signal]["finished_at"])
            if signal in visible_at else None,
            "timed_out": signal not in visible_at,
        }
        for signal in signals
    }
    for signal, entry in out.items():
        print(f"visibility {signal}: {entry}")
    return out


def settle(queries: List[Query], workload: Workload, ingest_done: Dict[str, dict],
           timeout: float) -> Dict[str, dict]:
    """Wait for each non-core intent to answer correctly for every service, and record how long after
    ingest finished that took. Some are not served from the same state as the cheap lookups: Tempo
    searches a trace only after its ingester has closed it, for example."""
    out: Dict[str, dict] = {}
    deadline = time.time() + timeout  # one budget for all intents: each is tried at least once
    for query in queries:
        if query.core:
            continue
        ok = False
        while True:
            ok = all(run_once(query, workload, i)[0] == "ok" for i in range(workload.services))
            if ok or time.time() >= deadline:
                break
            time.sleep(1)
        out[query.id] = {
            "seconds_after_accept": max(0.0, time.time() - ingest_done[query.signal]["finished_at"]) if ok else None,
            "timed_out": not ok,
        }
    print("settle: " + ", ".join(
        f"{k}={'timeout' if v['timed_out'] else format(v['seconds_after_accept'], '.1f') + 's'}"
        for k, v in out.items()))
    return out


def query_suite(queries: List[Query], workload: Workload, repeats: int, clients: int,
                rounds: int, warmup_rounds: int) -> Dict[str, dict]:
    """Per query: `warmup_rounds` discarded, then `rounds` x `repeats` timed runs.

    Percentiles are pooled over the timed rounds; the per-round p50s are kept so
    the spread between rounds is visible.
    """
    results: Dict[str, dict] = {}
    for query in queries:
        lock = threading.Lock()
        first_wrong: List[dict] = []
        per_round: List[List[Tuple[str, float, Optional[float]]]] = []
        walls: List[float] = []

        def one_round(sink: List[Tuple[str, float, Optional[float]]]) -> float:
            def task(n: int) -> None:
                outcome = run_once(query, workload, n % workload.services)
                with lock:
                    sink.append(outcome)
                    if outcome[0] == "wrong" and not first_wrong:
                        first_wrong.append({"observed": outcome[2],
                                            "expected": query.expected(workload, n % workload.services)})

            started = time.perf_counter()
            with ThreadPoolExecutor(clients) as pool:
                list(pool.map(task, range(repeats)))
            return time.perf_counter() - started

        FIRST_ERROR.pop(query.id, None)
        for _ in range(warmup_rounds):
            one_round([])
        for _ in range(rounds):
            sink: List[Tuple[str, float, Optional[float]]] = []
            walls.append(one_round(sink))
            per_round.append(sink)
        outcomes = [o for sink in per_round for o in sink]
        ok = [lat for kind, lat, _ in outcomes if kind == "ok"]
        round_p50 = [statistics.median(lat for kind, lat, _ in sink if kind == "ok")
                     for sink in per_round if any(kind == "ok" for kind, _, _ in sink)]
        results[query.id] = {
            "signal": query.signal,
            "clients": clients,
            "rounds": rounds,
            "runs": len(outcomes),
            "ok": len(ok),
            "wrong": sum(1 for k, _, _ in outcomes if k == "wrong"),
            "errors": sum(1 for k, _, _ in outcomes if k == "error"),
            "first_wrong": first_wrong[0] if first_wrong else None,
            "first_error": FIRST_ERROR.get(query.id),
            "latency_ms": summarize(ok),
            "round_p50_ms": round_p50,
            "throughput_qps": statistics.median(
                sum(1 for k, _, _ in sink if k == "ok") / wall for sink, wall in zip(per_round, walls)),
        }
        r = results[query.id]
        spread = f" rounds p50 {min(round_p50):.1f}-{max(round_p50):.1f}" if round_p50 else ""
        print(f"query {query.id:16s} ok={r['ok']}/{r['runs']} wrong={r['wrong']} err={r['errors']} "
              f"p50={r['latency_ms']['p50'] and round(r['latency_ms']['p50'], 1)}ms{spread}"
              + (f" first_wrong={r['first_wrong']}" if r["first_wrong"] else ""))
    return results


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stack", choices=BACKENDS, required=True)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--services", type=int, default=5)
    ap.add_argument("--records", type=int, default=1000, help="per service, per signal")
    ap.add_argument("--users", type=int, default=0,
                    help="distinct values of a log attribute `bench.user` (0: no attribute). Loki keeps "
                         "it as structured metadata; canardstack makes it part of the stream")
    ap.add_argument("--intents", choices=("core", "scale", "all"), default="core",
                    help="core: cheap lookups; scale: shapes that read or count every record; all: both")
    ap.add_argument("--ingest-concurrency", type=int, default=4)
    ap.add_argument("--repeats", type=int, default=60, help="runs per round")
    ap.add_argument("--rounds", type=int, default=5, help="timed rounds per query and client count")
    ap.add_argument("--warmup-rounds", type=int, default=1, help="discarded rounds before timing")
    ap.add_argument("--clients", type=int, nargs="+", default=[1, 4])
    ap.add_argument("--visibility-timeout", type=float, default=120)
    ap.add_argument("--max-host-load", type=float, default=None,
                    help="wait for the host's one-minute load average to be at most this before starting "
                         "(default: half the cores; 0 does not wait)")
    ap.add_argument("--quiet-timeout", type=float, default=1800,
                    help="seconds to wait for a quiet host before giving up")
    ap.add_argument("--manage", action="store_true", help="down -v, up -d, then wait for readiness")
    ap.add_argument("--keep-up", action="store_true")
    ap.add_argument("--out", type=Path, default=HERE / "results")
    args = ap.parse_args()

    backend = BACKENDS[args.stack]()
    cores = os.cpu_count() or 1
    max_load = args.max_host_load if args.max_host_load is not None else cores / 2
    load_start = wait_for_quiet_host(max_load, args.quiet_timeout)
    clock_skew_start = sync_vm_clock()
    if args.manage:
        compose(backend, "down", "-v")
        try:
            compose(backend, "up", "-d")
        except subprocess.CalledProcessError:
            pass  # dependents that raced their healthcheck are started below
        start_created(backend)
    wait_ready(backend)
    if args.manage:
        time.sleep(20)  # Loki/Tempo/Mimir hold ingesters unready for ~15s after boot

    # The dataset ends two minutes ago and starts `span` before that, so all of it is recent (see
    # workload.SPAN_NS). Whole seconds: no float drift in range queries.
    span_s = Workload(args.seed, args.services, args.records, 0).span_s
    base_ns = (int(time.time()) - span_s - 120) * 10**9
    workload = Workload(args.seed, args.services, args.records, base_ns, run=format(base_ns // 10**9, 'x'),
                        users=args.users)
    selected = [qy for qy in backend.queries
                if args.intents == "all" or (args.intents == "core") == qy.core]
    sampler = StatsSampler(backend.project)
    sampler.start()
    ingest_result = ingest(backend, workload, args.ingest_concurrency)
    visible = visibility(backend, workload, ingest_result, args.visibility_timeout)
    settled = settle(selected, workload, ingest_result, args.visibility_timeout)
    queries = {f"clients_{c}": query_suite(selected, workload, args.repeats, c, args.rounds, args.warmup_rounds)
               for c in args.clients}
    sampler.stop.set()
    load_during = sampler.load or [load_start]
    if max(load_during) > cores:
        print(f"WARNING: the host load reached {max(load_during):.1f} on {cores} cores during the run; "
              "its timings include other work")
    clock_skew_end = vm_clock_skew()
    if clock_skew_end is not None and abs(clock_skew_end) > 10:
        print(f"WARNING: the VM clock drifted to {clock_skew_end:+.0f}s during the run; its results are suspect")

    report = {
        "stack": backend.name,
        "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "workload": {"seed": args.seed, "services": args.services, "records": args.records,
                     "users": args.users, "intents": args.intents, "totals": workload.total()},
        "environment": {
            "host": platform.platform(), "podman_vm": "applehv 4 CPU / 8 GiB",
            "images": (HERE / "versions.env").read_text(),
            "image_ids": container_image_ids(backend.project),
            "git": git_revision(),
            "resource_budget": "2 CPUs / 3 GiB per stack, enforced on the whole pod (" + POD_ARGS + ")",
            "rounds": {"warmup": args.warmup_rounds, "timed": args.rounds, "runs_per_round": args.repeats},
            "background_cpu_pct_mean": statistics.fmean(sampler.background) if sampler.background else None,
            "note": "one benchmark stack at a time on the same VM; containers outside the stack "
                    "(a developer compose stack) may be running, see background_cpu_pct_mean",
            "vm_clock_skew_s": {"start": clock_skew_start, "end": clock_skew_end},
            "host_load": {"cores": cores, "start": load_start, "mean": statistics.fmean(load_during),
                          "max": max(load_during)},
            "grafana_in_path": False, "collector_in_path": False,
        },
        "unsupported": backend.unsupported,
        "ingest": ingest_result,
        "visibility": visible,
        "settle": settled,
        "queries": queries,
        "containers": sampler.summary(),
    }
    args.out.mkdir(exist_ok=True)
    path = args.out / f"{backend.name}-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps(report, indent=2))
    print(f"wrote {path}")
    if args.manage and not args.keep_up:
        compose(backend, "down", "-v")


if __name__ == "__main__":
    main()
