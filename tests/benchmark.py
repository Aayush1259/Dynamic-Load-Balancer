"""Measure the real system: speed, one slow worker, and one worker that stops answering.

python tests/benchmark.py speed      # requests per second and response times
python tests/benchmark.py slow       # one of 3 workers is 10 times slower
python tests/benchmark.py hang       # one of 3 workers freezes while requests are running
"""

import argparse
import collections
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psutil
import requests


def run(app, scenario, algorithm, total, concurrency, port):
    ports = [port + i for i in (1, 2, 3)]
    servers = "".join(f"  - url: http://127.0.0.1:{p}\n    name: worker-{p}\n" for p in ports)
    work_ms = {"speed": 0, "slow": 20, "hang": 20}[scenario]
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        Path(folder, "config.yaml").write_text(
            f"servers:\n{servers}health_check:\n  interval_seconds: 5\n  timeout_seconds: 2\n"
            f"load_balancer:\n  port: {port}\n  algorithm: {algorithm}\n  log_level: ERROR\n"
        )
        commands = [[str(app / "worker.py"), str(p)] for p in ports] + [[str(app / "balancer.py")]]
        processes = []
        for command in commands:
            slow = scenario == "slow" and command[-1] == str(ports[2])
            processes.append(subprocess.Popen(
                [sys.executable, *command], cwd=folder, env={**os.environ, "WORKER_EXTRA_MS": "180" if slow else "0"},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        url, local, lock, results, reasons = f"http://127.0.0.1:{port}/", threading.local(), threading.Lock(), [], collections.Counter()
        try:
            for _ in range(100):
                try:
                    if requests.get(url, timeout=1).ok:
                        break
                except requests.RequestException:
                    time.sleep(0.2)
            else:
                raise RuntimeError("the balancer did not start")

            def send(_):
                if not hasattr(local, "session"):
                    local.session = requests.Session()
                start = time.perf_counter()
                try:
                    status = local.session.get(url, params={"work_ms": work_ms}, timeout=20).status_code
                except requests.RequestException as error:
                    status = type(error).__name__
                ok = status == 200
                with lock:
                    if not ok:
                        reasons[status] += 1
                    results.append((time.perf_counter() - start, ok))
                    if scenario == "hang" and len(results) == total // 4:
                        psutil.Process(processes[1].pid).suspend()
                        for child in psutil.Process(processes[1].pid).children(recursive=True):
                            child.suspend()

            start = time.perf_counter()
            with ThreadPoolExecutor(concurrency) as pool:
                list(pool.map(send, range(total)))
            seconds = time.perf_counter() - start
            if reasons:
                print("failed because of:", dict(reasons))
        finally:
            for process in processes:
                for child in psutil.Process(process.pid).children(recursive=True):
                    child.kill()
                process.kill()
                process.wait()
    times = sorted(t * 1000 for t, _ in results)
    return {"per_second": total / seconds, "median_ms": statistics.median(times),
            "p95_ms": times[int(len(times) * 0.95)], "failed": sum(not ok for _, ok in results)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", choices=["speed", "slow", "hang"])
    parser.add_argument("--algorithm", default="least_connections", choices=["least_connections", "round_robin"])
    parser.add_argument("--app", type=Path, default=Path(__file__).resolve().parents[1] / "app", help="folder of the version to test")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--requests", type=int, default=1500)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--port", type=int, default=8300)
    parser.add_argument("--max-failed", type=int, help="stop with an error above this number")
    args = parser.parse_args()
    rows = [run(args.app.resolve(), args.scenario, args.algorithm, args.requests, args.concurrency, args.port + 10 * i) for i in range(args.runs)]
    for row in rows:
        print("  ".join(f"{key} {value:.0f}" for key, value in row.items()))
    failed = sum(row["failed"] for row in rows)
    print("median of runs:", "  ".join(f"{key} {statistics.median(r[key] for r in rows):.0f}" for key in rows[0]),
          f" total failed {failed} of {args.runs * args.requests}")
    if args.max_failed is not None:
        sys.exit(failed > args.max_failed)
