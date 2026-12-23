"""Kill one worker while requests are in flight and count what the client sees."""

import argparse
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]


def run_once(base_port, total, concurrency, kill_after):
    ports = [base_port + i for i in (1, 2, 3)]
    servers = "".join(f"  - url: http://127.0.0.1:{p}\n    name: worker-{p}\n" for p in ports)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        Path(folder, "config.yaml").write_text(
            f"servers:\n{servers}health_check:\n  interval_seconds: 5\n  timeout_seconds: 2\n"
            f"load_balancer:\n  port: {base_port}\n  algorithm: least_connections\n  log_level: ERROR\n"
        )
        commands = [[str(ROOT / "app" / "worker.py"), str(p)] for p in ports]
        commands.append([str(ROOT / "app" / "balancer.py")])
        processes = [
            subprocess.Popen([sys.executable, *c], cwd=folder, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            for c in commands
        ]
        url = f"http://127.0.0.1:{base_port}/"
        try:
            for _ in range(100):
                try:
                    if requests.get(url, timeout=1).ok:
                        break
                except requests.RequestException:
                    time.sleep(0.2)
            else:
                raise RuntimeError("the balancer did not start")

            lock, results = threading.Lock(), []

            def send(_):
                try:
                    ok = requests.get(url, params={"work_ms": 20}, timeout=10).status_code == 200
                except requests.RequestException:
                    ok = False
                with lock:
                    results.append(ok)
                    if len(results) == kill_after:
                        processes[1].kill()

            with ThreadPoolExecutor(concurrency) as pool:
                list(pool.map(send, range(total)))
            return results.count(False)
        finally:
            for process in processes:
                process.kill()
                process.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--requests", type=int, default=1500)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--kill-after", type=int, default=400)
    parser.add_argument("--max-failed", type=int, default=0)
    args = parser.parse_args()
    failed = 0
    for run in range(args.runs):
        count = run_once(8100 + run * 10, args.requests, args.concurrency, args.kill_after)
        failed += count
        print(f"run {run + 1}: {count} of {args.requests} requests failed")
    print(f"total: {failed} of {args.runs * args.requests} failed")
    sys.exit(failed > args.max_failed)
