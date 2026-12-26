"""HTTP load test for the gateway. Standard library only, no k6 needed.

Usage:
    ./build/gateway --port 18080 --capacity 1000000 --refill 1000000 &
    python3 bench/load_test.py --port 18080 --requests 5000 --concurrency 20

Each worker uses its own API key, so this measures gateway throughput,
not quota rejection. For the rejection path, start the gateway with a
small capacity and reuse one key.
"""

import argparse
import http.client
import statistics
import threading
import time


def worker(port, count, key, results, index):
    latencies = []
    statuses = {}
    for _ in range(count):
        start = time.perf_counter()
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.request("GET", "/api/data", headers={"X-Api-Key": key})
        response = conn.getresponse()
        response.read()
        conn.close()
        latencies.append((time.perf_counter() - start) * 1000.0)
        statuses[response.status] = statuses.get(response.status, 0) + 1
    results[index] = (latencies, statuses)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=20)
    args = parser.parse_args()

    per_worker = args.requests // args.concurrency
    results = [None] * args.concurrency
    threads = [
        threading.Thread(
            target=worker,
            args=(args.port, per_worker, f"load-{i}", results, i),
        )
        for i in range(args.concurrency)
    ]
    start = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start

    latencies = sorted(lat for lats, _ in results for lat in lats)
    statuses = {}
    for _, counts in results:
        for status, count in counts.items():
            statuses[status] = statuses.get(status, 0) + count

    def pct(p):
        return latencies[min(len(latencies) - 1, int(p * len(latencies)))]

    total = len(latencies)
    print(f"requests {total}, concurrency {args.concurrency}, statuses {statuses}")
    print(f"throughput {total / elapsed:.0f} req/sec over {elapsed:.2f}s")
    print(
        f"latency ms: p50 {pct(0.50):.2f}, p95 {pct(0.95):.2f}, "
        f"p99 {pct(0.99):.2f}, max {latencies[-1]:.2f}, "
        f"mean {statistics.mean(latencies):.2f}"
    )


if __name__ == "__main__":
    main()
