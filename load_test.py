import csv
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

# Each server must run with its corresponding shard count.
SERVERS = {
    1: "http://localhost:8081/",
    2: "http://localhost:8082/",
    4: "http://localhost:8084/",
    8: "http://localhost:8088/",
    16: "http://localhost:8016/",
    32: "http://localhost:8032/",
    64: "http://localhost:8064/",
}

TESTS = [
    (10_000, 50),
    (50_000, 100),
    (100_000, 100),
    (100_000, 250),
]

# Number of unique clients for each workload.
WORKLOADS = {
    "high_contention": 10,
    "low_contention": 10_000,
}

COOLDOWN = 5
TIMEOUT = 10


def send_request(args):
    url, client_id = args

    try:
        request = urllib.request.Request(
            url,
            headers={"X-Client-ID": client_id},
        )

        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return response.status

    except urllib.error.HTTPError as e:
        return e.code

    except Exception:
        return "ERROR"


def run_benchmark(url, total_requests, workers, client_count):
    counts = Counter()

    # Deterministic client IDs.
    requests = ((url, f"client-{i % client_count}") for i in range(total_requests))

    start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=workers) as executor:
        for result in executor.map(send_request, requests):
            counts[result] += 1

    elapsed = time.perf_counter() - start

    successful = counts.get(200, 0)
    rejected = counts.get(429, 0)
    errors = sum(count for status, count in counts.items() if status not in (200, 429))

    return {
        "time": elapsed,
        "rps": total_requests / elapsed,
        "200": successful,
        "429": rejected,
        "errors": errors,
        "success_rate": successful / total_requests * 100,
        "rejection_rate": rejected / total_requests * 100,
    }


def main():
    results = []

    print("=" * 85)
    print("                    SHARDED TOKEN BUCKET BENCHMARK")
    print("=" * 85)

    for shard_count, url in SERVERS.items():
        print(f"\n{'=' * 85}")
        print(f" SHARD COUNT: {shard_count}")
        print(f" SERVER: {url}")
        print(f"{'=' * 85}")

        for workload, client_count in WORKLOADS.items():
            print(f"\n--- Workload: {workload} ({client_count} clients) ---")

            for index, (requests, workers) in enumerate(TESTS, 1):
                print(
                    f"\nTest {index}/{len(TESTS)} | "
                    f"Requests: {requests:,} | Workers: {workers}"
                )

                try:
                    result = run_benchmark(
                        url,
                        requests,
                        workers,
                        client_count,
                    )

                except KeyboardInterrupt:
                    print("\nBenchmark interrupted.")
                    break

                row = {
                    "shards": shard_count,
                    "workload": workload,
                    "clients": client_count,
                    "requests": requests,
                    "workers": workers,
                    **result,
                }

                results.append(row)

                print(f"Time       : {result['time']:.2f}s")
                print(f"Throughput : {result['rps']:.2f} req/s")
                print(f"200        : {result['200']:,}")
                print(f"429        : {result['429']:,}")
                print(f"Errors     : {result['errors']:,}")

                time.sleep(COOLDOWN)

    if not results:
        print("No results collected.")
        return

    # Compare each configuration against the 1-shard baseline.
    baseline = {}

    for row in results:
        if row["shards"] == 1:
            key = (
                row["workload"],
                row["requests"],
                row["workers"],
            )
            baseline[key] = row["rps"]

    for row in results:
        key = (
            row["workload"],
            row["requests"],
            row["workers"],
        )

        base = baseline.get(key)

        if base:
            row["speedup"] = row["rps"] / base
        else:
            row["speedup"] = 0

    filename = "sharding_benchmark.csv"

    with open(filename, "w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=results[0].keys(),
        )
        writer.writeheader()
        writer.writerows(results)

    print("\n" + "=" * 85)
    print("                         FINAL REPORT")
    print("=" * 85)

    header = (
        f"{'Shards':>7} {'Workload':>17} {'Requests':>10} "
        f"{'Workers':>8} {'Req/sec':>12} {'Speedup':>10} "
        f"{'Errors':>8}"
    )

    print(header)
    print("-" * len(header))

    for r in results:
        print(
            f"{r['shards']:>7} "
            f"{r['workload']:>17} "
            f"{r['requests']:>10,} "
            f"{r['workers']:>8} "
            f"{r['rps']:>12.2f} "
            f"{r['speedup']:>9.2f}x "
            f"{r['errors']:>8,}"
        )

    print(f"\nCSV saved to: {filename}")


if __name__ == "__main__":
    main()
