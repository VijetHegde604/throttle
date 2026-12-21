import csv
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

URL = "http://nix-server:8080/"

TESTS = [
    (10_000, 50),
    (50_000, 100),
    (100_000, 100),
    (100_000, 250),
]

COOLDOWN = 5
TIMEOUT = 10


def send_request(_):
    try:
        with urllib.request.urlopen(URL, timeout=TIMEOUT) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return "ERROR"


def run_benchmark(total_requests, workers):
    counts = Counter()

    start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=workers) as executor:
        for result in executor.map(send_request, range(total_requests)):
            counts[result] += 1

    elapsed = time.perf_counter() - start

    successful = counts.get(200, 0)
    rejected = counts.get(429, 0)
    errors = sum(count for status, count in counts.items() if status not in (200, 429))

    return {
        "requests": total_requests,
        "workers": workers,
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

    print("=" * 65)
    print("             GO RATE LIMITER BENCHMARK")
    print("=" * 65)

    for index, (requests, workers) in enumerate(TESTS, 1):
        print(f"\nTest {index}/{len(TESTS)}")
        print(f"Requests : {requests:,}")
        print(f"Workers  : {workers}")
        print("Running...")

        try:
            result = run_benchmark(requests, workers)
            results.append(result)

        except KeyboardInterrupt:
            print("\nBenchmark interrupted.")
            break

        print(f"Completed in : {result['time']:.2f}s")
        print(f"Throughput   : {result['rps']:.2f} req/s")
        print(f"200          : {result['200']:,}")
        print(f"429          : {result['429']:,}")
        print(f"Errors       : {result['errors']:,}")

        if index < len(TESTS):
            print(f"\nCooling down for {COOLDOWN} seconds...")
            time.sleep(COOLDOWN)

    if not results:
        print("No benchmark results collected.")
        return

    print("\n" + "=" * 65)
    print("                    FINAL REPORT")
    print("=" * 65)

    header = (
        f"{'Requests':>12} {'Workers':>8} {'Time':>10} "
        f"{'Req/sec':>12} {'200':>10} {'429':>10} {'Errors':>8}"
    )

    print(header)
    print("-" * len(header))

    for r in results:
        print(
            f"{r['requests']:>12,} "
            f"{r['workers']:>8} "
            f"{r['time']:>9.2f}s "
            f"{r['rps']:>12.2f} "
            f"{r['200']:>10,} "
            f"{r['429']:>10,} "
            f"{r['errors']:>8,}"
        )

    best = max(results, key=lambda r: r["rps"])

    print("\n--- Performance Summary ---")
    print(f"Total tests       : {len(results)}")
    print(f"Total requests    : {sum(r['requests'] for r in results):,}")
    print(f"Total duration    : {sum(r['time'] for r in results):.2f}s")
    print(
        f"Average throughput: {sum(r['rps'] for r in results) / len(results):.2f} req/s"
    )
    print(f"Best throughput   : {best['rps']:.2f} req/s")
    print(
        f"Best configuration: {best['requests']:,} requests / {best['workers']} workers"
    )

    filename = "benchmark_report.csv"

    with open(filename, "w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)

    print(f"\nCSV report saved to: {filename}")


if __name__ == "__main__":
    main()
