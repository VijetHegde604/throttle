
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import time

URL = "http://localhost:8080/"
TOTAL_REQUESTS = 10000
WORKERS = 50

def send_request(_):
    try:
        req = urllib.request.Request(URL, method="GET")

        with urllib.request.urlopen(req, timeout=10) as response:
            return response.status

    except urllib.error.HTTPError as e:
        return e.code

    except Exception as e:
        return f"ERROR: {e}"


def main():
    print(f"Sending {TOTAL_REQUESTS} requests using {WORKERS} workers...")

    start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        results = list(executor.map(send_request, range(TOTAL_REQUESTS)))

    elapsed = time.perf_counter() - start
    counts = Counter(results)

    print("\n--- Results ---")
    for status, count in counts.items():
        print(f"{status}: {count}")

    print(f"\nTotal requests: {len(results)}")
    print(f"Time taken: {elapsed:.2f} seconds")
    print(f"Requests/sec: {len(results) / elapsed:.2f}")


if __name__ == "__main__":
    main()
