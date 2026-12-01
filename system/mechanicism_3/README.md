# Mechanism 3

Non-web Java 21 / Spring Boot queue network using Project Loom. The reference implementation is `system/mechanicism_1/src/system.py` at team commit `2f63b1f`.

The eight production Java files live directly in `src/main`; Maven uses this directory as the source root. Their package remains `edu.hcmut.spe.mechanism3`, and `QueueingSystem` is the application entry point.

## Prepare the shared workload

The trace generator calls Mechanism 1's `generate()` function directly. It uses the reference RNG streams and prepares every payload and interarrival offset before the Java arrival schedule starts.

```sh
python3 tests/generate_workload.py data/workload.csv
```

Current Mechanism 1 settings: 1,000 requests, 100 requests/second, Compute probability 0.2, mean Fibonacci index 5,000, mean Storage size 256 bytes, seed 26. The interarrival, routing, Fibonacci, and Storage RNG seeds are 26, 27, 28, and 29.

## Build and run

Run from this directory. Check the logical CPU IDs allowed to the shell, then select four of those IDs for `taskset` (this example uses CPUs 0–3):

```sh
./mvnw -B clean package
taskset -pc $$
taskset -c 0-3 java \
  -XX:ActiveProcessorCount=4 \
  -Djdk.virtualThreadScheduler.parallelism=4 \
  -jar target/mechanism3-backend-1.0.0-SNAPSHOT.jar data/workload.csv
```

Mechanism 3 uses four Server Virtual Thread workers and one each for Compute and Storage. The JVM sees four processors and uses scheduler parallelism four. On Windows, use `mvnw.cmd` and set process affinity through the operating system.

## Request and queue behavior

Requests use the same fields as Mechanism 1: integer `request_id` and string `payload`.

```text
[COMPUTE][5000]
[STORAGE][0x41 0x42 0x43]
```

All requests enter one Server FIFO queue. Four independent Virtual Thread workers dequeue requests in FIFO order, parse them, and dispatch them without waiting for Compute or Storage. Concurrent Server workers may complete and dispatch in a different order; Compute and Storage each preserve FIFO order as requests enter that station's queue. Compute uses iterative `BigInteger` Fibonacci with Mechanism 1 indexing and no modulo. Storage decodes each hexadecimal token and appends the exact bytes to one `data/storage.bin` file. The file is truncated once before the run and opened in append mode for each request.

Each station records receipt, start, completion and queue length in memory. The completion timestamp is taken immediately after the service operation and before queue sampling or downstream dispatch. Queue length is sampled from an atomic count of requests waiting in the station FIFO; active requests and stop markers are excluded. Enqueues or dequeues concurrent with the read may be reflected on either side of the sample, so it is not an atomic snapshot aligned to the completion timestamp. Request send and response timestamps are owned by Workload. CSV output happens after all workers have joined.

## Output

After all requests complete, Mechanism 3 writes one numbered `data/log_N.csv`. Its section names, five-column rows, blank rows, and nanosecond units match Mechanism 1. Times are relative to program startup.
The metadata includes the configured Server, Compute, and Storage worker counts, read from each station's active worker array.

```text
Requests:,,,,
id,completed_at,response_time,,

Server logs:,,,,
id,received_at,started_at,completed_at,request_in_queue

Compute logs:,,,,
id,received_at,started_at,completed_at,request_in_queue

Storage logs:,,,,
id,received_at,started_at,completed_at,request_in_queue
```

The prepared workload and Storage binary are ignored by Git. Experimental CSV logs and their analysis PNGs can be committed.

## Analyze performance logs (WSL)

In WSL Ubuntu, install the Python plotting dependencies if needed:

```sh
sudo apt update
sudo apt install -y python3-numpy python3-matplotlib python3-scipy
```

From this directory, analyze one experimental CSV or generate plots for every available `log_*.csv` and `run_*.csv` under `data/`:

```sh
python3 data/analysis.py data/log_1.csv
python3 data/analysis.py --all
```

Each input produces `<csv_stem>_arrivals.png` and `<csv_stem>_timings.png` alongside the CSV. The analysis reuses Mechanism 1's reader and plotting implementation; its end-to-end response plot stays measured because Mechanism 3 has four parallel Server workers.

The terminal prints only final totals, observed Virtual Thread worker counts, and output paths during a benchmark run.
