# Mechanism 3

## Prepare the shared workload

```sh
python3 tests/generate_workload.py data/workload.csv
```

## Build and run

Run from this directory. Check the logical CPU IDs allowed to the shell, then select four of those IDs for `taskset` (this example uses CPUs 0–3):

```sh
./mvnw -B clean package
java "-XX:ActiveProcessorCount=4" "-Djdk.virtualThreadScheduler.parallelism=4" -jar target/mechanism3-backend-1.0.0-SNAPSHOT.jar data/workload.csv
```

Note: The `-XX:ActiveProcessorCount` option is used to assume the number of CPUs that the JVM can sees, and the `-Djdk.virtualThreadScheduler.parallelism` option is used to set the number of virtual threads that can run in parallel. Java schedules runnable workers onto those available carriers threads.

## Output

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

## Analyze performance logs (WSL)

In WSL Ubuntu, install the Python plotting dependencies if needed:

```sh
sudo apt update
sudo apt install -y python3-numpy python3-matplotlib python3-scipy
python3 data/analysis.py data/log_1.csv
```

