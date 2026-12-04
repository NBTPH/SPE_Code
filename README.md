# Asynchronous system implementations and demo run

This repository contains the source code for implemenations of all 3 asynchronous mechanisms to run a simple backend processing and storage system. There includes data collection files and demo run which contains all parameter settings and logs for further analysis.

There's also a simulation implementation of the single threaded system, which aims to provide a way simulate the behavior and produce a data log that resembles what would have been outputed from the real system without running any actual computation or disk writes.

## Data logs

Before going to the simulator and system implementation, the data logs are used to for analysis on system's performance, simulation verifications and comparison between different mechanisms. In order to provide the most accurate, reliable data and information for analysis, the data exported from both simulator and system follows the same CSV file format and structure:

```csv
Number of request generated,1000,,,
Request arrival rate (request per second),100,,,
Route proportional (how much of request goes to Compute),0.2,,,
Fibonacci nth mean,5000,,,
Number of bytes store mean,256,,,
Request workload and arrival rate random seed,26,,,
,,,,
,,,,
Requests:,,,,
id,completed_at,response_time,,
0,59561253,175763,,
7,104137558,158058,,
,,,,
,,,,
Server logs:,,,,
id,received_at,started_at,completed_at,request_in_queue
0,59390935,59412451,59442232,0
7,103981648,103999643,104022904,0
,,,,
,,,,
Compute logs:,,,,
id,received_at,started_at,completed_at,request_in_queue
7,104032258,104065088,104127774,0
,,,,
,,,,
Storage logs:,,,,
id,received_at,started_at,completed_at,request_in_queue
0,59452009,59476817,59558395,0
```

The simulator includes additional simulation settings, while Mechanisms 2 and 3 include worker-count settings. The request and module sections keep the same columns; timestamps and durations are in nanoseconds.

## Simulator 

The simulation source for this system can be found at `simulator/new_phase/simulator_final.py`. The simulation is designed to mimic the timing behavior of the real single threaded system (mechanism 1). Before running the simulation, make sure to set the parameters on top of the source file to ensures desired system behavor to simulate: 

```py
REQUEST_ARRIVAL_RATE: int = 100
SIMULATION_END_TIME: int = 10_000_000_000
SIMULATION_TIME_STEP: int = 1
SERVER_MEAN_SERVICE_TIME_NS: int = 54_604
COMPUTE_MEAN_SERVICE_TIME_NS: int = 736_822
STORAGE_MEAN_SERVICE_TIME_NS: int = 138_356
ROUTE_PROPORTIONAL: float = 0.2
SEED: Optional[int] = 26
```
- **REQUEST_ARRIVAL_RATE** (requests/second): This parameters models how frequent each request arrives.
- **SIMULATION_END_TIME** (nanosecond): The duration that the simulator's going to run, the virtual clock will keep running until this value is reached.
- **SIMULATION_TIME_STEP** (nanosecond): The time increment for the virtual clock, it is the time slots that the event's in the simulator will be put in. **WARNING** it is adviced to leave this alone as 1 nanosecond, otherwise the simulation's events time rounding will not be accurate and reliable.
- **SERVER_MEAN_SERVICE_TIME_NS**(nanosecond): Average time taken by the server to process a request. This parameter affects how the server will generate an artifical workload as time taken for a request to be processed.
- **COMPUTE_MEAN_SERVICE_TIME_NS**(nanosecond): The average time taken by the compute component to process a request. This parameter is used in the same manner as the parameter above.
- **STORAGE_MEAN_SERVICE_TIME_NS**(nanosecond): The average time taken by the storage component to process a request. This parameter is used in the same manner as the parameter above.
- **ROUTE_PROPORTIONAL**(float): The fraction of requests that are routed to the compute component, expressed as a float between 0 and 1. This parameter controls the distribution of requests between the compute and storage components.
- **SEED**(int): integer value used to seed the random number generator for the whole system, aimed for reproducibility.

To run the simulation, simply run the following command in the terminal (python 3.10.12 is used to produce the example data logs the `data` folder in this repo):

```bash
cd simulator/new_phase
python src/simulator_final.py
```

When running the simulation for the first time, the system will generate a `data` folder within the directory and a CSV file with the name `log_0.csv`. Run the analysis script to calculate means, reponse time, rates and produce distribution plots:

```bash
python data/analysis.py --log_path data/log_0.csv
```

## System implementation

The system implementations for all three asynchronous mechanisms can be found in the `system` folder. Each mechanism has its own subfolder containing the actual implementation source code or project and a data folder to collect the logs for each run

### Mechanism 1: Single Threaded System

The source for the signle threaded system implementation can be found in the `system/mechanism_1/src/system.py` folder. The asynchronous implementation is designed to runs in multiple coroutines using `asyncio` library, each coroutines will take turns to run on a single thread (python 3.10.12 is used to produce the example data logs in this repository)

Before running the system, make sure to set the parameters on top of the source file to ensures desired system behavor to simulate: 

```py
GENERATE_REQUEST_BEFORE_HAND = True
NUM_REQUEST_GEN = 1000
REQUEST_ARRIVAL_RATE = 150
ROUTE_PROPORTIONAL = 0.2
FIB_INDEX_MEAN = 5000
BYTES_STORAGE_MEAN = 256
SEED = 26
STORAGE_FILE = Path(__file__).with_name("storage.bin")
LOG_DIRECTORY = Path(__file__).resolve().parent.parent / "data"
```
- **GENERATE_REQUEST_BEFORE_HAND**(bool): If set to True, the system will generate all requests before processing them. This is to ensures that request generation on the fly will not affect the actual system's performance.
- **NUM_REQUEST_GEN**(int): number of requests to generate for the system to process. It will produce this amount of process before stopping the system.
- **REQUEST_ARRIVAL_RATE**(int): This parameters models how frequent each request arrives.
- **ROUTE_PROPORTIONAL**(float): The fraction of requests that are routed to Compute.
- **FIB_INDEX_MEAN**(int): The mean Fibonacci index used to generate the Fibonacci number for each request. This parameter will be used in request generation to produce variable workloads in its payload for the Compute module.
- **BYTES_STORAGE_MEAN**(int): The mean number of bytes used for each storage request. This parameter will be used in request generation to produce variable workloads in its payload for the Compute module.
- **SEED**(int): integer value used to seed the random number generator for the whole system, aimed for reproducibility.

Then the system can be run by executing the following command in the terminal:

```bash
cd system/mechanism_1
python src/system.py
```

After that the system will generate a `data` folder within the directory and a CSV file with the name `log_0.csv` like before. Run the analysis script:

```bash
python data/analysis.py --log_path data/log_0.csv
```

### Mechanism 2: Multi Threaded System with unlock GIL

Before running Mechanism 2, set the parameters at the top of `system/mechanism_2/src/system.py`:

```py
GENERATE_REQUEST_BEFORE_HAND = True
NUM_REQUEST_GEN = 1000
REQUEST_ARRIVAL_RATE = 150
ROUTE_PROPORTIONAL = 0.2
FIB_INDEX_MEAN = 5000
BYTES_STORAGE_MEAN = 256
SEED = 26
SERVER_WORKERS = 1
COMPUTE_WORKERS = 1
STORAGE_WORKERS = 1
LOG_DIRECTORY = Path(__file__).resolve().parent.parent / "data"
```

- **GENERATE_REQUEST_BEFORE_HAND** (`bool`): If `True`, generate all request payloads before scheduling arrivals. If `False`, generate them during the run, which may affect arrival timing.
- **NUM_REQUEST_GEN** (`int`): Total number of requests to generate and process.
- **REQUEST_ARRIVAL_RATE** (`float`, requests/second): Mean request arrival rate; interarrival times are sampled from an exponential distribution.
- **ROUTE_PROPORTIONAL** (`float`, 0 to 1): Fraction of requests routed to Compute; the rest go to Storage.
- **FIB_INDEX_MEAN** (`float`): Mean Fibonacci index sampled for Compute requests.
- **BYTES_STORAGE_MEAN** (`float`, bytes): Mean payload size sampled for Storage requests.
- **SEED** (`int`): Base seed for the separate arrival, routing, Compute, and Storage random-number generators, so runs can use the same generated workload.
- **SERVER_WORKERS** (`int`): Maximum number of threads handling requests in the Server pool.
- **COMPUTE_WORKERS** (`int`): Maximum number of threads in the Compute pool.
- **STORAGE_WORKERS** (`int`): Maximum number of threads in the Storage pool.
- **LOG_DIRECTORY** (`Path`): Directory where the CSV run logs are saved.

Unlike Mechanism 1, Mechanism 2 has no top-level `STORAGE_FILE` setting. Its storage filename is passed as `"storage.bin"` when `Storage` is created in `run_system_demo()`, relative to the working directory used to launch the script.

The source for the signle threaded system implementation can be found in the `system/mechanism_2/src` folder. The asynchronous implementation for this mechanism is designed to runs in multiple kernel threads using `threading` library which also provide support for unlock GIL running mode for CPU bound tasks. It is **REQUIRED** to install the free-threaded version of python for this system run (python3.13 and above, this repo data log used python3.14t). To run the system, simply run the following command in the terminal:

```bash
cd system/mechanism_2
python3.14t -X gil=0 src/system.py
```

The script will then print if the GIL is disabled and wait for a bit if the user forgot to disabled the GIL or running the wrong python version. Then the system will runs until set amount of requests:

After that the system will generate a `data` folder within the directory and a CSV file with the name `log_0.csv` like in mechanism 1 before. Run the analysis script:

```bash
python data/analysis.py --log_path data/log_0.csv
```

### Mechanism 3: Multi Threaded System with Java Spring Loom

The source for the signle threaded system implementation can be found in the `system/mechanism_3/src/main` folder. The asynchronous implementation for this mechanism is designed to runs in multiple virtual threads using Java Spring framework with Loom support.


Mechanism 3 requires JDK 21. Its workload generator reads the request count, arrival rate, routing ratio, workload sizes, and seed from `system/mechanism_1/src/system.py`. Regenerate the workload after changing those settings so the Java run uses the intended requests and arrival schedule.

The number of virtual-thread workers serving each module is set in `system/mechanism_3/src/main/QueueingSystem.java`:

```java
private static final int SERVER_WORKERS = 1;
private static final int COMPUTE_WORKERS = 1;
private static final int STORAGE_WORKERS = 1;
```

From the repository root, generate the workload by running the script, this is to ensures that the workload requests is generated with the same as other 3 Python based mechanisms. The script's parameters will be read from the `system/mechanism_1/src/system.py` file, so make sure to set the parameters in there before running the script:

```bash
cd system/mechanism_3
python generate_workload.py
```

Then build with the Maven wrapper, and run the system backend:

```bash
./mvnw -B clean package
java "-XX:ActiveProcessorCount=4" "-Djdk.virtualThreadScheduler.parallelism=4" -jar target/mechanism3-backend-1.0.0-SNAPSHOT.jar data/workload.csv
```

The JVM options set its reported processor count and virtual-thread scheduler parallelism; the worker constants above control how many requests each module can serve concurrently. These options do not pin the process to four physical cores.

Each completed run writes a new `data/log_N.csv` file using the next available number. Storage output is written to `data/storage.bin` and is cleared at the start of a run. Analyze a chosen log with:

```bash
python data/analysis.py --log_path data/log_0.csv
```

The analysis prints timing and arrival statistics and saves plots alongside the selected CSV file. It requires NumPy, Matplotlib, and SciPy; installation instructions for WSL Ubuntu are in `system/mechanism_3/README.md`.

## License and Author

This project is licensed under the terms specified in [LICENSE](LICENSE) - educational use only for course CO3007 at HCMC University of Technology.

This repository is developed by the developers of SPE-CC-003 group and partially by pdnguyen for the BkiTevSim simulator framework.