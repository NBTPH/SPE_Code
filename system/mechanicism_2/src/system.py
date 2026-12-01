"""Server, Compute and Storage using kernel threads on free-threaded Python."""

from __future__ import annotations

import argparse
import csv
import math
import random
import sys
import threading
import time
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path


PROGRAM_START_NS = time.perf_counter_ns()

#Settings
GENERATE_REQUEST_BEFORE_HAND = True
NUM_REQUEST_GEN = 1000        # Total requests to generate.
REQUEST_ARRIVAL_RATE = 100            # Requests per second.
ROUTE_PROPORTIONAL = 0.2      # Fraction sent to Compute.
FIB_INDEX_MUSE = 5000           # Mean Fibonacci index per request.
BYTES_STORAGE_MUSE = 256          # Mean bytes per Storage request.
SEED = 26
WORKERS = 4
LOG_DIRECTORY = Path(__file__).resolve().parent.parent / "data"


@dataclass
class Request:
    request_id: int = 0
    payload: str = "" #formated as "[COMPUTE/STORAGE][nth index fibonacci/0xXX 0xXX...]"


@dataclass
class RequestLog:
    request_id: int = 0
    send_timestamp: int = 0
    response_timestamp: int = 0
    route: str = ""


request_list: dict[int, RequestLog] = {}


@dataclass
class ModuleRequestLog:
    request_id: int = 0
    receive_timestamp: int = 0
    complete_timestamp: int = 0
    current_queue: int = 0
    start_timestamp: int = 0


@dataclass
class ComputeRequest:
    request_id: int = 0
    computation_num: int = 0
    result: int = 0


@dataclass
class StorageRequest:
    request_id: int = 0
    bytestore_num: int = 0
    payload: bytearray = field(default_factory=bytearray)
    bytes_written: int = 0


class BaseModule:
    def __init__(self):
        self.queue = deque()
        self.completed_requests: dict[int, ModuleRequestLog] = {}
        self.request_received = 0
        self.request_computed = 0
        self.lock = threading.Lock()

    def enqueue(self, request):
        with self.lock:
            self.completed_requests[request.request_id] = ModuleRequestLog(
                request_id=request.request_id, receive_timestamp=time.perf_counter_ns(),
            )
            self.queue.append(request)
            self.request_received += 1

    def start_service(self, request):
        with self.lock:
            self.queue.remove(request)
            self.completed_requests[request.request_id].start_timestamp = time.perf_counter_ns()

    def after_service(self, request):
        with self.lock:
            record = self.completed_requests[request.request_id]
            record.complete_timestamp = time.perf_counter_ns()
            self.request_computed += 1
            # Count requests only, excluding the end marker in the FIFO.
            record.current_queue = self.request_received - self.request_computed

    def print_module_logs(self):
        print(f"\n{type(self).__name__} logs (nanoseconds since program start)")
        print("id | received | started | completed | requests left in queue")
        for record in self.completed_requests.values():
            print(
                f"{record.request_id} | {record.receive_timestamp - PROGRAM_START_NS} | "
                f"{record.start_timestamp - PROGRAM_START_NS} | "
                f"{record.complete_timestamp - PROGRAM_START_NS} | "
                f"{record.current_queue}"
            )

    def get_module_logs(self):
        return self.completed_requests


class Compute(BaseModule):
    def __init__(self, workers):
        super().__init__()
        self.workers = workers
        self.server = None

    @staticmethod
    def fibonacci(n):
        if n <= 0:
            return 0

        last_number = 0
        number = 1

        if n == 1:
            return last_number
        elif n == 2:
            return number

        iter_num = n - 2

        for i in range(iter_num):
            last_number_store = number
            number = number + last_number
            last_number = last_number_store

        return number

    def serve(self, request):
        self.start_service(request)
        try:
            request.result = self.fibonacci(request.computation_num)
        except Exception as error:
            self.after_service(request)
            self.server.fail_response(request, error)
            return
        self.after_service(request)

    def push_request(self, request):
        self.enqueue(request)
        self.workers.submit(self.serve, request)

    def after_service(self, request):
        super().after_service(request)
        self.server.compute_response(request)


class Storage(BaseModule):
    def __init__(self, workers, storage_file):
        super().__init__()
        self.workers = workers
        self.server = None
        self.storage_file = storage_file
        self.storage_file.parent.mkdir(parents=True, exist_ok=True)
        # with self.storage_file.open("wb"):
        #     pass
        self.file = self.storage_file.open("wb", buffering=0)
        self.file_lock = threading.Lock()

                
    # def store(self, request):
    #     with self.file_lock:
    #         with self.storage_file.open("ab") as file:
    #             written = file.write(request.payload)

    #     if written != request.bytestore_num:
    #         raise OSError("Incomplete Storage write")
    #     return written
    
    def store(self, request):
        # One 256-byte record per Storage request.
        prefix = f"STORAGE request_id={request.request_id:06d} bytes=256 data=".encode("ascii")
        pattern = " ".join(f"0x{value:02X}" for value in request.payload).encode("ascii") + b" "

        remaining = BYTES_STORAGE_MUSE - len(prefix) - 1

        if remaining < 0 or not request.payload:
            raise ValueError("Invalid Storage payload")

        record = prefix + (pattern * (remaining // len(pattern) + 1))[:remaining] + b"\n"

        with self.file_lock:
            written = self.file.write(record)

        if written != BYTES_STORAGE_MUSE:
            raise OSError("Incomplete Storage write")

        return written

    


    def serve(self, request):
        self.start_service(request)
        try:
            request.bytes_written = self.store(request)
        except Exception as error:
            self.after_service(request)
            self.server.fail_response(request, error)
            return
        self.after_service(request)

    def push_request(self, request):
        self.enqueue(request)
        self.workers.submit(self.serve, request)

    def after_service(self, request):
        super().after_service(request)
        self.server.storage_response(request)

    def close(self):
        with self.file_lock:
            self.file.close()


class Server(BaseModule):
    def __init__(self, compute_module, storage_module):
        super().__init__()
        self.compute_module = compute_module
        self.storage_module = storage_module
        compute_module.server = self
        storage_module.server = self
        self.workers = ThreadPoolExecutor(max_workers=1, thread_name_prefix="server")
        self.responses: dict[int, Future] = {}

    def push_request(self, request):
        future = Future()
        request_list[request.request_id] = RequestLog(
            request_id=request.request_id, send_timestamp=time.perf_counter_ns()
        )
        self.responses[request.request_id] = future
        self.enqueue(request)
        self.workers.submit(self.serve, request)
        return future

    @staticmethod
    def parse_request(request):
        # Inputs are generated by this demo: [COMPUTE][n] or [STORAGE][0xXX ...].
        route, content = request.payload[1:-1].split("][", 1)
        if route == "COMPUTE":
            return ComputeRequest(request.request_id, int(content))
        if route == "STORAGE":
            data = bytearray(int(token, 16) for token in content.split())
            return StorageRequest(request.request_id, len(data), data)
        raise ValueError(f"Unknown route: {route}")

    def serve(self, request):
        self.start_service(request)
        try:
            routed_request = self.parse_request(request)
        except Exception as error:
            super().after_service(request)
            self.fail_response(request, error)
            return
        self.after_service(request)
        try:
            if isinstance(routed_request, ComputeRequest):
                self.compute_module.push_request(routed_request)
            else:
                self.storage_module.push_request(routed_request)
        except Exception as error:
            self.fail_response(request, error)

    def compute_response(self, request):
        receive_response(request, "COMPUTE", self.responses)

    def storage_response(self, request):
        receive_response(request, "STORAGE", self.responses)

    def fail_response(self, request, error):
        record = request_list[request.request_id]
        record.response_timestamp = time.perf_counter_ns()
        record.route = "FAILED"
        future = self.responses[request.request_id]
        if not future.done():
            future.set_exception(error)

    def close(self):
        self.workers.shutdown(wait=True)


def receive_response(request, route, responses):
    record = request_list[request.request_id]
    record.response_timestamp = time.perf_counter_ns()
    record.route = route
    responses[request.request_id].set_result(request)



def generate(route_rng, compute_num_rng, storage_bytenum_rng):
    if route_rng.randint(1, 1000) <= ROUTE_PROPORTIONAL * 1000:
        n = max(1, math.ceil( compute_num_rng.expovariate(1 / FIB_INDEX_MUSE)))
        return f"[COMPUTE][{n}]"

    n = max(1, math.ceil(storage_bytenum_rng.expovariate(1 / BYTES_STORAGE_MUSE)))
    # data = storage_bytenum_rng.randbytes(n)
    # return "[STORAGE][" + " ".join(
    #     f"0x{value:02X}" for value in data
    # ) + "]"
    data = storage_bytenum_rng.randbytes(8)
    return "[STORAGE][" + " ".join(f"0x{value:02X}" for value in data) + "]"


def generate_requests(server):
    arrival_rng = random.Random(SEED)
    route_rng = random.Random(SEED + 1)
    compute_rng = random.Random(SEED + 2)
    storage_rng = random.Random(SEED + 3)

    def make_request(request_id):
        payload = generate(route_rng, compute_rng, storage_rng)
        return Request(request_id, payload)

    prepared = None
    if GENERATE_REQUEST_BEFORE_HAND:
        prepared = [
            make_request(i) for i in range(NUM_REQUEST_GEN)
        ]

    futures = []
    next_arrival_ns = time.perf_counter_ns()

    if prepared is not None:
        for request in prepared:
            interval = arrival_rng.expovariate(REQUEST_ARRIVAL_RATE)
            next_arrival_ns += math.ceil(interval * 1_000_000_000)

            while time.perf_counter_ns() < next_arrival_ns:
                time.sleep(0)

            futures.append(server.push_request(request))
    else:
        with ThreadPoolExecutor(max_workers=1) as generator:
            for request_id in range(NUM_REQUEST_GEN):
                interval = arrival_rng.expovariate(REQUEST_ARRIVAL_RATE)
                next_arrival_ns += math.ceil(interval * 1_000_000_000)

                pending = generator.submit(make_request, request_id)

                while time.perf_counter_ns() < next_arrival_ns:
                    time.sleep(0)

                request = pending.result()
                futures.append(server.push_request(request))

    return futures



def store_logs(server, compute, storage):
    LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
    existing_numbers = (
        int(path.stem[4:]) for path in LOG_DIRECTORY.glob("log_*.csv")
        if path.stem[4:].isdigit()
    )
    log_number = max(existing_numbers, default=-1) + 1

    # existing_numbers = set(existing_numbers)
    # log_number = 0

    # while log_number in existing_numbers:
    #     log_number += 1

    while True:
        log_path = LOG_DIRECTORY / f"log_{log_number}.csv"
        try:
            log_file = log_path.open("x", newline="", encoding="utf-8")
            break
        except FileExistsError:
            log_number += 1

    with log_file:
        writer = csv.writer(log_file)
        writer.writerow(["Number of request generated", NUM_REQUEST_GEN, "", "", ""])
        writer.writerow(["Request arrival rate (request per second)", REQUEST_ARRIVAL_RATE, "", "", ""])
        writer.writerow(["Route proportional (how much of request goes to Compute)", ROUTE_PROPORTIONAL, "", "", ""])
        writer.writerow(["Fibonacci nth mean", FIB_INDEX_MUSE, "", "", ""])
        writer.writerow(["Number of bytes store mean", BYTES_STORAGE_MUSE, "", "", ""])
        writer.writerow(["Request workload and arrival rate random seed", SEED, "", "", ""])
        writer.writerow(["", "", "", "", ""])
        writer.writerow(["", "", "", "", ""])
        writer.writerow(["Requests:", "", "", "", ""])
        writer.writerow(["id", "completed_at", "response_time", "", ""])
        for record in request_list.values():
            writer.writerow([
                record.request_id,
                record.response_timestamp - PROGRAM_START_NS,
                record.response_timestamp - record.send_timestamp,
                "", "",
            ])

        for module in (server, compute, storage):
            writer.writerow(["", "", "", "", ""])
            writer.writerow(["", "", "", "", ""])
            writer.writerow([f"{type(module).__name__} logs:", "", "", "", ""])
            writer.writerow(["id", "received_at", "started_at", "completed_at", "request_in_queue"])
            for record in module.get_module_logs().values():
                writer.writerow([
                    record.request_id,
                    record.receive_timestamp - PROGRAM_START_NS,
                    record.start_timestamp - PROGRAM_START_NS,
                    record.complete_timestamp - PROGRAM_START_NS,
                    record.current_queue,
                ])
    return log_path


def run_system_demo():
    global PROGRAM_START_NS
    request_list.clear()
    LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
    PROGRAM_START_NS = time.perf_counter_ns()
    with ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="kernel-worker") as workers:
        compute = Compute(workers)
        storage = Storage(workers, LOG_DIRECTORY / "storage.txt")
        server = Server(compute, storage)
        failures = 0
        try:
            futures = generate_requests(server)
            for future in futures:
                try:
                    future.result()
                except Exception as error:
                    failures += 1
                    print(f"Request failed: {error}")
        finally:
            server.close()
    storage.close()

    log_path = store_logs(server, compute, storage)
    successful = [record for record in request_list.values() if record.route in ("COMPUTE", "STORAGE")]
    times = sorted((record.response_timestamp - record.send_timestamp) / 1_000_000
                   for record in successful)
    first_send = min(record.send_timestamp for record in request_list.values())
    last_response = max(record.response_timestamp for record in request_list.values())
    elapsed = (last_response - first_send) / 1_000_000_000
    p95 = times[max(0, math.ceil(0.95 * len(times)) - 1)] if times else 0
    gil = getattr(sys, "_is_gil_enabled", lambda: None)()
    print(f"Python={sys.version.split()[0]} GIL enabled={gil}")
    if gil is not False:
        print("WARNING: Free-threaded Python is not active. Use py -3.14t -X gil=0")
    print(f"sent={len(request_list)} success={len(successful)} "
          f"compute={sum(record.route == 'COMPUTE' for record in successful)} "
          f"storage={sum(record.route == 'STORAGE' for record in successful)} failed={failures}")
    print(f"elapsed_s={elapsed:.3f} throughput_success_rps={len(successful) / elapsed:.2f}")
    print(f"avg_latency_ms={sum(times) / len(times):.3f} p95_ms={p95:.3f}" if times else "No successful requests")
    print("Storage:", storage.storage_file)
    print("Log:", log_path)
    return request_list


def main():
    global NUM_REQUEST_GEN, REQUEST_ARRIVAL_RATE, ROUTE_PROPORTIONAL, FIB_INDEX_MUSE, SEED, WORKERS, LOG_DIRECTORY
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=NUM_REQUEST_GEN)
    parser.add_argument("--rate", type=float, default=REQUEST_ARRIVAL_RATE)
    parser.add_argument("--compute-ratio", type=float, default=ROUTE_PROPORTIONAL)
    parser.add_argument("--mean-iterations", type=float, default=FIB_INDEX_MUSE)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--workers", type=int, default=WORKERS)
    parser.add_argument("--out-dir", default="")
    args = parser.parse_args()
    if args.count < 1 or args.rate <= 0 or args.workers < 1 or not 0 <= args.compute_ratio <= 1 or args.mean_iterations <= 0:
        parser.error("Invalid experiment settings")
    NUM_REQUEST_GEN = args.count
    REQUEST_ARRIVAL_RATE = args.rate
    ROUTE_PROPORTIONAL = args.compute_ratio
    FIB_INDEX_MUSE = args.mean_iterations
    SEED = args.seed
    WORKERS = args.workers
    if args.out_dir:
        LOG_DIRECTORY = Path(args.out_dir)
    run_system_demo()


if __name__ == "__main__":
    main()
