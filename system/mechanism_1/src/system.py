"""Asyncio modules with optional request preparation and startup timestamps."""

from __future__ import annotations

import asyncio
import csv
import math
import random
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path


PROGRAM_START_NS = time.perf_counter_ns()


# Demo settings: change these directly.
GENERATE_REQUEST_BEFORE_HAND = True
NUM_REQUEST_GEN = 1000        # Total requests to generate.
REQUEST_ARRIVAL_RATE = 150            # Requests per second.
ROUTE_PROPORTIONAL = 0.2      # Fraction sent to Compute.
FIB_INDEX_MEAN = 5000           # Mean Fibonacci index per request.
BYTES_STORAGE_MEAN = 256          # Mean bytes per Storage request.
SEED = 26
STORAGE_FILE = Path(__file__).with_name("storage.bin")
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
        self.queue = asyncio.Queue()
        self.completed_requests: dict[int, ModuleRequestLog] = {}
        self.request_received = 0
        self.request_computed = 0

    def enqueue(self, request):
        self.completed_requests[request.request_id] = ModuleRequestLog(
            request_id=request.request_id, receive_timestamp=time.perf_counter_ns()
        )
        self.queue.put_nowait(request)
        self.request_received += 1

    def after_service(self, request):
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
    def __init__(self):
        super().__init__()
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

    async def serve(self):
        while True:
            request = await self.queue.get()
            if request is None:
                return  # End-of-requests marker, after all previous jobs.
            self.completed_requests[request.request_id].start_timestamp = time.perf_counter_ns()
            request.result = self.fibonacci(request.computation_num)
            self.after_service(request)
            await asyncio.sleep(0)  # Give other coroutines a turn between requests.

    def push_request(self, request):
        self.enqueue(request)

    def after_service(self, request):
        super().after_service(request)
        self.server.compute_response(request)


class Storage(BaseModule):
    def __init__(self):
        super().__init__()
        self.server = None
        self.storage_file = STORAGE_FILE

    def store(self, payload):
        with self.storage_file.open("ab") as file:
            return file.write(payload)

    async def serve(self):
        while True:
            request = await self.queue.get()
            if request is None:
                return
            self.completed_requests[request.request_id].start_timestamp = time.perf_counter_ns()
            request.bytes_written = self.store(request.payload)
            self.after_service(request)
            await asyncio.sleep(0)

    def push_request(self, request):
        self.enqueue(request)

    def after_service(self, request):
        super().after_service(request)
        self.server.storage_response(request)


class Server(BaseModule):
    def __init__(self, compute_module, storage_module):
        super().__init__()
        self.compute_module = compute_module
        self.storage_module = storage_module
        compute_module.server = self
        storage_module.server = self
        # Each demo starts with an empty storage file.
        with storage_module.storage_file.open("wb"):
            pass

    def push_request(self, request):
        request_list[request.request_id] = RequestLog(
            request_id=request.request_id, send_timestamp=time.perf_counter_ns()
        )
        self.enqueue(request)

    @staticmethod
    def parse_request(request):
        # Inputs are generated by this demo: [COMPUTE][n] or [STORAGE][0xXX ...].
        route, content = request.payload[1:-1].split("][", 1)
        if route == "COMPUTE":
            return ComputeRequest(request.request_id, int(content))
        else:
            data = bytearray(int(token, 16) for token in content.split())
            return StorageRequest(request.request_id, len(data), data)

    async def serve(self):
        while True:
            request = await self.queue.get()
            if request is None:
                # All requests have been routed; downstream workers drain and exit.
                self.compute_module.queue.put_nowait(None)
                self.storage_module.queue.put_nowait(None)
                return
            self.completed_requests[request.request_id].start_timestamp = time.perf_counter_ns()
            routed_request = self.parse_request(request)
            self.after_service(request)
            if isinstance(routed_request, ComputeRequest):
                self.compute_module.push_request(routed_request)
            else:
                self.storage_module.push_request(routed_request)
            await asyncio.sleep(0)

    def compute_response(self, request):
        receive_response(request, "COMPUTE")

    def storage_response(self, request):
        receive_response(request, "STORAGE")


def receive_response(request, route):
    record = request_list[request.request_id]
    record.response_timestamp = time.perf_counter_ns()
    record.route = route
    print(
        f"Request {request.request_id} via {route}: "
        f"completed at {record.response_timestamp - PROGRAM_START_NS} ns since program start, "
        f"response time {record.response_timestamp - record.send_timestamp} ns"
    )

request_ready = False
request_payload = ""
request_error = None

def generate(route_rng, compute_num_rng, storage_bytenum_rng):
    global request_ready, request_payload, request_error
    request_error = None
    try:
        if route_rng.randint(1, 1000) <= ROUTE_PROPORTIONAL * 1000:
            n = max(1, math.ceil(compute_num_rng.expovariate(1 / FIB_INDEX_MEAN)))
            request_payload = f"[COMPUTE][{n}]"
        else:
            n = max(1, math.ceil(storage_bytenum_rng.expovariate(1 / BYTES_STORAGE_MEAN)))
            data = storage_bytenum_rng.randbytes(n)
            request_payload = "[STORAGE][" + " ".join(f"0x{value:02X}" for value in data) + "]"
        return request_payload
    except Exception as error:
        request_error = error
        raise
    finally:
        request_ready = True  # Publish the payload or error before marking it ready.


async def generate_requests(server):
    global request_ready
    #Create a bunch of random engines
    request_interval_rng = random.Random(SEED) #Engine to generate the interval between requests that follows exponential distribution
    route_rng = random.Random(SEED + 1) #Engine to generate the probability of routing
    fib_num_rng = random.Random(SEED + 2) #Engine to generate the amount of work to compute for each request with exponential distribution
    storage_bytenum_rng = random.Random(SEED + 3) #Engine to generate the amount of bytes to store for each request with exponential distribution
    if GENERATE_REQUEST_BEFORE_HAND:
        prepared_requests = [
            Request(request_id, generate(route_rng, fib_num_rng, storage_bytenum_rng))
            for request_id in range(NUM_REQUEST_GEN)
        ]
        # Start the arrival schedule after all payloads have been prepared.
        next_arrival_ns = time.perf_counter_ns()
        for request in prepared_requests:
            next_arrival_ns += math.ceil(request_interval_rng.expovariate(REQUEST_ARRIVAL_RATE) * 1_000_000_000)
            # Yield between clock checks to avoid coarse timed sleeps.
            while time.perf_counter_ns() < next_arrival_ns:
                await asyncio.sleep(0)
            server.push_request(request)
    else:
        next_arrival_ns = time.perf_counter_ns()
        #Reuse one background thread, preparing one request at a time.
        with ThreadPoolExecutor(max_workers=1) as request_generator:
            for request_id in range(NUM_REQUEST_GEN):
                #Calculate when the next request will be sent
                next_arrival_ns += math.ceil(request_interval_rng.expovariate(REQUEST_ARRIVAL_RATE) * 1_000_000_000)
                request_ready = False
                request_generator.submit(generate, route_rng, fib_num_rng, storage_bytenum_rng)
                #Wait until time to send the next request.
                await asyncio.sleep(max(0, (next_arrival_ns - time.perf_counter_ns()) / 1_000_000_000))
                if not request_ready:
                    print(f"Request {request_id} is behind schedule because its payload is still being generated.")
                while not request_ready:
                    await asyncio.sleep(0)
                if request_error is not None:
                    raise request_error
                server.push_request(Request(request_id, request_payload))

    server.queue.put_nowait(None)

def store_logs(server, compute, storage):
    LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
    existing_numbers = (
        int(path.stem[4:]) for path in LOG_DIRECTORY.glob("log_*.csv")
        if path.stem[4:].isdigit()
    )
    log_number = max(existing_numbers, default=-1) + 1

    while True:
        log_path = LOG_DIRECTORY / f"log_{log_number}.csv"
        try:
            log_file = log_path.open("x", newline="")
            break
        except FileExistsError:
            log_number += 1

    with log_file:
        writer = csv.writer(log_file)
        writer.writerow(["Number of request generated", NUM_REQUEST_GEN, "", "", ""])
        writer.writerow(["Request arrival rate (request per second)", REQUEST_ARRIVAL_RATE, "", "", ""])
        writer.writerow(["Route proportional (how much of request goes to Compute)", ROUTE_PROPORTIONAL, "", "", ""])
        writer.writerow(["Fibonacci nth mean", FIB_INDEX_MEAN, "", "", ""])
        writer.writerow(["Number of bytes store mean", BYTES_STORAGE_MEAN, "", "", ""])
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


async def run_system_demo():
    request_list.clear()
    compute = Compute()
    storage = Storage()
    server = Server(compute, storage)

    await asyncio.gather(
        generate_requests(server),
        server.serve(),
        compute.serve(),
        storage.serve(),
    )

    server.print_module_logs()
    compute.print_module_logs()
    storage.print_module_logs()
    print(f"\nCompleted requests: {len(request_list)}")
    store_logs(server, compute, storage)
    return request_list

if __name__ == "__main__":
    asyncio.run(run_system_demo())
