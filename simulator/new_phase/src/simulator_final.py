# Copyright (C) 2026 Nguyen Binh of HCMC University of Technology VNU-HCM
#
# New phase 2 implementation simulation without using framework

from __future__ import annotations

import asyncio
import csv
import logging
import math
import random
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional
from enum import Enum
from pathlib import Path

REQUEST_ARRIVAL_RATE: int = 150 #Request arrival rate per second
SIMULATION_END_TIME: int = 10_000_000_000 #Time ends in nanoseconds (10 seconds)
SIMULATION_TIME_STEP: int = 1 #Nanoseconds per virtual tick
SERVER_MEAN_SERVICE_TIME_NS: int = 71_236 #Mean service time for a request in nanosecond
COMPUTE_MEAN_SERVICE_TIME_NS: int = 1_145_432 #Mean service time for a request in nanosecond
STORAGE_MEAN_SERVICE_TIME_NS: int = 119_766 #Mean service time for a request in nanosecond
ROUTE_PROPORTIONAL: float = 0.2 #Compute fraction from 0 to 1 (0.2 = 20%)
SEED: Optional[int] = 26
LOG_DIRECTORY = Path(__file__).resolve().parent.parent / "data"

@dataclass
class Request:
    request_id: int = 0
    timestamp: int = 0  # Arrival tick, filled in when send_event submits the request.
    payload: Any = field(default=None, compare=False)


@dataclass
class RequestLog:
    request_id: int
    send_timestamp: int
    response_timestamp: Optional[int] = None
    route: str = ""


@dataclass
class ModuleRequestLog:
    request_id: int
    receive_timestamp: int
    start_timestamp: Optional[int] = None
    complete_timestamp: Optional[int] = None
    current_queue: int = 0


class ModuleState(Enum):
    IDLE = "idle"
    BUSY = "busy"


class BaseModule:
    """Shared FIFO and single-worker service for all three M/M/1 modules."""

    
    def __init__(self, simulator: Simulator, mean_service_time_ns: int, seed: Optional[int] = None):
        if type(mean_service_time_ns) is not int or mean_service_time_ns <= 0:
            raise ValueError("mean_service_time_ns must be a positive integer")
        self.simulator = simulator
        self.queue = deque()  # Jobs waiting for services
        self.module_logs = {}  # request_id -> timestamps in virtual nanoseconds
        self.state = ModuleState.IDLE
        self.mean_service_ticks = mean_service_time_ns / simulator.time_step
        self.rng = random.Random(seed)  # Same seed reproduces the service-time draws.
        self.module_id = None #Can be acted as task id because each module only has one worker, will be assinged when run_async called
        # Module state
        self.request_received = 0
        self.request_computed = 0

    def enqueue(self, event: Request):
        self.module_logs[event.request_id] = ModuleRequestLog(
            event.request_id, self.simulator.virtual_time * self.simulator.time_step
        )
        #Append request to the queue
        self.queue.append(event)
        self.request_received += 1

        #If this module's task is idling (means that it has served all requests), signal the worker to wake up and serve the request
        if self.state == ModuleState.IDLE:
            self.simulator.wake(self.module_id)

    async def serve(self):
        # run() in simulator will starts exactly one persistent worker for each module.
        while self.simulator.virtual_time <= self.simulator.end_time:
            # If there's nothing in queue, just wait until a signal from 
            if not self.queue:
                #Make sure that this module state is set accodingly
                if self.state is not ModuleState.IDLE:
                    self.state = ModuleState.IDLE

                #Then waits for enqueue signal
                await self.simulator.wait(self.module_id)
                continue

            # If there are, serve them
            event = self.queue.popleft() #pop the front
            self.state = ModuleState.BUSY   #change module's state
            record = self.module_logs[event.request_id]
            record.start_timestamp = self.simulator.virtual_time * self.simulator.time_step
            # Exponential float in [0, infinity); lambd is the rate, or 1 / mean.
            service_time = self.rng.expovariate(lambd=1 / self.mean_service_ticks)
            service_ticks = math.ceil(service_time)  # Round up to whole ticks.
            next_complete_timestamp = self.simulator.virtual_time + service_ticks

            #Changed from previous polling to waiting for signal until the request completion is signaled
            await self.simulator.wait(self.module_id, min(next_complete_timestamp, self.simulator.end_time))

            #Incase that virtual time has exceeds end time (simulation ends), break out of service loop
            if self.simulator.virtual_time < next_complete_timestamp:
                break  # Leave this request unfinished at the simulation horizon.

            #Update state
            record.complete_timestamp = self.simulator.virtual_time * self.simulator.time_step
            record.current_queue = len(self.queue)
            self.request_computed += 1 # Increment number of request has processed
            self.state = ModuleState.IDLE # Change back the state to IDLE
            self.after_service(event)    # Call the custom function and pass in the request that has been process

    def after_service(self, event: Request):
        """Custom overload function, route a processed request for server or forward a completed module's reply."""

    def get_module_logs(self):
        return self.module_logs

    def get_statistics(self):
        return {
            "received": self.request_received,
            "processed": self.request_computed,
            "waiting": len(self.queue),
            "in_service": int(self.state == ModuleState.BUSY),
        }


class Storage(BaseModule):
    def __init__(self, simulator: Simulator, mean_service_time_ns: int, seed: Optional[int] = None):
        super().__init__(simulator, mean_service_time_ns, seed)

    def process_request(self, event: Request):
        #When receives a request, push into internal queue
        self.enqueue(event)

    def after_service(self, event: Request):
        #Forward response back takes no processing time
        self.simulator.module_list[0].return_response(event, "Storage")


class Compute(BaseModule):
    def __init__(self, simulator: Simulator, mean_service_time_ns: int, seed: Optional[int] = None):
        super().__init__(simulator, mean_service_time_ns, seed)

    def process_request(self, event: Request):
        #When receives a request, push into internal queue
        self.enqueue(event)

    def after_service(self, event: Request):
        #Forward response back takes no processing time
        self.simulator.module_list[0].return_response(event, "Compute")


class Server(BaseModule):
    def __init__(
        self, simulator: Simulator, mean_service_time_ns: int,
        request_proportional: float, seed: Optional[int] = None,
    ):
        super().__init__(simulator, mean_service_time_ns, seed)
        if not math.isfinite(request_proportional) or not 0 <= request_proportional <= 1:
            raise ValueError("request_proportional must be between 0 and 1")
        # Fraction sent to Compute (0.2 = 20%); the rest goes to Storage.
        self.request_proportional = request_proportional
        routing_seed = None if SEED is None else SEED + 1 #Keep consistency with real system implementation
        self.routing_rng = random.Random(routing_seed)  # Separate routing draws from service times.
        self.completed_requests = {}  # request_id -> virtual response tick
        self.total_response_time = 0  # Accumulated response duration, in ticks.
        self.compute_requests = 0
        self.storage_requests = 0

    def process_request(self, event: Request):
        #If server module receives a request, push it into internal queue
        self.enqueue(event)

    def after_service(self, event: Request):
        # Called after processing request, use to generate request to compute and storage modules
        routing_draw = self.routing_rng.uniform(0, 1000) #generate random from 0 to 1000
        proportional_threshold = self.request_proportional * 1000
        if routing_draw < proportional_threshold:
            self.compute_requests += 1
            self.process_compute(event)
        else:
            self.storage_requests += 1
            self.process_storage(event)
        # The single Server worker can now start its next queued request.

    def process_compute(self, event: Request):
        self.simulator.module_list[1].process_request(event)

    def process_storage(self, event: Request):
        self.simulator.module_list[2].process_request(event)

    def return_response(self, event: Request, module_name: str):
        # Response takes no service time or Server worker slot because it is not loops back to queue, so just forwards it
        self.simulator.receive_response(event, module_name)


class Simulator:
    """Integer times in nanoseconds, mean service durations, and arrivals per second."""

    def __init__(
        self, 
    ):

        self.virtual_time = 0
        self.time_step = SIMULATION_TIME_STEP  # Integer nanoseconds per virtual tick
        self.end_time = None  # Time the simulation will end, will be set to integer ticks after configuration checks pass.
        self.arrival_rate = REQUEST_ARRIVAL_RATE  # Zero disables automatic arrivals.
        self.seed = SEED
        self.request_processing = {}  # List of requests that's still in the system waiting to be responded
        self.request_logs = {}  # request_id -> send/response timestamps in virtual nanoseconds
        self.request_interval_rng = random.Random(SEED)  # Same seed reproduces the arrival-time draws.
        self.module_list = []   # List of modules in the system

        #Coordination stuff, because keeping track of shared virtual time variable between concurrent tasks creates not accurate time reporting
        self.coroutine_tasks = {} #Keeping track of all coroutines (key: value pairs with key being a simple id and value being the task)
        self.schedule = [] #Keeping track of which task to wake up at a certain tick (touple with (timestamp, task id) it suppose to runs and sorted in timestamp)
        self.waiting_tasks = {} #Storing future object for each coroutines so that we can wake up task accordingly
        
        # The end time must be a whole number of virtual ticks.
        if self.time_step <= 0 or SIMULATION_END_TIME < 0 or self.arrival_rate < 0:
            return None
        end_ticks, remainder = divmod(SIMULATION_END_TIME, self.time_step) # Check if timestep increment to end time
        if remainder:
            return None
        # Arrival rate is per second; mean intervals may be fractional ticks.
        try:
            self.mean_arrival_ticks = self.mean_interval_ticks(self.arrival_rate) if self.arrival_rate else 0
            if self.mean_arrival_ticks is None:
                return None
            for duration in (SERVER_MEAN_SERVICE_TIME_NS, COMPUTE_MEAN_SERVICE_TIME_NS, STORAGE_MEAN_SERVICE_TIME_NS):
                if type(duration) is not int or duration <= 0:
                    return None
            if not math.isfinite(ROUTE_PROPORTIONAL) or not 0 <= ROUTE_PROPORTIONAL <= 1:
                return None
        except (ValueError, TypeError, ZeroDivisionError, OverflowError):
            return None
        self.end_time = end_ticks

        # Declare all module settings here and pass them into each constructor.
        module_seeds = random.Random(SEED)
        # Each integer seed is from 0 through 2**64 - 1, inclusive at both ends.
        server_seed = module_seeds.randint(0, 2**64 - 1)
        compute_seed = module_seeds.randint(0, 2**64 - 1)
        storage_seed = module_seeds.randint(0, 2**64 - 1)
        #Create 3 processing modules and pass in the parameters
        self.module_list = [
            Server(self, SERVER_MEAN_SERVICE_TIME_NS, ROUTE_PROPORTIONAL, server_seed),
            Compute(self, COMPUTE_MEAN_SERVICE_TIME_NS, compute_seed),
            Storage(self, STORAGE_MEAN_SERVICE_TIME_NS, storage_seed),
        ]  # 0: Server, 1: Compute, 2: Storage

    async def wait(self, task_id, wait_until=None):
        """Replacing basic await in previous version so that the simulator can control which tasks is allowed to runs."""
        #schedules the taks into the two lists
        #returns when receives a wake up signal to runs again

        #Check for valid parameters, wait until can be 0 so that it will sleep until wake up signal is received if not it has to be larger than simulator virtual time
        if wait_until is not None and wait_until < self.virtual_time:
            raise ValueError("Cannot schedule a wakeup in the past")
        
        #Create a future object for the current task and put into the waiting task dictionary, we will use this future object to wake up task accordingly
        future = asyncio.get_running_loop().create_future()
        self.waiting_tasks[task_id] = future

        #If wait until is depends on virtual time instead of purely on wake signal, put them into schedule list
        if wait_until is not None:
            self.schedule.append((wait_until, task_id))
            self.schedule.sort()

        await future #Blocks until this tasks has receive a signal on this task's future object to resume running again

    def wake(self, task_id):
        """Signal task to continue running"""
        
        #Check if wake is supposed to be called, by checking if the task is still in scheduled list, prevents early wake
        has_timer = False
        for entry in self.schedule:
            if entry[1] == task_id:
                has_timer = True

        if has_timer:
            return

        #Get the task's future object from the list with the id
        future = self.waiting_tasks.pop(task_id, None)

        #Then signal the task to run again, set the flag that task has resume running
        if future is not None and not future.done():
            future.set_result(None)

    def mean_interval_ticks(self, rate):
        """Return mean ticks per interval (possibly fractional), or None for an invalid rate."""
        
        if type(rate) is not int or rate <= 0:
            return None
        return 1_000_000_000 / (rate * self.time_step)

    def send_event(self, event: Request):
        """Register a request and immediately put it in the Server's FIFO."""
        #Get server object at the front of the module list, check if the event id is in processing or completed list (duplicate)
        server = self.module_list[0]
        if event.request_id in self.request_processing or event.request_id in server.completed_requests:
            raise ValueError(f"duplicate request_id: {event.request_id}")
        
        #Record timestamp for this event, put into processing queue waiting for reponse and push into server
        event.timestamp = self.virtual_time
        self.request_logs[event.request_id] = RequestLog(
            event.request_id, self.virtual_time * self.time_step
        )
        self.request_processing[event.request_id] = event
        server.process_request(event)

    def receive_response(self, event: Request, module_name: str):
        """Receiving response from final modules (will be forwarded by after service)"""
        #Get the original request waiting in processing list
        original_request = self.request_processing.pop(event.request_id, None)
        if original_request is None:
            logging.getLogger(__name__).warning(
                "Ignoring response for unknown request %d", event.request_id
            )
            return None
        
        #Record time, calculate processed time for this request and put into completed list
        completed_tick = self.virtual_time
        response_ticks = completed_tick - original_request.timestamp
        server = self.module_list[0]
        server.completed_requests[event.request_id] = completed_tick
        server.total_response_time += response_ticks
        record = self.request_logs[event.request_id]
        record.response_timestamp = completed_tick * self.time_step
        record.route = module_name
        logging.getLogger(__name__).info(
            "tick=%d (%d ns): request %d completed via %s; response time=%d ticks",
            completed_tick, completed_tick * self.time_step, event.request_id,
            module_name, response_ticks,
        )

    async def generate_requests(self):
        """Generate arrivals in virtual time"""
        if self.arrival_rate == 0:
            return
        request_id = 0
        while self.virtual_time <= self.end_time:
            # Exponential float in [0, infinity); mean is the arrival interval in ticks.
            arrival_interval = self.request_interval_rng.expovariate(lambd=1 / self.mean_arrival_ticks)
            interval = math.ceil(arrival_interval)  # Round up to whole ticks.
            next_arrival = self.virtual_time + interval #Calculate timestamp when next arrival is pushed in
            if next_arrival > self.end_time:
                break
            
            # while self.virtual_time < next_arrival:
            #     await asyncio.sleep(0)
            
            #Wait until next arrival is pushed in
            await self.wait(0, next_arrival)
            
            # Submission returns immediately; replies update request_processing.
            while (request_id in self.request_processing or request_id in self.module_list[0].completed_requests):
                request_id += 1
            self.send_event(Request(request_id=request_id))
            request_id += 1

    def run(self):
        return asyncio.run(self.run_async())

    def all_task_halted(self):
        all_halted = True

        #Loops throught to check if all tasks has been halted and waiting for furute tick
        for task_id, task in self.coroutine_tasks.items():
            if task.done():
                task.result()  # Propagate any worker failure.
            elif task_id not in self.waiting_tasks:
                all_halted = False

        return all_halted

    async def advance_time(self):
        """Advance the shared clock, giving the other coroutines a turn each tick."""
        while self.virtual_time <= self.end_time:

            #Check the schedule lists, loop until all tasks has been done processing for this tick
            while not self.all_task_halted():
                await asyncio.sleep(0)

            #Send signal to wake up all tasks that's supposed to run at this tick
            woke_any = False
            while self.schedule and self.schedule[0][0] <= self.virtual_time:
                wake_tick, task_id = self.schedule.pop(0)
                self.wake(task_id)
                woke_any = True

            #If there are task wakened in this tick, loops back to wait again until it all has halted and can't wake anymore
            if woke_any:
                continue
        
            #Then advances the time if it gets to here, check if tick has arrive at end ticks
            if self.virtual_time >= self.end_time:
                return

            #Optimization, since all has been served for this tick, get the next tick where there are events happens and jumps to there instead of just +1
            next_tick = self.schedule[0][0] if self.schedule else self.end_time
            self.virtual_time = min(next_tick, self.end_time)

    async def run_async(self):
        """Run the generator, three workers, and clock concurrently."""
        if self.end_time is None:
            return None

        # await asyncio.gather(
        #     self.generate_requests(),
        #     self.module_list[0].serve(),  # Server
        #     self.module_list[1].serve(),  # Compute
        #     self.module_list[2].serve(),  # Storage
        #     self.advance_time(),
        # )

        #Task 0: generate arrivals
        self.coroutine_tasks[0] = asyncio.create_task(
            self.generate_requests()
        )

        # Tasks 1, 2, and 3 are the persistent module create and add to coroutines lists
        for task_id, module in enumerate(self.module_list, start=1):
            module.module_id = task_id
            self.coroutine_tasks[task_id] = asyncio.create_task(
                module.serve()
            )

        try:
            #Wait until finish running
            await self.advance_time() 
        finally:
            #Workers may still be waiting when the horizon is reached.
            for task in self.coroutine_tasks.values():
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                *self.coroutine_tasks.values(),
                return_exceptions=True,
            )

            self.waiting_tasks.clear()
            self.schedule.clear()

        self.store_logs()
        return self.get_statistics()

    def store_logs(self):
        """Export completed timing records in Mechanism 1's five-column CSV format."""
        LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
        existing_numbers = (
            int(path.stem[4:]) for path in LOG_DIRECTORY.glob("log_*.csv")
            if path.stem[4:].isdigit()
        )
        log_number = max(existing_numbers, default=-1) + 1
        while True:
            log_path = LOG_DIRECTORY / f"log_{log_number}.csv"
            try:
                log_file = log_path.open("x", newline="", encoding="utf-8")
                break
            except FileExistsError:
                log_number += 1

        server, compute, storage = self.module_list
        settings = [
            ("Number of request generated", len(self.request_logs)),
            ("Request arrival rate (request per second)", self.arrival_rate),
            ("Route proportional (how much of request goes to Compute)", server.request_proportional),
            # The simulator samples service times directly, so these workload fields are empty.
            ("Fibonacci nth mean", ""),
            ("Number of bytes store mean", ""),
            ("Request workload and arrival rate random seed", self.seed),
            ("Server mean service time (ns)", SERVER_MEAN_SERVICE_TIME_NS),
            ("Compute mean service time (ns)", COMPUTE_MEAN_SERVICE_TIME_NS),
            ("Storage mean service time (ns)", STORAGE_MEAN_SERVICE_TIME_NS),
            ("Simulation end time (ns)", self.end_time * self.time_step),
            ("Simulation time step (ns)", self.time_step),
            ("Requests unfinished at simulation end", len(self.request_processing)),
        ]
        with log_file:
            writer = csv.writer(log_file)
            for name, value in settings:
                writer.writerow([name, value, "", "", ""])
            writer.writerow(["", "", "", "", ""])
            writer.writerow(["", "", "", "", ""])
            writer.writerow(["Requests:", "", "", "", ""])
            writer.writerow(["id", "completed_at", "response_time", "", ""])
            for record in self.request_logs.values():
                if record.response_timestamp is None:
                    continue
                writer.writerow([
                    record.request_id, record.response_timestamp,
                    record.response_timestamp - record.send_timestamp, "", "",
                ])

            for module in self.module_list:
                writer.writerow(["", "", "", "", ""])
                writer.writerow(["", "", "", "", ""])
                writer.writerow([f"{type(module).__name__} logs:", "", "", "", ""])
                writer.writerow(["id", "received_at", "started_at", "completed_at", "request_in_queue"])
                for record in module.get_module_logs().values():
                    # Unfinished service stays in memory without inventing a completion time.
                    if record.complete_timestamp is None:
                        continue
                    writer.writerow([
                        record.request_id, record.receive_timestamp, record.start_timestamp,
                        record.complete_timestamp, record.current_queue,
                    ])

        return log_path

    def get_statistics(self):
        if self.end_time is None:
            return None
        server = self.module_list[0]
        completed = len(server.completed_requests)
        return {
            "virtual_time": self.virtual_time,
            "virtual_time_seconds": self.virtual_time * self.time_step / 1_000_000_000,
            "modules": {
                type(module).__name__: module.get_statistics()
                for module in self.module_list
            },
            "completed_requests": completed,
            "outstanding_requests": len(self.request_processing),
            "mean_response_time": (
                server.total_response_time * self.time_step / (completed * 1_000_000_000)
                if completed else 0.0
            ),  # Seconds, for reporting only; all scheduling uses integer ticks.
            "compute_requests": server.compute_requests,
            "storage_requests": server.storage_requests,
        }


def run_network_demo():
    sim = Simulator()
    if sim is None: #invalid arguments
        return None
    stats = sim.run()
    if stats is None:
        return None
    print(f"\nVirtual time: {stats['virtual_time']} ticks ({stats['virtual_time_seconds']:.4f} s)")
    for name, module_stats in stats["modules"].items():
        print(f"{name}: {module_stats}")
    print(f"Completed requests: {stats['completed_requests']}")
    print(f"Outstanding requests: {stats['outstanding_requests']}")
    print(f"Mean response time: {stats['mean_response_time'] * 1000:.3f} ms")
    return stats


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    run_network_demo()
