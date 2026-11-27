# Copyright (C) 2026 Nguyen Binh of HCMC University of Technology VNU-HCM
#
# New phase 2 implementation simulation without using framework

from __future__ import annotations

import asyncio
import logging
import math
import random
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional
from enum import Enum

@dataclass
class Request:
    request_id: int = 0
    timestamp: int = 0  # Arrival tick, filled in when send_event submits the request.
    payload: Any = field(default=None, compare=False)


class ModuleState(Enum):
    IDLE = "idle"
    BUSY = "busy"


class BaseModule:
    """Shared FIFO and single-worker service for all three M/M/1 modules."""

    
    def __init__(self, simulator: Simulator, muse: int, seed: Optional[int] = None):
        if type(muse) is not int or muse <= 0:
            raise ValueError("muse must be a positive integer service rate")
        self.simulator = simulator
        self.queue = deque()  # Jobs waiting for services
        self.state = ModuleState.IDLE
        self.mean_service_ticks = simulator.mean_interval_ticks(muse)
        self.rng = random.Random(seed)  # Same seed reproduces the service-time draws.
        # Module state
        self.request_received = 0
        self.request_computed = 0

    def enqueue(self, event: Request):
        self.queue.append(event)
        self.request_received += 1

    async def serve(self):
        # run() in simulator will starts exactly one persistent worker for each module.
        while self.simulator.virtual_time < self.simulator.end_time:
            # If there's nothing in queue, just spin
            if not self.queue:
                await asyncio.sleep(0)
                continue

            # If there are, serve them
            event = self.queue.popleft() #pop the front
            self.state = ModuleState.BUSY   #change module's state
            # Exponential float in [0, infinity); lambd is the rate, or 1 / mean.
            service_time = self.rng.expovariate(lambd=1 / self.mean_service_ticks)
            service_ticks = math.ceil(service_time)  # Round up to whole ticks.
            next_complete_timestamp = self.simulator.virtual_time + service_ticks

            # Read the shared clock and yield until service finishes or the run ends.
            while (self.simulator.virtual_time < next_complete_timestamp and self.simulator.virtual_time < self.simulator.end_time):
                await asyncio.sleep(0)

            #Incase that virtual time has exceeds end time (simulation ends), break out of service loop
            if self.simulator.virtual_time < next_complete_timestamp:
                break  # Leave this request unfinished at the simulation horizon.

            #Update state
            self.request_computed += 1 # Increment number of request has processed
            self.state = ModuleState.IDLE # Change back the state to IDLE
            self.after_service(event)    # Call the custom function and pass in the request that has been process

    def after_service(self, event: Request):
        """Custom overload function, route a processed request for server or forward a completed module's reply."""

    def get_statistics(self):
        return {
            "received": self.request_received,
            "processed": self.request_computed,
            "waiting": len(self.queue),
            "in_service": int(self.state == ModuleState.BUSY),
        }


class Storage(BaseModule):
    def __init__(self, simulator: Simulator, muse: int, seed: Optional[int] = None):
        super().__init__(simulator, muse, seed)

    def process_request(self, event: Request):
        #When receives a request, push into internal queue
        self.enqueue(event)

    def after_service(self, event: Request):
        #Forward response back takes no processing time
        self.simulator.module_list[0].return_response(event, "Storage")


class Compute(BaseModule):
    def __init__(self, simulator: Simulator, muse: int, seed: Optional[int] = None):
        super().__init__(simulator, muse, seed)

    def process_request(self, event: Request):
        #When receives a request, push into internal queue
        self.enqueue(event)

    def after_service(self, event: Request):
        #Forward response back takes no processing time
        self.simulator.module_list[0].return_response(event, "Compute")


class Server(BaseModule):
    def __init__(
        self, simulator: Simulator, muse: int,
        request_proportional: float, seed: Optional[int] = None,
    ):
        super().__init__(simulator, muse, seed)
        if not math.isfinite(request_proportional) or not 0 <= request_proportional <= 1:
            raise ValueError("request_proportional must be between 0 and 1")
        # Fraction sent to Compute (0.2 = 20%); the rest goes to Storage.
        self.request_proportional = request_proportional
        # Integer seed from 0 through 2**64 - 1, inclusive at both ends.
        routing_seed = self.rng.randint(0, 2**64 - 1)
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
    """Integer config: end_time and time_step in microseconds, rates per second."""

    def __init__(
        self, 
        arrival_rate: int = 100, #Request arrival rate
        end_time: int = 10000000, #Time ends in microseconds
        time_step: int = 1, 
        server_muse: int = 125, #Service rate per second
        compute_muse: int = 32, #Service rate per second
        storage_muse: int = 100, #Service rate per second
        request_proportional: float = 0.2, #Compute fraction from 0 to 1 (0.2 = 20%)
        seed: Optional[int] = 42,
    ):

        self.virtual_time = 0
        self.time_step = time_step  # Integer microseconds per virtual tick, virtual time will be incremented by this step
        self.end_time = None  # Time the simulation will end, will be set to integer ticks after configuration checks pass.
        self.arrival_rate = arrival_rate  # Zero disables automatic arrivals.
        self.request_processing = {}  # List of requests that's still in the system waiting to be responded
        self.rng = random.Random(seed)  # Same seed reproduces the arrival-time draws.
        self.module_list = []   # List of modules in the system

        # Configuration and divisibility checks use integer arithmetic only.
        if time_step <= 0 or end_time < 0 or arrival_rate < 0:
            return None
        end_ticks, remainder = divmod(end_time, time_step) # Check if timestep increment to end time
        if remainder:
            return None
        # Rate is per second, so check the mean interval against the timestep.
        try:
            self.mean_arrival_ticks = self.mean_interval_ticks(arrival_rate) if arrival_rate else 0
            if self.mean_arrival_ticks is None:
                return None
            for rate in (server_muse, compute_muse, storage_muse):
                if self.mean_interval_ticks(rate) is None:
                    return None
            if not math.isfinite(request_proportional) or not 0 <= request_proportional <= 1:
                return None
        except (ValueError, TypeError, ZeroDivisionError, OverflowError):
            return None
        self.end_time = end_ticks

        # Declare all module settings here and pass them into each constructor.
        module_seeds = random.Random(seed)
        # Each integer seed is from 0 through 2**64 - 1, inclusive at both ends.
        server_seed = module_seeds.randint(0, 2**64 - 1)
        compute_seed = module_seeds.randint(0, 2**64 - 1)
        storage_seed = module_seeds.randint(0, 2**64 - 1)
        #Create 3 processing modules and pass in the parameters
        self.module_list = [
            Server(self, server_muse, request_proportional, server_seed),
            Compute(self, compute_muse, compute_seed),
            Storage(self, storage_muse, storage_seed),
        ]  # 0: Server, 1: Compute, 2: Storage

    def mean_interval_ticks(self, rate):
        """Return whole ticks per mean interval, or None for an incompatible rate."""
        
        if type(rate) is not int or rate <= 0:
            return None
        ticks, remainder = divmod(1000000, rate * self.time_step) 
        return ticks if ticks > 0 and remainder == 0 else None

    def send_event(self, event: Request):
        """Register a request and immediately put it in the Server's FIFO."""
        #Get server object at the front of the module list, check if the event id is in processing or completed list (duplicate)
        server = self.module_list[0]
        if event.request_id in self.request_processing or event.request_id in server.completed_requests:
            raise ValueError(f"duplicate request_id: {event.request_id}")
        
        #Record timestamp for this event, put into processing queue waiting for reponse and push into server
        event.timestamp = self.virtual_time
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
        logging.getLogger(__name__).info(
            "tick=%d (%d us): request %d completed via %s; response time=%d ticks",
            completed_tick, completed_tick * self.time_step, event.request_id,
            module_name, response_ticks,
        )

    async def generate_requests(self):
        """Generate arrivals in virtual time"""
        if self.arrival_rate == 0:
            return
        request_id = 0
        while True:
            # Exponential float in [0, infinity); mean is the arrival interval in ticks.
            arrival_interval = self.rng.expovariate(lambd=1 / self.mean_arrival_ticks)
            interval = math.ceil(arrival_interval)  # Round up to whole ticks.
            next_arrival = self.virtual_time + interval
            if next_arrival > self.end_time:
                break
            while self.virtual_time < next_arrival:
                await asyncio.sleep(0)
            # Submission returns immediately; replies update request_processing.
            while (request_id in self.request_processing or request_id in self.module_list[0].completed_requests):
                request_id += 1
            self.send_event(Request(request_id=request_id))
            request_id += 1

    def run(self):
        return asyncio.run(self.run_async())

    async def advance_time(self):
        """Advance the shared clock, giving the other coroutines a turn each tick."""
        while self.virtual_time < self.end_time:
            await asyncio.sleep(0)
            self.virtual_time += 1

    async def run_async(self):
        """Run the generator, three workers, and clock concurrently."""
        if self.end_time is None:
            return None
        await asyncio.gather(
            self.generate_requests(),
            self.module_list[0].serve(),  # Server
            self.module_list[1].serve(),  # Compute
            self.module_list[2].serve(),  # Storage
            self.advance_time(),
        )
        return self.get_statistics()

    def get_statistics(self):
        if self.end_time is None:
            return None
        server = self.module_list[0]
        completed = len(server.completed_requests)
        return {
            "virtual_time": self.virtual_time,
            "virtual_time_seconds": self.virtual_time * self.time_step / 1000000,
            "modules": {
                type(module).__name__: module.get_statistics()
                for module in self.module_list
            },
            "completed_requests": completed,
            "outstanding_requests": len(self.request_processing),
            "mean_response_time": (
                server.total_response_time * self.time_step / (completed * 1000000)
                if completed else 0.0
            ),  # Seconds, for reporting only; all scheduling uses integer ticks.
            "compute_requests": server.compute_requests,
            "storage_requests": server.storage_requests,
        }


def run_network_demo():
    sim = Simulator()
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
