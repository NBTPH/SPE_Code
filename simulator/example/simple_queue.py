# Copyright (C) 2026 Nguyễn Bình of HCMC University of Technology VNU-HCM
#
# BKsyspeEvsim release
# Source Code License Grant: The authors hereby grant to Licensee
# personal permission to use and modify the Licensed Source Code
# for the sole purpose of studying while attending the course CO3007.
#
# Synchronous LogicalProcess Application for Bkitevsim Simulation Framework
#
"""
BkSys Synchronous Simple MM1 Queue.

This code demonstrates a basic implementation of MM1 queue simulation using
BkSysLogicalProcess and SequentialEventDispatcher without any asyncio/coroutine code.

This example is heavily based on the synchronous_sequential_app.py
"""

from __future__ import annotations
from typing import Dict, Any
import logging
import random
from dataclasses import dataclass
from enum import Enum

from bkitevsim.core import Event, BkSysLogicalProcess, BkSysLogicalProcessState, Simulation, SimulationOptions

@dataclass
class SimpleQueueState(BkSysLogicalProcessState):
    """State for a simple queue."""
    # Jobs in the whole station: the job in service (if any) plus waiting jobs.
    request_pending: int = 0
    request_computed: int = 0
    request_received: int = 0
    server_busy: bool = False


class QueueEventType(Enum):
    ARRIVAL = "ARRIVAL"
    SERVICE_DONE = "SERVICE_DONE"

class SimpleQueueMM1(BkSysLogicalProcess): #inherited from BkSysLogicalProcess class
    
    def __init__(
        self,
        lp_id: int,
        max_computes: int | None = None,
        arrival_rate: float = 50.0,
        service_rate: float = 100.0,
        seed: int | None = 42,
    ):
        initial_state = SimpleQueueState()
        super().__init__(lp_id, initial_state)

        if arrival_rate <= 0 or service_rate <= 0:
            raise ValueError("arrival_rate and service_rate must be positive")
        
        # max_computes is retained from the original example, but here means
        # the maximum number of external arrivals to generate. None means
        # generate arrivals until the simulation end time.
        self.max_computes = max_computes
        self.arrival_rate = arrival_rate      # λ: requests per time unit
        self.service_rate = service_rate      # μ: event process per time unit
        self.rng = random.Random(seed)
        self.logger = logging.getLogger(f"LP{lp_id}")

    def initialize(self) -> None:
        """Schedule the first Poisson arrival."""
        self.logger.info(f"LP {self.lp_id} initializing")

        self._schedule_next_arrival(0.0)

    def _schedule_next_arrival(self, now: float) -> None:
        """Schedule one arrival after an Exp(lambda) interarrival time."""
        event = Event(
            timestamp=now + self.rng.expovariate(self.arrival_rate),
            sender_id=self.lp_id,
            receiver_id=self.lp_id,
            event_type=QueueEventType.ARRIVAL.value,
            payload={}
        )
        self.send_event(event)

    def _start_service_if_possible(self, now: float) -> None:
        """Start service for the next waiting job when the one server is idle."""
        if self.state.server_busy or self.state.request_pending == 0:
            return

        service_time = self.rng.expovariate(self.service_rate)
        self.state.server_busy = True
        self.send_event(Event(
            timestamp=now + service_time,
            sender_id=self.lp_id,
            receiver_id=self.lp_id,
            event_type=QueueEventType.SERVICE_DONE.value,
            payload={"processing_time": service_time}
        ))

    def handle_event(self, event: Event) -> None:
        """Process an incoming event.
        
        This is the main event handling logic. The LP should:
        1. Update its state based on the event
        2. Schedule new events by calling send_event()
        3. Update local_virt_time to event.timestamp
        
        Args:
            event: The event to process.
        """

        now = event.timestamp

        if event.event_type == QueueEventType.ARRIVAL.value:
            self.state.request_received += 1
            self.state.request_pending += 1
            self.logger.info(
                f"LP {self.lp_id}: arrival at t={now:.6f}; "
                f"in system={self.state.request_pending}"
            )

            # Generate the next external arrival independently of service.
            if self.max_computes is None or self.state.request_received < self.max_computes:
                self._schedule_next_arrival(now)

        elif event.event_type == QueueEventType.SERVICE_DONE.value:
            processing_time = event.payload["processing_time"]
            self.state.server_busy = False
            self.state.request_pending -= 1
            self.state.request_computed += 1
            self.logger.info(
                f"LP {self.lp_id}: service completed at t={now:.6f}; "
                f"service time={processing_time:.6f}; "
                f"in system={self.state.request_pending}"
            )

            # A completion may release the server for the next queued request.

        self._start_service_if_possible(now)
        
    def get_statistics(self) -> Dict[str, Any]:
        """Get queue statistics."""
        return {
            "lp_id": self.lp_id,
            "request_pending": self.state.request_pending,
            "request_computed": self.state.request_computed,
            "request_received": self.state.request_received,
            "local_virt_time": self.local_virt_time
        }

def create_simple_queue_simulation(
    end_time: float = 5.0,
    max_computes: int | None = None,
    arrival_rate: float = 50.0,
    service_rate: float = 100.0,
    seed: int | None = 42,
) -> Simulation:
    """Create a synchronous simulation using the high-level Simulation API."""
    
    # Create simulation options
    options = SimulationOptions(
        end_time=end_time,
        dispatcher="sequential",
        bucket_width=1.0
    )
    
    # Create simulation with model registry
    sim = Simulation(options, models={"SimpleQueueMM1": SimpleQueueMM1})
    
    # Register LPs using the model factory, since MM1 is only one processor so we just simply create one
    sim.create_lp(
        lp_id=0,
        model_name="SimpleQueueMM1",
        max_computes=max_computes,
        arrival_rate=arrival_rate,
        service_rate=service_rate,
        seed=seed,
    )
    
    return sim

def run_demo():
    """Run the queue demo."""    
    print("\n[===---BkSys Synchronous MM1 Demo (No Asyncio)---===]")

   #Settings for a 50 λ and 10 
    sim = create_simple_queue_simulation(
        end_time=1.0,
        max_computes=None,
        arrival_rate=50.0,
        service_rate=100.0,
        seed=42,
    )
    
    stats = sim.run()
    
    print(f"\nResults:")
    print(f"  Events processed: {stats['events_processed']}")
    print(f"  Wall time: {stats['wall_time']:.4f}s")

    # Print result of the state of the queue when simulation ended
    all_stats = sim.get_statistics()
    for lp_id, lp_stats in all_stats.get("lp_statistics", {}).items():
        print(f"  LP {lp_id}: computes={lp_stats['request_computed']}, "
              f"pending={lp_stats['request_pending']}, recv={lp_stats['request_received']}")
    
    return stats


if __name__ == "__main__":      
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    run_demo()
