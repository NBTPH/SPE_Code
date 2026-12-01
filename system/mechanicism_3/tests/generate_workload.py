import csv
import importlib.util
import math
import random
import sys
from pathlib import Path


REFERENCE_SYSTEM = Path(__file__).resolve().parents[2] / "mechanicism_1" / "src" / "system.py"
TRACE_FIELDS = [
    "request_id", "payload", "arrival_offset_ns", "request_count", "arrival_rate",
    "compute_fraction", "fibonacci_mean", "storage_mean", "seed",
]


def load_reference():
    spec = importlib.util.spec_from_file_location("mechanicism_1_system", REFERENCE_SYSTEM)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load Mechanism 1 source: {REFERENCE_SYSTEM}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def generate_workload(output_path):
    reference = load_reference()
    route_rng = random.Random(reference.SEED + 1)
    fibonacci_rng = random.Random(reference.SEED + 2)
    storage_rng = random.Random(reference.SEED + 3)

    payloads = [
        reference.generate(route_rng, fibonacci_rng, storage_rng)
        for _ in range(reference.NUM_REQUEST_GEN)
    ]

    interval_rng = random.Random(reference.SEED)
    arrival_offset_ns = 0
    rows = []
    for request_id, payload in enumerate(payloads):
        arrival_offset_ns += math.ceil(
            interval_rng.expovariate(reference.REQUEST_ARRIVAL_RATE) * 1_000_000_000
        )
        rows.append((request_id, payload, arrival_offset_ns))

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(TRACE_FIELDS)
        for request_id, payload, arrival_offset_ns in rows:
            writer.writerow([
                request_id,
                payload,
                arrival_offset_ns,
                reference.NUM_REQUEST_GEN,
                reference.REQUEST_ARRIVAL_RATE,
                reference.ROUTE_PROPORTIONAL,
                reference.FIB_INDEX_MUSE,
                reference.BYTES_STORAGE_MUSE,
                reference.SEED,
            ])
    return output_path


if __name__ == "__main__":
    destination = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/workload.csv")
    print(generate_workload(destination))
