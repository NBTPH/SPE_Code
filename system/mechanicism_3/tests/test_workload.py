import csv
import math
import random
import tempfile
import unittest
from pathlib import Path

from generate_workload import generate_workload, load_reference


class WorkloadTraceTest(unittest.TestCase):
    def test_trace_matches_mechanism_one_generator_request_by_request(self):
        reference = load_reference()
        route_rng = random.Random(reference.SEED + 1)
        fibonacci_rng = random.Random(reference.SEED + 2)
        storage_rng = random.Random(reference.SEED + 3)
        expected_payloads = [
            reference.generate(route_rng, fibonacci_rng, storage_rng)
            for _ in range(reference.NUM_REQUEST_GEN)
        ]

        interval_rng = random.Random(reference.SEED)
        expected_arrivals = []
        arrival_offset_ns = 0
        for _ in range(reference.NUM_REQUEST_GEN):
            arrival_offset_ns += math.ceil(
                interval_rng.expovariate(reference.REQUEST_ARRIVAL_RATE) * 1_000_000_000
            )
            expected_arrivals.append(arrival_offset_ns)

        with tempfile.TemporaryDirectory() as directory:
            trace = generate_workload(Path(directory) / "workload.csv")
            with trace.open(newline="", encoding="utf-8") as source:
                rows = list(csv.DictReader(source))

        self.assertEqual(reference.NUM_REQUEST_GEN, len(rows))
        self.assertEqual(
            expected_payloads,
            [row["payload"] for row in rows],
        )
        self.assertEqual(
            expected_arrivals,
            [int(row["arrival_offset_ns"]) for row in rows],
        )
        self.assertEqual(list(range(reference.NUM_REQUEST_GEN)), [int(row["request_id"]) for row in rows])
        for row in rows:
            self.assertEqual(str(reference.NUM_REQUEST_GEN), row["request_count"])
            self.assertEqual(str(reference.REQUEST_ARRIVAL_RATE), row["arrival_rate"])
            self.assertEqual(str(reference.ROUTE_PROPORTIONAL), row["compute_fraction"])
            self.assertEqual(str(reference.FIB_INDEX_MUSE), row["fibonacci_mean"])
            self.assertEqual(str(reference.BYTES_STORAGE_MUSE), row["storage_mean"])
            self.assertEqual(str(reference.SEED), row["seed"])


if __name__ == "__main__":
    unittest.main()
