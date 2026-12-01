"""Generate Mechanism 3 performance plots using Mechanism 1's shared analysis."""

import argparse
import importlib.util
from pathlib import Path

import matplotlib


matplotlib.use("Agg")

DATA_DIR = Path(__file__).resolve().parent
MECHANISM_1_ANALYSIS = DATA_DIR.parents[1] / "mechanicism_1" / "data" / "analysis.py"


def load_shared_analysis():
    spec = importlib.util.spec_from_file_location("mechanism1_analysis", MECHANISM_1_ANALYSIS)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Mechanism 3 has four parallel Server workers, so the M/M/1 response model
    # used by Mechanism 1 does not apply. Keep the response distribution measured.
    module.response_reference = lambda *_args: (None, "Measured response (four Server workers)")
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="?", help="experimental CSV to analyze")
    parser.add_argument("--all", action="store_true", help="analyze all available experiment logs")
    args = parser.parse_args()

    if args.all == bool(args.csv):
        parser.error("provide one CSV path or --all")

    analysis = load_shared_analysis()
    if args.all:
        paths = sorted(path for path in DATA_DIR.rglob("*.csv")
                       if path.name.startswith("log_") or path.name.startswith("run_"))
        if not paths:
            parser.error("no experiment CSV files found under data/")
    else:
        paths = [Path(args.csv)]

    for path in paths:
        analysis.analyze(path)


if __name__ == "__main__":
    main()
