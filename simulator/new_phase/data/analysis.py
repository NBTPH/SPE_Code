"""Compare a saved backend run with a steady-state M/M/1 network."""

import argparse
import csv
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.ticker import MaxNLocator
from scipy.stats import binom, poisson

LOG_FILENAME = "log_2.csv"  # Default when --log_path is omitted.
COUNT_WINDOW_MS = 100
BINS_PER_TICK = 20  # Histogram columns between adjacent time-axis tick marks.
MODULES = ("Server", "Compute", "Storage")

def read_log(path):
    settings = {}
    records = {name: [] for name in ("Requests", *MODULES)}
    headings = {"Requests:": "Requests", **{f"{name} logs:": name for name in MODULES}}
    section = None
    request_times = {}
    routed_ids = {"Compute": set(), "Storage": set()}

    with path.open(newline="", encoding="utf-8-sig") as file:
        for row in csv.reader(file):
            if not row or not row[0]:
                continue
            name = row[0]
            if name in headings:
                section = headings[name]
            elif section is None:
                settings[name] = row[1]
            elif name != "id":
                end = 3 if section == "Requests" else 4
                records[section].append([int(value) for value in row[1:end]])
                if section == "Requests":
                    request_times[int(name)] = int(row[2]) / 1_000_000
                elif section in routed_ids:
                    routed_ids[section].add(int(name))

    # Keep the original timestamps as integer nanoseconds until taking differences.
    for section, rows in records.items():
        columns = 2 if section == "Requests" else 3
        records[section] = np.array(rows, dtype=np.int64).reshape(-1, columns)
    route_responses = {
        name: np.array([request_times[i] for i in ids if i in request_times])
        for name, ids in routed_ids.items()
    }
    return settings, records, route_responses


def mean(values):
    return float(values.mean()) if values.size else None


def exponential_reference(rate_per_ms, label):
    if rate_per_ms <= 0:
        return None
    return label, 1 / rate_per_ms, lambda t: rate_per_ms * np.exp(-rate_per_ms * t)


def two_stage_density(t, first_rate, second_rate):
    low, high = sorted((first_rate, second_rate))
    difference = high - low
    if difference == 0:
        return low**2 * t * np.exp(-low * t)
    return low * high * np.exp(-low * t) * (-np.expm1(-difference * t) / difference)


def response_reference(arrival_rates, service_means, compute_fraction):
    routes = [("Compute", compute_fraction), ("Storage", 1 - compute_fraction)]
    routes = [(branch, weight) for branch, weight in routes if weight > 0]
    sojourn_rates = {}
    for module in ("Server", *(branch for branch, _ in routes)):
        service_mean = service_means[module]
        if service_mean is None or service_mean <= 0:
            return None, f"No positive service mean for {module}"
        rate = 1 / service_mean - arrival_rates[module] / 1000
        if rate <= 0:
            return None, f"{module} has no steady state (μ ≤ λ)"
        sojourn_rates[module] = rate

    # Each route is FCFS with no overtaking. In equilibrium its independent
    # station sojourns are exponential with rates μ − λ (Walrand and Varaiya).
    server_rate = sojourn_rates["Server"]
    response_mean = 1 / server_rate + sum(weight / sojourn_rates[branch] for branch, weight in routes)

    def density(t):
        return sum(weight * two_stage_density(t, server_rate, sojourn_rates[branch])
                   for branch, weight in routes)

    return ("Steady-state M/M/1 network", response_mean, density), None


def plot_timing(ax, title, values, reference, note=None):
    ax.set(title=title, xlabel="Time (ms)", ylabel="Density (1/ms)")
    observed_max = float(values.max()) if values.size else 0
    upper = max(observed_max, 4 * reference[1] if reference else 0, 1 / 1_000_000)
    locator = MaxNLocator(nbins=6)
    ax.xaxis.set_major_locator(locator)
    ax.set_xlim(0, upper)
    if values.size:
        ticks = locator.tick_values(0, upper)
        bin_width_ms = (ticks[1] - ticks[0]) / BINS_PER_TICK
        bin_count = max(1, int(np.ceil(observed_max / bin_width_ms)))
        bins = np.arange(bin_count + 1) * bin_width_ms
        ax.hist(values, bins=bins, density=True,
                color="steelblue", alpha=0.7, label="Measured")
    else:
        ax.text(0.97, 0.68, "No measured samples", transform=ax.transAxes, ha="right")

    if reference:
        label, reference_mean, density = reference
        t = np.linspace(0, upper, 600)
        ax.plot(t, density(t), color="darkorange", linewidth=2, label=label)
    if note:
        ax.text(0.97, 0.85, note, transform=ax.transAxes, ha="right")
    if values.size or reference:
        ax.legend(loc="upper right", fontsize=8)
    ax.set_xlim(left=0)


def plot_window_counts(ax, name, arrivals, edges, arrival_rate):
    # searchsorted uses each window as [start, end), including zero-count windows.
    counts = np.diff(np.searchsorted(arrivals, edges))
    expected = arrival_rate * COUNT_WINDOW_MS / 1000
    upper = max(1, int(poisson.ppf(0.999, expected)), int(counts.max()) if counts.size else 0)
    x = np.arange(upper + 1)
    if counts.size:
        frequencies = np.bincount(counts, minlength=x.size) / counts.size
        ax.bar(x, frequencies, color="steelblue", alpha=0.7, label="Measured")
    else:
        ax.text(0.97, 0.68, "No complete time windows", transform=ax.transAxes, ha="right")
    ax.plot(x, poisson.pmf(x, expected), "o-", color="darkorange", markersize=3,
            label=f"Ideal Poisson (mean {expected:.2f})")
    ax.set(title=name, xlabel="Arrivals per window", ylabel="Probability")
    ax.xaxis.set_major_locator(MaxNLocator(integer=True))
    ax.legend(loc="upper right", fontsize=8)


def plot_route_total(ax, branch, observed, server_total, probability):
    lower, upper = binom.ppf([0.001, 0.999], server_total, probability).astype(int)
    x = np.arange(min(lower, observed), max(upper, observed) + 1)
    ax.plot(x, binom.pmf(x, server_total, probability), "o-", color="darkorange", markersize=3,
            label=f"Ideal binomial (mean {server_total * probability:.1f})")
    ax.axvline(observed, color="steelblue", linestyle="--", label=f"Measured total ({observed})")
    ax.set(title=f"{branch} total given {server_total} Server arrivals",
           xlabel="Total routed requests", ylabel="Probability")
    ax.xaxis.set_major_locator(MaxNLocator(integer=True))
    ax.legend(loc="upper right", fontsize=8)


def format_mean(value):
    return "n/a" if value is None else f"{value:.6f}"


def measured_arrival_rate(module_arrivals, request_arrivals):
    """Average per-second rates from windows within complete recorded seconds."""
    if request_arrivals.size < 2:
        return None

    windows_per_second = 1000 // COUNT_WINDOW_MS
    first_second = ((request_arrivals[0] + 999_999_999) // 1_000_000_000) * 1_000_000_000
    last_second = (request_arrivals[-1] // 1_000_000_000) * 1_000_000_000
    edges = np.arange(first_second, last_second + 1, COUNT_WINDOW_MS * 1_000_000)
    window_counts = np.diff(np.searchsorted(module_arrivals, edges))
    counts_by_second = window_counts.reshape(-1, windows_per_second)
    second_rates = counts_by_second.mean(axis=1) * windows_per_second
    return mean(second_rates)


def analyze(log_path):
    settings, records, route_responses = read_log(log_path)
    arrival_rate = float(settings["Request arrival rate (request per second)"])
    compute_fraction = float(settings["Route proportional (how much of request goes to Compute)"])
    arrival_rates = {
        "Requests": arrival_rate,
        "Server": arrival_rate,
        "Compute": arrival_rate * compute_fraction,
        "Storage": arrival_rate * (1 - compute_fraction),
    }

    completed, response = records["Requests"].T
    arrivals = {"Requests": np.sort(completed - response)}
    waits = {}
    service = {}
    for module in MODULES:
        received, started, finished = records[module].T
        arrivals[module] = np.sort(received)
        waits[module] = (started - received) / 1_000_000
        service[module] = (finished - started) / 1_000_000

    service_means = {module: mean(values) for module, values in service.items()}
    response_model, response_note = response_reference(arrival_rates, service_means, compute_fraction)
    timings, timing_axes = plt.subplots(4, 3, figsize=(16, 12), layout="constrained")
    timings.suptitle(f"Timing distributions for {log_path.name}")

    print(f"{log_path.name} | configured arrival rate = {arrival_rate:g} requests/s"
          f" | Compute share = {compute_fraction:.1%}")
    print()
    print(f"{'Metric':<29} {'Samples':>7} {'Measured mean (ms)':>19} {'Ideal mean (ms)':>17}")
    print()
    for (name, timestamps), (arrival_ax, wait_ax, duration_ax) in zip(arrivals.items(), timing_axes):
        gaps = np.diff(timestamps) / 1_000_000
        arrival_model = exponential_reference(arrival_rates[name] / 1000, "Ideal exponential")
        plot_timing(arrival_ax, f"{name} interarrival time", gaps, arrival_model)

        if name == "Requests":
            wait_ax.set_axis_off()
            duration_title = "End-to-end response time"
            durations = response / 1_000_000
            duration_model = response_model
        else:
            plot_timing(wait_ax, f"{name} wait time", waits[name], None)
            duration_title = f"{name} service time"
            durations = service[name]
            service_mean = service_means[name]
            duration_model = exponential_reference(1 / service_mean, "Fitted exponential") if service_mean else None
        plot_timing(duration_ax, duration_title, durations, duration_model,
                    response_note if name == "Requests" else None)

        for title, values, model in ((f"{name} interarrival time", gaps, arrival_model),
                                     (duration_title, durations, duration_model)):
            ideal_mean = model[1] if model else None
            print(f"{title:<29} {values.size:>7} {format_mean(mean(values)):>19} {format_mean(ideal_mean):>17}")
        print()

    print("Measured service rates (requests per second)")
    for module, service_mean in service_means.items():
        service_rate = 1000 / service_mean if service_mean and service_mean > 0 else None
        print(f"{module:<8} mu = {format_mean(service_rate)} requests/s")
    print()

    print("Mean response time by route (ms)")
    for branch, values in route_responses.items():
        print(f"{branch:<8} {values.size:>5} requests | mean = {format_mean(mean(values))}")
    if route_responses["Compute"].size and route_responses["Storage"].size:
        compute_mean = mean(route_responses["Compute"])
        storage_mean = mean(route_responses["Storage"])
        print(f"Response ratio Compute/Storage = {compute_mean / storage_mean:.3f}")
    if service_means["Compute"] and service_means["Storage"]:
        print(f"Service ratio Compute/Storage = {service_means['Compute'] / service_means['Storage']:.3f}")
        print(f"Total service work: Compute = {service['Compute'].sum():.3f} ms, "
              f"Storage = {service['Storage'].sum():.3f} ms")

    requests = arrivals["Requests"]
    window_ns = COUNT_WINDOW_MS * 1_000_000
    edges = np.array([], dtype=np.int64)
    if requests.size >= 2:
        # Use full, aligned windows inside the observed external arrival period.
        first = (requests[0] // window_ns + 1) * window_ns
        last = (requests[-1] // window_ns) * window_ns
        edges = np.arange(first, last + 1, window_ns)

    counts, count_axes = plt.subplots(3, 2, figsize=(11, 9), layout="constrained")
    window_count = max(0, edges.size - 1)
    counts.suptitle(f"Arrival counts for {log_path.name} · {window_count} complete {COUNT_WINDOW_MS} ms windows")
    for ax, (name, timestamps) in zip(count_axes.flat, arrivals.items()):
        plot_window_counts(ax, name, timestamps, edges, arrival_rates[name])

    server_total = arrivals["Server"].size
    print(f"\nIdeal routed totals given {server_total} Server arrivals")
    print()
    for ax, branch, fraction in zip(count_axes[-1], ("Compute", "Storage"),
                                    (compute_fraction, 1 - compute_fraction)):
        observed = arrivals[branch].size
        plot_route_total(ax, branch, observed, server_total, fraction)
        measured_rate = measured_arrival_rate(arrivals[branch], requests)
        print(f"{branch:<8} measured {observed:>4} | expected {server_total * fraction:>7.2f}"
              f" | ideal arrival rate {arrival_rates[branch]:g}/s"
              f" | measured arrival rate {format_mean(measured_rate)}/s")
    print()
    for figure, suffix in ((timings, "timings"), (counts, "arrivals")):
        output = log_path.with_name(f"{log_path.stem}_{suffix}.png")
        figure.savefig(output, dpi=160)
        plt.close(figure)
        print(f"Saved {output}")
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--log_path", type=Path,
                        default=Path(__file__).resolve().with_name(LOG_FILENAME),
                        help="CSV log file to analyze")
    args = parser.parse_args()
    plt.switch_backend("Agg")
    analyze(args.log_path)


if __name__ == "__main__":
    main()
