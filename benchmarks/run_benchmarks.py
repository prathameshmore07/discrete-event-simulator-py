# benchmarks and plots for case study 84
# run with: /opt/homebrew/bin/python3.11 run_benchmarks.py (or python3 run_benchmarks.py for csvs)

import csv
import gc
import importlib
import os
import statistics
import sys
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.simulator import Customer, ScheduledEvent, generate_customers, simulate

RESULTS_DIR = Path(__file__).resolve().parent / "results"


def measure(customers, sched, servers, policy, qtype, streaming=False, repeats=3):
    # warmup run first
    simulate(customers, sched, num_servers=servers, policy=policy, queue_type=qtype, streaming=streaming)

    times = []
    res = None
    for _ in range(repeats):
        gc.collect()
        t0 = time.perf_counter()
        res = simulate(customers, sched, num_servers=servers, policy=policy, queue_type=qtype, streaming=streaming)
        times.append((time.perf_counter() - t0) * 1000.0)

    # separate memory pass so tracemalloc doesn't slow down timing
    gc.collect()
    tracemalloc.start()
    simulate(customers, sched, num_servers=servers, policy=policy, queue_type=qtype, streaming=streaming)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    if res["invariant_violations"]:
        raise RuntimeError(f"invariant error: {res['invariant_violations']}")

    return {
        "mean_ms": round(statistics.mean(times), 3),
        "std_ms": round(statistics.stdev(times), 3) if len(times) > 1 else 0.0,
        "peak_mem_kib": round(peak / 1024.0, 2),
        "comparisons": res["comparisons"],
        "max_event_queue_size": res["max_event_queue_size"],
        "avg_wait": round(res["avg_wait"], 4),
        "utilization": round(res["utilization"], 4),
    }


def save_csv(path, rows):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def run_all():
    RESULTS_DIR.mkdir(exist_ok=True)
    scaling_rows = []

    print("1. scaling benchmark (min-heap vs list-scan):")
    for n in (100, 500, 1000, 2500, 5000, 10000, 25000):
        custs = generate_customers(n, arrival_rate=2.4, mean_service=1.0, seed=42)
        sched = [ScheduledEvent(f"A{k}", float(k * 100), "AUDIT") for k in range(1, max(2, n // 500))]
        for qtype in (["heap", "list"] if n <= 10000 else ["heap"]):
            m = measure(custs, sched, 3, "FIFO", qtype, streaming=False)
            scaling_rows.append({"mode": "batch", "n_customers": n, "num_servers": 3, "approach": qtype, **m})
            print(f"  batch n={n:5d} | {qtype:4s} | {m['mean_ms']:8.2f} ms | comps={m['comparisons']:10,d} | mem={m['peak_mem_kib']:7.1f} kib")

    # streaming test: small active queue (c=2) vs large (c=100)
    for servers in (2, 100):
        custs = generate_customers(5000, arrival_rate=0.85 * servers, mean_service=1.0, seed=77)
        for qtype in ("heap", "list"):
            m = measure(custs, (), servers, "FIFO", qtype, streaming=True)
            scaling_rows.append({"mode": f"streaming_c{servers}", "n_customers": 5000, "num_servers": servers, "approach": qtype, **m})
            print(f"  stream c={servers:3d} | {qtype:4s} | {m['mean_ms']:8.2f} ms | maxH={m['max_event_queue_size']:4d} | comps={m['comparisons']:8,d}")

    print("\n2. queue policies (fifo vs sjf vs priority) & tie-break:")
    workloads = [
        ("Moderate (rho~0.70)", generate_customers(3000, 1.40, 1.0, 101)),
        ("High Load (rho~0.92)", generate_customers(3000, 1.84, 1.0, 102)),
        ("Overload (rho>1.10)", generate_customers(1500, 2.30, 1.0, 103)),
    ]
    policy_rows = []
    for label, custs in workloads:
        for pol in ("FIFO", "SJF", "PRIORITY"):
            r = simulate(custs, num_servers=2, policy=pol)
            vip = [x["wait_time"] for x in r["records"] if x["priority"] == 0]
            low = [x["wait_time"] for x in r["records"] if x["priority"] == 2]
            row = {
                "workload": label, "policy": pol, "avg_wait": round(r["avg_wait"], 4),
                "max_wait": round(r["max_wait"], 4), "utilization": round(r["utilization"], 4),
                "avg_queue_len": round(r["avg_queue_len"], 3),
                "vip_avg_wait": round(sum(vip) / len(vip), 4) if vip else 0.0,
                "low_avg_wait": round(sum(low) / len(low), 4) if low else 0.0,
            }
            policy_rows.append(row)
            print(f"  {label:20s} | {pol:8s} | avg={row['avg_wait']:6.3f} | vip={row['vip_avg_wait']:5.2f} | low={row['low_avg_wait']:6.2f}")

    tie_custs = [Customer(f"T{i:03d}", float((i // 10) * 5), 0.8) for i in range(200)]
    for tb in ("completion_first", "arrival_first"):
        r = simulate(tie_custs, [ScheduledEvent("AUD", 20.0, "AUDIT")], num_servers=2, policy="SJF", tie_break=tb)
        print(f"  tie-break ({tb:16s}) -> avg wait={r['avg_wait']:.4f}, audit@20 queue={r['audits'][0]['queue_length']}")

    save_csv(RESULTS_DIR / "benchmark_results.csv", scaling_rows)
    save_csv(RESULTS_DIR / "policy_comparison.csv", policy_rows)
    print(f"\nsaved csvs to {RESULTS_DIR}")

    # plot charts if matplotlib is available
    os.environ.setdefault("MPLCONFIGDIR", "/tmp/mpl_cache_cs84")
    try:
        plt = importlib.import_module("matplotlib.pyplot")
    except ImportError:
        print("note: matplotlib not found here, skipping png charts")
        return

    batch = [r for r in scaling_rows if r["mode"] == "batch"]
    h_rows = [r for r in batch if r["approach"] == "heap"]
    l_rows = [r for r in batch if r["approach"] == "list"]

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11.5, 4.3), dpi=200)
    a1.plot([r["n_customers"] for r in h_rows], [r["mean_ms"] for r in h_rows], "o-", label="Min-Heap O(N log N)", lw=2)
    a1.plot([r["n_customers"] for r in l_rows], [r["mean_ms"] for r in l_rows], "^-", color="#d62728", label="List-Scan O(N^2)", lw=2)
    a1.set(title="A. Runtime vs. Input Size (Batch)", xlabel="Customers (N)", ylabel="Mean Runtime (ms)")
    a1.grid(True, ls="--", alpha=0.4); a1.legend()

    a2.loglog([r["n_customers"] for r in h_rows], [r["comparisons"] for r in h_rows], "o-", label="Min-Heap", lw=2)
    a2.loglog([r["n_customers"] for r in l_rows], [r["comparisons"] for r in l_rows], "^-", color="#d62728", label="List-Scan", lw=2)
    a2.set(title="B. Key Comparisons (Log-Log)", xlabel="Customers (N)", ylabel="Total Comparisons")
    a2.grid(True, which="both", ls="--", alpha=0.4); a2.legend()
    fig.suptitle("Event-Heap vs. List-Scan Performance Scaling", fontweight="bold")
    fig.tight_layout(); fig.savefig(RESULTS_DIR / "runtime_and_ops.png", bbox_inches="tight"); plt.close(fig)

    wls = list(dict.fromkeys(r["workload"] for r in policy_rows))
    cols = {"FIFO": "#4c72b0", "SJF": "#55a868", "PRIORITY": "#dd8452"}
    fig, (b1, b2) = plt.subplots(1, 2, figsize=(11.5, 4.3), dpi=200)
    for i, pol in enumerate(("FIFO", "SJF", "PRIORITY")):
        vals = [next(r["avg_wait"] for r in policy_rows if r["workload"] == w and r["policy"] == pol) for w in wls]
        b1.bar([x + (i - 1) * 0.25 for x in range(len(wls))], vals, 0.25, label=pol, color=cols[pol])
        over = next(r for r in policy_rows if r["workload"].startswith("Overload") and r["policy"] == pol)
        b2.bar([x + (i - 1) * 0.25 for x in (0, 1)], [over["vip_avg_wait"], over["low_avg_wait"]], 0.25, label=pol, color=cols[pol])
    b1.set_yscale("log"); b1.set_xticks([0, 1, 2]); b1.set_xticklabels(["Moderate", "High Load", "Overload"])
    b1.set(title="A. Average Wait Time by Policy", ylabel="Avg Wait (log scale)"); b1.grid(True, axis="y", ls="--", alpha=0.4); b1.legend()
    b2.set_xticks([0, 1]); b2.set_xticklabels(["VIP (Priority 0)", "Low (Priority 2)"])
    b2.set(title="B. Overload Fairness (VIP vs. Low)", ylabel="Mean Wait Time"); b2.grid(True, axis="y", ls="--", alpha=0.4); b2.legend()
    fig.suptitle("Queue Policies Under Identical Arrival Patterns", fontweight="bold")
    fig.tight_layout(); fig.savefig(RESULTS_DIR / "queue_policies.png", bbox_inches="tight"); plt.close(fig)
    print(f"saved charts to {RESULTS_DIR}")


if __name__ == "__main__":
    run_all()
