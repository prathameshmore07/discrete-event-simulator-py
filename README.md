# Event Simulation with Priority Queues

A Python Discrete-Event Simulation (DES) engine for modeling a multi-counter service center with customer arrivals, service completions, scheduled maintenance, and queue audits. Compares a custom **Binary Min-Heap** against a **Linear List-Scan** event queue, alongside **FIFO**, **SJF**, and **PRIORITY** waiting-line policies.

---

## Project Structure

- [`src/`](./src/): Core simulation modules:
  - [`min_heap.py`](./src/min_heap.py): Array-backed Binary Min-Heap priority queue (`MinHeapQueue`).
  - [`list_scan.py`](./src/list_scan.py): Unsorted linear list-scan baseline (`ListScanQueue`).
  - [`simulator.py`](./src/simulator.py): Discrete-Event Simulator (`simulate()`) supporting `FIFO`, `SJF`, and `PRIORITY` policies, scheduled maintenance/audits, deterministic tie-breaking, and invariant checks.
- [`tests/`](./tests/): Automated verification:
  - [`test_simulator.py`](./tests/test_simulator.py): Unit tests covering hand-worked traces, boundary/edge cases, simultaneous ties, and heap-vs-list equivalence.
- [`benchmarks/`](./benchmarks/): Performance experiments & visualizations:
  - [`run_benchmarks.py`](./benchmarks/run_benchmarks.py): Scaling, streaming-vs-batch, policy, and tie-break benchmarks + chart generator.
  - [`results/`](./benchmarks/results/): Generated CSV metrics (`benchmark_results.csv`, `policy_comparison.csv`) and plots (`runtime_and_ops.png`, `queue_policies.png`).
- [`deliverables/`](./deliverables/): Documentation & presentation:
  - [`1_Algorithm_Design.md`](./deliverables/1_Algorithm_Design.md): Input/output specification, pseudocode, correctness reasoning, and complexity analysis.
  - [`2_Analytical_Report.pdf`](./deliverables/2_Analytical_Report.pdf): Full analytical report with benchmark tables, graphs, and trade-off analysis.
  - [`3_Presentation.pptx`](./deliverables/3_Presentation.pptx): Presentation deck summarizing architecture, algorithms, results, and recommendations.

---

## Quick Start

```bash
# 1. Run the 4-customer sample simulation
python3 src/simulator.py

# 2. Run the unit test suite
python3 -m unittest discover -s tests -v

# 3. Run benchmarks (CSVs on any Python 3; plots if matplotlib is installed)
python3 benchmarks/run_benchmarks.py
# Or with matplotlib (Python 3.11):
/opt/homebrew/bin/python3.11 benchmarks/run_benchmarks.py
```

---

## Results & Screenshots

### 1. Min-Heap vs. List-Scan Scaling
![Runtime and Operations Scaling](./benchmarks/results/runtime_and_ops.png)

### 2. Queue Policies Under Identical Arrivals
![Queue Policy Comparison](./benchmarks/results/queue_policies.png)

### 3. Sample Output (`python3 src/simulator.py` & Unit Tests)

```text
4-customer demo (1 server):
  FIFO     -> avg wait: 3.25, max wait: 6.00, utilization: 100.0%
  SJF      -> avg wait: 2.50, max wait: 4.00, utilization: 100.0%
  PRIORITY -> avg wait: 2.50, max wait: 4.00, utilization: 100.0%

Ran 7 tests in 0.015s — OK
```

**Created by:** Prathamesh More