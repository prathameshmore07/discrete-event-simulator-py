# Algorithm Design Document: Event Simulation with Priority Queues

**Implementation:** [`../src/min_heap.py`](../src/min_heap.py), [`../src/list_scan.py`](../src/list_scan.py), [`../src/simulator.py`](../src/simulator.py) | **Tests:** [`../tests/test_simulator.py`](../tests/test_simulator.py)

---

## 1. What the Project Does (Problem Definition)

Imagine a service center (like a bank counter or help desk) with one or more counters. Customers arrive over time, wait in line if every counter is busy, get served, and leave. Scheduled breaks (maintenance start/end) and queue checks (audits) also happen at set times.

Checking what happens second-by-second wastes time when nothing is changing. Instead, our **Discrete-Event Simulation** jumps straight from one event time to the next earliest event in exact time order, and measures customer waiting time and counter utilization.

In this project, we compare:
1. **Two ways to pick the next earliest event:** A **Binary Min-Heap** (`MinHeapQueue`) vs. **Scanning a plain list** (`ListScanQueue`).
2. **Three waiting-line rules on the same arrivals:** **FIFO** (first come, first served), **SJF** (shortest job goes next), and **PRIORITY** (VIP customers go first).

---

## 2. Inputs, Events, and Outputs

### 2.1 Inputs
- **Customers (`customers`):** Each customer has `customer_id`, `arrival_time` (>= 0), `service_time` (>= 0), and `priority` (`0 = VIP`, `1 = Normal`, `2 = Low`).
- **Scheduled Events (`scheduled_events`):** Optional events with `scheduled_id`, `time` (>= 0), `kind` (`"MAINTENANCE_START"`, `"MAINTENANCE_END"`, or `"AUDIT"`), and optional `server_id`.
- **Settings:** `num_servers` (>= 1), `policy` (`"FIFO"`, `"SJF"`, or `"PRIORITY"`), `queue_type` (`"heap"` or `"list"`), `tie_break` (`"completion_first"` or `"arrival_first"`), `streaming` (`False` = load all arrivals upfront, `True` = feed one arrival at a time), and optional `horizon` (stop time).

### 2.2 How Each Event Is Stored
Every event inside the event queue is stored as `(key, Event)` where:
- `Event` stores: `time`, `event_type`, `seq_id`, `customer_id`, `server_id`, and `scheduled_id`.
- `key` is a 3-part tuple: `(time, type_rank, seq_id)`.
- When two events happen at the exact same timestamp, our default `completion_first` rule runs them in this order:
  `COMPLETION (0)` < `MAINTENANCE_END (1)` < `MAINTENANCE_START (2)` < `AUDIT (3)` < `ARRIVAL (4)`.
  This makes sure a finishing customer frees the counter before a new arrival at the same time gets checked.

### 2.3 Outputs
`simulate(...)` returns a simple dictionary containing:
- **Counts:** `served_count`, `uncompleted_count`, `end_time`
- **Waiting & Queue Stats:** `avg_wait`, `max_wait`, `avg_queue_len`, `max_queue_len`
- **Counter Usage & Checks:** `utilization`, `comparisons`, `max_event_queue_size`, `audits`, `records`, `invariant_violations`

---

## 3. Assumptions, Rules, and Success Goals

- **Assumptions:**
  1. A busy counter never stops mid-customer for a break (it finishes the current customer first, then pauses).
  2. For SJF, we know how long each customer's service will take when they arrive.
  3. All counters work at the same speed with zero gap between customers.
- **Input Rules:** At least 1 counter (`num_servers >= 1`), no negative or infinite times, and no duplicate `customer_id`s.
- **Success Goals:**
  1. Zero safety errors (`invariant_violations` is empty: clock never goes backward, `wait_time >= 0`, `completion_time >= start_time >= arrival_time`, utilization is between `0` and `1`).
  2. `MinHeapQueue` and `ListScanQueue` give the exact same numbers on every test.
  3. Speed tests confirm Min-Heap scales much faster (`O(n log n)`) than List Scan (`O(n^2)`) when many events wait together.

---

## 4. Easy Step-by-Step Pseudocode

```text
MinHeap push(key, value):
    add (key, value) to end of list
    i = last index
    while i > 0 and list[i].key < list[parent].key:
        swap list[i] and list[parent]
        i = parent

MinHeap pop():
    save list[0]
    move last item to list[0]
    swap down with smaller child until heap order is fixed
    return saved item

ListScan pop():
    scan list from index 0 to end to find smallest key
    swap that item with last item, pop last, and return it

Main Simulation(customers, scheduled_events):
    1. Push all arrivals and scheduled events into event_queue, set now = 0
    2. While event_queue is not empty:
         ev = event_queue.pop()
         now = ev.time
         if ev is ARRIVAL:
             if a counter is free: start service and push COMPLETION at (now + service_time)
             else: put customer in wait_queue (FIFO / SJF / PRIORITY)
         if ev is COMPLETION:
             add busy time to counter and free it
             if break pending: pause counter
             else if wait_queue not empty: pop next customer and start service
         if ev is MAINTENANCE or AUDIT:
             pause/resume counter or record queue length
    3. Compute average wait, utilization, and check safety rules (wait >= 0)
```

---

## 5. Why It Is Correct & Why We Chose These Data Structures

### Why the Output Is Always Correct
1. **Time Never Goes Backward:** New `COMPLETION` events are always added at `now + service_time` (where `service_time >= 0`), so nothing is ever scheduled in the past. Since `pop()` always picks the smallest time, the simulation clock only moves forward.
2. **No Negative Wait or Early Finish:** Service only starts when a customer arrives or leaves the waiting line (`start_time >= arrival_time`), and finishes at `start_time + service_time`.
3. **Both Queues Give Identical Results:** Every event gets a unique `seq_id`, so no two keys are ever tied. Both `MinHeapQueue` and `ListScanQueue` pop events in the exact same order.

### Complexity Comparison & Data Structure Choice
Let `n` = number of events waiting in the queue and `w` = number of waiting customers:

| Data Structure | `push` | `pop` | Batch Mode (all events loaded) | Streaming Mode (`c` counters) | Space |
|---|---|---|---|---|---|
| **`MinHeapQueue`** | `O(log n)` | `O(log n)` | **`O(n log n)`** | `O(n log c)` | `O(n)` |
| **`ListScanQueue`** | `O(1)` | `O(n)` | **`O(n^2)`** | `O(n * c)` | `O(n)` |

- **Why Binary Min-Heap over a Sorted List?** Keeping a list sorted takes `O(n)` shifting on every insert, which is still `O(n^2)` overall. A Binary Min-Heap keeps both `push` and `pop` fast at `O(log n)` using one flat list.
- **Why `deque` for FIFO and `MinHeapQueue` for SJF/PRIORITY?** Python's `deque` pops from the front in `O(1)` time (much faster than `list.pop(0)`), while `MinHeapQueue` picks the shortest service time or highest VIP tier in `O(log w)` time.
