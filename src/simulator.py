# discrete-event simulation for case study 84

from collections import deque
from dataclasses import dataclass
import math
from pathlib import Path
import random
import sys

# allow running python3 src/simulator.py from any directory
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.list_scan import ListScanQueue
from src.min_heap import MinHeapQueue


@dataclass(frozen=True)
class Customer:
    customer_id: str
    arrival_time: float
    service_time: float
    priority: int = 1  # 0 = vip, 1 = normal, 2 = low


@dataclass(frozen=True)
class ScheduledEvent:
    scheduled_id: str
    time: float
    kind: str  # MAINTENANCE_START, MAINTENANCE_END, or AUDIT
    server_id: int | None = None


@dataclass
class Event:
    time: float
    event_type: str
    seq_id: int
    customer_id: str | None = None
    server_id: int | None = None
    scheduled_id: str | None = None


# tie-break order when two events happen at the exact same timestamp
TIE_RANKS = {
    "completion_first": {"COMPLETION": 0, "MAINTENANCE_END": 1, "MAINTENANCE_START": 2, "AUDIT": 3, "ARRIVAL": 4},
    "arrival_first": {"ARRIVAL": 0, "COMPLETION": 1, "MAINTENANCE_END": 2, "MAINTENANCE_START": 3, "AUDIT": 4},
}


def simulate(
    customers,
    scheduled_events=(),
    num_servers=1,
    policy="FIFO",
    queue_type="heap",
    tie_break="completion_first",
    streaming=False,
    horizon=None,
):
    # basic input checks so invalid inputs give clear errors instead of crashing
    if num_servers < 1:
        raise ValueError("num_servers must be at least 1")
    if policy not in ("FIFO", "SJF", "PRIORITY"):
        raise ValueError(f"invalid policy: {policy}")
    if queue_type not in ("heap", "list"):
        raise ValueError(f"invalid queue_type: {queue_type}")
    if tie_break not in TIE_RANKS:
        raise ValueError(f"invalid tie_break: {tie_break}")
    if horizon is not None and (horizon < 0 or not math.isfinite(horizon)):
        raise ValueError("horizon must be a finite non-negative number")

    cust_map = {}
    for c in customers:
        if c.customer_id in cust_map:
            raise ValueError(f"duplicate customer_id: {c.customer_id}")
        if c.arrival_time < 0 or c.service_time < 0 or not math.isfinite(c.arrival_time) or not math.isfinite(c.service_time):
            raise ValueError(f"invalid time values for {c.customer_id}")
        cust_map[c.customer_id] = c

    valid_sched = ("MAINTENANCE_START", "MAINTENANCE_END", "AUDIT")
    for s in scheduled_events:
        if s.kind not in valid_sched:
            raise ValueError(f"invalid scheduled kind: {s.kind}")
        if s.time < 0 or not math.isfinite(s.time):
            raise ValueError(f"invalid time for {s.scheduled_id}")
        if s.server_id is not None and not (0 <= s.server_id < num_servers):
            raise ValueError(f"invalid server_id: {s.server_id}")

    ranks = TIE_RANKS[tie_break]
    eq = MinHeapQueue() if queue_type == "heap" else ListScanQueue()
    fifo_q, prio_q = deque(), MinHeapQueue()
    seq = 0

    def add_event(t, etype, cid=None, sid=None, sch_id=None):
        nonlocal seq
        eq.push((t, ranks[etype], seq), Event(t, etype, seq, cid, sid, sch_id))
        seq += 1

    def wait_len():
        return len(fifo_q) if policy == "FIFO" else len(prio_q)

    def push_wait(cust, wseq):
        if policy == "FIFO":
            fifo_q.append(cust)
        elif policy == "SJF":
            prio_q.push((cust.service_time, cust.arrival_time, wseq), cust)
        else:
            prio_q.push((cust.priority, cust.arrival_time, wseq), cust)

    def pop_wait():
        return fifo_q.popleft() if policy == "FIFO" else prio_q.pop()

    servers = [{"busy": False, "paused": False, "pending": False, "start": 0.0, "busy_time": 0.0} for _ in range(num_servers)]
    records = {
        c.customer_id: {
            "customer_id": c.customer_id, "arrival_time": c.arrival_time, "service_time": c.service_time,
            "priority": c.priority, "status": "UNPROCESSED", "start_time": None, "completion_time": None, "wait_time": None,
        }
        for c in customers
    }

    # sort streams once for deterministic streaming mode
    ordered_custs = [c for _, c in sorted(enumerate(customers), key=lambda p: (p[1].arrival_time, p[0]))]
    ordered_sched = sorted(scheduled_events, key=lambda s: (s.time, ranks[s.kind]))
    arr_idx, sch_idx = 0, 0

    if streaming:
        if ordered_custs:
            add_event(ordered_custs[0].arrival_time, "ARRIVAL", cid=ordered_custs[0].customer_id)
            arr_idx = 1
        if ordered_sched:
            s0 = ordered_sched[0]
            add_event(s0.time, s0.kind, sid=s0.server_id, sch_id=s0.scheduled_id)
            sch_idx = 1
    else:
        for c in customers:
            add_event(c.arrival_time, "ARRIVAL", cid=c.customer_id)
        for s in scheduled_events:
            add_event(s.time, s.kind, sid=s.server_id, sch_id=s.scheduled_id)

    now, max_q, area_q, wseq = 0.0, 0, 0.0, 0
    audits, violations = [], []

    def begin_service(sid, cust):
        servers[sid]["busy"], servers[sid]["start"] = True, now
        r = records[cust.customer_id]
        r["status"], r["start_time"], r["wait_time"] = "IN_SERVICE", now, now - cust.arrival_time
        add_event(now + cust.service_time, "COMPLETION", cid=cust.customer_id, sid=sid)

    # main event loop
    while len(eq) > 0:
        ev = eq.pop()
        if horizon is not None and ev.time > horizon + 1e-9:
            area_q += wait_len() * max(0.0, horizon - now)
            now = horizon
            break
        if ev.time + 1e-9 < now:
            violations.append(f"clock went backwards: {now} -> {ev.time}")

        area_q += wait_len() * max(0.0, ev.time - now)
        now = ev.time

        if ev.event_type == "ARRIVAL":
            cust = cust_map[ev.customer_id]
            free = next((i for i, s in enumerate(servers) if not s["busy"] and not s["paused"]), None)
            if free is not None:
                begin_service(free, cust)
            else:
                records[cust.customer_id]["status"] = "WAITING"
                push_wait(cust, wseq)
                wseq += 1
                max_q = max(max_q, wait_len())

            if streaming and arr_idx < len(ordered_custs):
                nxt = ordered_custs[arr_idx]
                add_event(nxt.arrival_time, "ARRIVAL", cid=nxt.customer_id)
                arr_idx += 1

        elif ev.event_type == "COMPLETION":
            srv = servers[ev.server_id]
            srv["busy_time"] += max(0.0, now - srv["start"])
            srv["busy"] = False
            records[ev.customer_id]["completion_time"] = now
            records[ev.customer_id]["status"] = "COMPLETED"

            if srv["pending"]:
                srv["pending"], srv["paused"] = False, True
            elif not srv["paused"] and wait_len() > 0:
                begin_service(ev.server_id, pop_wait())

        else:
            # scheduled operational events: maintenance start/end or audit
            if ev.event_type == "MAINTENANCE_START":
                for sid in ([ev.server_id] if ev.server_id is not None else range(num_servers)):
                    if servers[sid]["busy"]:
                        servers[sid]["pending"] = True
                    else:
                        servers[sid]["paused"] = True
            elif ev.event_type == "MAINTENANCE_END":
                for sid in ([ev.server_id] if ev.server_id is not None else range(num_servers)):
                    servers[sid]["pending"], servers[sid]["paused"] = False, False
                    if not servers[sid]["busy"] and wait_len() > 0:
                        begin_service(sid, pop_wait())
            else:
                audits.append({
                    "scheduled_id": ev.scheduled_id, "time": now,
                    "queue_length": wait_len(),
                    "paused_servers": sum(1 for s in servers if s["paused"]),
                })

            if streaming and sch_idx < len(ordered_sched):
                ns = ordered_sched[sch_idx]
                add_event(ns.time, ns.kind, sid=ns.server_id, sch_id=ns.scheduled_id)
                sch_idx += 1

    # close open busy intervals if stopped at horizon
    end_time = horizon if horizon is not None else now
    if horizon is not None and now < horizon:
        area_q += wait_len() * (horizon - now)
    for s in servers:
        if s["busy"]:
            s["busy_time"] += max(0.0, end_time - s["start"])

    waits = [r["wait_time"] for r in records.values() if r["wait_time"] is not None]
    util = sum(s["busy_time"] for s in servers) / (num_servers * end_time) if end_time > 0 else 0.0

    # check simulation invariants
    for r in records.values():
        if r["wait_time"] is not None and r["wait_time"] < -1e-9:
            violations.append(f"negative wait: {r['customer_id']}")
        if r["start_time"] is not None and r["start_time"] + 1e-9 < r["arrival_time"]:
            violations.append(f"started before arrival: {r['customer_id']}")
        if r["completion_time"] is not None and r["completion_time"] + 1e-9 < r["start_time"]:
            violations.append(f"completed before start: {r['customer_id']}")
    if util < -1e-9 or util > 1.0 + 1e-9:
        violations.append(f"utilization out of range: {util}")

    return {
        "served_count": sum(1 for r in records.values() if r["status"] == "COMPLETED"),
        "uncompleted_count": sum(1 for r in records.values() if r["status"] != "COMPLETED"),
        "end_time": end_time,
        "avg_wait": sum(waits) / len(waits) if waits else 0.0,
        "max_wait": max(waits) if waits else 0.0,
        "utilization": util,
        "avg_queue_len": area_q / end_time if end_time > 0 else 0.0,
        "max_queue_len": max_q,
        "comparisons": eq.comparisons,
        "max_event_queue_size": eq.max_size,
        "audits": audits,
        "records": list(records.values()),
        "invariant_violations": violations,
    }


def generate_customers(n, arrival_rate=1.6, mean_service=1.0, seed=42):
    if n < 0 or arrival_rate <= 0 or mean_service <= 0:
        raise ValueError("n must be >= 0, rates must be > 0")
    rng = random.Random(seed)
    t, out = 0.0, []
    for i in range(n):
        if i > 0:
            t += rng.expovariate(arrival_rate)
        svc = max(0.001, round(rng.expovariate(1.0 / mean_service), 4))
        prio = rng.choices([0, 1, 2], weights=[0.15, 0.65, 0.20])[0]
        out.append(Customer(f"C{i:05d}", round(t, 4), svc, prio))
    return out


if __name__ == "__main__":
    sample = [Customer("C1", 0.0, 5.0, 2), Customer("C2", 2.0, 4.0, 1), Customer("C3", 3.0, 1.0, 0), Customer("C4", 6.0, 2.0, 1)]
    print("4-customer demo (1 server):")
    for pol in ("FIFO", "SJF", "PRIORITY"):
        res = simulate(sample, num_servers=1, policy=pol)
        print(f"  {pol:8s} -> avg wait: {res['avg_wait']:.2f}, max wait: {res['max_wait']:.2f}, utilization: {res['utilization']:.1%}")
