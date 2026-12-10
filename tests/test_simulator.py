# validation tests for case study 84 (run: python3 -m unittest test_simulator.py -v)

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.simulator import Customer, ScheduledEvent, generate_customers, simulate


class TestEventSimulation(unittest.TestCase):
    def test_hand_worked_fifo(self):
        # manual check: c1(0,5), c2(2,4), c3(3,1), c4(6,2) -> waits 0,3,6,4 -> avg 3.25
        customers = [
            Customer("C1", 0.0, 5.0, 2),
            Customer("C2", 2.0, 4.0, 1),
            Customer("C3", 3.0, 1.0, 0),
            Customer("C4", 6.0, 2.0, 1),
        ]
        for qtype in ("heap", "list"):
            res = simulate(customers, num_servers=1, policy="FIFO", queue_type=qtype)
            self.assertEqual(res["invariant_violations"], [])
            self.assertEqual(res["served_count"], 4)
            self.assertAlmostEqual(res["end_time"], 12.0)
            self.assertAlmostEqual(res["avg_wait"], 3.25)
            self.assertAlmostEqual(res["max_wait"], 6.0)
            self.assertAlmostEqual(res["utilization"], 1.0)

    def test_hand_worked_sjf_and_tie_break(self):
        # at t=6.0, completion_first gives avg_wait=2.50 while arrival_first gives 2.00
        customers = [Customer("C1", 0.0, 5.0), Customer("C2", 2.0, 4.0), Customer("C3", 3.0, 1.0), Customer("C4", 6.0, 2.0)]
        r_comp = simulate(customers, num_servers=1, policy="SJF", tie_break="completion_first")
        r_arr = simulate(customers, num_servers=1, policy="SJF", tie_break="arrival_first")
        self.assertAlmostEqual(r_comp["avg_wait"], 2.50)
        self.assertAlmostEqual(r_arr["avg_wait"], 2.00)

    def test_scheduled_maintenance_and_audit(self):
        # 2 servers, server 1 pauses from t=2..6 (after finishing a2 at t=4), audit at t=5
        customers = [Customer("A1", 0.0, 6.0), Customer("A2", 1.0, 3.0), Customer("A3", 2.0, 2.0)]
        sched = [
            ScheduledEvent("M_START", 2.0, "MAINTENANCE_START", server_id=1),
            ScheduledEvent("AUD_5", 5.0, "AUDIT"),
            ScheduledEvent("M_END", 6.0, "MAINTENANCE_END", server_id=1),
        ]
        res = simulate(customers, sched, num_servers=2, policy="FIFO")
        self.assertEqual(res["invariant_violations"], [])
        self.assertAlmostEqual(res["end_time"], 8.0)
        self.assertAlmostEqual(res["utilization"], 11.0 / 16.0)
        self.assertEqual(res["audits"][0]["queue_length"], 1)
        self.assertEqual(res["audits"][0]["paused_servers"], 1)

    def test_empty_minimal_and_zero_service(self):
        # boundary cases: empty input, 1 customer, and 0-duration service
        empty = simulate([])
        self.assertEqual(empty["served_count"], 0)
        self.assertEqual(empty["avg_wait"], 0.0)
        self.assertEqual(empty["utilization"], 0.0)
        self.assertEqual(empty["invariant_violations"], [])

        one = simulate([Customer("ONLY", 0.0, 5.0)])
        self.assertEqual(one["served_count"], 1)
        self.assertEqual(one["utilization"], 1.0)

        zero = simulate([Customer("Z1", 4.0, 0.0)])
        self.assertEqual(zero["served_count"], 1)
        self.assertEqual(zero["avg_wait"], 0.0)
        self.assertEqual(zero["utilization"], 0.0)

    def test_unreachable_and_bad_inputs(self):
        # all servers paused permanently -> customers stay uncompleted cleanly
        res = simulate(
            [Customer("U1", 1.0, 3.0), Customer("U2", 2.0, 2.0)],
            [ScheduledEvent("LOCK", 0.0, "MAINTENANCE_START", server_id=None)],
            num_servers=2,
            horizon=10.0,
        )
        self.assertEqual(res["served_count"], 0)
        self.assertEqual(res["uncompleted_count"], 2)
        self.assertEqual(res["invariant_violations"], [])

        # invalid args should raise ValueError clearly
        with self.assertRaises(ValueError):
            simulate([], num_servers=0)
        with self.assertRaises(ValueError):
            simulate([Customer("NEG", -1.0, 2.0)])
        with self.assertRaises(ValueError):
            simulate([Customer("DUP", 1.0, 1.0), Customer("DUP", 2.0, 1.0)])

    def test_ties_and_large_timestamps(self):
        # 25 arrivals at t=0 must keep exact fifo order
        batch = [Customer(f"S{i:02d}", 0.0, 1.0) for i in range(25)]
        rh = simulate(batch, num_servers=1, policy="FIFO", queue_type="heap")
        rl = simulate(batch, num_servers=1, policy="FIFO", queue_type="list")
        order = [r["customer_id"] for r in sorted(rh["records"], key=lambda r: r["start_time"])]
        self.assertEqual(order, [f"S{i:02d}" for i in range(25)])
        self.assertAlmostEqual(rh["avg_wait"], 12.0)
        self.assertAlmostEqual(rl["avg_wait"], 12.0)

        # large timestamp boundary
        large = [Customer("L1", 1_000_000_000.0, 2.5), Customer("L2", 1_000_000_000.0 + 1e-6, 1.5)]
        rlarge = simulate(large)
        self.assertEqual(rlarge["invariant_violations"], [])
        self.assertEqual(rlarge["served_count"], 2)

    def test_heap_vs_list_equivalence(self):
        # heap and list scan must give identical results across all policies and modes
        customers = generate_customers(200, arrival_rate=1.8, mean_service=1.0, seed=7)
        sched = [ScheduledEvent("AUD", 40.0, "AUDIT")]
        for pol in ("FIFO", "SJF", "PRIORITY"):
            for streaming in (False, True):
                rh = simulate(customers, sched, num_servers=2, policy=pol, queue_type="heap", streaming=streaming)
                rl = simulate(customers, sched, num_servers=2, policy=pol, queue_type="list", streaming=streaming)
                self.assertEqual(rh["invariant_violations"], [])
                self.assertAlmostEqual(rh["avg_wait"], rl["avg_wait"], places=9)
                self.assertAlmostEqual(rh["utilization"], rl["utilization"], places=9)
                self.assertEqual(rh["audits"], rl["audits"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
