"""Focused checks for benchmark accounting. These do not start a server."""

from concurrent.futures import ThreadPoolExecutor
import socket
from threading import Event
import unittest
from unittest.mock import patch

import run


SECOND = run.NS_PER_SECOND


class BenchmarkAccountingTests(unittest.TestCase):
    def test_histogram_nearest_rank_merge_and_overflow(self):
        first = run.Histogram()
        second = run.Histogram()
        self.assertIsNone(first.summary()["median_ms"])
        for _ in range(95):
            first.add(1_000)
        for _ in range(4):
            second.add(1_001)
        second.add(run.LATENCY_BOUNDS_NS[-1] + 1)
        first.merge(second)

        summary = first.summary(include_buckets=True)
        self.assertEqual(summary["samples"], 100)
        self.assertEqual(summary["median_ms"], 0.001)
        self.assertEqual(summary["p95_ms"], 0.001)
        self.assertEqual(summary["p99_ms"], 0.002)
        self.assertEqual(summary["overflow_samples"], 1)
        self.assertEqual(summary["bucket_counts"][len(run.LATENCY_BOUNDS_NS)], 1)

        overflow = run.Histogram()
        overflow.add(run.LATENCY_BOUNDS_NS[-1] + 1)
        self.assertIsNone(overflow.summary()["p99_ms"])

    def test_busyness_and_command_outcomes_have_distinct_totals(self):
        stats = run.Metrics()
        stats.responses["BUSY"] += 1
        stats.record_reply("STATS", "STATS", 10_000)
        stats.record_reply("PUSH", "FULL", 20_000)
        stats.record_reply("POP", "EMPTY", 30_000)
        stats.record_reply("STATS", "TIMEOUT", 40_000)
        stats.record_reply("PUSH", "BAD_REQUEST", 50_000)

        summary = stats.summary(10)
        self.assertEqual(summary["completed_operations"], 5)
        self.assertEqual(summary["successful_operations"], 1)
        self.assertEqual(summary["completed_operations_per_second"], 0.5)
        self.assertEqual(summary["successful_operations_per_second"], 0.1)
        self.assertEqual(summary["timeouts_by_stage"], {"server_read": 1})
        self.assertEqual(summary["errors_by_kind"], {"server_BAD_REQUEST": 1})
        self.assertEqual(summary["latency"]["completed_operations"]["samples"], 5)
        self.assertEqual(summary["latency"]["successful_operations"]["samples"], 1)

    def test_window_excludes_boundary_replies_and_drain_time(self):
        start, cutoff = 100 * SECOND, 110 * SECOND

        def work(_, phase):
            self.assertEqual(phase.cutoff, cutoff)
            self.assertTrue(phase.record_attempt(start + 1))
            phase.at(start + 1).sent += 1
            phase.at(start + 10_000).record_reply("STATS", "STATS", 10_000)
            self.assertTrue(phase.record_attempt(cutoff - 1))
            phase.at(cutoff).sent += 1
            phase.at(cutoff).record_reply("STATS", "STATS", 1)
            self.assertFalse(phase.record_attempt(cutoff))
            return "window_elapsed"

        with ThreadPoolExecutor(max_workers=1) as pool:
            with patch.object(run.time, "perf_counter_ns", side_effect=[start, cutoff + SECOND]):
                result = run.parallel_phase(pool, 1, work, Event(), window_ns=10 * SECOND)

        self.assertEqual(result["duration_seconds"], 10)
        self.assertEqual(result["drain_seconds"], 1)
        self.assertEqual(result["attempted_operations"], 2)
        self.assertEqual(result["sent_operations"], 1)
        self.assertEqual(result["completed_operations_per_second"], 0.1)
        self.assertEqual(result["after_cutoff"]["completed_operations"], 1)
        self.assertEqual(result["after_cutoff"]["sent_operations"], 1)
        self.assertEqual(result["latency"]["completed_operations"]["samples"], 1)

    def test_phase_that_loses_its_clients_reports_a_short_window(self):
        with ThreadPoolExecutor(max_workers=1) as pool:
            with patch.object(run.time, "perf_counter_ns", side_effect=[SECOND, 2 * SECOND]):
                result = run.parallel_phase(pool, 1, lambda *_: "no_session", Event(),
                                            window_ns=10 * SECOND)

        self.assertEqual(result["target_duration_seconds"], 10)
        self.assertEqual(result["duration_seconds"], 1)
        self.assertEqual(result["client_stop_reasons"], {"no_session": 1})
        self.assertEqual(result["clients_with_attempts"], 0)
        self.assertEqual(result["completed_operations"], 0)

    def test_client_timeout_is_not_a_command_completion(self):
        phase = run.ClientPhase(timed=True)
        phase.cutoff = 100
        with patch.object(run.time, "perf_counter_ns", side_effect=[99, 100]):
            phase.record_failure("response_read", socket.timeout())
            phase.record_failure("admission_read", socket.timeout())
        self.assertEqual(phase.during.timeouts, {"response_read": 1})
        self.assertEqual(phase.after.timeouts, {"admission_read": 1})
        self.assertEqual(phase.during.completed, 0)
        self.assertEqual(phase.after.completed, 0)
        self.assertEqual(phase.during.errors, {})


if __name__ == "__main__":
    unittest.main()
