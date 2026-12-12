"""Unit tests for tool-parallel-dag-scheduler."""
import io
import json
import unittest
from contextlib import redirect_stdout

from tool_parallel_dag_scheduler import (
    CycleError,
    ToolCallNode,
    ToolParallelScheduler,
)
from tool_parallel_dag_scheduler.cli import main


class TestToolParallelDagScheduler(unittest.TestCase):
    def test_concurrent_reads_and_war_raw_ordering(self) -> None:
        calls = [
            ToolCallNode("r1", "read", 40.0, reads=("doc",)),
            ToolCallNode("r2", "read", 50.0, reads=("doc",)),
            ToolCallNode("w1", "write", 30.0, writes=("doc",)),
            ToolCallNode("r3", "read", 20.0, reads=("doc",)),
        ]
        plan = ToolParallelScheduler().compile(calls)
        self.assertEqual([w.call_ids for w in plan.waves], [["r2", "r1"], ["w1"], ["r3"]])
        self.assertEqual(plan.sequential_latency_ms, 140.0)
        self.assertEqual(plan.scheduled_latency_ms, 100.0)
        self.assertEqual(plan.critical_path_calls, ["r2", "w1", "r3"])

    def test_max_concurrency_splits_wide_wave(self) -> None:
        calls = [
            ToolCallNode("a", "t", 10.0, reads=("f1",)),
            ToolCallNode("b", "t", 30.0, reads=("f2",)),
            ToolCallNode("c", "t", 20.0, reads=("f3",)),
        ]
        plan = ToolParallelScheduler(max_concurrency=2).compile(calls)
        self.assertEqual(len(plan.waves), 2)
        self.assertEqual(len(plan.waves[0].call_ids), 2)
        self.assertEqual(plan.waves[0].call_ids, ["b", "c"])

    def test_waw_dependency_enforced(self) -> None:
        calls = [
            ToolCallNode("w1", "write", 25.0, writes=("db",)),
            ToolCallNode("w2", "write", 25.0, writes=("db",)),
        ]
        plan = ToolParallelScheduler().compile(calls)
        self.assertEqual([w.call_ids for w in plan.waves], [["w1"], ["w2"]])

    def test_cycle_detection_and_validation(self) -> None:
        cyclic = [
            ToolCallNode("a", "t", 10.0, depends_on=("b",)),
            ToolCallNode("b", "t", 10.0, depends_on=("a",)),
        ]
        with self.assertRaises(CycleError):
            ToolParallelScheduler().compile(cyclic)
        with self.assertRaises(ValueError):
            ToolParallelScheduler(max_concurrency=0)
        with self.assertRaises(ValueError):
            ToolParallelScheduler().compile([ToolCallNode("a", "t", depends_on=("missing",))])

    def test_empty_batch(self) -> None:
        plan = ToolParallelScheduler().compile([])
        self.assertEqual(plan.waves, [])
        self.assertEqual(plan.speedup_factor, 1.0)

    def test_cli_main(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--max-concurrency", "2"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertGreater(data["speedup_factor"], 1.0)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(main(["--max-concurrency", "0"]), 1)
