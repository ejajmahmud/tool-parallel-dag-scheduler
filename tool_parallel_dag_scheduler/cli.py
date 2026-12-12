"""CLI entrypoint for tool-parallel-dag-scheduler."""
import argparse
import json
import sys
from typing import List, Optional

from .core import CycleError, ToolCallNode, ToolParallelScheduler


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tool-parallel-dag-scheduler",
        description="Compile LLM tool calls with read/write dependencies into parallel execution waves.",
    )
    parser.add_argument("--max-concurrency", type=int, default=4, help="Maximum concurrent tool calls per wave")
    args = parser.parse_args(argv)

    if args.max_concurrency <= 0:
        print(json.dumps({"error": "max-concurrency must be positive"}))
        return 1

    calls = [
        ToolCallNode("c1", "read_file", 45.0, reads=("app.py",)),
        ToolCallNode("c2", "read_file", 60.0, reads=("config.json",)),
        ToolCallNode("c3", "read_file", 35.0, reads=("app.py",)),
        ToolCallNode("c4", "edit_file", 40.0, reads=("config.json",), writes=("app.py",)),
        ToolCallNode("c5", "run_tests", 80.0, reads=("app.py", "config.json")),
    ]
    try:
        plan = ToolParallelScheduler(max_concurrency=args.max_concurrency).compile(calls)
    except (ValueError, CycleError) as exc:
        print(json.dumps({"error": str(exc)}))
        return 1

    out = {
        "sequential_latency_ms": plan.sequential_latency_ms,
        "scheduled_latency_ms": plan.scheduled_latency_ms,
        "critical_path_latency_ms": plan.critical_path_latency_ms,
        "speedup_factor": plan.speedup_factor,
        "critical_path_calls": plan.critical_path_calls,
        "waves": [
            {"wave": w.wave_index, "calls": w.call_ids, "latency_ms": w.wave_latency_ms}
            for w in plan.waves
        ],
    }
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
