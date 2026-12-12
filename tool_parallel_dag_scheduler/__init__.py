"""Tool Parallel DAG Scheduler: data-hazard-safe wave compilation for LLM tool batches."""
from .core import (
    CycleError,
    ExecutionWave,
    SchedulePlan,
    ToolCallNode,
    ToolParallelScheduler,
)

__version__ = "0.1.0"
__all__ = [
    "CycleError",
    "ExecutionWave",
    "SchedulePlan",
    "ToolCallNode",
    "ToolParallelScheduler",
]
