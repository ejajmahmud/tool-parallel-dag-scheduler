"""Core RAW/WAW/WAR hazard analysis and topological wave scheduler for LLM tool calls."""
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Set, Tuple


class CycleError(ValueError):
    """Raised when explicit or inferred tool dependencies form a cycle."""


@dataclass(frozen=True)
class ToolCallNode:
    """Single LLM-requested tool call with declared resource reads/writes."""

    call_id: str
    tool_name: str
    estimated_latency_ms: float = 50.0
    reads: Tuple[str, ...] = ()
    writes: Tuple[str, ...] = ()
    depends_on: Tuple[str, ...] = ()
    priority: int = 0

    def __post_init__(self) -> None:
        if not self.call_id.strip() or not self.tool_name.strip():
            raise ValueError("call_id and tool_name must be non-empty")
        if self.estimated_latency_ms < 0:
            raise ValueError("estimated_latency_ms must be non-negative")


@dataclass(frozen=True)
class ExecutionWave:
    """Single parallel execution barrier wave of dependency-ready tool calls."""

    wave_index: int
    call_ids: List[str]
    wave_latency_ms: float
    resources_read: List[str]
    resources_written: List[str]


@dataclass(frozen=True)
class SchedulePlan:
    """Compiled wave schedule with critical-path latency and speedup metrics."""

    waves: List[ExecutionWave]
    edges: Dict[str, List[str]]
    sequential_latency_ms: float
    critical_path_latency_ms: float
    scheduled_latency_ms: float
    speedup_factor: float
    critical_path_calls: List[str] = field(default_factory=list)


class ToolParallelScheduler:
    """Compiles ordered LLM tool calls into hazard-free parallel execution waves."""

    def __init__(self, max_concurrency: Optional[int] = None) -> None:
        if max_concurrency is not None and max_concurrency <= 0:
            raise ValueError("max_concurrency must be positive")
        self.max_concurrency = max_concurrency

    def compile(self, calls: Sequence[ToolCallNode]) -> SchedulePlan:
        """Infers RAW/WAW/WAR dependencies and schedules parallel execution waves."""
        if not calls:
            return SchedulePlan(
                waves=[],
                edges={},
                sequential_latency_ms=0.0,
                critical_path_latency_ms=0.0,
                scheduled_latency_ms=0.0,
                speedup_factor=1.0,
                critical_path_calls=[],
            )

        node_map: Dict[str, ToolCallNode] = {}
        order: List[str] = []
        for node in calls:
            if node.call_id in node_map:
                raise ValueError(f"Duplicate call_id: {node.call_id}")
            node_map[node.call_id] = node
            order.append(node.call_id)

        adj: Dict[str, Set[str]] = {cid: set() for cid in order}
        # Explicit dependencies
        for node in calls:
            for dep in node.depends_on:
                if dep not in node_map:
                    raise ValueError(f"Tool '{node.call_id}' depends_on unknown '{dep}'")
                if dep == node.call_id:
                    raise CycleError(f"Self-dependency cycle on '{node.call_id}'")
                adj[dep].add(node.call_id)

        # Inferred memory/resource data hazards in emission order (RAW, WAW, WAR; RAR allowed!)
        last_writer: Dict[str, str] = {}
        readers_since_write: Dict[str, List[str]] = defaultdict(list)

        for node in calls:
            cid = node.call_id
            for res in node.reads:
                if res in last_writer:
                    w = last_writer[res]
                    if w != cid:
                        adj[w].add(cid)  # RAW
                readers_since_write[res].append(cid)

            for res in node.writes:
                if res in last_writer:
                    w = last_writer[res]
                    if w != cid:
                        adj[w].add(cid)  # WAW
                for r in readers_since_write.get(res, []):
                    if r != cid:
                        adj[r].add(cid)  # WAR
                last_writer[res] = cid
                readers_since_write[res] = []

        # Compute in-degrees and detect cycles via Kahn's algorithm
        in_degree: Dict[str, int] = {cid: 0 for cid in order}
        for u, nbrs in adj.items():
            for v in nbrs:
                in_degree[v] += 1

        # Compute topological order + critical-path longest distances
        kahn_deg = dict(in_degree)
        q: deque[str] = deque(cid for cid in order if kahn_deg[cid] == 0)
        topo_order: List[str] = []
        while q:
            u = q.popleft()
            topo_order.append(u)
            for v in sorted(adj[u]):
                kahn_deg[v] -= 1
                if kahn_deg[v] == 0:
                    q.append(v)

        if len(topo_order) != len(order):
            raise CycleError("Dependency graph contains a cycle")

        # Critical path (longest latency path in DAG)
        dist: Dict[str, float] = {cid: node_map[cid].estimated_latency_ms for cid in order}
        pred: Dict[str, Optional[str]] = {cid: None for cid in order}
        for u in topo_order:
            for v in adj[u]:
                cand = dist[u] + node_map[v].estimated_latency_ms
                if cand > dist[v]:
                    dist[v] = cand
                    pred[v] = u

        end_node = max(topo_order, key=lambda cid: dist[cid])
        cp_latency = dist[end_node]
        cp_calls: List[str] = []
        cur: Optional[str] = end_node
        while cur is not None:
            cp_calls.append(cur)
            cur = pred[cur]
        cp_calls.reverse()

        # Wave compilation respecting max_concurrency (prioritize highest priority / critical cost)
        rem_deg = dict(in_degree)
        ready = [cid for cid in order if rem_deg[cid] == 0]
        waves: List[ExecutionWave] = []
        wave_idx = 0
        while ready:
            ready.sort(key=lambda cid: (-node_map[cid].priority, -node_map[cid].estimated_latency_ms, order.index(cid)))
            if self.max_concurrency is not None:
                batch = ready[: self.max_concurrency]
                ready = ready[self.max_concurrency :]
            else:
                batch = ready
                ready = []

            wave_lat = max(node_map[cid].estimated_latency_ms for cid in batch)
            r_set = sorted({r for cid in batch for r in node_map[cid].reads})
            w_set = sorted({w for cid in batch for w in node_map[cid].writes})
            waves.append(
                ExecutionWave(
                    wave_index=wave_idx,
                    call_ids=batch,
                    wave_latency_ms=round(wave_lat, 2),
                    resources_read=r_set,
                    resources_written=w_set,
                )
            )
            wave_idx += 1
            for u in batch:
                for v in adj[u]:
                    rem_deg[v] -= 1
                    if rem_deg[v] == 0:
                        ready.append(v)

        seq_latency = round(sum(n.estimated_latency_ms for n in calls), 2)
        sched_latency = round(sum(w.wave_latency_ms for w in waves), 2)
        speedup = round(seq_latency / sched_latency, 3) if sched_latency > 0 else 1.0
        return SchedulePlan(
            waves=waves,
            edges={u: sorted(nbrs) for u, nbrs in adj.items()},
            sequential_latency_ms=seq_latency,
            critical_path_latency_ms=round(cp_latency, 2),
            scheduled_latency_ms=sched_latency,
            speedup_factor=speedup,
            critical_path_calls=cp_calls,
        )
