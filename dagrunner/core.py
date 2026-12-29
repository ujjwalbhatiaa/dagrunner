"""DAG workflow execution engine.

A workflow is a directed acyclic graph of tasks. The engine:

* validates the graph (unknown dependencies, cycles) before running,
* schedules tasks topologically, running independent tasks in
  parallel on a bounded thread pool (``max_workers``),
* retries failed tasks with exponential backoff,
* enforces per-task timeouts,
* propagates failure: dependents of a failed task are *skipped*,
  never run with missing inputs, while unrelated branches continue,
* persists run state to JSON after every transition, so an
  interrupted run can be resumed without re-running finished work.

Tasks are Python callables (library API) or shell commands (JSON
spec / CLI). Shell tasks run via ``subprocess`` and their stdout is
captured into the run report; callable return values are recorded
when JSON-serializable.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence

# Task statuses
PENDING = "pending"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
SKIPPED = "skipped"
TIMED_OUT = "timed_out"

TERMINAL = {SUCCEEDED, FAILED, SKIPPED, TIMED_OUT}
_BAD = {FAILED, SKIPPED, TIMED_OUT}


class DAGError(ValueError):
    """Raised for invalid workflow definitions (cycles, bad deps)."""


@dataclass
class Task:
    """One unit of work. Exactly one of ``func`` / ``command`` is set."""

    name: str
    func: Optional[Callable[[], object]] = None
    command: Optional[Sequence[str]] = None
    depends_on: List[str] = field(default_factory=list)
    retries: int = 0  # extra attempts after the first failure
    retry_delay: float = 0.5  # base seconds; doubled each retry
    retry_max_delay: float = 30.0
    timeout: Optional[float] = None  # seconds per attempt

    def __post_init__(self):
        if (self.func is None) == (self.command is None):
            raise DAGError(f"task {self.name!r}: set exactly one of func/command")
        if self.retries < 0:
            raise DAGError(f"task {self.name!r}: retries must be >= 0")


@dataclass
class TaskResult:
    name: str
    status: str = PENDING
    attempts: int = 0
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    duration: Optional[float] = None
    error: Optional[str] = None
    output: object = None

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "status": self.status,
            "attempts": self.attempts,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": self.duration,
            "error": self.error,
            "output": self.output,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "TaskResult":
        return cls(**{k: data.get(k) for k in cls.__dataclass_fields__})


@dataclass
class RunReport:
    run_id: str
    workflow: str
    started_at: float
    finished_at: Optional[float] = None
    results: Dict[str, TaskResult] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return all(r.status == SUCCEEDED for r in self.results.values())

    def counts(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for result in self.results.values():
            counts[result.status] = counts.get(result.status, 0) + 1
        return counts

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "workflow": self.workflow,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": None if self.finished_at is None else self.finished_at - self.started_at,
            "succeeded": self.succeeded,
            "counts": self.counts(),
            "tasks": {name: r.to_dict() for name, r in self.results.items()},
        }

    def summary(self) -> str:
        lines = [f"workflow {self.workflow!r} run {self.run_id}"]
        for name in sorted(self.results):
            r = self.results[name]
            dur = "-" if r.duration is None else f"{r.duration:.3f}s"
            extra = f" attempts={r.attempts}" if r.attempts > 1 else ""
            err = f" error={r.error}" if r.error else ""
            lines.append(f"  {name:<24} {r.status:<10} {dur}{extra}{err}")
        counts = ", ".join(f"{k}={v}" for k, v in sorted(self.counts().items()))
        lines.append(f"  -> {'SUCCESS' if self.succeeded else 'FAILED'} ({counts})")
        return "\n".join(lines)


class DAG:
    """A validated collection of tasks with dependency edges."""

    def __init__(self, name: str = "workflow") -> None:
        self.name = name
        self.tasks: Dict[str, Task] = {}

    def add(self, task: Task) -> Task:
        if task.name in self.tasks:
            raise DAGError(f"duplicate task name {task.name!r}")
        self.tasks[task.name] = task
        return task

    def task(self, name: str, depends_on=(), **kwargs):
        """Decorator: register a function as a task."""
        def decorator(func):
            self.add(Task(name=name, func=func, depends_on=list(depends_on), **kwargs))
            return func
        return decorator

    def validate(self) -> None:
        for task in self.tasks.values():
            for dep in task.depends_on:
                if dep not in self.tasks:
                    raise DAGError(f"task {task.name!r} depends on unknown task {dep!r}")
                if dep == task.name:
                    raise DAGError(f"task {task.name!r} depends on itself")
        self.topological_order()  # raises on cycle

    def topological_order(self) -> List[str]:
        """Kahn's algorithm; deterministic (alphabetical tie-break)."""
        indegree = {name: 0 for name in self.tasks}
        dependents: Dict[str, List[str]] = {name: [] for name in self.tasks}
        for task in self.tasks.values():
            for dep in task.depends_on:
                if dep in self.tasks:
                    indegree[task.name] += 1
                    dependents[dep].append(task.name)
        ready = sorted(name for name, deg in indegree.items() if deg == 0)
        order: List[str] = []
        while ready:
            name = ready.pop(0)
            order.append(name)
            newly = []
            for child in dependents[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    newly.append(child)
            ready = sorted(ready + newly)
        if len(order) != len(self.tasks):
            remaining = sorted(set(self.tasks) - set(order))
            raise DAGError(f"dependency cycle detected involving: {', '.join(remaining)}")
        return order

    @classmethod
    def from_dict(cls, spec: dict) -> "DAG":
        """Build from a JSON-style spec: {"name": ..., "tasks": [...]}.

        Each task: {"name", "command": [argv...], "depends_on": [...],
        "retries": int, "retry_delay": float, "timeout": float}.
        """
        dag = cls(name=spec.get("name", "workflow"))
        for entry in spec.get("tasks", []):
            dag.add(Task(
                name=entry["name"],
                command=entry.get("command"),
                depends_on=list(entry.get("depends_on", [])),
                retries=int(entry.get("retries", 0)),
                retry_delay=float(entry.get("retry_delay", 0.5)),
                timeout=entry.get("timeout"),
            ))
        dag.validate()
        return dag

    @classmethod
    def from_json_file(cls, path: str) -> "DAG":
        with open(path, "r", encoding="utf-8") as fh:
            return cls.from_dict(json.load(fh))


class Runner:
    """Executes a DAG with bounded parallelism and persistent state."""

    def __init__(
        self,
        max_workers: int = 4,
        state_path: Optional[str] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self.max_workers = max_workers
        self.state_path = state_path
        self._sleep = sleep
        self._state_lock = threading.Lock()

    # -- state persistence -------------------------------------------------
    def _save_state(self, report: RunReport) -> None:
        if not self.state_path:
            return
        with self._state_lock:
            tmp = self.state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(report.to_dict(), fh, indent=2, default=str)
            os.replace(tmp, self.state_path)  # atomic: never a torn state file

    def _load_state(self) -> Optional[dict]:
        if self.state_path and os.path.exists(self.state_path):
            with open(self.state_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        return None

    # -- execution ---------------------------------------------------------
    def run(self, dag: DAG, resume: bool = False) -> RunReport:
        dag.validate()
        report = RunReport(
            run_id=uuid.uuid4().hex[:12],
            workflow=dag.name,
            started_at=time.time(),
            results={name: TaskResult(name=name) for name in dag.tasks},
        )
        if resume:
            previous = self._load_state()
            if previous:
                report.run_id = previous.get("run_id", report.run_id)
                for name, saved in previous.get("tasks", {}).items():
                    if name in report.results and saved.get("status") == SUCCEEDED:
                        # Finished work is never re-run on resume.
                        report.results[name] = TaskResult.from_dict(saved)
        self._save_state(report)

        pending = {n for n, r in report.results.items() if r.status == PENDING}
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            futures = {}  # future -> (task_name, deadline-or-None)
            while pending or futures:
                # Skip propagation: a task whose dependency failed,
                # timed out, or was skipped can never run.
                for name in sorted(pending):
                    deps = dag.tasks[name].depends_on
                    if any(report.results[d].status in _BAD for d in deps):
                        result = report.results[name]
                        result.status = SKIPPED
                        result.finished_at = time.time()
                        result.error = "dependency did not succeed"
                        pending.discard(name)
                        self._save_state(report)
                # Launch every task whose dependencies all succeeded.
                for name in sorted(pending):
                    deps = dag.tasks[name].depends_on
                    if all(report.results[d].status == SUCCEEDED for d in deps):
                        task = dag.tasks[name]
                        report.results[name].status = RUNNING
                        report.results[name].started_at = time.time()
                        future = pool.submit(self._execute, task, report.results[name])
                        futures[future] = name
                        pending.discard(name)
                        self._save_state(report)
                if not futures:
                    if pending:  # unreachable after validate(); fail loudly
                        raise DAGError(f"unschedulable tasks remain: {sorted(pending)}")
                    break
                # Wait for at least one completion (poll: timeouts are
                # enforced inside _execute, so this just paces the loop).
                done = [f for f in futures if f.done()]
                if not done:
                    time.sleep(0.005)
                    continue
                for future in done:
                    name = futures.pop(future)
                    future.result()  # _execute records outcomes; never raises
                    self._save_state(report)

        report.finished_at = time.time()
        self._save_state(report)
        return report

    def _execute(self, task: Task, result: TaskResult) -> None:
        """Run one task with retries/backoff; record outcome in result."""
        start = time.time()
        delay = task.retry_delay
        while True:
            result.attempts += 1
            try:
                output = self._attempt(task)
            except subprocess.TimeoutExpired:
                result.status = TIMED_OUT
                result.error = f"timed out after {task.timeout}s"
                break
            except Exception as exc:  # task failure: maybe retry
                result.error = f"{type(exc).__name__}: {exc}"
                if result.attempts > task.retries:
                    result.status = FAILED
                    break
                self._sleep(delay)
                delay = min(delay * 2, task.retry_max_delay)
                continue
            result.status = SUCCEEDED
            result.error = None
            result.output = output
            break
        result.finished_at = time.time()
        result.duration = result.finished_at - start

    def _attempt(self, task: Task):
        if task.command is not None:
            proc = subprocess.run(
                list(task.command),
                capture_output=True,
                text=True,
                timeout=task.timeout,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"exit code {proc.returncode}: {proc.stderr.strip()[:500]}"
                )
            return proc.stdout.strip()
        # Callable: enforce timeout by running it on a helper thread.
        # (Python cannot kill a running thread; on timeout the attempt
        # is abandoned and marked timed out, the thread is daemonized
        # so it cannot block interpreter exit. Documented limitation.)
        if task.timeout is None:
            return _jsonable(task.func())
        box: Dict[str, object] = {}

        def target():
            try:
                box["value"] = task.func()
            except BaseException as exc:  # noqa: BLE001 - re-raised below
                box["error"] = exc

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        thread.join(task.timeout)
        if thread.is_alive():
            raise subprocess.TimeoutExpired(cmd=task.name, timeout=task.timeout)
        if "error" in box:
            raise box["error"]  # type: ignore[misc]
        return _jsonable(box.get("value"))


def _jsonable(value):
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        return repr(value)
