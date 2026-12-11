"""Deterministic, single-threaded interleaving scheduler.

Real systems run these operations on different threads; here every operation
is broken into one-step callables and the scheduler chooses the next step
from a seeded PRNG. This reproduces all interesting race windows without
actual threads, so test results are fully reproducible.
"""

from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque


@dataclass
class Task:
    name: str
    steps: Deque[Callable[[], None | str]]
    steps_executed: int = 0


@dataclass
class Scheduler:
    seed: int = 0
    tasks: dict[str, Task] = field(default_factory=dict)
    log: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed)

    def add_task(self, name: str, steps: list[Callable[[], None | str]]) -> Task:
        if name in self.tasks:
            raise ValueError(f"task {name!r} already scheduled")
        task = Task(name=name, steps=deque(steps))
        self.tasks[name] = task
        return task

    def _runnable(self) -> list[Task]:
        return [
            task
            for task in self.tasks.values()
            if task.steps
        ]

    def run_once(self) -> bool:
        runnable = self._runnable()
        if not runnable:
            return False
        task = self._rng.choice(runnable)
        step = task.steps.popleft()
        result = step()
        task.steps_executed += 1
        note = result if isinstance(result, str) else ""
        self.log.append(f"{task.name}:{task.steps_executed}:{note}")
        return True

    def run_until_done(self, max_steps: int = 100_000) -> None:
        steps = 0
        while steps < max_steps:
            if not self.run_once():
                break
            steps += 1
        if steps >= max_steps and self._runnable():
            raise RuntimeError("scheduler did not converge within step budget")

    def run_interleaved(self, task_steps: dict[str, list],
                        max_steps: int = 100_000) -> list[str]:
        """Register several task step lists and interleave them by seed.

        Returns the ordered log of executed steps, which tests can assert on
        to prove specific race windows were actually exercised.
        """
        for name, steps in task_steps.items():
            self.add_task(name, steps)
        self.run_until_done(max_steps=max_steps)
        return list(self.log)

    @property
    def total_steps(self) -> int:
        return sum(task.steps_executed for task in self.tasks.values())
