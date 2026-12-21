#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Shared bounded exponential backoff helper for Python tooling under `scripts/` (#2090).

Mirrors `tools/xtask/retry-backoff-domain` so Python retry and polling loops share one
bounded, overflow-safe exponential backoff schedule with attempt and cumulative wait caps.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class BackoffPolicy:
    """Configuration for bounded exponential backoff (durations in seconds)."""

    initial_delay: float
    max_delay: float
    multiplier: float = 2.0
    max_attempts: int = 0
    max_total_wait: float | None = None

    def __post_init__(self) -> None:
        for name, value in (
            ("initial_delay", self.initial_delay),
            ("max_delay", self.max_delay),
            ("multiplier", self.multiplier),
        ):
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be a finite non-negative number, got {value!r}")
        if self.max_attempts < 0:
            raise ValueError(f"max_attempts must be >= 0, got {self.max_attempts!r}")
        if self.max_total_wait is not None and (not math.isfinite(self.max_total_wait) or self.max_total_wait < 0):
            raise ValueError(f"max_total_wait must be a finite non-negative number, got {self.max_total_wait!r}")


def clamp_delay(delay: float, max_delay: float) -> float:
    """Clamp `delay` to `[0.0, max_delay]`."""
    bound = max(0.0, max_delay)
    if delay <= 0.0:
        return 0.0
    return delay if delay < bound else bound


def cap_to_remaining(delay: float, remaining: float | None) -> float:
    """Cap `delay` to `remaining` when an outer deadline budget is supplied."""
    if remaining is None:
        return max(0.0, delay)
    return clamp_delay(delay, remaining)


def next_step_delay(current: float, max_delay: float, multiplier: float = 2.0) -> float:
    """Advance one backoff step without exceeding `max_delay` or overflowing."""
    bound = max(0.0, max_delay)
    clamped = clamp_delay(current, bound)
    if multiplier <= 1.0 or clamped == 0.0 or clamped >= bound:
        return clamped
    threshold = bound / multiplier
    if clamped > threshold:
        return bound
    return min(bound, clamped * multiplier)


def delay_for_attempt(initial_delay: float, max_delay: float, multiplier: float, attempt: int) -> float:
    """Return the capped delay for zero-based retry/poll step `attempt`."""
    if attempt < 0:
        raise ValueError(f"attempt must be >= 0, got {attempt!r}")
    bound = max(0.0, max_delay)
    delay = clamp_delay(initial_delay, bound)
    if multiplier <= 1.0 or delay == 0.0 or delay >= bound:
        return delay
    for _ in range(attempt):
        nxt = next_step_delay(delay, bound, multiplier)
        if nxt == delay:
            break
        delay = nxt
    return delay


def plan_step_wait(
    policy: BackoffPolicy,
    attempt_index: int,
    current_delay: float,
    total_waited: float = 0.0,
    remaining: float | None = None,
) -> float | None:
    """Plan one wait given `current_delay`, enforcing attempt, total-wait, and deadline caps."""
    if attempt_index < 0:
        raise ValueError(f"attempt_index must be >= 0, got {attempt_index!r}")
    if policy.max_attempts > 0 and (policy.max_attempts <= 1 or attempt_index >= policy.max_attempts - 1):
        return None
    delay = clamp_delay(current_delay, policy.max_delay)
    if policy.max_total_wait is not None:
        if total_waited >= policy.max_total_wait:
            return None
        delay = clamp_delay(delay, policy.max_total_wait - total_waited)
    return cap_to_remaining(delay, remaining)


def plan_wait(
    policy: BackoffPolicy, attempt_index: int, total_waited: float = 0.0, remaining: float | None = None
) -> float | None:
    """Plan the wait for zero-based `attempt_index` directly from `policy`."""
    step_delay = delay_for_attempt(policy.initial_delay, policy.max_delay, policy.multiplier, attempt_index)
    return plan_step_wait(policy, attempt_index, step_delay, total_waited, remaining)


class BackoffSchedule:
    """Stateful cursor advancing through a `BackoffPolicy` step by step."""

    def __init__(self, policy: BackoffPolicy) -> None:
        self._policy = policy
        self._current = clamp_delay(policy.initial_delay, policy.max_delay)
        self._attempt_index = 0
        self._total_waited = 0.0

    @property
    def policy(self) -> BackoffPolicy:
        return self._policy

    @property
    def total_waited(self) -> float:
        return self._total_waited

    @property
    def retries_planned(self) -> int:
        return self._attempt_index

    def reset(self) -> None:
        self._current = clamp_delay(self._policy.initial_delay, self._policy.max_delay)
        self._attempt_index = 0
        self._total_waited = 0.0

    def next_delay(self, remaining: float | None = None) -> float | None:
        wait = plan_step_wait(self._policy, self._attempt_index, self._current, self._total_waited, remaining)
        if wait is None:
            return None
        self._current = next_step_delay(self._current, self._policy.max_delay, self._policy.multiplier)
        self._attempt_index += 1
        self._total_waited += wait
        return wait
