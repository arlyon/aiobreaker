import asyncio
from datetime import timedelta
from typing import List, Tuple

import pytest
from pytest import mark, raises

from aiobreaker import CircuitBreaker, CircuitBreakerError
from aiobreaker.listener import CircuitBreakerListener
from aiobreaker.state import CircuitBreakerState
from test.util import DummyException

pytestmark = mark.asyncio


class ConcurrencyStateTrackingListener(CircuitBreakerListener):
    """
    Test listener that tracks state changes, call attempts, and success/failure
    events under concurrent execution.
    """

    def __init__(self):
        self.state_changes: List[Tuple[CircuitBreakerState, CircuitBreakerState]] = []
        self.before_call_count: int = 0
        self.success_count: int = 0
        self.failure_count: int = 0

    def state_change(self, breaker, old_state, new_state):
        self.state_changes.append((old_state.state, new_state.state))

    def before_call(self, breaker, func, *args, **kwargs):
        self.before_call_count += 1

    def success(self, breaker):
        self.success_count += 1

    def failure(self, breaker, exception):
        self.failure_count += 1


async def test_concurrent_50_calls_atomic_trip_and_single_state_change(storage):
    """
    Test atomic transition to OPEN state and single listener notification
    under 50 concurrent coroutines.
    """
    listener = ConcurrencyStateTrackingListener()
    breaker = CircuitBreaker(
        fail_max=5,
        timeout_duration=timedelta(seconds=60),
        state_storage=storage,
        listeners=[listener]
    )

    async def failing_worker(task_id: int):
        await asyncio.sleep(0.005)
        raise DummyException(task_id)

    results = await asyncio.gather(
        *[breaker.call_async(failing_worker, i) for i in range(50)],
        return_exceptions=True
    )

    assert breaker.current_state == CircuitBreakerState.OPEN

    closed_to_open_transitions = [
        t for t in listener.state_changes
        if t == (CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN)
    ]
    assert len(closed_to_open_transitions) == 1, (
        f"CLOSED -> OPEN transition must be notified exactly once, got {len(closed_to_open_transitions)}"
    )

    dummy_errors = [r for r in results if isinstance(r, DummyException)]
    circuit_errors = [r for r in results if isinstance(r, CircuitBreakerError)]
    assert len(dummy_errors) + len(circuit_errors) == 50
    assert len(dummy_errors) >= 1


async def test_concurrent_counter_integrity_under_storm(storage):
    """
    Test counter integrity and listener notification deduplication
    under concurrent failure storm.
    """
    listener = ConcurrencyStateTrackingListener()
    breaker = CircuitBreaker(
        fail_max=10,
        timeout_duration=timedelta(seconds=60),
        state_storage=storage,
        listeners=[listener]
    )

    async def failing_worker():
        await asyncio.sleep(0.002)
        raise DummyException()

    await asyncio.gather(
        *[breaker.call_async(failing_worker) for _ in range(50)],
        return_exceptions=True
    )

    assert breaker.current_state == CircuitBreakerState.OPEN
    assert [
        t for t in listener.state_changes
        if t == (CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN)
    ] == [(CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN)]


async def test_concurrent_half_open_single_in_flight_trial(storage):
    """
    Test single in-flight trial call guard in HALF_OPEN state with fail-fast
    rejection of concurrent callers.
    """
    listener = ConcurrencyStateTrackingListener()
    timeout = timedelta(milliseconds=50)
    breaker = CircuitBreaker(
        fail_max=2,
        timeout_duration=timeout,
        state_storage=storage,
        listeners=[listener]
    )

    async def failing_target():
        await asyncio.sleep(0.001)
        raise DummyException()

    for _ in range(2):
        with raises((DummyException, CircuitBreakerError)):
            await breaker.call_async(failing_target)
    assert breaker.current_state == CircuitBreakerState.OPEN

    await asyncio.sleep(timeout.total_seconds() * 1.5)

    trial_execution_count = 0

    async def slow_recovery_target():
        nonlocal trial_execution_count
        trial_execution_count += 1
        await asyncio.sleep(0.02)
        return "SERVICE_RESTORED"

    results = await asyncio.gather(
        *[breaker.call_async(slow_recovery_target) for _ in range(50)],
        return_exceptions=True
    )

    open_to_half_open = [
        t for t in listener.state_changes
        if t == (CircuitBreakerState.OPEN, CircuitBreakerState.HALF_OPEN)
    ]
    assert len(open_to_half_open) == 1, (
        f"OPEN -> HALF_OPEN transition must be notified exactly once, got {len(open_to_half_open)}"
    )

    assert trial_execution_count == 1, (
        f"Trial function must be executed exactly once, got {trial_execution_count}"
    )

    assert breaker.current_state == CircuitBreakerState.CLOSED


async def test_concurrent_async_context_manager_contract(storage):
    """
    Test `async with breaker:` asynchronous context manager contract under
    concurrent failure.
    """
    listener = ConcurrencyStateTrackingListener()
    breaker = CircuitBreaker(
        fail_max=5,
        timeout_duration=timedelta(seconds=60),
        state_storage=storage,
        listeners=[listener]
    )

    async def context_worker(task_id: int):
        async with breaker:
            await asyncio.sleep(0.005)
            raise DummyException(task_id)

    results = await asyncio.gather(
        *[context_worker(i) for i in range(50)],
        return_exceptions=True
    )

    assert breaker.current_state == CircuitBreakerState.OPEN

    closed_to_open = [
        t for t in listener.state_changes
        if t == (CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN)
    ]
    assert len(closed_to_open) == 1

    for res in results:
        assert isinstance(res, (DummyException, CircuitBreakerError))


async def test_concurrent_async_context_manager_success_flow(storage):
    """
    Test `async with breaker:` asynchronous context manager successful execution flow.
    """
    breaker = CircuitBreaker(
        fail_max=5,
        timeout_duration=timedelta(seconds=60),
        state_storage=storage
    )

    async def success_worker(val: int):
        async with breaker:
            await asyncio.sleep(0.002)
            return val * 2

    results = await asyncio.gather(
        *[success_worker(i) for i in range(50)]
    )

    assert results == [i * 2 for i in range(50)]
    assert breaker.current_state == CircuitBreakerState.CLOSED
    assert breaker.fail_counter == 0
