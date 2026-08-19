import asyncio
import types
from abc import ABC
from datetime import datetime, timedelta
from enum import Enum
from typing import Callable, Union, Optional, TypeVar, Awaitable, Generator


class CircuitBreakerError(Exception):
    """
    Raised when the function fails due to the breaker being open.
    """

    def __init__(self, message: str, reopen_time: Optional[datetime] = None):
        """
        :param message: The reasoning.
        :param reopen_time: When the breaker re-opens.
        """
        super().__init__(message)
        self.message = message
        self.reopen_time = reopen_time

    @property
    def time_remaining(self) -> Optional[timedelta]:
        if self.reopen_time is None:
            return None
        return self.reopen_time - datetime.utcnow()

    async def sleep_until_open(self):
        if self.time_remaining is not None:
            await asyncio.sleep(self.time_remaining.total_seconds())


T = TypeVar('T')


class CircuitBreakerBaseState(ABC):
    """
    Implements the behavior needed by all circuit breaker states.
    """

    def __init__(self, breaker: 'CircuitBreaker', state: 'CircuitBreakerState'):
        """
        Creates a new instance associated with the circuit breaker `cb` and
        identified by `name`.
        """
        self._breaker = breaker
        self._state = state

    @property
    def state(self) -> 'CircuitBreakerState':
        """
        Returns a human friendly name that identifies this state.
        """
        return self._state

    @property
    def name(self) -> str:
        """
        Returns the name of the state (e.g. 'open', 'closed', 'half_open').
        """
        if isinstance(self._state, CircuitBreakerState):
            return self._state.name.lower()
        return str(self._state).lower()

    def _handle_error(self, func: Optional[Callable], exception: Exception):
        """
        Handles a failed call to the guarded operation.

        :raises: The given exception, after calling all the handlers.
        """
        if self._breaker.is_system_error(exception):
            self._breaker._inc_counter()
            for listener in self._breaker.listeners:
                listener.failure(self._breaker, exception)
            self.on_failure(exception)
        else:
            self._handle_success()
        raise exception

    def _handle_success(self):
        """
        Handles a successful call to the guarded operation.
        """
        self._breaker._state_storage.reset_counter()
        self.on_success()
        for listener in self._breaker.listeners:
            listener.success(self._breaker)

    def call(self, func: Callable[..., T], *args, **kwargs) -> T:
        """
        Calls `func` with the given `args` and `kwargs`, and updates the
        circuit breaker state according to the result.
        """
        ret = None

        with self._breaker._sync_lock:
            self.before_call(func, *args, **kwargs)
            for listener in self._breaker.listeners:
                listener.before_call(self._breaker, func, *args, **kwargs)

        try:
            ret = func(*args, **kwargs)
            if isinstance(ret, types.GeneratorType):
                return self.generator_call(ret)
        except Exception as e:
            with self._breaker._sync_lock:
                self._handle_error(func, e)
        else:
            with self._breaker._sync_lock:
                self._handle_success()
        finally:
            if self._state == CircuitBreakerState.HALF_OPEN and self._breaker._half_open_in_flight:
                self._breaker._half_open_in_flight = False
        return ret

    async def call_async(self, func: Callable[..., Awaitable[T]], *args, **kwargs) -> T:
        """
        Calls `func` asynchronously with two-phase fine-grained locking:
        1. Entry Critical Section: check state & notify listeners under lock.
        2. Non-blocking I/O Execution: execute coroutine outside lock.
        3. Exit Critical Section: update counters & state under lock.
        """
        async with self._breaker._get_async_lock():
            self.before_call(func, *args, **kwargs)
            for listener in self._breaker.listeners:
                listener.before_call(self._breaker, func, *args, **kwargs)

        try:
            ret = await func(*args, **kwargs)
        except Exception as e:
            async with self._breaker._get_async_lock():
                self._handle_error(func, e)
        else:
            async with self._breaker._get_async_lock():
                self._handle_success()
        finally:
            if self._state == CircuitBreakerState.HALF_OPEN and self._breaker._half_open_in_flight:
                self._breaker._half_open_in_flight = False
        return ret

    def generator_call(self, wrapped_generator: Generator):
        try:
            value = yield next(wrapped_generator)
            while True:
                value = yield wrapped_generator.send(value)
        except StopIteration:
            with self._breaker._sync_lock:
                self._handle_success()
            return
        except Exception as e:
            with self._breaker._sync_lock:
                self._handle_error(None, e)

    def before_call(self, func: Union[Callable[..., any], Callable[..., Awaitable]], *args, **kwargs):
        """
        Override this method to be notified before a call to the guarded
        operation is attempted.
        """
        pass

    def on_success(self):
        """
        Override this method to be notified when a call to the guarded
        operation succeeds.
        """
        pass

    def on_failure(self, exception: Exception):
        """
        Override this method to be notified when a call to the guarded
        operation fails.
        """
        pass


class CircuitClosedState(CircuitBreakerBaseState):
    """
    In the normal "closed" state, the circuit breaker executes operations as
    usual. If the call succeeds, nothing happens. If it fails, however, the
    circuit breaker makes a note of the failure.

    Once the number of failures exceeds a threshold, the circuit breaker trips
    and "opens" the circuit.
    """

    def __init__(self, breaker, prev_state: Optional[CircuitBreakerBaseState] = None, notify=False):
        """
        Moves the given circuit breaker to the "closed" state.
        """
        super().__init__(breaker, CircuitBreakerState.CLOSED)
        if notify:
            # We only reset the counter if notify is True, otherwise the CircuitBreaker
            # will lose it's failure count due to a second CircuitBreaker being created
            # using the same _state_storage object, or if the _state_storage objects
            # share a central source of truth (as would be the case with the redis
            # storage).
            self._breaker._state_storage.reset_counter()
            for listener in self._breaker.listeners:
                listener.state_change(self._breaker, prev_state, self)

    def on_failure(self, exception: Exception):
        """
        Moves the circuit breaker to the "open" state once the failures
        threshold is reached. Prevents duplicate state_change notifications if
        the circuit breaker is already open.
        """
        if self._breaker.current_state == CircuitBreakerState.OPEN:
            raise CircuitBreakerError('Failures threshold reached, circuit breaker opened.', self._breaker.opens_at) from exception

        if self._breaker._state_storage.counter >= self._breaker.fail_max:
            self._breaker.open()
            raise CircuitBreakerError('Failures threshold reached, circuit breaker opened.', self._breaker.opens_at) from exception


class CircuitOpenState(CircuitBreakerBaseState):
    """
    When the circuit is "open", calls to the circuit breaker fail immediately,
    without any attempt to execute the real operation. This is indicated by the
    ``CircuitBreakerError`` exception.

    After a suitable amount of time, the circuit breaker decides that the
    operation has a chance of succeeding, so it goes into the "half-open" state.
    """

    def __init__(self, breaker, prev_state=None, notify=False):
        """
        Moves the given circuit breaker to the "open" state.
        """
        super().__init__(breaker, CircuitBreakerState.OPEN)
        if notify:
            for listener in self._breaker.listeners:
                listener.state_change(self._breaker, prev_state, self)

    def before_call(self, func, *args, **kwargs):
        """
        After the timeout elapses, move the circuit breaker to the "half-open" state.
        :raises CircuitBreakerError: if the timeout has still to be elapsed.
        """
        timeout = self._breaker.timeout_duration
        opened_at = self._breaker._state_storage.opened_at
        if opened_at and datetime.utcnow() < opened_at + timeout:
            raise CircuitBreakerError('Timeout not elapsed yet, circuit breaker still open', self._breaker.opens_at)

    def call(self, func, *args, **kwargs):
        """
        Call before_call to check if the breaker should transition to half-open.
        Under lock, only the first caller transitions to half-open.
        """
        with self._breaker._sync_lock:
            if self._breaker.current_state == CircuitBreakerState.OPEN:
                self.before_call(func, *args, **kwargs)
                self._breaker.half_open()
        return self._breaker.call(func, *args, **kwargs)

    async def call_async(self, func, *args, **kwargs):
        """
        Call before_call to check if the breaker should transition to half-open.
        Under lock, only the first coroutine transitions to half-open.
        """
        async with self._breaker._get_async_lock():
            if self._breaker.current_state == CircuitBreakerState.OPEN:
                self.before_call(func, *args, **kwargs)
                self._breaker.half_open()
        return await self._breaker.call_async(func, *args, **kwargs)


class CircuitHalfOpenState(CircuitBreakerBaseState):
    """
    In the "half-open" state, the next call to the circuit breaker is allowed
    to execute the dangerous operation. Should the call succeed, the circuit
    breaker resets and returns to the "closed" state. If this trial call fails,
    however, the circuit breaker returns to the "open" state until another
    timeout elapses.
    """

    def __init__(self, breaker, prev_state=None, notify=False):
        """
        Moves the given circuit breaker to the "half-open" state.
        """
        super().__init__(breaker, CircuitBreakerState.HALF_OPEN)
        if notify:
            for listener in self._breaker._listeners:
                listener.state_change(self._breaker, prev_state, self)

    def before_call(self, func, *args, **kwargs):
        """
        Guard against multiple concurrent trial calls.
        If a trial call is already in progress, fail-fast.
        Otherwise, claim the trial call slot.
        """
        if self._breaker._half_open_in_flight:
            raise CircuitBreakerError(
                'Circuit breaker is HALF_OPEN and trial call is in progress',
                self._breaker.opens_at
            )
        self._breaker._half_open_in_flight = True

    def on_failure(self, exception):
        """
        Opens the circuit breaker.
        """
        self._breaker._half_open_in_flight = False
        self._breaker.open()
        raise CircuitBreakerError('Trial call failed, circuit breaker opened.',
                                  self._breaker.opens_at) from exception

    def on_success(self):
        """
        Closes the circuit breaker.
        """
        self._breaker._half_open_in_flight = False
        self._breaker.close()


class CircuitBreakerState(Enum):

    OPEN = CircuitOpenState
    CLOSED = CircuitClosedState
    HALF_OPEN = CircuitHalfOpenState
