Usage
-----

.. include:: ../../readme.rst
    :start-after:
        Usage
        -----

Calling Functions With The Breaker
==================================

There are two primary ways of calling functions using the
breaker. The first is to wrap the functions you want in a
decorator, as seen above.

Using a :class:`~aiobreaker.circuitbreaker.CircuitBreaker`
to decorate the functions you wish to use it with is a
"set it and forget it" approach and works quite well
however it requires you to `always` use the circuit breaker.
Another option is the :func:`~aiobreaker.circuitbreaker.CircuitBreaker.call`
or :func:`~aiobreaker.circuitbreaker.CircuitBreaker.call_async`
functions which allow you to route functions through a breaker at will.

.. code:: python

    from aiobreaker import CircuitBreaker

    breaker = CircuitBreaker()
    bar = breaker.call(foo)
    async_bar = await breaker.call_async(async_foo)

By default there is a check to make sure if you were to pass
a decorated function into a breaker's `call` method that the
validation logic isn't performed twice. To disable this, set
the ``ignore_on_call`` parameter to ``False`` on the decorator
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.__call__`.


Using Context Managers
======================

``aiobreaker`` fully supports Python's Context Manager protocol in both
synchronous and asynchronous flavors:

Asynchronous Context Manager (``async with``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When protecting asynchronous blocks or coroutines, you can use ``async with breaker:``:

.. code:: python

    from aiobreaker import CircuitBreaker, CircuitBreakerError

    breaker = CircuitBreaker(fail_max=3)

    try:
        async with breaker:
            # Dangerous asynchronous I/O operation
            response = await http_client.get("https://api.example.com/data")
    except CircuitBreakerError:
        # Circuit is OPEN or trial call is in progress; fail-fast immediately
        logger.warning("Downstream service is currently unavailable.")

Key guarantees of ``async with breaker:``:
- **Fast-fail gatekeeping:** If the circuit is ``OPEN``, entering the context immediately raises :class:`~aiobreaker.state.CircuitBreakerError` without executing the enclosed block.
- **Atomic state updates:** System exceptions automatically increment the failure counter and trip the breaker if ``fail_max`` is reached under the protection of ``asyncio.Lock``.
- **Exception propagation:** System errors update breaker state and are re-raised for upstream handling.


Synchronous Context Manager (``with``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For thread-based synchronous code blocks, use standard ``with breaker:``:

.. code:: python

    from aiobreaker import CircuitBreaker, CircuitBreakerError

    breaker = CircuitBreaker(fail_max=3)

    try:
        with breaker:
            response = requests.get("https://api.example.com/data")
    except CircuitBreakerError:
        logger.warning("Downstream service is unavailable.")


Concurrency Safety and Dual-Lock Architecture
=============================================

Under high concurrency, multiple coroutines or threads can attempt state
transitions simultaneously. ``aiobreaker`` addresses race conditions (such as GitHub Issue #3)
through an advanced synchronization architecture:

1. **Two-Phase Fine-Grained Locking:**
   - **Entry Critical Section:** Acquires ``asyncio.Lock`` briefly to inspect circuit state, evaluate timeout duration, and dispatch listener ``before_call`` events.
   - **Non-blocking Execution:** The actual coroutine (``await func(...)``) runs **outside** the lock, allowing full asynchronous concurrency without blocking the event loop.
   - **Exit Critical Section:** Re-acquires ``asyncio.Lock`` to record success/failure and perform atomic state transitions (``CLOSED -> OPEN``).

2. **Single In-Flight Half-Open Trial Guard:**
   - When the circuit is ``OPEN`` and ``timeout_duration`` elapses, only the **first** coroutine is granted permission to perform a trial call in ``HALF_OPEN`` state.
   - Concurrent coroutines arriving during the trial call fail-fast immediately with :class:`~aiobreaker.state.CircuitBreakerError`, protecting downstream services from being overwhelmed by thundering herd requests.

3. **Dual-Lock Model:**
   - Asynchronous operations (``call_async``, ``async with``) use ``asyncio.Lock``.
   - Synchronous operations (``call``, ``with``) use ``threading.RLock``.
   - ``CircuitBreaker._get_async_lock()`` employs lazy event-loop binding to ensure compatibility across different event loops and avoid initialization errors.


Manually Setting Or Resetting The Circuit
=========================================

The circuit can be manually opened or closed if needed.
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.open` will open
the circuit causing subsequent calls to fail until the
:attr:`~aiobreaker.circuitbreaker.CircuitBreaker.timeout_duration`
elapses. Similarly, :func:`~aiobreaker.circuitbreaker.CircuitBreaker.close`
will override the checks and immediately close the breaker, causing
further calls to succeed again.

Listening For Events On The Breaker
===================================

To listen for events, you must implement a listener. A listener
is anything that subclasses and overrides the functions on the
:class:`~aiobreaker.listener.CircuitBreakerListener` class.

.. code:: python

    from aiobreaker import CircuitBreaker, CircuitBreakerListener

    class LogListener(CircuitBreakerListener):

        def state_change(self, breaker, old, new):
            logger.info(f"{old.state} -> {new.state}")


    breaker = CircuitBreaker(listeners=[LogListener()])

Listeners can be added and removed on the fly with the
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.add_listener` and
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.remove_listener`
functions.


Ignoring Specific Exceptions
============================

If there are specific exceptions that shouldn't be considered
by the breaker, they can be specified, added, and removed in
a similar way to the way Listeners are handled.

.. code:: python

    from aiobreaker import CircuitBreaker
    import sqlite3

    breaker = CircuitBreaker(exclude=[sqlite3.Error])

Exceptions can be ignored on the fly with the
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.add_excluded_exception` and
:func:`~aiobreaker.circuitbreaker.CircuitBreaker.remove_excluded_exception`
functions.

So as to cover cases where the exception class alone is not enough to determine whether it represents a system error, you may also pass a callable rather than a type:

.. code:: python

    db_breaker = CircuitBreaker(exclude=[lambda e: type(e) == HTTPError and e.status_code < 500])

You may mix types and filter callables freely.
