aiobreaker
==========

aiobreaker is a Python implementation of the Circuit Breaker pattern,
described in Michael T. Nygard's book `Release It!`_.

Circuit breakers exist to allow one subsystem to fail without destroying
the entire system. This is done by wrapping dangerous operations
(typically integration points) with a component that can circumvent
calls when the system is not healthy.

This project is a fork of pybreaker_ by Daniel Fernandes Martins that
replaces tornado with native asyncio and brings asynchronous concurrency
safety with ``asyncio.Lock``.

.. _`Release It!`: https://pragprog.com/titles/mnee2/release-it-second-edition/
.. _pybreaker: https://github.com/danielfm/pybreaker

Features
--------

- Configurable list of excluded exceptions (e.g. business exceptions)
- Configurable failure threshold and reset timeout
- Support for several event listeners per circuit breaker
- Context manager support (both synchronous ``with breaker:`` and asynchronous ``async with breaker:``)
- Concurrency-safe state transitions (``CLOSED``, ``OPEN``, ``HALF_OPEN``) powered by ``asyncio.Lock``
- Non-blocking two-phase fine-grained locking preventing event loop blocking
- Single in-flight half-open trial protection guarding downstream services
- Thread-safe dual-lock model (``threading.RLock`` for sync, ``asyncio.Lock`` for coroutines)
- Can guard generator functions
- Functions and properties for easy monitoring and management
- Optional redis backing
- Synchronous and asynchronous event listeners

Requirements
------------

All you need is ``python 3.6`` or higher.

Installation
------------

To install, simply download from pypi:

.. code:: bash

    pip install aiobreaker

Usage
-----

The first step is to create an instance of ``CircuitBreaker`` for each
integration point you want to protect against.

.. code:: python

    from datetime import timedelta
    from aiobreaker import CircuitBreaker

    # Used in database or API integration points
    db_breaker = CircuitBreaker(fail_max=5, timeout_duration=timedelta(seconds=60))

    # Decorating an asynchronous coroutine
    @db_breaker
    async def outside_integration():
        """Hits the api"""
        ...

    # Using as an asynchronous context manager
    async with db_breaker:
        await fetch_data_from_api()

    # Using as a synchronous context manager
    with db_breaker:
        fetch_data_sync()

At that point, go ahead and get familiar with the documentation.
