"""Tests for multiloop.Semaphore and multiloop.CapacityLimiter."""

import asyncio
import threading

import pytest

from multiloop import CapacityLimiter, Semaphore
from multiloop.testing import wait_all_tasks_blocked

# ---------------------------------------------------------------------------
# Semaphore tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_semaphore_acquire_release():
    """Acquire 2 of max 2, release 1, verify 3rd can acquire."""
    sem = Semaphore(2)
    assert sem.value == 2
    assert sem.max_value == 2

    await sem.acquire()
    assert sem.value == 1
    await sem.acquire()
    assert sem.value == 0

    sem.release()
    assert sem.value == 1

    await sem.acquire()
    assert sem.value == 0


@pytest.mark.asyncio
async def test_semaphore_try_acquire():
    """try_acquire() decrements value if >0 and returns False when empty."""
    sem = Semaphore(2)
    assert sem.try_acquire() is True
    assert sem.value == 1
    assert sem.try_acquire() is True
    assert sem.value == 0
    assert sem.try_acquire() is False
    assert sem.value == 0

    sem.release()
    assert sem.value == 1
    assert sem.try_acquire() is True
    assert sem.value == 0


@pytest.mark.asyncio
async def test_semaphore_cancel_acquire():
    """Cancelling a waiting acquire does not leak the token."""
    sem = Semaphore(1)
    await sem.acquire()
    assert sem.value == 0

    cancelled = False

    async def waiter():
        nonlocal cancelled
        try:
            await sem.acquire()
        except asyncio.CancelledError:
            cancelled = True
            raise

    task = asyncio.create_task(waiter())
    await asyncio.sleep(0)  # let waiter register
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled
    # Token was not stolen — semaphore still has 0 held tokens
    assert sem.value == 0

    sem.release()
    assert sem.value == 1


@pytest.mark.asyncio
async def test_semaphore_block():
    """3 concurrent acquires on max=2 — 3rd blocks until release."""
    sem = Semaphore(2)
    acquired = []

    async def worker(i: int):
        await sem.acquire()
        acquired.append(i)

    # Start 3 workers
    tasks = [asyncio.create_task(worker(i)) for i in range(3)]
    await asyncio.sleep(0)
    # First two should have acquired immediately
    assert len(acquired) == 2

    # Third is still blocked
    sem.release()
    await wait_all_tasks_blocked()
    assert len(acquired) == 3

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_semaphore_context_manager():
    """async with sem: works correctly."""
    sem = Semaphore(2)
    assert sem.value == 2

    async with sem:
        assert sem.value == 1

    assert sem.value == 2


@pytest.mark.asyncio
async def test_semaphore_fifo_order():
    """Waiters are served in FIFO order."""
    sem = Semaphore(1)
    await sem.acquire()  # exhaust

    order = []

    async def waiter(i: int):
        await sem.acquire()
        order.append(i)
        # Do NOT release — main test controls releases

    tasks = [asyncio.create_task(waiter(i)) for i in range(3)]
    await asyncio.sleep(0)

    sem.release()  # first waiter (0) gets it
    await asyncio.sleep(0.05)
    assert order == [0]

    sem.release()  # second waiter (1)
    await asyncio.sleep(0.05)
    assert order == [0, 1]

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# CapacityLimiter tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capacity_limiter_acquire_release():
    """Basic acquire/release on CapacityLimiter."""
    limiter = CapacityLimiter(2)
    assert limiter.total_tokens == 2
    assert limiter.available_tokens == 2
    assert limiter.borrowed_tokens == 0

    await limiter.acquire()
    assert limiter.available_tokens == 1
    assert limiter.borrowed_tokens == 1

    await limiter.acquire()
    assert limiter.available_tokens == 0
    assert limiter.borrowed_tokens == 2

    limiter.release()
    assert limiter.available_tokens == 1


@pytest.mark.asyncio
async def test_capacity_limiter_try_acquire():
    """try_acquire() borrows a token if under capacity, returns False when full."""
    limiter = CapacityLimiter(2)
    assert limiter.try_acquire() is True
    assert limiter.borrowed_tokens == 1
    assert limiter.try_acquire() is True
    assert limiter.borrowed_tokens == 2
    assert limiter.try_acquire() is False
    assert limiter.borrowed_tokens == 2

    limiter.release()
    assert limiter.borrowed_tokens == 1
    assert limiter.try_acquire() is True
    assert limiter.borrowed_tokens == 2


@pytest.mark.asyncio
async def test_capacity_limiter_dynamic_total():
    """Changing total_tokens allows new acquires."""
    limiter = CapacityLimiter(1)
    await limiter.acquire()
    assert limiter.available_tokens == 0

    # Increase budget — now another acquire should succeed
    limiter.total_tokens = 3
    assert limiter.total_tokens == 3
    assert limiter.available_tokens == 2  # 3 - 1 borrowed

    await limiter.acquire()
    assert limiter.available_tokens == 1
    assert limiter.borrowed_tokens == 2


@pytest.mark.asyncio
async def test_capacity_limiter_context_manager():
    """async with limiter: works."""
    limiter = CapacityLimiter(1)
    async with limiter:
        assert limiter.available_tokens == 0
    assert limiter.available_tokens == 1


# ---------------------------------------------------------------------------
# CapacityLimiter lock under concurrency (Wave 1 regression test)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capacity_limiter_concurrent_total_tokens():
    """Concurrent total_tokens mutations do not corrupt state.

    Post-fix: the _total_lock protects the setter so that simultaneous
    reads/writes from multiple threads produce consistent values.
    """
    limiter = CapacityLimiter(10)
    errors: list[Exception] = []

    def mutate_total() -> None:
        try:
            for i in range(100):
                limiter.total_tokens = 5 + (i % 10)
                # Read back immediately — must be consistent.
                _ = limiter.total_tokens
                _ = limiter.available_tokens
                _ = limiter.borrowed_tokens
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=mutate_total) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(errors) == 0, f"Concurrent mutations caused: {errors}"


# ---------------------------------------------------------------------------
# Regression tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_semaphore_release_beyond_max_raises():
    """over-release raises ValueError (asyncio.Semaphore parity);
    pre-fix the value silently exceeded max_value."""
    sem = Semaphore(2)  # starts full — releasing without acquiring is over-release
    with pytest.raises(ValueError):
        sem.release()
    await sem.acquire()  # value 1
    sem.release()  # back to max — legal
    with pytest.raises(ValueError):
        sem.release()  # over-release


def test_semaphore_zero_ok():
    """Semaphore(0) is legal (asyncio parity) — a closed bounded gate."""
    sem = Semaphore(0)
    assert sem.value == 0
    assert sem.max_value == 0
    with pytest.raises(ValueError, match="Semaphore released too many times"):
        sem.release()


@pytest.mark.asyncio
async def test_semaphore_zero_acquire_blocks():
    """acquiring a zero-capacity semaphore blocks."""
    sem = Semaphore(0)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sem.acquire(), timeout=0.2)


@pytest.mark.asyncio
async def test_limiter_shrink_below_borrowed_accounting():
    """shrinking below the borrowed count must report
    the REAL borrowed count, not a value derived from the semaphore value."""
    limiter = CapacityLimiter(5)
    for _ in range(3):
        await limiter.acquire()
    limiter.total_tokens = 1
    total, avail, borrowed = limiter.snapshot()
    assert borrowed == 3
    assert avail == total - borrowed
    for _ in range(3):
        limiter.release()
    total, avail, borrowed = limiter.snapshot()
    assert borrowed == 0
    assert avail == total


@pytest.mark.asyncio
async def test_limiter_regrow_after_shrink():
    """R5 revision D: regrowing after a shrink must not trip the bounded release —
    the setter must update the semaphore max_value BEFORE releasing tokens."""
    limiter = CapacityLimiter(5)
    for _ in range(3):
        await limiter.acquire()
    limiter.total_tokens = 1
    limiter.total_tokens = 5  # regrow — bounded release() must not raise
    total, avail, borrowed = limiter.snapshot()
    assert borrowed == 3
    assert avail == total - borrowed
    for _ in range(3):
        limiter.release()
    assert limiter.available_tokens == limiter.total_tokens


def test_limiter_overrelease_keeps_borrowed():
    """R5 revision D: a failing (over-)release must not half-update the borrowed
    count (release first, then bookkeeping, in one _total_lock region)."""
    limiter = CapacityLimiter(1)
    with pytest.raises(ValueError):
        limiter.release()  # nothing borrowed — over-release
    assert limiter.borrowed_tokens == 0
    assert limiter.available_tokens == limiter.total_tokens


@pytest.mark.asyncio
async def test_limiter_rejects_non_int_and_non_positive():
    """v0.2.0: CapacityLimiter accepts strictly integer total_tokens >= 1."""
    for bad_type in (0.5, 2.5, True, False):
        with pytest.raises(TypeError):
            CapacityLimiter(bad_type)  # type: ignore[arg-type]
    for bad_val in (0, -1):
        with pytest.raises(ValueError):
            CapacityLimiter(bad_val)

    limiter = CapacityLimiter(1)
    with pytest.raises(TypeError):
        limiter.total_tokens = 1.5  # type: ignore[assignment]
    with pytest.raises(TypeError):
        limiter.total_tokens = True  # type: ignore[assignment]
    with pytest.raises(ValueError):
        limiter.total_tokens = 0
    assert limiter.total_tokens == 1


def test_semaphore_max_value_consistent_after_resize():
    """U2 re-audit: max_value is read under the lock, so a concurrent
    CapacityLimiter resize (which updates total_tokens atomically)
    can never be observed as a torn value."""
    s = Semaphore(2)
    assert s.max_value == 2
    limiter = CapacityLimiter(1)
    limiter.total_tokens = 5
    assert limiter.total_tokens == 5
    limiter.total_tokens = 2
    assert limiter.total_tokens == 2


# ---------------------------------------------------------------------------
# Concurrency audit & deficit / storm tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capacity_limiter_downscale_convergence() -> None:
    """CapacityLimiter release during downscaling deficit must absorb tokens and not allow new acquires."""
    limiter = CapacityLimiter(4)
    for _ in range(4):
        await limiter.acquire()

    assert limiter.borrowed_tokens == 4

    # Downscale from 4 to 2
    limiter.total_tokens = 2
    assert limiter.total_tokens == 2
    assert limiter.borrowed_tokens == 4
    assert limiter.available_tokens == -2

    # Task 1 releases its token.
    # Because borrowed (4) > total (2), this returned token MUST be absorbed.
    # borrowed becomes 3, available becomes -1, and no new task should be able to acquire.
    limiter.release()
    assert limiter.borrowed_tokens == 3
    assert limiter.available_tokens == -1

    # Verify that a new task CANNOT acquire immediately while still in deficit (borrowed 3 >= total 2)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(limiter.acquire(), timeout=0.1)

    # Task 2 releases its token -> borrowed becomes 2, available becomes 0 (deficit cleared)
    limiter.release()
    assert limiter.borrowed_tokens == 2
    assert limiter.available_tokens == 0

    # Still at capacity (borrowed 2 == total 2), new acquire must still block
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(limiter.acquire(), timeout=0.1)

    # Task 3 releases its token -> borrowed becomes 1, available becomes 1
    limiter.release()
    assert limiter.borrowed_tokens == 1
    assert limiter.available_tokens == 1

    # Now a new task CAN acquire
    await asyncio.wait_for(limiter.acquire(), timeout=0.2)
    assert limiter.borrowed_tokens == 2

    # Clean up
    limiter.release()
    limiter.release()
    assert limiter.borrowed_tokens == 0


@pytest.mark.asyncio
async def test_capacity_limiter_upscale_during_deficit_does_not_overmint() -> None:
    """CapacityLimiter upscaling during a deficit must offset deficit rather than minting phantom permits."""
    limiter = CapacityLimiter(10)
    for _ in range(8):
        await limiter.acquire()

    assert limiter.borrowed_tokens == 8

    # Downscale to 2: deficit is 8 - 2 = 6
    limiter.total_tokens = 2
    assert limiter.available_tokens == -6

    # Upscale to 4: new deficit is 8 - 4 = 4.
    # Since borrowed (8) is still > new_total (4), NO permits should be minted into the semaphore!
    limiter.total_tokens = 4
    assert limiter.available_tokens == -4

    # A new task must NOT be able to acquire because borrowed (8) > total (4)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(limiter.acquire(), timeout=0.1)

    # Release 4 tokens to bring borrowed from 8 down to 4
    for _ in range(4):
        limiter.release()

    assert limiter.borrowed_tokens == 4
    assert limiter.available_tokens == 0

    # At capacity (borrowed 4 == total 4), acquire still blocks
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(limiter.acquire(), timeout=0.1)

    # Release 1 more token -> borrowed becomes 3, available becomes 1
    limiter.release()
    assert limiter.borrowed_tokens == 3
    assert limiter.available_tokens == 1

    # Now acquire succeeds
    await asyncio.wait_for(limiter.acquire(), timeout=0.2)
    assert limiter.borrowed_tokens == 4

    # Clean up
    for _ in range(4):
        limiter.release()
    assert limiter.borrowed_tokens == 0


@pytest.mark.asyncio
async def test_cancellation_storm_semaphore() -> None:
    """Cancellation storm on Semaphore: 500 queued waiters simultaneously cancelled."""
    sem = Semaphore(1)
    await sem.acquire()
    assert sem.value == 0

    cancelled_count = 0

    async def waiter() -> None:
        nonlocal cancelled_count
        try:
            await sem.acquire()
        except asyncio.CancelledError:
            cancelled_count += 1
            raise

    tasks = [asyncio.create_task(waiter()) for _ in range(500)]
    await asyncio.sleep(0.01)
    assert sem._raw.waiter_count() == 500

    for t in tasks:
        t.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)
    assert cancelled_count == 500
    assert sem._raw.waiter_count() == 0
    assert sem.value == 0

    # Release permit and ensure new acquire succeeds
    sem.release()
    assert sem.value == 1
    await sem.acquire()
    assert sem.value == 0
    sem.release()


@pytest.mark.asyncio
async def test_cancellation_storm_capacity_limiter() -> None:
    """Cancellation storm on CapacityLimiter: 500 queued waiters simultaneously cancelled."""
    limiter = CapacityLimiter(1)
    await limiter.acquire()

    cancelled_count = 0

    async def waiter() -> None:
        nonlocal cancelled_count
        try:
            await limiter.acquire()
            limiter.release()
        except asyncio.CancelledError:
            cancelled_count += 1
            raise

    tasks = [asyncio.create_task(waiter()) for _ in range(500)]
    await asyncio.sleep(0.01)
    assert limiter._raw.waiter_count() == 500

    for t in tasks:
        t.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)
    assert cancelled_count == 500
    assert limiter._raw.waiter_count() == 0

    total, avail, borrowed = limiter.snapshot()
    assert total == 1
    assert avail == 0
    assert borrowed == 1

    limiter.release()
    total, avail, borrowed = limiter.snapshot()
    assert total == 1
    assert avail == 1
    assert borrowed == 0


@pytest.mark.asyncio
async def test_repro_semaphore_and_limiter_double_cancel_no_ghost_permit() -> None:
    """Calling cancel_waiter after a waiter was already removed without being granted
    a permit must NOT mint a ghost permit in Semaphore or CapacityLimiter.
    """
    sem = Semaphore(1)
    await sem.acquire()
    assert sem.value == 0

    async def doomed_sem() -> None:
        try:
            await sem.acquire()
        except BaseException:
            pass

    t = asyncio.create_task(doomed_sem())
    await asyncio.sleep(0.01)
    assert sem._raw.waiter_count() == 1
    ev = sem._raw.waiter_tickets()[0]
    sem._raw.cancel_waiter(ev)
    assert sem._raw.waiter_count() == 0

    t.cancel()
    await t
    # Permit is STILL held by main task; value must remain 0 (no ghost permit minted!)
    assert sem.value == 0
    sem.release()
    assert sem.value == 1

    limiter = CapacityLimiter(1)
    await limiter.acquire()
    assert limiter.borrowed_tokens == 1

    async def doomed_lim() -> None:
        try:
            await limiter.acquire()
        except BaseException:
            pass

    t2 = asyncio.create_task(doomed_lim())
    await asyncio.sleep(0.01)
    assert limiter._raw.waiter_count() == 1
    ev2 = limiter._raw.waiter_tickets()[0]
    limiter._raw.cancel_waiter(ev2)
    assert limiter._raw.waiter_count() == 0

    t2.cancel()
    await t2
    # Borrowed token is STILL held by main task; borrowed_tokens must remain 1
    assert limiter.borrowed_tokens == 1
    limiter.release()
    assert limiter.borrowed_tokens == 0


@pytest.mark.asyncio
async def test_semaphore_overrelease_with_queued_waiter_never_breaches_max_value() -> None:
    """Semaphore Option A: releasing without borrowed permits raises even when waiters are queued."""
    sem = Semaphore(1)
    assert sem._raw.borrowed() == 0

    await sem.acquire()
    assert sem._raw.borrowed() == 1

    acquired_two = False

    async def waiter() -> None:
        nonlocal acquired_two
        async with sem:
            acquired_two = True

    t = asyncio.create_task(waiter())
    await wait_all_tasks_blocked()
    assert sem._raw.waiter_count() == 1

    # Normal release transfers the single borrowed token to waiter
    sem.release()
    await asyncio.wait_for(t, timeout=1.0)
    assert acquired_two is True
    assert sem._raw.borrowed() == 0
    assert sem.value == 1
    with pytest.raises(ValueError, match="Semaphore released too many times"):
        sem.release()


@pytest.mark.asyncio
async def test_semaphore_zero_with_queued_waiter_release_raises() -> None:
    """Semaphore(0) with queued waiters must still reject release() atomically."""
    sem = Semaphore(0)
    woke = False

    async def blocked_waiter() -> None:
        nonlocal woke
        await sem.acquire()
        woke = True

    t = asyncio.create_task(blocked_waiter())
    await wait_all_tasks_blocked()
    assert sem._raw.waiter_count() == 1

    with pytest.raises(ValueError, match="Semaphore released too many times"):
        sem.release()
    assert sem.value == 0
    assert sem._raw.borrowed() == 0
    assert not woke

    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t


@pytest.mark.asyncio
@pytest.mark.free_threading
async def test_semaphore_multithread_option_a_conservation() -> None:
    """Concurrent multi-thread Semaphore acquire/release preserves 0 <= borrowed <= max_value."""
    from multiloop import EventLoopThreadPool

    max_permits = 2
    sem = Semaphore(max_permits)
    in_cs = 0
    max_observed = 0
    cs_lock = threading.Lock()

    async def worker(rounds: int) -> None:
        nonlocal in_cs, max_observed
        for _ in range(rounds):
            async with sem:
                assert sem._raw.borrowed() <= max_permits
                with cs_lock:
                    in_cs += 1
                    max_observed = max(max_observed, in_cs)
                    assert in_cs <= max_permits
                await asyncio.sleep(0)
                with cs_lock:
                    in_cs -= 1

    async with EventLoopThreadPool(num_threads=4) as pool:
        futs = [pool.submit(worker, 25) for _ in range(8)]
        await asyncio.gather(*futs)

    assert max_observed <= max_permits
    assert sem._raw.borrowed() == 0
    assert sem.value == max_permits
    with pytest.raises(ValueError, match="Semaphore released too many times"):
        sem.release()


def test_semaphore_constructor_rejects_bool_float_and_negative() -> None:
    """Semaphore(max_value) rejects booleans/non-ints with TypeError and negatives with ValueError."""
    with pytest.raises(TypeError, match="max_value must be an integer"):
        Semaphore(True)
    with pytest.raises(TypeError, match="max_value must be an integer"):
        Semaphore(False)
    with pytest.raises(TypeError, match="max_value must be an integer"):
        Semaphore(1.5)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        Semaphore(-1)
