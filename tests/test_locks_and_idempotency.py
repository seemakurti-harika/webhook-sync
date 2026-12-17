import asyncio

from app.errors import LockBusy
import pytest


async def test_lock_is_exclusive(services):
    a = await services.locks.acquire("o1", ttl_s=5)
    assert a is not None
    assert await services.locks.acquire("o1", ttl_s=5) is None
    await a.release()
    assert await services.locks.acquire("o1", ttl_s=5) is not None


async def test_stale_holder_cannot_release_new_owners_lock(services):
    old = await services.locks.acquire("o2", ttl_s=0.05)
    await asyncio.sleep(0.1)                                  # old lock expires
    new = await services.locks.acquire("o2", ttl_s=5)
    assert new is not None
    assert await old.release() is False                       # compare-and-delete: no-op
    assert await services.redis.exists("lock:o2") == 1


async def test_hold_raises_lock_busy(services):
    async with services.locks.hold("o3", ttl_s=5):
        with pytest.raises(LockBusy):
            async with services.locks.hold("o3", ttl_s=5):
                pass


async def test_acquire_waits_for_release(services):
    a = await services.locks.acquire("o4", ttl_s=5)
    asyncio.get_running_loop().call_later(0.1, lambda: asyncio.ensure_future(a.release()))
    assert await services.locks.acquire("o4", ttl_s=5, wait_s=2) is not None


async def test_idempotency_claim_once(services):
    idem = services.idempotency
    assert await idem.claim("t", "v", "e") is True
    assert await idem.claim("t", "v", "e") is False
    await idem.mark("t", "v", "e", "done")
    assert await idem.state("t", "v", "e") == "done"
