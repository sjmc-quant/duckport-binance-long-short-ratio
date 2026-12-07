import threading

import pytest

from binance_lsr.proxy_pool import ProxyPool, Stopped


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def test_budget_spread_and_window():
    clock = Clock()
    pool = ProxyPool(["http://a:1", "http://b:1"], 2, clock=clock)
    got = [pool.acquire().url for _ in range(4)]
    assert sorted(got) == ["http://a:1", "http://a:1", "http://b:1", "http://b:1"]
    assert got[0] != got[1]  # least-used first
    assert pool._pick_metered(clock()) is None
    assert pool._next_ready(clock()) == pytest.approx(300.0)
    clock.t += 300.0
    assert pool.acquire() is not None


def test_rate_limited_benches_one_proxy():
    clock = Clock()
    pool = ProxyPool(["http://a:1", "http://b:1"], 10, clock=clock)
    a = pool.proxies[0]
    pool.rate_limited(a, 60, banned=False)
    assert all(pool.acquire().url == "http://b:1" for _ in range(10))
    # its window is treated as full, so it waits out the 5-minute window, not just Retry-After
    assert pool._next_ready(clock()) == pytest.approx(300.0)
    assert pool.unmetered().url == "http://b:1"
    clock.t += 61
    # a's window was filled when it was limited; it frees up 300 s after that
    assert pool._pick_metered(clock()) is None
    clock.t += 240
    assert pool.acquire().url == "http://a:1"


def test_failures_bench_after_three():
    clock = Clock()
    pool = ProxyPool(["http://a:1", "http://b:1"], 10, clock=clock)
    a = pool.proxies[0]
    pool.failed(a, "x")
    pool.failed(a, "x")
    assert a.bench_until == 0
    pool.failed(a, "x")
    assert a.bench_until == pytest.approx(clock() + 8)
    pool.ok(a)
    assert a.failures == 0


def test_close_wakes_waiters():
    pool = ProxyPool(["direct"], 1)
    pool.acquire()
    errors = []

    def wait():
        try:
            pool.acquire()
        except Stopped:
            errors.append("stopped")

    t = threading.Thread(target=wait)
    t.start()
    pool.close()
    t.join(timeout=10)
    assert errors == ["stopped"]
