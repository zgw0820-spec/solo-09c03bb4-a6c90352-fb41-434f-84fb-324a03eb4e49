"""Tests for the FIFO wait option on automatic lease acquisition.

Covers the new requirement:

* a ``wait`` submission when the pool is full registers and waits at most
  ``MAX_WAIT_MS`` (5 s);
* a timeout returns ``wait_timeout`` and leaves no lease behind;
* when a recheck returns an address to the pool, still-waiting requests are
  served in registration order, each receiving the smallest available IPv4;
* newly arriving automatic requests drain the queue first (yield priority);
* waiting requests are async (no worker-thread parking): state polling,
  rechecks and designated-address leases stay responsive while many wait;
* the drill page exposes the wait option.
"""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.store import MAX_WAIT_MS, ConflictError, Store, utcnow

POOL = [f"192.168.77.{n}" for n in range(10, 14)]


@pytest.fixture
def client(tmp_path):
    app = create_app(str(tmp_path / "wait_queue.sqlite3"), POOL)
    with TestClient(app) as c:
        yield c


def state(client):
    return client.get("/api/state").json()


def wait_for(predicate, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def fill_pool(client):
    """Lease every pool address explicitly; return {ip: lease_id}."""
    lease_ids = {}
    for ip in POOL:
        resp = client.post(
            "/api/leases", json={"device_name": f"填充-{ip}", "ip": ip}
        )
        assert resp.status_code == 200, resp.text
        lease_ids[ip] = resp.json()["lease_id"]
    return lease_ids


def return_ip_via_recheck(client, ip, lease_id):
    """Conflict the current lease and run a clean two-probe recheck."""
    resp = client.post(
        "/api/conflicts", json={"ip": ip, "lease_id": lease_id, "note": "回池争用测试"}
    )
    assert resp.status_code == 200, resp.text
    resp = client.post(
        "/api/rechecks",
        json={
            "ip": ip,
            "outcome": "clear",
            "second_outcome": "clear",
            "delay_ms": 0,
        },
    )
    assert resp.status_code == 200, resp.text


def wait_served_event(client, ip=None, seq=None, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for event in state(client)["wait_events"]:
            if event["outcome"] != "served":
                continue
            if ip is not None and event["ip"] != ip:
                continue
            if seq is not None and event["seq"] != seq:
                continue
            return event
        time.sleep(0.01)
    raise AssertionError(f"no served wait event (ip={ip}, seq={seq})")


# ------------------------------------------------------------- timeout path
def test_wait_timeout_returns_error_and_no_lease(client):
    fill_pool(client)
    started = time.monotonic()
    resp = client.post(
        "/api/leases",
        json={"device_name": "超时机", "wait": True, "wait_ms": 150},
    )
    elapsed = time.monotonic() - started
    assert resp.status_code == 409
    body = resp.json()
    assert body["error"] == "wait_timeout"
    assert body["lease_created"] is False
    assert body["wait_ms"] == 150
    # The cap is a deadline, not a long park: 150 ms wait returns promptly.
    assert elapsed < 2.0

    snap = state(client)
    assert snap["max_wait_ms"] == MAX_WAIT_MS == 5_000
    assert snap["waiters"] == []
    assert all(lease["device_name"] != "超时机" for lease in snap["leases"])
    # The four fill leases are still the only lease rows' devices.
    assert snap["counts"]["leased"] == 4
    timeout_events = [e for e in snap["wait_events"] if e["outcome"] == "timeout"]
    assert len(timeout_events) == 1 and timeout_events[0]["device_name"] == "超时机"


def test_wait_ms_above_cap_is_clamped(tmp_path):
    store = Store(str(tmp_path / "cap.sqlite3"), ["192.168.77.10"])
    # Pool is full so the registered ticket remains WAITING instead of being
    # immediately served by the registration drain.
    store.allocate_lease("填充", None, "192.168.77.10")
    loop = asyncio.new_event_loop()
    try:
        future = loop.create_future()
        waiter = store.register_waiter("长等待", None, 100_000, loop, future)
        assert waiter.wait_ms == MAX_WAIT_MS
        assert waiter.status == "waiting"
        assert abs(waiter.deadline - (time.monotonic() + MAX_WAIT_MS / 1000)) < 0.2
    finally:
        loop.close()
        store.close()


def test_wait_zero_times_out_immediately_without_lease(client):
    fill_pool(client)
    resp = client.post(
        "/api/leases", json={"device_name": "零等待", "wait": True, "wait_ms": 0}
    )
    assert resp.status_code == 409
    assert resp.json()["error"] == "wait_timeout"
    assert all(l["device_name"] != "零等待" for l in state(client)["leases"])


# ------------------------------------------- FIFO + smallest-IP contention
def test_fifo_waiters_claim_smallest_returned_ip_in_order(client):
    store = client.app.state.store
    lease_ids = fill_pool(client)
    names = ["等待-甲", "等待-乙", "等待-丙"]

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(
                client.post,
                "/api/leases",
                json={"device_name": name, "wait": True, "wait_ms": 5_000},
            )
            for name in names
        ]
        # Registration order is assigned by the store lock; capture it rather
        # than assuming thread-submission order.
        assert wait_for(lambda: len(store._waiters) == 3)
        order = [w.device_name for w in store._waiters.values()]
        assert len(set(order)) == 3

        # Only .12 returns first: it is the smallest available address and
        # must go to the first registered waiter.
        return_ip_via_recheck(client, "192.168.77.12", lease_ids["192.168.77.12"])
        event1 = wait_served_event(client, ip="192.168.77.12")
        assert event1["device_name"] == order[0]

        # .10 returns next -> second registrant gets the smallest now.
        return_ip_via_recheck(client, "192.168.77.10", lease_ids["192.168.77.10"])
        event2 = wait_served_event(client, ip="192.168.77.10")
        assert event2["device_name"] == order[1]

        # .13 returns last -> third registrant.
        return_ip_via_recheck(client, "192.168.77.13", lease_ids["192.168.77.13"])
        event3 = wait_served_event(client, ip="192.168.77.13")
        assert event3["device_name"] == order[2]

        responses = [f.result(timeout=8) for f in futures]

    for resp in responses:
        assert resp.status_code == 200, resp.text
    by_name = {resp.json()["device_name"]: resp.json() for resp in responses}
    assert by_name[order[0]]["ip"] == "192.168.77.12"
    assert by_name[order[1]]["ip"] == "192.168.77.10"
    assert by_name[order[2]]["ip"] == "192.168.77.13"
    assert all(body.get("allocated_via") == "wait_queue" for body in by_name.values())

    snap = state(client)
    assert snap["waiters"] == []
    active = {l["ip"]: l for l in snap["leases"] if l["status"] == "active"}
    assert active["192.168.77.12"]["device_name"] == order[0]
    assert active["192.168.77.10"]["device_name"] == order[1]
    assert active["192.168.77.13"]["device_name"] == order[2]
    # .11 was never returned and keeps its fill lease.
    assert active["192.168.77.11"]["device_name"].startswith("填充-")


def test_new_auto_request_yields_to_registered_waiter(tmp_path):
    """A fresh non-waiting auto allocation must drain the queue before itself."""
    pool = ["192.168.77.10", "192.168.77.11", "192.168.77.12"]
    store = Store(str(tmp_path / "priority.sqlite3"), pool)
    loop = asyncio.new_event_loop()
    try:
        lease_ids = {ip: store.allocate_lease("填充", None, ip)["lease_id"] for ip in pool}
        future = loop.create_future()
        waiter = store.register_waiter("队列先领者", None, 5_000, loop, future)
        assert waiter.status == "waiting"

        # Address .10 has just returned to the pool while the waiter is queued
        # (withdrawing the old lease exactly like report_conflict does).
        now = utcnow()
        with store.lock:
            store.conn.execute(
                "UPDATE leases SET status = ?, ended_at = ? WHERE id = ?",
                ("withdrawn", now, lease_ids["192.168.77.10"]),
            )
            store.conn.execute(
                "UPDATE addresses SET state = 'available', lease_id = NULL, "
                "device_name = NULL, device_mac = NULL, leased_at = NULL, "
                "updated_at = ? WHERE ip = '192.168.77.10'",
                (now,),
            )
            store.conn.commit()

        # The newly arriving automatic request must not take .10: the waiter
        # is drained first and the newcomer then finds the pool exhausted.
        with pytest.raises(ConflictError) as exc_info:
            store.allocate_lease("新来的自动请求")
        assert exc_info.value.code == "pool_exhausted"

        assert waiter.status == "served"
        assert waiter.lease is not None
        assert waiter.lease["ip"] == "192.168.77.10"
        loop.run_until_complete(asyncio.sleep(0))
        assert future.done()
        assert future.result()["ip"] == "192.168.77.10"

        names = [
            row["device_name"]
            for row in store.conn.execute("SELECT device_name FROM leases")
        ]
        assert "新来的自动请求" not in names
        persisted = store.conn.execute(
            "SELECT status FROM leases WHERE id = ?", (waiter.lease["lease_id"],)
        ).fetchone()
        assert persisted["status"] == "active"
    finally:
        loop.close()
        store.close()


def test_drain_with_multiple_free_addresses_gives_smallest_in_order(tmp_path):
    """One drain over several free IPs assigns min-IP to each waiter FIFO."""
    pool = ["192.168.77.10", "192.168.77.11", "192.168.77.12", "192.168.77.13"]
    store = Store(str(tmp_path / "multi.sqlite3"), pool)
    loop = asyncio.new_event_loop()
    try:
        lease_ids = {ip: store.allocate_lease("填充", None, ip)["lease_id"] for ip in pool}
        futures = [loop.create_future() for _ in range(3)]
        waiters = [
            store.register_waiter(f"多空-{i}", None, 5_000, loop, futures[i])
            for i in range(3)
        ]
        assert all(w.status == "waiting" for w in waiters)

        # Three addresses return at once (state flip mimics a batch of returns).
        now = utcnow()
        with store.lock:
            for ip in pool[:3]:
                store.conn.execute(
                    "UPDATE leases SET status = 'withdrawn', ended_at = ? WHERE id = ?",
                    (now, lease_ids[ip]),
                )
                store.conn.execute(
                    "UPDATE addresses SET state = 'available', lease_id = NULL, "
                    "device_name = NULL, device_mac = NULL, leased_at = NULL, "
                    "updated_at = ? WHERE ip = ?",
                    (now, ip),
                )
            store.conn.commit()

        # A new automatic request triggers the drain-first allocation path.
        with pytest.raises(ConflictError) as exc_info:
            store.allocate_lease("新来的")
        assert exc_info.value.code == "pool_exhausted"

        assert [w.lease["ip"] for w in waiters] == [
            "192.168.77.10",
            "192.168.77.11",
            "192.168.77.12",
        ]
        assert [w.device_name for w in waiters] == ["多空-0", "多空-1", "多空-2"]
        loop.run_until_complete(asyncio.sleep(0))
        assert all(f.done() for f in futures)
        assert [f.result()["ip"] for f in futures] == [
            "192.168.77.10",
            "192.168.77.11",
            "192.168.77.12",
        ]
        # The fourth address stays leased to the fill device; newcomer got none.
        assert store.conn.execute(
            "SELECT state FROM addresses WHERE ip = '192.168.77.13'"
        ).fetchone()["state"] == "leased"
        assert not any(
            row["device_name"] == "新来的"
            for row in store.conn.execute("SELECT device_name FROM leases")
        )
    finally:
        loop.close()
        store.close()


# ------------------------------------------- non-blocking / responsiveness
def test_waiting_requests_do_not_block_other_api_calls(client):
    store = client.app.state.store
    lease_ids = fill_pool(client)

    with ThreadPoolExecutor(max_workers=8) as pool:
        wait_futures = [
            pool.submit(
                client.post,
                "/api/leases",
                json={"device_name": f"长等-{i}", "wait": True, "wait_ms": 1_500},
            )
            for i in range(8)
        ]
        assert wait_for(lambda: len(store._waiters) == 8)

        # Pool snapshot polling keeps answering promptly.
        started = time.monotonic()
        for _ in range(20):
            resp = client.get("/api/state")
            assert resp.status_code == 200
        assert time.monotonic() - started < 5.0

        # Designated-address leasing is answered as usual (here the target is
        # still leased, so the ordinary 409 comes back fast).
        started = time.monotonic()
        resp = client.post(
            "/api/leases", json={"device_name": "指定机", "ip": POOL[0]}
        )
        assert resp.status_code == 409
        assert resp.json()["error"] == "address_unavailable"
        assert time.monotonic() - started < 2.0

        # Conflict + a long-delay recheck are accepted immediately even while
        # eight waiters are parked on async futures.
        snap = state(client)
        target = POOL[1]
        address = next(a for a in snap["addresses"] if a["ip"] == target)
        resp = client.post(
            "/api/conflicts",
            json={"ip": target, "lease_id": address["lease_id"]},
        )
        assert resp.status_code == 200, resp.text
        started = time.monotonic()
        resp = client.post(
            "/api/rechecks",
            json={"ip": target, "outcome": "clear", "delay_ms": 5_000},
        )
        assert resp.status_code == 200, resp.text
        assert time.monotonic() - started < 2.0
        run_id = resp.json()["id"]
        assert client.post(f"/api/rechecks/{run_id}/cancel").status_code == 200

        responses = [f.result(timeout=8) for f in wait_futures]

    assert all(r.status_code == 409 for r in responses)
    assert all(r.json()["error"] == "wait_timeout" for r in responses)

    snap = state(client)
    waiter_names = {f"长等-{i}" for i in range(8)}
    assert not ({l["device_name"] for l in snap["leases"]} & waiter_names)
    states = {a["ip"]: a["state"] for a in snap["addresses"]}
    assert states[target] == "quarantined"  # cancelled recheck keeps isolation
    assert snap["waiters"] == []


def test_waiter_served_response_comes_after_commit(client):
    """The success payload must correspond to a committed active lease."""
    fill_pool(client)
    with ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(
            client.post,
            "/api/leases",
            json={"device_name": "入库确认", "wait": True, "wait_ms": 5_000},
        )
        assert wait_for(lambda: len(client.app.state.store._waiters) == 1)
        ip = POOL[0]
        snap = state(client)
        lease_id = next(a["lease_id"] for a in snap["addresses"] if a["ip"] == ip)
        return_ip_via_recheck(client, ip, lease_id)
        resp = fut.result(timeout=8)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["ip"] == ip
    snap = state(client)
    row = next(l for l in snap["leases"] if l["id"] == body["lease_id"])
    assert row["status"] == "active" and row["ip"] == ip
    addr = next(a for a in snap["addresses"] if a["ip"] == ip)
    assert addr["state"] == "leased" and addr["lease_id"] == body["lease_id"]


# -------------------------------------------------------------------- page
def test_index_page_offers_wait_option(client):
    resp = client.get("/")
    assert resp.status_code == 200
    assert "lease-wait" in resp.text
    assert "池满时排队等待" in resp.text
    assert "最多 5 秒" in resp.text
