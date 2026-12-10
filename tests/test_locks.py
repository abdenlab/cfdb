"""Tests for the MongoDB-backed sync and cutover locks."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from cfdb.services import locks


async def _seed_sync_lock(mock_db, **fields):
    """Write the sync lock document with the given fields."""
    await mock_db[locks.LOCKS_COLLECTION].update_one(
        {"_id": locks.SYNC_LOCK_ID}, {"$set": fields}, upsert=True
    )


def test_sync_lock_alive_at_should_prefer_the_heartbeat():
    """Test a heartbeat, when present, is the lock's last sign of life.

    Given:
        A lock with both a start time and a later heartbeat.
    When:
        sync_lock_alive_at reads it.
    Then:
        It should return the heartbeat.
    """
    # Arrange
    started = datetime(2026, 1, 1, 0, 0)
    heartbeat = datetime(2026, 1, 1, 0, 50)

    # Act
    alive_at = locks.sync_lock_alive_at(
        {"started_at": started, "heartbeat_at": heartbeat}
    )

    # Assert
    assert alive_at == heartbeat


def test_sync_lock_alive_at_should_fall_back_to_the_start_without_a_heartbeat():
    """Test a lock written before heartbeats existed still has an age.

    Given:
        A lock with a start time and no heartbeat.
    When:
        sync_lock_alive_at reads it.
    Then:
        It should return the start time.
    """
    # Arrange
    started = datetime(2026, 1, 1, 0, 0)

    # Act
    alive_at = locks.sync_lock_alive_at({"started_at": started})

    # Assert
    assert alive_at == started


@pytest.mark.asyncio
async def test_heartbeat_sync_lock_should_refresh_an_active_lock(mock_db):
    """Test a heartbeat restarts an active lock's stale clock.

    Given:
        An active sync lock last heartbeated an hour ago.
    When:
        heartbeat_sync_lock runs.
    Then:
        The lock's heartbeat should be moments old.
    """
    # Arrange
    await _seed_sync_lock(
        mock_db,
        active=True,
        task_id="t1",
        heartbeat_at=datetime.utcnow() - timedelta(hours=1),
    )

    # Act
    await locks.heartbeat_sync_lock("t1")

    # Assert
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert datetime.utcnow() - lock["heartbeat_at"] < timedelta(seconds=5)


@pytest.mark.asyncio
async def test_heartbeat_sync_lock_should_raise_when_the_lock_was_released(mock_db):
    """Test a heartbeat never revives a released lock, and reports it.

    Given:
        A released (inactive) sync lock with an old heartbeat.
    When:
        heartbeat_sync_lock runs.
    Then:
        It should raise SyncLockLost and leave the heartbeat unchanged.
    """
    # Arrange
    old = datetime.utcnow() - timedelta(hours=2)
    await _seed_sync_lock(mock_db, active=False, task_id="t1", heartbeat_at=old)

    # Act
    with pytest.raises(locks.SyncLockLost):
        await locks.heartbeat_sync_lock("t1")

    # Assert
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert lock["heartbeat_at"] == old


@pytest.mark.asyncio
async def test_heartbeat_sync_lock_should_raise_when_another_task_holds_the_lock(
    mock_db,
):
    """Test a run whose lock was taken over learns it, without touching the new one.

    Given:
        An active sync lock held by task "second" with an old heartbeat.
    When:
        Task "first" heartbeats.
    Then:
        It should raise SyncLockLost and leave the heartbeat unchanged.
    """
    # Arrange
    old = datetime.utcnow() - timedelta(minutes=30)
    await _seed_sync_lock(mock_db, active=True, task_id="second", heartbeat_at=old)

    # Act
    with pytest.raises(locks.SyncLockLost, match="second"):
        await locks.heartbeat_sync_lock("first")

    # Assert
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert lock["heartbeat_at"] == old


@pytest.mark.asyncio
async def test_heartbeat_sync_lock_should_do_nothing_when_no_lock_exists(mock_db):
    """Test a sync driven without a lock has nothing to heartbeat.

    Given:
        No sync lock document.
    When:
        heartbeat_sync_lock runs.
    Then:
        It should return without raising or creating a lock.
    """
    # Act
    await locks.heartbeat_sync_lock("t1")

    # Assert
    assert (
        await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
        is None
    )


@pytest.mark.asyncio
async def test_try_acquire_sync_lock_should_take_over_when_the_heartbeat_is_stale(
    mock_db,
):
    """Test a lock silent past the threshold is treated as abandoned.

    Given:
        An active sync lock whose last heartbeat is older than the stale
        threshold.
    When:
        A second sync tries to acquire the lock.
    Then:
        It should acquire it, stamping a fresh start and heartbeat.
    """
    # Arrange
    old = datetime.utcnow() - locks.STALE_LOCK_THRESHOLD - timedelta(minutes=1)
    await _seed_sync_lock(
        mock_db, active=True, task_id="first", started_at=old, heartbeat_at=old
    )

    # Act
    acquired = await locks.try_acquire_sync_lock("second", ["hubmap"])

    # Assert
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert acquired is True
    assert lock["task_id"] == "second"
    assert lock["heartbeat_at"] > old


@pytest.mark.asyncio
async def test_try_acquire_sync_lock_should_refuse_when_the_heartbeat_is_fresh(
    mock_db,
):
    """Test a long-running sync that keeps heartbeating keeps its lock.

    A start older than the threshold is not abandonment when the heartbeat
    is fresh -- that is the property the heartbeat exists for. The live lock
    makes the acquire's upsert collide on ``_id``, as on a real server, and
    that collision is a refusal, not an error.

    Given:
        An active sync lock held by task "first", started two hours ago
        and heartbeated a minute ago, on a collection with a unique _id.
    When:
        Task "second" tries to acquire the lock.
    Then:
        It should return False and leave the lock with task "first".
    """
    # Arrange
    mock_db[locks.LOCKS_COLLECTION].register_index({"_id": 1}, unique=True)
    now = datetime.utcnow()
    await _seed_sync_lock(
        mock_db,
        active=True,
        task_id="first",
        started_at=now - timedelta(hours=2),
        heartbeat_at=now - timedelta(minutes=1),
    )

    # Act
    acquired = await locks.try_acquire_sync_lock("second", ["hubmap"])

    # Assert
    assert acquired is False
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert lock["task_id"] == "first"


@pytest.mark.asyncio
async def test_try_acquire_sync_lock_should_take_over_a_stale_lock_without_a_heartbeat(
    mock_db,
):
    """Test a lock written before heartbeats existed can still be reclaimed.

    A ``$lt`` filter on ``heartbeat_at`` never matches a document lacking
    the field, so a lock left by a crashed sync on an older image is
    reclaimable only through its start time; without that, every later
    sync would be refused until the document was edited by hand.

    Given:
        An active sync lock with no heartbeat_at, started longer ago than
        the stale threshold.
    When:
        A second sync tries to acquire the lock.
    Then:
        It should acquire it.
    """
    # Arrange
    old = datetime.utcnow() - locks.STALE_LOCK_THRESHOLD - timedelta(minutes=1)
    await _seed_sync_lock(mock_db, active=True, task_id="first", started_at=old)

    # Act
    acquired = await locks.try_acquire_sync_lock("second", ["hubmap"])

    # Assert
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert acquired is True
    assert lock["task_id"] == "second"


@pytest.mark.asyncio
async def test_try_acquire_sync_lock_should_refuse_a_fresh_lock_without_a_heartbeat(
    mock_db,
):
    """Test a recently started lock without a heartbeat is still held.

    Given:
        An active sync lock held by task "first" with no heartbeat_at,
        started a minute ago, on a collection with a unique _id.
    When:
        Task "second" tries to acquire the lock.
    Then:
        It should return False and leave the lock with task "first".
    """
    # Arrange
    mock_db[locks.LOCKS_COLLECTION].register_index({"_id": 1}, unique=True)
    await _seed_sync_lock(
        mock_db,
        active=True,
        task_id="first",
        started_at=datetime.utcnow() - timedelta(minutes=1),
    )

    # Act
    acquired = await locks.try_acquire_sync_lock("second", ["hubmap"])

    # Assert
    assert acquired is False
    lock = await mock_db[locks.LOCKS_COLLECTION].find_one({"_id": locks.SYNC_LOCK_ID})
    assert lock["task_id"] == "first"


@pytest.mark.asyncio
async def test_is_sync_running_should_judge_staleness_by_the_heartbeat(mock_db):
    """Test a long, heartbeating run still reports as running.

    Given:
        An active sync lock started two hours ago but heartbeated a minute
        ago.
    When:
        is_sync_running checks it.
    Then:
        It should report the sync as running.
    """
    # Arrange
    now = datetime.utcnow()
    await _seed_sync_lock(
        mock_db,
        active=True,
        started_at=now - timedelta(hours=2),
        heartbeat_at=now - timedelta(minutes=1),
    )

    # Act
    running = await locks.is_sync_running()

    # Assert
    assert running is True


@pytest.mark.asyncio
async def test_is_sync_running_should_report_false_when_the_heartbeat_is_stale(
    mock_db,
):
    """Test a lock whose heartbeat went silent is not a running sync.

    Given:
        An active sync lock started a minute ago but last heartbeated
        longer ago than the stale threshold.
    When:
        is_sync_running checks it.
    Then:
        It should report no sync running.
    """
    # Arrange
    now = datetime.utcnow()
    await _seed_sync_lock(
        mock_db,
        active=True,
        started_at=now - timedelta(minutes=1),
        heartbeat_at=now - locks.STALE_LOCK_THRESHOLD - timedelta(minutes=1),
    )

    # Act
    running = await locks.is_sync_running()

    # Assert
    assert running is False

