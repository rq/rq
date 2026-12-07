"""Time-based rate limits: jobs sharing a key become eligible at most once per interval.

Each rate limit key has one Redis string, `rq:time-based-rl:{key}`: the key's next eligible time in
integer milliseconds, expiring at that time. A reservation takes the later of Redis TIME and
the next eligible time, then advances it by one interval (GCRA with zero tolerance).
"""

from __future__ import annotations

from datetime import datetime
from enum import IntEnum
from typing import TYPE_CHECKING

from redis.client import Pipeline

from .defaults import RQ_KEY_PREFIX
from .exceptions import DuplicateJobError
from .job import Job, JobStatus
from .scripts import _build_hset_args
from .utils import now, utcformat

if TYPE_CHECKING:
    from .queue import Queue

# 10000-01-01 UTC in ms. Scheduled scores must stay within `datetime`'s range, since
# `ScheduledJobRegistry.get_scheduled_time()` converts them to one.
TIME_BASED_HORIZON_MS = 253_402_300_800_000


class ReservationResult(IntEnum):
    """Return codes of the reservation scripts. Rejections write nothing."""

    QUEUED = 0
    SCHEDULED = 1
    DUPLICATE = -1
    HORIZON_EXCEEDED = -2
    INVALID_NEXT_ELIGIBLE = -3
    STALE_READY = -4


def _reservation_script(precheck: str, writes: str) -> str:
    """Build a script that runs `precheck`, reserves the job's eligibility time, then runs
    `writes`. Every rejection returns before the first write; `writes` should keep the order
    place_job, job hash, mark_job, commit_next_eligible, so a failed placement leaves nothing.

    KEYS: time_based_key, queue_key, scheduled_key, job_key, dependents_key, dependencies_key,
        then one key of the caller's
    ARGV: interval_ms, job_id, at_front ('1' or '0'), enqueued_at, ttl (-1 for none), then
        the caller's arguments
    """
    return f"""
local job_key = KEYS[4]
local job_id = ARGV[2]
{precheck}
local interval_ms = tonumber(ARGV[1])
local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local eligible_at_ms = now_ms
local stored_next_eligible = redis.call('GET', KEYS[1])
if stored_next_eligible then
    local next_eligible_ms = tonumber(stored_next_eligible)
    -- Refuse rather than reset, which would over-admit.
    if not next_eligible_ms then return -3 end -- INVALID_NEXT_ELIGIBLE
    if next_eligible_ms > now_ms then eligible_at_ms = next_eligible_ms end
end
local new_next_eligible_ms = eligible_at_ms + interval_ms
if new_next_eligible_ms >= {TIME_BASED_HORIZON_MS} then return -2 end -- HORIZON_EXCEEDED
local is_queued = eligible_at_ms == now_ms

local function place_job()
    if is_queued then
        if ARGV[3] == '1' then
            redis.call('LPUSH', KEYS[2], job_id)
        else
            redis.call('RPUSH', KEYS[2], job_id)
        end
    else
        redis.call('ZADD', KEYS[3], eligible_at_ms / 1000, job_id)
    end
end

local function mark_job()
    if is_queued then
        redis.call('HSET', job_key, 'status', 'queued', 'enqueued_at', ARGV[4])
    else
        redis.call('HSET', job_key, 'status', 'scheduled')
    end
    local ttl = tonumber(ARGV[5])
    if ttl > 0 then
        for i = 4, 6 do redis.call('EXPIRE', KEYS[i], ttl) end
    end
end

-- string.format keeps the time an integer string; tostring would use %.14g.
local function commit_next_eligible()
    redis.call('SET', KEYS[1], string.format('%d', new_next_eligible_ms))
    redis.call('PEXPIREAT', KEYS[1], new_next_eligible_ms)
end
{writes}
if is_queued then return 0 end -- QUEUED
return 1 -- SCHEDULED
"""


# Save a new time-based rate-limited job, then queue or schedule it.
# KEYS[7]: queues_key (rq:queues). ARGV[6:]: the job hash's field/value pairs.
ENQUEUE_SCRIPT = _reservation_script(
    precheck="""
-- A live id always raises DuplicateJobError, even when the reservation would fail.
if redis.call('EXISTS', job_key) == 1 then return -1 end -- DUPLICATE
""",
    writes="""
place_job()
redis.call('HSET', job_key, unpack(ARGV, 6))
mark_job()
redis.call('SADD', KEYS[7], KEYS[2])
commit_next_eligible()
""",
)

# Queue or schedule a dependent that's already saved, writing only the fields promotion owns,
# and remove its ready entry.
# KEYS[7]: ready_key (rq:ready:{queue})
PROMOTE_READY_SCRIPT = _reservation_script(
    precheck="""
-- The hash may have expired or changed since the caller's WATCH check: EXEC isn't aborted
-- by a watched key expiring on Redis < 6.0.9.
if redis.call('HGET', job_key, 'status') ~= 'ready_to_enqueue' then
    redis.call('ZREM', KEYS[7], job_id)
    return -4 -- STALE_READY
end
""",
    writes="""
place_job()
mark_job()
redis.call('ZREM', KEYS[7], job_id)
commit_next_eligible()
""",
)


def time_based_key(key: str) -> str:
    """The Redis key holding a time-based rate limit's next eligible time."""
    return f'{RQ_KEY_PREFIX}:time-based-rl:{key}'


def _reservation_keys_and_args(queue: Queue, job: Job, enqueued_at: datetime) -> tuple[list, list]:
    """KEYS and ARGV shared by the reservation scripts."""
    assert job.rate_limit_key and job.rate_limit_interval_ms
    keys = [
        time_based_key(job.rate_limit_key),
        queue.key,
        queue.scheduled_job_registry.key,
        job.key,
        job.dependents_key,
        job.dependencies_key,
    ]
    args = [
        job.rate_limit_interval_ms,
        job.id,
        '1' if job.should_enqueue_at_front() else '0',
        utcformat(enqueued_at),
        job.ttl if job.ttl is not None else -1,
    ]
    return keys, args


def _update_job_from_reservation(job: Job, result: ReservationResult, enqueued_at: datetime) -> None:
    """Raise for a rejected reservation, or update the job's in-memory status to match Redis."""
    if result == ReservationResult.DUPLICATE:
        raise DuplicateJobError(f"Job with ID '{job.id}' already exists")
    if result == ReservationResult.HORIZON_EXCEEDED:
        raise ValueError(
            f'Time-based rate limit {job.rate_limit_key!r} is reserved too far ahead to schedule job {job.id}'
        )
    if result == ReservationResult.INVALID_NEXT_ELIGIBLE:
        raise ValueError(f'Time-based rate limit {job.rate_limit_key!r} has a malformed next eligible time in Redis')
    if result == ReservationResult.QUEUED:
        job._status = JobStatus.QUEUED
        job.enqueued_at = enqueued_at
    elif result == ReservationResult.SCHEDULED:
        job._status = JobStatus.SCHEDULED


def enqueue_job(queue: Queue, job: Job) -> None:
    """Reserve a new job's eligibility time and save it on `queue`'s connection, queued if
    eligible now or scheduled in `queue`'s `ScheduledJobRegistry` otherwise, in one script.

    Raises:
        DuplicateJobError: If the job's id already exists
        ValueError: If the reservation is rejected
    """
    enqueued_at = now()
    keys, args = _reservation_keys_and_args(queue, job, enqueued_at)
    script = queue.connection.register_script(ENQUEUE_SCRIPT)
    result = script(keys=[*keys, queue.redis_queues_keys], args=[*args, *_build_hset_args(job)])
    _update_job_from_reservation(job, ReservationResult(result), enqueued_at)


def enqueue_ready_job(queue: Queue, job: Job, pipeline: Pipeline) -> bool:
    """Reserve a ready dependent's eligibility time and move it from `queue`'s
    `ReadyJobRegistry` to the queue or its `ScheduledJobRegistry`.

    `pipeline` must be watching the ready entry and job hash; this runs its transaction.
    Returns False if the entry was stale and has been removed.

    Raises:
        ValueError: If the reservation is rejected
    """
    enqueued_at = now()
    keys, args = _reservation_keys_and_args(queue, job, enqueued_at)
    script = queue.connection.register_script(PROMOTE_READY_SCRIPT)
    pipeline.multi()
    script(keys=[*keys, queue.ready_job_registry.key], args=args, client=pipeline)
    result = ReservationResult(pipeline.execute()[-1])
    if result == ReservationResult.STALE_READY:
        return False
    _update_job_from_reservation(job, result, enqueued_at)
    return True
