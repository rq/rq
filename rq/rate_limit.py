from __future__ import annotations

from datetime import datetime, timedelta
from enum import IntEnum
from functools import cached_property
from typing import TYPE_CHECKING

from redis import Redis
from redis.client import Pipeline

from .defaults import RQ_KEY_PREFIX
from .exceptions import DuplicateJobError
from .job import Job, JobStatus
from .scripts import _build_hset_args
from .utils import as_text, current_timestamp, now, utcformat

if TYPE_CHECKING:
    from .queue import Queue


class RateLimitMode(IntEnum):
    CONCURRENCY = 1
    THROTTLE = 2


class RateLimit:
    """Defines a rate limit for jobs: either a concurrency limit, or a throttle
    of `max` jobs per `duration`.

    Args:
        key: A string key that groups jobs together for rate limiting.
        concurrency: Maximum number of jobs with this key that can be
            queued or executing at the same time.
        max: Number of jobs made eligible per `duration`, spaced evenly.
        duration: Seconds or a `timedelta`. The interval, `duration / max`, is rounded up to
            a whole millisecond.
    """

    def __init__(
        self,
        key: str,
        concurrency: int | None = None,
        *,
        max: int | None = None,
        duration: float | timedelta | None = None,
    ):
        if not key:
            raise ValueError('key must not be empty')
        # Either throttle argument selects throttle mode, so a missing partner gets a throttle error.
        if max is not None or duration is not None:
            self.mode = RateLimitMode.THROTTLE
        else:
            self.mode = RateLimitMode.CONCURRENCY
        if concurrency is not None and self.mode == RateLimitMode.THROTTLE:
            raise ValueError('pass either concurrency, or max and duration, not both')

        self.key = key
        self.concurrency = concurrency
        self.max = max
        self.duration: timedelta | None = None
        self.interval_ms: int | None = None

        if self.mode == RateLimitMode.CONCURRENCY:
            if not isinstance(concurrency, int) or concurrency < 1:
                raise ValueError('concurrency must be an integer of at least 1')
            return

        if not isinstance(max, int) or isinstance(max, bool) or max < 1:
            raise ValueError('max must be an integer of at least 1')
        if isinstance(duration, timedelta):
            self.duration = duration
        elif isinstance(duration, int | float) and not isinstance(duration, bool):
            # timedelta rounds to the nearest microsecond.
            self.duration = timedelta(seconds=duration)
        else:
            raise ValueError('duration must be a number of seconds or a timedelta')
        duration_us = self.duration // timedelta(microseconds=1)
        if duration_us <= 0:
            raise ValueError('duration must be at least 1 microsecond')
        # Round up so the interval never falls below duration / max.
        self.interval_ms = -(-duration_us // (max * 1000))
        # Keeps the TAT arithmetic exact in Lua's doubles.
        if self.interval_ms >= 2**52:
            raise ValueError('duration / max is too large')


# Lua: fill free slots with waiting jobs, oldest first. Each is added to allowed, pushed onto
# its queue (front if enqueue_at_front is set) and marked queued. Returns the promoted job ids.
# Job and queue keys depend on the popped job, so they're built from the passed prefixes.
# KEYS: allowed_key, rate_limited_key
# ARGV: concurrency, timestamp, enqueued_at, queue_key_prefix, job_key_prefix
ACQUIRE_AND_ENQUEUE_SCRIPT = """
local concurrency = tonumber(ARGV[1])
local timestamp = tonumber(ARGV[2])
local enqueued_at = ARGV[3]
local queue_key_prefix = ARGV[4]
local job_key_prefix = ARGV[5]
local promoted = {}

while redis.call('ZCARD', KEYS[1]) < concurrency do
    local result = redis.call('ZPOPMIN', KEYS[2])
    if #result == 0 then
        break
    end
    local job_id = result[1]
    local job_key = job_key_prefix .. job_id
    local fields = redis.call('HMGET', job_key, 'origin', 'status', 'enqueue_at_front')
    local origin, status, enqueue_at_front = fields[1], fields[2], fields[3]
    -- Drop stale entries (missing hash, no origin or not rate_limited); ZPOPMIN removed them.
    if origin and status == 'rate_limited' then
        redis.call('ZADD', KEYS[1], timestamp, job_id)
        if enqueue_at_front == '1' then
            redis.call('LPUSH', queue_key_prefix .. origin, job_id)
        else
            redis.call('RPUSH', queue_key_prefix .. origin, job_id)
        end
        redis.call('HSET', job_key, 'status', 'queued', 'enqueued_at', enqueued_at)
        table.insert(promoted, job_id)
    end
end
return promoted
"""

# Release = remove the completed job from allowed (ARGV[6]) then run the acquire script.
# ARGV: concurrency, timestamp, enqueued_at, queue_key_prefix, job_key_prefix, completed_job_id
RELEASE_AND_ENQUEUE_SCRIPT = "redis.call('ZREM', KEYS[1], ARGV[6])\n" + ACQUIRE_AND_ENQUEUE_SCRIPT

# Like RELEASE_AND_ENQUEUE_SCRIPT, but for callers that don't own the job's outcome (cleanup,
# cancel and delete). If the job's status is queued or started, or it has a live (unexpired)
# execution, e.g. it was canceled or deleted while its horse runs, its slot is not released.
# If it holds no slot, nothing is promoted either. Both cases return an empty list.
# KEYS: allowed_key, rate_limited_key, job_key, executions_key
# ARGV: concurrency, timestamp, enqueued_at, queue_key_prefix, job_key_prefix, job_id
RELEASE_STALE_AND_ENQUEUE_SCRIPT = (
    """
local status = redis.call('HGET', KEYS[3], 'status')
if status == 'queued' or status == 'started' then
    return {}
end
if redis.call('ZCOUNT', KEYS[4], '(' .. ARGV[2], '+inf') > 0 then
    return {}
end
if redis.call('ZREM', KEYS[1], ARGV[6]) == 0 then
    return {}
end
"""
    + ACQUIRE_AND_ENQUEUE_SCRIPT
)


# Lua: if both allowed and rate_limited sets are empty, drop the key from rq:rl-keys
# and delete the config hash and sorted sets. Returns 1 if cleaned up, 0 if not empty.
# KEYS: allowed_key, rate_limited_key, config_key, rl_keys_key
# ARGV: key
CLEANUP_REGISTRY_SCRIPT = """
if redis.call('ZCARD', KEYS[1]) == 0 and redis.call('ZCARD', KEYS[2]) == 0 then
    redis.call('SREM', KEYS[4], ARGV[1])
    redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
    return 1
end
return 0
"""


class ReservationResult(IntEnum):
    """Return codes of the throttle reservation scripts. Rejections write nothing."""

    QUEUED = 0
    SCHEDULED = 1
    DUPLICATE = -1
    HORIZON_EXCEEDED = -2
    INVALID_TAT = -3
    STALE_READY = -4


# Lua: reserve the job's eligibility time (GCRA with zero tolerance): the later of Redis TIME
# and the stored TAT (theoretical arrival time). Checks only; the caller's tail does the writes,
# in the order place_job, job hash, mark_job, commit_tat, so a failed placement leaves nothing.
# KEYS: tat_key, queue_key, scheduled_key, job_key, dependents_key, dependencies_key
# ARGV: interval_ms, job_id, at_front ('1' or '0'), enqueued_at, ttl (-1 for none)
THROTTLE_RESERVE_SCRIPT = """
local interval_ms = tonumber(ARGV[1])
local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local eligible_at_ms = now_ms
local stored_tat = redis.call('GET', KEYS[1])
if stored_tat then
    local tat_ms = tonumber(stored_tat)
    -- Refuse rather than reset, which would over-admit.
    if not tat_ms then return -3 end
    if tat_ms > now_ms then eligible_at_ms = tat_ms end
end
local new_tat_ms = eligible_at_ms + interval_ms
-- 2^43 s in ms: keeps the integer TAT and the float-seconds score ms-exact
if new_tat_ms >= 8796093022208000 then return -2 end
local is_queued = eligible_at_ms == now_ms

local function place_job()
    if is_queued then
        if ARGV[3] == '1' then
            redis.call('LPUSH', KEYS[2], ARGV[2])
        else
            redis.call('RPUSH', KEYS[2], ARGV[2])
        end
    else
        redis.call('ZADD', KEYS[3], eligible_at_ms / 1000, ARGV[2])
    end
end

local function mark_job()
    if is_queued then
        redis.call('HSET', KEYS[4], 'status', 'queued', 'enqueued_at', ARGV[4])
    else
        redis.call('HSET', KEYS[4], 'status', 'scheduled')
    end
    local ttl = tonumber(ARGV[5])
    if ttl > 0 then
        for i = 4, 6 do redis.call('EXPIRE', KEYS[i], ttl) end
    end
end

-- string.format keeps the TAT an integer string; tostring would use %.14g.
local function commit_tat()
    redis.call('SET', KEYS[1], string.format('%d', new_tat_ms))
    redis.call('PEXPIREAT', KEYS[1], new_tat_ms)
end
"""

# Lua: save a new throttled job, then queue or schedule it per its reservation.
# KEYS: as THROTTLE_RESERVE_SCRIPT, plus queues_key (rq:queues)
# ARGV: as THROTTLE_RESERVE_SCRIPT, then the job hash's field/value pairs
RESERVE_AND_ENQUEUE_SCRIPT = (
    """
-- A live id always raises DuplicateJobError, even when the reservation would fail.
if redis.call('EXISTS', KEYS[4]) == 1 then return -1 end
"""
    + THROTTLE_RESERVE_SCRIPT
    + """
place_job()
redis.call('HSET', KEYS[4], unpack(ARGV, 6))
mark_job()
redis.call('SADD', KEYS[7], KEYS[2])
commit_tat()
if is_queued then return 0 end
return 1
"""
)

# Lua: queue or schedule a dependent that's already saved, per its reservation. Writes only
# the fields promotion owns, and removes the ready entry.
# KEYS: as THROTTLE_RESERVE_SCRIPT, plus ready_key (rq:ready:{queue})
# ARGV: as THROTTLE_RESERVE_SCRIPT
RESERVE_AND_PROMOTE_READY_SCRIPT = (
    """
-- The hash may have expired or changed since the caller's WATCH check: EXEC isn't aborted
-- by a watched key expiring on Redis < 6.0.9.
if redis.call('HGET', KEYS[4], 'status') ~= 'ready_to_enqueue' then
    redis.call('ZREM', KEYS[7], ARGV[2])
    return -4
end
"""
    + THROTTLE_RESERVE_SCRIPT
    + """
place_job()
mark_job()
redis.call('ZREM', KEYS[7], ARGV[2])
commit_tat()
if is_queued then return 0 end
return 1
"""
)


def _update_job_from_reservation(job: Job, result: ReservationResult, enqueued_at: datetime) -> None:
    """Raise for a rejected reservation, or update the job's in-memory status to match Redis."""
    if result == ReservationResult.DUPLICATE:
        raise DuplicateJobError(f"Job with ID '{job.id}' already exists")
    if result == ReservationResult.HORIZON_EXCEEDED:
        raise ValueError(f'Throttle {job.rate_limit_key!r} is reserved too far ahead to schedule job {job.id}')
    if result == ReservationResult.INVALID_TAT:
        raise ValueError(f'Throttle {job.rate_limit_key!r} has a malformed TAT in Redis')
    if result == ReservationResult.QUEUED:
        job._status = JobStatus.QUEUED
        job.enqueued_at = enqueued_at
    elif result == ReservationResult.SCHEDULED:
        job._status = JobStatus.SCHEDULED


class RateLimitRegistry:
    """Manages the Redis keys for a rate limit key.

    Each rate limit key has:
    - rq:rl:{key} — a hash storing config (e.g., concurrency)
    - rq:rl:{key}:allowed — sorted set of job IDs the limiter has let through
    - rq:rl:{key}:rate_limited — sorted set of job IDs the limiter is holding back
    - rq:rl-tat:{key} — the throttle's TAT in integer milliseconds, expiring at the TAT
    """

    rl_keys_key = RQ_KEY_PREFIX + ':rl-keys'

    def __init__(self, key: str, connection: Redis):
        self.key = key
        self.connection = connection
        self._acquire_script = connection.register_script(ACQUIRE_AND_ENQUEUE_SCRIPT)
        self._release_script = connection.register_script(RELEASE_AND_ENQUEUE_SCRIPT)
        self._release_stale_script = connection.register_script(RELEASE_STALE_AND_ENQUEUE_SCRIPT)
        self._cleanup_script = connection.register_script(CLEANUP_REGISTRY_SCRIPT)
        self._reserve_and_enqueue_script = connection.register_script(RESERVE_AND_ENQUEUE_SCRIPT)
        self._reserve_and_promote_ready_script = connection.register_script(RESERVE_AND_PROMOTE_READY_SCRIPT)

    def register(self, concurrency: int, pipeline: Pipeline) -> None:
        """Register this rate limit key and persist its config."""
        pipeline.sadd(self.rl_keys_key, self.key)
        pipeline.hset(self.config_key, 'concurrency', concurrency)

    @cached_property
    def concurrency(self) -> int:
        """Read and cache the concurrency limit from Redis; return 0 if unset."""
        value = self.connection.hget(self.config_key, 'concurrency')
        return int(value) if value else 0

    @classmethod
    def all(cls, connection: Redis) -> list[RateLimitRegistry]:
        """Returns all known RateLimitRegistry instances."""
        keys = connection.smembers(cls.rl_keys_key)
        return [cls(key=as_text(key), connection=connection) for key in keys]

    @classmethod
    def from_job(cls, job: Job) -> RateLimitRegistry:
        """Return a registry for the job's rate limit key and connection."""
        assert job.rate_limit_key
        return cls(key=job.rate_limit_key, connection=job.connection)

    @property
    def config_key(self) -> str:
        return f'{RQ_KEY_PREFIX}:rl:{self.key}'

    @property
    def allowed_key(self) -> str:
        return f'{RQ_KEY_PREFIX}:rl:{self.key}:allowed'

    @property
    def rate_limited_key(self) -> str:
        return f'{RQ_KEY_PREFIX}:rl:{self.key}:rate_limited'

    @property
    def tat_key(self) -> str:
        return f'{RQ_KEY_PREFIX}:rl-tat:{self.key}'

    def _reserve_keys_and_args(self, job: Job, queue: Queue, enqueued_at: datetime) -> tuple[list, list]:
        """KEYS and ARGV shared by the reservation scripts."""
        assert job.rate_limit_interval_ms
        keys = [
            self.tat_key,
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

    def reserve_and_enqueue(self, job: Job, queue: Queue) -> None:
        """Reserve the job's eligibility time and save it, queued if eligible now or scheduled
        in `queue`'s `ScheduledJobRegistry` otherwise, in one script.

        Raises:
            DuplicateJobError: If the job's id already exists
            ValueError: If the reservation is rejected
        """
        enqueued_at = now()
        keys, args = self._reserve_keys_and_args(job, queue, enqueued_at)
        result = self._reserve_and_enqueue_script(
            keys=[*keys, queue.redis_queues_keys],
            args=[*args, *_build_hset_args(job)],
        )
        _update_job_from_reservation(job, ReservationResult(result), enqueued_at)

    def reserve_and_promote_ready(self, job: Job, queue: Queue, pipeline: Pipeline) -> bool:
        """Reserve a ready dependent's eligibility time and move it from `queue`'s
        `ReadyJobRegistry` to the queue or its `ScheduledJobRegistry`.

        `pipeline` must be watching the ready entry and job hash; this runs its transaction.
        Returns False if the entry was stale and has been removed.

        Raises:
            ValueError: If the reservation is rejected
        """
        enqueued_at = now()
        keys, args = self._reserve_keys_and_args(job, queue, enqueued_at)
        pipeline.multi()
        self._reserve_and_promote_ready_script(
            keys=[*keys, queue.ready_job_registry.key],
            args=args,
            client=pipeline,
        )
        result = ReservationResult(pipeline.execute()[-1])
        if result == ReservationResult.STALE_READY:
            return False
        _update_job_from_reservation(job, result, enqueued_at)
        return True

    def get_allowed_job_ids(self) -> list[str]:
        """Returns job IDs in the allowed set, ordered by timestamp."""
        return [as_text(job_id) for job_id in self.connection.zrange(self.allowed_key, 0, -1)]

    def get_rate_limited_job_ids(self) -> list[str]:
        """Returns job IDs in the rate_limited set, ordered by timestamp."""
        return [as_text(job_id) for job_id in self.connection.zrange(self.rate_limited_key, 0, -1)]

    def get_allowed_job_count(self) -> int:
        """Returns the number of jobs in the allowed set."""
        return self.connection.zcard(self.allowed_key)

    def get_rate_limited_job_count(self) -> int:
        """Returns the number of jobs in the rate_limited set."""
        return self.connection.zcard(self.rate_limited_key)

    def add_to_rate_limited(self, job_id: str, pipeline: Pipeline, timestamp: float | None = None) -> None:
        """Add a job to the rate_limited set."""
        if timestamp is None:
            timestamp = now().timestamp()
        pipeline.zadd(self.rate_limited_key, {job_id: timestamp})

    def acquire_and_enqueue(
        self, concurrency: int, enqueued_at: datetime | None = None, pipeline: Pipeline | None = None
    ) -> list[str]:
        """Atomically fill free slots with waiting jobs, oldest first.

        Each promoted job is added to allowed, pushed onto its origin queue and marked queued.

        Args:
            concurrency: Maximum number of jobs allowed to be queued or executing simultaneously.
            enqueued_at: Recorded as each promoted job's `enqueued_at`; defaults to now. Pass it
                to mirror the stored value onto an in-memory job without a re-read.
            pipeline: If given, the script is queued on it and runs when the pipeline executes,
                so this returns [] and the promoted ids are in the pipeline's results. If the
                pipeline is watching keys, call `multi()` first.

        Returns:
            The promoted job ids, oldest first.
        """
        from .queue import Queue

        if enqueued_at is None:
            enqueued_at = now()
        timestamp = current_timestamp()
        result = self._acquire_script(
            keys=[self.allowed_key, self.rate_limited_key],
            args=[
                concurrency,
                timestamp,
                utcformat(enqueued_at),
                Queue.redis_queue_namespace_prefix,
                Job.redis_job_namespace_prefix,
            ],
            client=pipeline,
        )
        if pipeline is not None:
            return []
        return [as_text(promoted_id) for promoted_id in result]

    def release_and_enqueue(self, job_id: str) -> list[str]:
        """Atomically release a job's slot, then fill free slots like `acquire_and_enqueue`.

        Args:
            job_id: The job whose slot to release.

        Returns:
            The promoted job ids, oldest first.
        """
        from .queue import Queue

        timestamp = current_timestamp()
        result = self._release_script(
            keys=[self.allowed_key, self.rate_limited_key],
            args=[
                self.concurrency,
                timestamp,
                utcformat(now()),
                Queue.redis_queue_namespace_prefix,
                Job.redis_job_namespace_prefix,
                job_id,
            ],
        )
        return [as_text(promoted_id) for promoted_id in result]

    def release_stale_and_enqueue(self, job_id: str) -> list[str]:
        """Atomically release a job's slot if it no longer needs it, then fill free slots like
        `acquire_and_enqueue`. See RELEASE_STALE_AND_ENQUEUE_SCRIPT for the checks.

        Returns:
            The promoted job ids, oldest first.
        """
        from .executions import ExecutionRegistry
        from .queue import Queue

        timestamp = current_timestamp()
        executions_key = ExecutionRegistry(job_id, connection=self.connection).key
        result = self._release_stale_script(
            keys=[self.allowed_key, self.rate_limited_key, Job.key_for(job_id), executions_key],
            args=[
                self.concurrency,
                timestamp,
                utcformat(now()),
                Queue.redis_queue_namespace_prefix,
                Job.redis_job_namespace_prefix,
                job_id,
            ],
        )
        return [as_text(promoted_id) for promoted_id in result]

    def cancel(self, job_id: str, pipeline: Pipeline | None = None) -> list[str]:
        """Remove a job from rate limit tracking and, if it held a slot, fill free slots
        with waiting jobs.

        Call after the job was canceled or deleted, so its status is no longer queued or started.
        If the job has a live execution, its slot is not released.

        Args:
            job_id: The job ID to remove.
            pipeline: If given, only the removal from rate_limited is queued on it. The job's slot
                stays held until its execution ends or cleanup finds no live execution.

        Returns:
            The promoted job ids; always [] with a pipeline.
        """
        if pipeline is not None:
            pipeline.zrem(self.rate_limited_key, job_id)
            return []

        self.connection.zrem(self.rate_limited_key, job_id)
        return self.release_stale_and_enqueue(job_id)

    def _release_stale_allowed_jobs(self) -> None:
        """Free allowed slots whose job no longer exists or is not in a state
        that legitimately holds a slot (queued or started).

        Any other state — missing, terminal, scheduled or malformed — means the
        slot leaked and should be freed so rate_limited jobs can proceed. If the
        job has a live execution (it was canceled or deleted while running), its
        slot is not released.
        """
        allowed_statuses = (JobStatus.QUEUED, JobStatus.STARTED)
        job_ids = self.get_allowed_job_ids()
        if not job_ids:
            return

        # Read only the status field — hydrating a full Job (Job.restore) raises on a
        # malformed status; here an unknown/missing status is just treated as stale.
        with self.connection.pipeline() as pipeline:
            for job_id in job_ids:
                pipeline.hget(Job.key_for(job_id), 'status')
            raw_statuses = pipeline.execute()

        for job_id, raw_status in zip(job_ids, raw_statuses):
            status = as_text(raw_status) if raw_status else None
            if status not in allowed_statuses:
                # The status read above may be stale by now; the script re-checks it.
                self.release_stale_and_enqueue(job_id)

    def cleanup(self) -> None:
        """Free stale allowed slots, fill free slots with waiting jobs, then remove the
        registry if both allowed and rate_limited are empty.

        Called during periodic maintenance to handle cases where jobs are stuck
        in rate_limited (e.g., worker crashed before releasing capacity) or where a
        job left the allowed set holding a slot it should have released.
        """
        self._release_stale_allowed_jobs()

        if self.concurrency and self.acquire_and_enqueue(self.concurrency):
            return

        # Atomically remove registry if empty
        self._cleanup_script(
            keys=[self.allowed_key, self.rate_limited_key, self.config_key, self.rl_keys_key],
            args=[self.key],
        )


def release_slot(job: Job) -> list[str]:
    """Release the job's slot unless its cached status is queued or started, and
    promote waiting jobs.

    Call after the transaction setting the outcome commits, with the job's
    cached status matching that outcome.

    Returns the promoted job ids.
    """
    if not job.has_concurrency_rate_limit or job.get_status(refresh=False) in (JobStatus.QUEUED, JobStatus.STARTED):
        return []
    return RateLimitRegistry.from_job(job).release_and_enqueue(job.id)
