from __future__ import annotations

import calendar
import logging
import warnings
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, cast

from redis.exceptions import WatchError

from rq.serializers import resolve_serializer

from .callbacks import execute_failure_callback
from .connections import get_connection_kwargs
from .defaults import DEFAULT_FAILURE_TTL, FORMAT_KEY_PREFIX, RQ_KEY_PREFIX
from .exceptions import AbandonedJobError, InvalidJobOperation, NoSuchJobError
from .job import Job, JobStatus
from .job_lifecycle import call_exception_handlers, record_job_failure
from .queue import Queue
from .rate_limit import RateLimitRegistry, release_slot
from .timeouts import BaseDeathPenalty, UnixSignalDeathPenalty
from .utils import as_text, backend_class, current_timestamp, now, parse_composite_key

if TYPE_CHECKING:
    from redis import Redis
    from redis.client import Pipeline

    from rq.executions import Execution
    from rq.serializers import Serializer


logger = logging.getLogger('rq.registry')


class BaseRegistry:
    """
    Base implementation of a job registry, implemented in Redis sorted set.
    Each job is stored as a key in the registry, scored by expiration time
    (unix timestamp).
    """

    job_class = Job
    death_penalty_class = UnixSignalDeathPenalty
    key_template = FORMAT_KEY_PREFIX + ':registry:{0}'
    connection: Redis

    def __init__(
        self,
        name: str = 'default',
        connection: Redis | None = None,
        job_class: type[Job] | None = None,
        queue: Queue | None = None,
        serializer: Serializer | str | None = None,
        death_penalty_class: type[BaseDeathPenalty] | None = None,
    ):
        if queue:
            self.name = queue.name
            self.connection = queue.connection
            self.serializer = queue.serializer
        else:
            self.name = name
            self.connection = connection  # type: ignore[assignment]
            self.serializer = resolve_serializer(serializer)

        self.key = self.key_template.format(self.name)
        self.job_class = job_class if job_class else Job
        self.death_penalty_class = backend_class(self, 'death_penalty_class', override=death_penalty_class)  # type: ignore[assignment]

    def __len__(self):
        """Returns the number of jobs in this registry"""
        return self.count

    def __eq__(self, other):
        # Compare the portable connection kwargs (stripped of per-connection runtime state such as
        # redis-py 8's maintenance-notification objects), so a connection rebuilt from
        # parse_connection still compares equal to the original it was derived from.
        return self.name == other.name and get_connection_kwargs(self.connection) == get_connection_kwargs(
            other.connection
        )

    def __contains__(self, item: Any) -> bool:
        """
        Returns a boolean indicating registry contains the given
        job instance or job id.

        Args:
            item (Union[str, Job]): A Job ID or a Job.
        """
        job_id = item
        if isinstance(item, self.job_class):
            job_id = item.id
        return self.connection.zscore(self.key, cast(str, job_id)) is not None

    @property
    def count(self) -> int:
        """Returns the number of jobs in this registry after running cleanup

        Returns:
            int: _description_
        """
        return self.get_job_count(cleanup=True)

    def get_job_count(self, cleanup=True) -> int:
        """Returns the number of jobs in this registry after optional cleanup.

        Args:
            cleanup (bool, optional): _description_. Defaults to True.

        Returns:
            int: _description_
        """
        if cleanup:
            self.cleanup()
        return self.connection.zcard(self.key)

    def add(self, job: Job, ttl: int = 0, pipeline: Pipeline | None = None, xx: bool = False) -> int:
        """Adds a job to a registry with expiry time of now + ttl, unless it's -1 which is set to +inf

        Args:
            job (Job): The Job to add, or job_id.
            ttl (int, optional): The time to live. Defaults to 0.
            pipeline (Optional['Pipeline'], optional): The Redis Pipeline. Defaults to None.
            xx (bool, optional): .... Defaults to False.

        Returns:
            result (int): The ZADD command result
        """
        score: int | str = ttl if ttl < 0 else current_timestamp() + ttl
        if score == -1:
            score = '+inf'
        if pipeline is not None:
            return cast(int, pipeline.zadd(self.key, {job.id: score}, xx=xx))

        return self.connection.zadd(self.key, {job.id: score}, xx=xx)

    def remove(self, job: Job | str, pipeline: Pipeline | None = None, delete_job: bool = False):
        """Removes job from registry and deletes it if `delete_job == True`

        Args:
            job (Job|str): The Job to remove from the registry, or job_id
            pipeline (Pipeline|None): The Redis Pipeline. Defaults to None.
            delete_job (bool, optional): If should delete the job.. Defaults to False.
        """
        connection = pipeline if pipeline is not None else self.connection
        job_id = job.id if isinstance(job, self.job_class) else job
        result = connection.zrem(self.key, job_id)
        if delete_job:
            if isinstance(job, self.job_class):
                job_instance = job
            else:
                job_instance = Job.fetch(job_id, connection=connection, serializer=self.serializer)
            job_instance.delete()
        return result

    def get_expired_job_ids(self, timestamp: float | None = None):
        """Returns job ids whose score are less than current timestamp.

        Returns ids for jobs with an expiry time earlier than timestamp,
        specified as seconds since the Unix epoch. timestamp defaults to call
        time if unspecified.
        """
        score = timestamp if timestamp is not None else current_timestamp()
        expired_jobs = self.connection.zrangebyscore(self.key, 0, score)
        return [self.parse_job_id(job_id) for job_id in expired_jobs]

    def get_job_ids(self, start: int = 0, end: int = -1, desc: bool = False, cleanup: bool = True) -> list[str]:
        """Returns list of all job ids.

        Args:
            start (int, optional): start rank. Defaults to 0.
            end (int, optional): end rank. Defaults to -1.
            desc (bool, optional): sort in reversed order. Defaults to False.
            cleanup (bool, optional): whether to perform the cleanup. Defaults to True.

        Returns:
            List[str]: list of the job ids in the registry
        """
        if cleanup:
            self.cleanup()
        return [self.parse_job_id(job_id) for job_id in self.connection.zrange(self.key, start, end, desc=desc)]

    def get_queue(self):
        """Returns Queue object associated with this registry."""
        return Queue(self.name, connection=self.connection, serializer=self.serializer)

    def get_expiration_time(self, job: Job) -> datetime | None:
        """Returns job's expiration time.

        Args:
            job (Job): The Job to get the expiration

        Returns:
            datetime (Optional[datetime]): The expiration time, or None if the job never expires
        """
        score = self.connection.zscore(self.key, job.id)
        # A TTL of -1 is stored as +inf, or as -1 in FailedJobRegistry
        if score is not None and (score < 0 or score == float('inf')):
            return None
        return datetime.fromtimestamp(score, timezone.utc)  # type: ignore[arg-type]

    def requeue(self, job_or_id: Job | str, at_front: bool = False) -> Job:
        """Requeues the job with the given job ID.

        Args:
            job_or_id (Union[&#39;Job&#39;, str]): The Job or the Job ID
            at_front (bool, optional): If the Job should be put at the front of the queue. Defaults to False.

        Raises:
            InvalidJobOperation: If nothing is returned from the `ZREM` operation.

        Returns:
            Job: The Requeued Job.
        """
        if isinstance(job_or_id, self.job_class):
            job = job_or_id
            serializer = job.serializer
        else:
            serializer = self.serializer
            job = self.job_class.fetch(job_or_id, connection=self.connection, serializer=serializer)

        result = self.connection.zrem(self.key, job.id)
        if not result:
            raise InvalidJobOperation

        queue = Queue(job.origin, connection=self.connection, job_class=self.job_class, serializer=serializer)
        job.started_at = None
        job.ended_at = None
        job._exc_info = ''  # TODO: this should be removed
        if job.has_rate_limit:
            # Requeued jobs must reacquire capacity.
            job.enqueue_at_front = at_front
            return queue._enqueue_rate_limited_job(job)
        with self.connection.pipeline() as pipeline:
            job = queue._enqueue_job(job, pipeline=pipeline, at_front=at_front)
            pipeline.execute()
        return job

    @staticmethod
    def parse_job_id(entry: str) -> str:
        """Generic function to retrieve the job id from the stored entry.
        Some Registries might have a different entry format.

        Args:
            entry (str): the entry from the registry

        Returns:
            str: the job_id parsed from the registry.
        """
        # base registry only stores job_ids as is.
        if not isinstance(entry, str):
            entry = as_text(entry)  # type: ignore
        return entry

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """This method is automatically called by `count()` and `get_job_ids()` methods
        implemented in BaseRegistry. Base registry doesn't have any special cleanup instructions"""


class StartedJobRegistry(BaseRegistry):
    """
    Registry of currently executing jobs. Each queue maintains a
    StartedJobRegistry. Jobs in this registry are ones that are currently
    being executed.

    Jobs are added to registry right before they are executed and removed
    right after completion (success or failure).

    Each entry is a {job_id}:{execution_id}
    """

    key_template = FORMAT_KEY_PREFIX + ':wip:{0}'

    @property
    def cleanup_lock_key(self) -> str:
        """Redis key of the lock held while `cleanup` handles expired executions."""
        return f'{RQ_KEY_PREFIX}:clean_started_registry:{self.name}'

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """Handles abandoned jobs whose execution expired before `timestamp`.

        Each one is retried if it has retries left, otherwise moved to the FailedJobRegistry.
        Its rate limit slot is freed unless the job was requeued.

        Args:
            timestamp (float, optional): Unix timestamp to use as the cutoff. Defaults to now.
            exception_handlers (list, optional): Handlers to call for each abandoned job.
        """
        score = timestamp if timestamp is not None else current_timestamp()

        # Two overlapping cleanups would both retry or fail the same job, so only one runs at a time.
        # The TTL only matters if this process dies before releasing; it leaves room for slow failure callbacks.
        if not self.connection.set(self.cleanup_lock_key, 1, nx=True, ex=300):
            return

        try:
            # A job can have several expired executions, but must only be handled once
            entries_by_job_id: dict[str, list[str]] = defaultdict(list)
            for entry in self.connection.zrangebyscore(self.key, 0, score):
                entries_by_job_id[self.parse_job_id(entry)].append(as_text(entry))
            if not entries_by_job_id:
                return

            queue = self.get_queue()
            failed_jobs: list[tuple[Job, str]] = []

            try:
                for job_id, entries in entries_by_job_id.items():
                    try:
                        job = self.job_class.fetch(job_id, connection=self.connection, serializer=self.serializer)
                    except NoSuchJobError:
                        continue

                    # Leftover registry entries after success/failure are not abandoned
                    # jobs. Only STARTED still means the worker died mid-request.
                    if job.get_status(refresh=False) != JobStatus.STARTED:
                        continue

                    # Callbacks may change the job, so remember which run was abandoned
                    abandoned_run = self._get_run(job)
                    fetched_meta = job._serialize_meta()

                    # The work-horse died in another process, so there is no traceback to pass.
                    # A raising callback must not abort the batch, so log and swallow it.
                    try:
                        execute_failure_callback(
                            job, self.death_penalty_class, AbandonedJobError, AbandonedJobError(), None
                        )
                    except Exception:
                        logger.exception(
                            '%s cleanup: failure callback for job %s raised', self.__class__.__name__, job.id
                        )

                    if exception_handlers:
                        call_exception_handlers(exception_handlers, job, AbandonedJobError, AbandonedJobError(), None)

                    exc_string = self._handle_abandoned_job(job, abandoned_run, fetched_meta, entries, score, queue)
                    if exc_string is None:
                        continue
                    if exc_string:
                        failed_jobs.append((job, exc_string))
                    # Release only after the commit, so promotion sees the job's persisted status.
                    release_slot(job)

                self.connection.zremrangebyscore(self.key, 0, score)
            finally:
                # Webhooks can be slow, so fire them only after all jobs are handled. Jobs that are
                # already failed won't be seen by the next cleanup, so do it even if a later one raises.
                for failed_job, exc_string in failed_jobs:
                    failed_job.send_webhooks(JobStatus.FAILED, exc_string=exc_string)
        finally:
            self.connection.delete(self.cleanup_lock_key)

    @staticmethod
    def _get_run(job: Job) -> tuple:
        """Returns the values that change when the job is run again, moved or replaced by one with the same ID."""
        return job.origin, job.enqueued_at, job.started_at

    def _handle_abandoned_job(
        self,
        job: Job,
        abandoned_run: tuple,
        fetched_meta: bytes,
        entries: list[str],
        timestamp: float,
        queue: Queue,
    ) -> str | None:
        """Retries or fails an abandoned job, unless it was changed in Redis since it was fetched.

        Args:
            job (Job): The abandoned job
            abandoned_run (tuple): The job's `_get_run()` when it was fetched
            fetched_meta (bytes): The job's serialized meta when it was fetched
            entries (list[str]): The job's expired registry entries
            timestamp (float): Unix timestamp up to which entries are considered expired
            queue (Queue): The queue the job belongs to

        Returns:
            exc_string (str | None): The failure reason, empty if the job was retried, None if it was left alone
        """
        retries_left = job.retries_left
        # A callback may have marked the job as failed
        expected_statuses = (JobStatus.STARTED, JobStatus.FAILED)
        dependent_job_ids_by_queue: dict[str, list[str]] = {}
        exc_string = ''
        # Retrying saves meta, so unless a callback changed it on `job`, keep what's stored by then
        use_stored_meta = bool(retries_left) and job._serialize_meta() == fetched_meta
        # Cache the version, so that enqueueing doesn't need a second connection while the pipeline holds one
        queue.get_redis_server_version()

        with self.connection.pipeline() as pipeline:
            while True:
                try:
                    pipeline.watch(job.key, job.dependents_key)
                    current_job = self.job_class(job.id, connection=self.connection, serializer=self.serializer)
                    try:
                        current_job.restore(pipeline.hgetall(job.key))
                    except NoSuchJobError:
                        return None
                    if self._get_run(current_job) != abandoned_run:
                        return None
                    if current_job.get_status(refresh=False) not in expected_statuses:
                        return None
                    # A late heartbeat also writes to the job, so one that arrives after this aborts the commit
                    expiries = [cast('float | None', pipeline.zscore(self.key, entry)) for entry in entries]
                    if any(expiry is not None and expiry > timestamp for expiry in expiries):
                        return None
                    # The worker came back and failed the job itself
                    if current_job.get_status(refresh=False) == JobStatus.FAILED and None in expiries:
                        return None

                    if retries_left and retries_left > 0:
                        if use_stored_meta:
                            job.meta, job._unreadable_meta = current_job.meta, current_job._unreadable_meta
                        pipeline.multi()
                        job.retry(queue, pipeline)
                    else:
                        exc_string = (
                            f'Moved to {FailedJobRegistry.__name__}, due to {AbandonedJobError.__name__}, at {now()}'
                        )
                        # Dependents are checked against the cached status, FAILED isn't persisted yet
                        job._status = JobStatus.FAILED
                        dependent_job_ids_by_queue = queue.move_dependents_to_ready(
                            job, pipeline=pipeline, refresh_job_status=False
                        )
                        if not pipeline.explicit_transaction:
                            pipeline.multi()
                        record_job_failure(job, exc_string, pipeline)

                    pipeline.zrem(self.key, *entries)
                    pipeline.execute()
                    break
                except WatchError:
                    job.retries_left = retries_left

        if exc_string:
            logger.warning('%s cleanup: %s %s', self.__class__.__name__, job.id, exc_string)
            queue.enqueue_ready_jobs_by_queue(dependent_job_ids_by_queue)

        return exc_string

    def add_execution(self, execution: Execution, pipeline: Pipeline, ttl: int = 0, xx: bool = False) -> int:
        """Adds an execution to a registry with expiry time of now + ttl, unless it's -1 which is set to +inf

        Args:
            execution (Execution): The Execution to add.
            pipeline (Pipeline): The Redis Pipeline.
            ttl (int, optional): The time to live. Defaults to 0.
            xx (bool, optional): .... Defaults to False.

        Returns:
            result (int): The ZADD command result
        """
        score: int | str = ttl if ttl < 0 else current_timestamp() + ttl
        if score == -1:
            score = '+inf'

        return pipeline.zadd(self.key, {execution.composite_key: score}, xx=xx)  # type: ignore

    def remove_execution(
        self,
        execution: Execution,
        job: Job | None = None,
        pipeline: Pipeline | None = None,
        delete_job: bool = False,
    ) -> None:
        """Removes job from registry and deletes it if `delete_job == True`

        Args:
            execution (Execution): The Execution to remove
            job (Optional[Job]): The Job to remove from the registry
            pipeline (Optional['Pipeline'], optional): The Redis Pipeline. Defaults to None.
            delete_job (bool, optional): If should delete the job.. Defaults to False.
        """
        connection = pipeline if pipeline is not None else self.connection
        connection.zrem(self.key, execution.composite_key)
        # if delete_job:
        #     job.delete()

    def get_job_and_execution_ids(
        self, start: int = 0, end: int = -1, desc: bool = False, cleanup: bool = True
    ) -> list[tuple[str, str]]:
        """Function to retrieve a list of tuples where the first item is the job id and
            the second is the execution id.

        Args:
            start (int, optional): start rank. Defaults to 0.
            end (int, optional): end rank. Defaults to -1.
            desc (bool, optional): sort in reversed order. Defaults to False.
            cleanup (bool, optional): whether to perform the cleanup. Defaults to True.

        Returns:
            List[Tuple[str, str]]: a list of tuples where the first item is the job id and
            the second is the execution id.
        """
        if cleanup:
            self.cleanup()
        return [
            parse_composite_key(as_text(entry)) for entry in self.connection.zrange(self.key, start, end, desc=desc)
        ]

    def __contains__(self, item: Any) -> bool:
        """Method to check if the item is in the registry.

        Args:
            item (Any): Either a Job (instance of job_class) or a job id.

        Returns:
            bool: True if the item is in the registry.
        """
        job_id = item
        if isinstance(item, self.job_class):
            job_id = item.id
        return cast(str, job_id) in self.get_job_ids(cleanup=False)

    def add(self, job: Job, ttl: int = 0, pipeline: Pipeline | None = None, xx: bool = False) -> int:
        raise NotImplementedError()

    def remove(self, job: Job | str, pipeline: Pipeline | None = None, delete_job: bool = False):
        raise NotImplementedError()

    @staticmethod
    def parse_job_id(entry: str) -> str:
        # other classes might have a different entry format
        # base registry stores just the job id
        if not isinstance(entry, str):
            entry = as_text(entry)  # type: ignore
        job_id, _execution_id = parse_composite_key(entry)
        return job_id

    def remove_executions(self, job: Job, pipeline: Pipeline | None = None) -> None:
        """Removes job executions from the started job registry.

        Args:
            job (Job): The Job to remove from the registry
            pipeline (Optional['Pipeline']): The Redis Pipeline. Defaults to None.
        """
        from .executions import Execution

        connection = pipeline if pipeline is not None else self.connection
        # Build composite keys from the registry's IDs. Do not fetch the executions: a hash
        # can have expired or lack fields, and only the key is needed here.
        execution_ids = [
            Execution(id=execution_id, job_id=job.id, connection=self.connection).composite_key
            for execution_id in job.execution_registry.get_execution_ids(pipeline=pipeline)
        ]
        if execution_ids:
            connection.zrem(self.key, *execution_ids)


class FinishedJobRegistry(BaseRegistry):
    """
    Registry of jobs that have been completed. Jobs are added to this
    registry after they have successfully completed for monitoring purposes.
    """

    key_template = FORMAT_KEY_PREFIX + ':finished:{0}'

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """Remove expired jobs from registry.

        Removes jobs with an expiry time earlier than timestamp, specified as
        seconds since the Unix epoch. timestamp defaults to call time if
        unspecified.
        """
        score = timestamp if timestamp is not None else current_timestamp()
        self.connection.zremrangebyscore(self.key, 0, score)


class FailedJobRegistry(BaseRegistry):
    """
    Registry of containing failed jobs.
    """

    key_template = FORMAT_KEY_PREFIX + ':failed:{0}'

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """Remove expired jobs from registry.

        Removes jobs with an expiry time earlier than timestamp, specified as
        seconds since the Unix epoch. timestamp defaults to call time if
        unspecified.
        """
        score = timestamp if timestamp is not None else current_timestamp()
        self.connection.zremrangebyscore(self.key, 0, score)

    def add(  # type: ignore[override]
        self,
        job: Job,
        ttl=None,
        exc_string: str = '',
        pipeline: Pipeline | None = None,
    ):
        """
        Adds a job to a registry with expiry time of now + ttl.
        `ttl` defaults to DEFAULT_FAILURE_TTL if not specified.
        """
        if ttl is None:
            ttl = DEFAULT_FAILURE_TTL
        score = ttl if ttl < 0 else current_timestamp() + ttl

        if pipeline:
            p = pipeline
        else:
            p = self.connection.pipeline()

        job._exc_info = exc_string
        job.save(pipeline=p, include_meta=False, include_result=False)
        job.cleanup(ttl=ttl, pipeline=p)
        p.zadd(self.key, {job.id: score})

        if not pipeline:
            p.execute()


class DeferredJobRegistry(BaseRegistry):
    """
    Registry of deferred jobs (waiting for another job to finish).
    """

    key_template = FORMAT_KEY_PREFIX + ':deferred:{0}'

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """Deferred jobs don't expire based on time, so cleanup is a no-op."""
        pass

    def add(self, job: Job, ttl: int | None = None, pipeline: Pipeline | None = None, xx: bool = False) -> int:
        """Adds a job to the deferred registry, scored by creation time."""
        score = current_timestamp()
        connection = pipeline if pipeline is not None else self.connection
        return connection.zadd(self.key, {job.id: score}, xx=xx)


class ReadyJobRegistry(BaseRegistry):
    """
    Registry of jobs whose dependencies have been met and are awaiting
    enqueue onto the queue list. This is a transient, internal recovery
    state: the happy path enqueues these jobs synchronously after the
    dependency transaction commits; if the process dies in between,
    maintenance cleanup picks them up.
    """

    key_template = FORMAT_KEY_PREFIX + ':ready:{0}'

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None) -> list[Job]:
        """Recover any jobs that were left in the registry by enqueuing them onto the queue."""
        job_ids = [self.parse_job_id(job_id) for job_id in self.connection.zrange(self.key, 0, -1)]
        return self.enqueue_jobs(job_ids)

    def add(self, job: Job, ttl: int | None = None, pipeline: Pipeline | None = None, xx: bool = False) -> int:
        """Adds a job to the ready registry, scored by creation time."""
        score = current_timestamp()
        connection = pipeline if pipeline is not None else self.connection
        return connection.zadd(self.key, {job.id: score}, xx=xx)

    def register_jobs(self, jobs: Sequence[Job], pipeline: Pipeline) -> None:
        """Move dependents into the ready state inside the caller's watched transaction.

        For each job, appends three ops to ``pipeline``:
          1. remove from this queue's DeferredJobRegistry
          2. set status to READY_TO_ENQUEUE
          3. add to this ReadyJobRegistry

        All jobs must belong to this registry's queue (``job.origin == self.name``).
        The caller owns WATCH/MULTI/EXEC; this method only queues commands.
        """
        deferred_registry = DeferredJobRegistry(
            name=self.name, connection=self.connection, job_class=self.job_class, serializer=self.serializer
        )
        for job in jobs:
            deferred_registry.remove(job, pipeline=pipeline)
            job.set_status(JobStatus.READY_TO_ENQUEUE, pipeline=pipeline)
            self.add(job, pipeline=pipeline)

    def enqueue_jobs(self, job_ids: list[str]) -> list[Job]:
        """Move jobs from the ready registry onto the queue list.

        Uses optimistic locking (WATCH/MULTI) per job: if another caller mutates the
        registry entry or the job's status between read and commit, this method skips
        that job for now — a later cleanup pass revisits it. This guarantees no
        duplicate enqueues at the cost of occasionally conceding a contended job.

        For each id:
          - if the job no longer exists, drop the stale registry entry;
          - if the job's status is no longer READY_TO_ENQUEUE under WATCH, remove the
            stale entry inside the watched transaction;
          - otherwise remove from the registry and enqueue atomically.
        """
        if not job_ids:
            return []

        queue = Queue(name=self.name, connection=self.connection, job_class=self.job_class, serializer=self.serializer)
        fetched = self.job_class.fetch_many(job_ids, connection=self.connection, serializer=self.serializer)

        enqueued: list[Job] = []
        for job_id, job in zip(job_ids, fetched):
            if job is None:
                self.connection.zrem(self.key, job_id)
                continue
            if job.get_status(refresh=False) != JobStatus.READY_TO_ENQUEUE:
                self.connection.zrem(self.key, job_id)
                continue
            try:
                with self.connection.pipeline() as pipe:
                    pipe.watch(self.key, job.key)

                    # Claim check: this registry must still own the job id.
                    if pipe.zscore(self.key, job.id) is None:
                        pipe.unwatch()
                        continue

                    status = cast('bytes | str | None', pipe.hget(job.key, 'status'))
                    if not status or JobStatus(as_text(status)) != JobStatus.READY_TO_ENQUEUE:
                        pipe.multi()
                        self.remove(job, pipeline=pipe)
                        pipe.execute()
                        continue

                    pipe.multi()
                    self.remove(job, pipeline=pipe)
                    if job.has_rate_limit:
                        # Rate-limited dependents wait for a slot instead of going straight onto the queue.
                        queue._enqueue_rate_limited_job(job, pipeline=pipe)
                    else:
                        queue._enqueue_job(job, pipeline=pipe, at_front=job.should_enqueue_at_front())
                    pipe.execute()
            except WatchError:
                logger.info('Ready job %s changed while enqueueing; skipping for now', job_id)
                continue
            except Exception:
                logger.exception('Failed to enqueue ready job %s; leaving in ReadyJobRegistry', job_id)
                continue
            enqueued.append(job)
        return enqueued


class ScheduledJobRegistry(BaseRegistry):
    """
    Registry of scheduled jobs.
    """

    key_template = FORMAT_KEY_PREFIX + ':scheduled:{0}'

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # The underlying implementation of get_jobs_to_enqueue() is
        # the same as get_expired_job_ids, but get_expired_job_ids() doesn't
        # make sense in this context
        self.get_jobs_to_enqueue = self.get_expired_job_ids

    def schedule(self, job: Job, scheduled_datetime, pipeline: Pipeline | None = None):
        """
        Adds job to registry, scored by its execution time (in UTC).
        If datetime has no tzinfo, it will assume local timezone.
        """
        # If datetime has no timezone, assume server's local timezone (with that date's DST offset)
        if not scheduled_datetime.tzinfo:
            scheduled_datetime = scheduled_datetime.astimezone()

        timestamp = calendar.timegm(scheduled_datetime.utctimetuple())
        connection = pipeline if pipeline is not None else self.connection
        return connection.zadd(self.key, {job.id: timestamp})

    def remove_jobs(self, timestamp: int | None = None, pipeline: Pipeline | None = None):
        """Remove jobs whose timestamp is in the past from registry.

        Args:
            timestamp (Optional[int], optional): The timestamp. Defaults to None.
            pipeline (Optional['Pipeline'], optional): The Redis pipeline. Defaults to None.
        """
        warnings.warn(
            'ScheduledJobRegistry.remove_jobs() is deprecated and will be removed in the future.', DeprecationWarning
        )
        connection = pipeline if pipeline is not None else self.connection
        score: int = timestamp if timestamp is not None else current_timestamp()
        return connection.zremrangebyscore(self.key, 0, score)

    def get_jobs_to_schedule(self, timestamp: int | None = None, chunk_size: int = 1000) -> list[str]:
        """Gets a list of job IDs that should be scheduled.

        Args:
            timestamp (Optional[int]): _description_. Defaults to None.
            chunk_size (int, optional): _description_. Defaults to 1000.

        Returns:
            jobs (List[str]): A list of Job ids
        """
        score: int = timestamp if timestamp is not None else current_timestamp()
        jobs_to_schedule = self.connection.zrangebyscore(self.key, 0, score, start=0, num=chunk_size)
        return [as_text(job_id) for job_id in jobs_to_schedule]

    def get_scheduled_time(self, job_or_id: Job | str) -> datetime:
        """Returns datetime (UTC) at which job is scheduled to be enqueued

        Args:
            job_or_id (Union[Job, str]): The Job instance or Job ID

        Raises:
            NoSuchJobError: If the job was not found

        Returns:
            datetime (datetime): The scheduled time as datetime object
        """
        if isinstance(job_or_id, Job):
            job_id = job_or_id.id
        else:
            job_id = job_or_id

        score = self.connection.zscore(self.key, job_id)
        if not score:
            raise NoSuchJobError

        return datetime.fromtimestamp(score, tz=timezone.utc)


class CanceledJobRegistry(BaseRegistry):
    key_template = FORMAT_KEY_PREFIX + ':canceled:{0}'

    def get_expired_job_ids(self, timestamp: float | None = None):
        raise NotImplementedError


def clean_registries(queue: Queue, exception_handlers: list | None = None):
    """Cleans StartedJobRegistry, FinishedJobRegistry, FailedJobRegistry, DeferredJobRegistry, and ReadyJobRegistry.

    Args:
        queue (Queue): The queue to clean
    """
    FinishedJobRegistry(
        name=queue.name, connection=queue.connection, job_class=queue.job_class, serializer=queue.serializer
    ).cleanup()

    StartedJobRegistry(
        name=queue.name, connection=queue.connection, job_class=queue.job_class, serializer=queue.serializer
    ).cleanup(exception_handlers=exception_handlers)

    FailedJobRegistry(
        name=queue.name, connection=queue.connection, job_class=queue.job_class, serializer=queue.serializer
    ).cleanup()

    DeferredJobRegistry(
        name=queue.name, connection=queue.connection, job_class=queue.job_class, serializer=queue.serializer
    ).cleanup()

    ReadyJobRegistry(
        name=queue.name, connection=queue.connection, job_class=queue.job_class, serializer=queue.serializer
    ).cleanup()

    for rate_limit_registry in RateLimitRegistry.all(queue.connection):
        rate_limit_registry.cleanup()
