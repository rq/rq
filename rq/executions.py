from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from redis import Redis

if TYPE_CHECKING:
    from redis.client import Pipeline

    from .worker.base import BaseWorker

from .defaults import FORMAT_KEY_PREFIX, RQ_KEY_PREFIX
from .job import Job, JobStatus
from .registry import BaseRegistry, StartedJobRegistry
from .utils import as_text, current_timestamp, execute_immediately, now, parse_composite_key

WORKER_EXECUTIONS_KEY_TEMPLATE = FORMAT_KEY_PREFIX + ':worker:{0}:executions'


class Execution:
    """Class to represent an execution of a job."""

    def __init__(self, id: str, job_id: str, connection: Redis, worker_name: str = ''):
        self.id = id
        self.job_id = job_id
        self.connection = connection
        self.worker_name = worker_name
        right_now = now()
        self.created_at = right_now
        self.last_heartbeat = right_now
        self._job: Job | None = None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Execution):
            return False
        return self.id == other.id

    def __hash__(self) -> int:
        return hash(self.id)

    @property
    def key(self) -> str:
        return f'{RQ_KEY_PREFIX}:execution:{self.composite_key}'

    @property
    def job(self) -> Job:
        if self._job:
            return self._job
        self._job = Job.fetch(id=self.job_id, connection=self.connection)
        return self._job

    @property
    def composite_key(self):
        return f'{self.job_id}:{self.id}'

    @property
    def worker_executions_key(self) -> str:
        """Redis key of the execution index of the worker running this execution."""
        return WORKER_EXECUTIONS_KEY_TEMPLATE.format(self.worker_name)

    @classmethod
    def fetch(cls, id: str, job_id: str, connection: Redis) -> Execution:
        """Fetch an execution from Redis."""
        execution = cls(id=id, job_id=job_id, connection=connection)
        execution.refresh()
        return execution

    def refresh(self):
        """Refresh execution data from Redis."""
        data = self.connection.hgetall(self.key)
        if not data:
            raise ValueError(f'Execution {self.id} not found in Redis')
        self.restore(data)

    def restore(self, data: dict):
        """Restore execution attributes from raw Redis hash data."""
        # Hashes written before job_id was serialized lack the field; keep the caller-supplied value
        self.job_id = as_text(data.get(b'job_id', b'')) or self.job_id
        self.created_at = datetime.fromtimestamp(float(data[b'created_at']), tz=timezone.utc)
        self.last_heartbeat = datetime.fromtimestamp(float(data[b'last_heartbeat']), tz=timezone.utc)
        self.worker_name = as_text(data.get(b'worker_name', b''))

    @classmethod
    def from_composite_key(cls, composite_key: str, connection: Redis) -> Execution:
        """A combination of job_id and execution_id separated by a colon."""
        job_id, execution_id = parse_composite_key(composite_key)
        return cls(id=execution_id, job_id=job_id, connection=connection)

    @classmethod
    def create(cls, job: Job, ttl: int, pipeline: Pipeline, worker_name: str = '') -> Execution:
        """Save execution data to Redis."""
        id = uuid4().hex
        execution = cls(id=id, job_id=job.id, connection=job.connection, worker_name=worker_name)
        execution._job = job
        execution.save(ttl=ttl, pipeline=pipeline)
        ExecutionRegistry(job_id=job.id, connection=pipeline).add(execution=execution, ttl=ttl, pipeline=pipeline)
        job.started_job_registry.add_execution(execution, pipeline=pipeline, ttl=ttl, xx=False)
        if worker_name:
            # Register in the worker's execution index; the worker's heartbeat keeps its TTL refreshed
            pipeline.sadd(execution.worker_executions_key, execution.composite_key)
            pipeline.expire(execution.worker_executions_key, ttl + 60)
        return execution

    def save(self, ttl: int, pipeline: Pipeline | None = None):
        """Save execution data to Redis and JobExecutionRegistry."""
        connection = pipeline if pipeline is not None else self.connection
        connection.hset(self.key, mapping=self.serialize())
        # Still unsure how to handle TTL, but this should be tied to heartbeat TTL
        connection.expire(self.key, ttl)

    def delete(self, job: Job, pipeline: Pipeline):
        """Delete an execution from Redis."""
        pipeline.delete(self.key)
        job.started_job_registry.remove_execution(execution=self, pipeline=pipeline)
        ExecutionRegistry(job_id=self.job_id, connection=self.connection).remove(execution=self, pipeline=pipeline)
        if self.worker_name:
            pipeline.srem(self.worker_executions_key, self.composite_key)

    def serialize(self) -> dict:
        return {
            'id': self.id,
            'job_id': self.job_id,
            'created_at': self.created_at.timestamp(),
            'last_heartbeat': self.last_heartbeat.timestamp(),
            'worker_name': self.worker_name,
        }

    def heartbeat(self, started_job_registry: StartedJobRegistry, ttl: int, pipeline: Pipeline):
        """Update execution heartbeat."""
        # TODO: worker heartbeat should be tied to execution heartbeat
        self.last_heartbeat = now()
        # Write every field, not only last_heartbeat. If the hash expired while the execution is
        # still running, this recreates a complete record that Execution.fetch() can read.
        pipeline.hset(self.key, mapping=self.serialize())
        pipeline.expire(self.key, ttl)
        started_job_registry.add_execution(self, ttl=ttl, pipeline=pipeline, xx=True)
        ExecutionRegistry(job_id=self.job_id, connection=pipeline).add(
            execution=self, ttl=ttl, pipeline=pipeline, xx=True
        )


class ExecutionRegistry(BaseRegistry):
    """Class to represent a registry of job executions.
    Each job has its own execution registry.
    """

    key_template = FORMAT_KEY_PREFIX + ':executions:{0}'

    def __init__(self, job_id: str, connection: Redis):
        self.connection = connection
        self.job_id = job_id
        self.key = self.key_template.format(job_id)

    def cleanup(self, timestamp: float | None = None, exception_handlers: list | None = None):
        """Remove expired jobs from registry.

        Removes jobs with an expiry time earlier than timestamp, specified as
        seconds since the Unix epoch. timestamp defaults to call time if
        unspecified.
        """
        score = timestamp if timestamp is not None else current_timestamp()
        self.connection.zremrangebyscore(self.key, 0, score)

    def add(self, execution: Execution, ttl: int, pipeline: Pipeline, xx: bool = False) -> Any:  # type: ignore
        """Register an execution to registry with expiry time of now + ttl, unless it's -1 which is set to +inf

        Args:
            execution (Execution): The Execution to add
            ttl (int, optional): The time to live. Defaults to 0.
            pipeline (Optional[Pipeline], optional): The Redis Pipeline. Defaults to None.
            xx (bool, optional): Only update an existing member, never add one. Defaults to False.

        Returns:
            result (int): The ZADD command result
        """
        score = current_timestamp() + ttl
        pipeline.zadd(self.key, {execution.id: score + 60}, xx=xx)
        # Still unsure how to handle registry TTL, but it should be the same as job TTL
        pipeline.expire(self.key, ttl + 60)
        return

    def remove(self, execution: Execution, pipeline: Pipeline) -> Any:  # type: ignore
        """Remove an execution from registry."""
        return pipeline.zrem(self.key, execution.id)

    def get_execution_ids(self, start: int = 0, end: int = -1, pipeline: Pipeline | None = None) -> list[str]:
        """Returns all executions IDs in registry. If `pipeline` is watching, its connection is used."""
        execute_immediately(self.connection, pipeline, 'ZREMRANGEBYSCORE', self.key, 0, current_timestamp())
        execution_ids = execute_immediately(self.connection, pipeline, 'ZRANGE', self.key, start, end)
        return [as_text(execution_id) for execution_id in execution_ids]

    def get_executions(self, start: int = 0, end: int = -1) -> list[Execution]:
        """Returns all executions IDs in registry"""
        execution_ids = self.get_execution_ids(start, end)
        executions = []
        # TODO: This operation should be pipelined, preferably using Execution.fetch_many()
        for execution_id in execution_ids:
            executions.append(Execution.fetch(id=execution_id, job_id=self.job_id, connection=self.connection))
        return executions

    def delete(self, job: Job, pipeline: Pipeline):
        """Delete the registry and its executions.

        An execution hash can expire before its registry entry, or be recreated by a late
        heartbeat without all of its fields. Deletion must not depend on reading it, so only
        worker_name is read, and only to clean up the worker's execution index.
        """
        for execution_id in self.get_execution_ids(pipeline=pipeline):
            execution = Execution(id=execution_id, job_id=self.job_id, connection=self.connection)
            execution.worker_name = as_text(
                execute_immediately(self.connection, pipeline, 'HGET', execution.key, 'worker_name') or b''
            )
            execution.delete(pipeline=pipeline, job=job)
        pipeline.delete(self.key)


logger = logging.getLogger('rq.worker')


def prepare_execution(worker: BaseWorker, job: Job) -> Execution:
    """Prepares execution for a job. This is called by the main Worker (not the horse)
    as it prepares for execution. Do not confuse this with worker.prepare_job_execution()
    which is called by the horse.

    Args:
        worker: The worker preparing the execution
        job: The job to prepare execution for

    Returns:
        Execution: The created Execution object
    """
    # Import here to avoid circular imports
    from .queue import Queue
    from .worker.base import WorkerStatus

    with worker.connection.pipeline() as pipeline:
        heartbeat_ttl = worker.get_heartbeat_ttl(job)
        # One transaction, so if the worker dies, only StartedJobRegistry.cleanup() recovers the job
        execution = Execution.create(job, heartbeat_ttl, pipeline=pipeline, worker_name=worker.name)
        job.set_status(JobStatus.STARTED, pipeline=pipeline)
        pipeline.persist(job.key)
        if len(worker.queues) == 1:
            queue = Queue(job.origin, connection=worker.connection)
            pipeline.lrem(queue.intermediate_queue_key, 1, job.id)
        worker.executions[execution.id] = execution
        worker.set_state(WorkerStatus.BUSY, pipeline=pipeline)
        pipeline.execute()
    return execution


def cleanup_execution(worker: BaseWorker, job: Job, pipeline: Pipeline, execution: Execution | None = None) -> None:
    """Cleans up the execution of a job.
    It will remove the job execution record from the StartedJobRegistry and delete the Execution object.

    Args:
        worker: The worker to clean up execution for
        job: The job whose execution is being cleaned up
        pipeline: Redis pipeline to use for the cleanup
        execution: The execution to clean up
    """
    logger.debug('Cleaning up execution of job %s', job.id)
    if execution:
        execution.delete(job=job, pipeline=pipeline)
        worker.executions.pop(execution.id, None)
