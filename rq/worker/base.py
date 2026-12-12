from __future__ import annotations

import inspect
import logging
import math
import os
import random
import signal
import socket
import sys
import time
import warnings
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from enum import Enum
from random import shuffle
from types import FrameType, TracebackType
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

if TYPE_CHECKING:
    try:
        from resource import struct_rusage
    except ImportError:
        pass
    from redis import Redis
    from redis.client import Pipeline, PubSub, PubSubWorkerThread

import redis.exceptions

from .. import worker_registration
from ..callbacks import execute_failure_callback, execute_success_callback
from ..command import PUBSUB_CHANNEL_TEMPLATE, handle_command, parse_payload
from ..defaults import (
    DEFAULT_JOB_MONITORING_INTERVAL,
    DEFAULT_LOGGING_DATE_FORMAT,
    DEFAULT_LOGGING_FORMAT,
    DEFAULT_MAINTENANCE_TASK_INTERVAL,
    DEFAULT_RESULT_TTL,
    DEFAULT_WORKER_TTL,
    RQ_KEY_PREFIX,
)
from ..exceptions import DequeueTimeout, DeserializationError, StopRequested
from ..executions import WORKER_EXECUTIONS_KEY_TEMPLATE, Execution, cleanup_execution, prepare_execution
from ..group import Group
from ..job import Job, JobStatus, Retry
from ..job_lifecycle import call_exception_handlers, format_exc_info
from ..logutils import blue, green, setup_loghandlers
from ..queue import Queue
from ..rate_limit import RateLimitRegistry, release_slot
from ..registry import StartedJobRegistry, clean_registries
from ..results import Result
from ..scheduler import RQScheduler
from ..serializers import Serializer, resolve_serializer
from ..suspension import is_suspended
from ..timeouts import JobTimeoutException, get_default_death_penalty_class
from ..utils import (
    as_text,
    compact,
    decode_redis_hash,
    ensure_job_list,
    get_connection_from_queues,
    get_version,
    import_job_class,
    import_queue_class,
    now,
    utcformat,
    utcparse,
)
from ..version import VERSION

try:
    from setproctitle import setproctitle as setprocname
except ImportError:

    def setprocname(title: str) -> None:
        pass


# Set initial level to INFO.
logger = logging.getLogger('rq.worker')
if logger.level == logging.NOTSET:
    logger.setLevel(logging.INFO)


_signames = {
    getattr(signal, signame): signame for signame in dir(signal) if signame.startswith('SIG') and '_' not in signame
}


def signal_name(signum):
    try:
        return signal.Signals(signum).name

    except KeyError:
        return 'SIG_UNKNOWN'
    except ValueError:
        return 'SIG_UNKNOWN'


SHUTDOWN_SIGNAL: signal.Signals = signal.SIGTERM if not hasattr(signal, 'SIGKILL') else signal.SIGKILL


class DequeueStrategy(str, Enum):
    DEFAULT = 'default'
    ROUND_ROBIN = 'round_robin'
    RANDOM = 'random'


class WorkerStatus(str, Enum):
    STARTED = 'started'
    SUSPENDED = 'suspended'
    BUSY = 'busy'
    IDLE = 'idle'


class BaseWorker:
    redis_worker_namespace_prefix = RQ_KEY_PREFIX + ':worker:'
    redis_workers_keys = worker_registration.REDIS_WORKER_KEYS
    death_penalty_class = get_default_death_penalty_class()
    queue_class = Queue
    job_class = Job

    # `log_result_lifespan` controls whether "Result is kept for XXX seconds"
    # messages are logged after every job, by default they are.
    log_result_lifespan = True
    # `log_job_description` is used to toggle logging an entire jobs description.
    log_job_description = True
    # factor to increase connection_wait_time in case of continuous connection failures.
    exponential_backoff_factor = 2.0
    # Max Wait time (in seconds) after which exponential_backoff_factor won't be applicable.
    max_connection_wait_time = 60.0

    def __init__(
        self,
        queues: str | Queue | Sequence[str] | Sequence[Queue],
        name: str | None = None,
        default_result_ttl=DEFAULT_RESULT_TTL,
        connection: Redis | None = None,
        exception_handlers=None,
        maintenance_interval: int = DEFAULT_MAINTENANCE_TASK_INTERVAL,
        default_worker_ttl: int | None = None,  # TODO remove this arg in 3.0
        worker_ttl: int | None = None,
        job_class: type[Job] | str | None = None,
        queue_class: type[Queue] | str | None = None,
        log_job_description: bool = True,
        job_monitoring_interval=DEFAULT_JOB_MONITORING_INTERVAL,
        disable_default_exception_handler: bool = False,
        prepare_for_work: bool = True,
        serializer: Serializer | str | None = None,
        work_horse_killed_handler: Callable[[Job, int, int, struct_rusage], None] | None = None,
    ):  # noqa
        self.default_result_ttl = default_result_ttl

        if worker_ttl:
            self.worker_ttl = worker_ttl
        elif default_worker_ttl:
            warnings.warn('default_worker_ttl is deprecated, use worker_ttl.', DeprecationWarning, stacklevel=2)
            self.worker_ttl = default_worker_ttl
        else:
            self.worker_ttl = DEFAULT_WORKER_TTL

        self.job_monitoring_interval = job_monitoring_interval
        self.maintenance_interval = maintenance_interval

        if not connection:
            connection = get_connection_from_queues(queues)

        assert connection
        connection = self._set_connection(connection)
        self.connection = connection
        self.redis_server_version = None

        if job_class:
            self.job_class = import_job_class(job_class) if isinstance(job_class, str) else job_class

        if queue_class:
            self.queue_class = import_queue_class(queue_class) if isinstance(queue_class, str) else queue_class

        self.version: str = VERSION
        self.python_version: str = sys.version
        if serializer is None or isinstance(serializer, str):
            self._serializer_arg: str | None = serializer
        elif inspect.ismodule(serializer):
            self._serializer_arg = serializer.__name__
        else:
            self._serializer_arg = f'{serializer.__module__}.{serializer.__qualname__}'  # type: ignore[attr-defined]
        self.serializer = resolve_serializer(serializer)
        self.executions: dict[str, Execution] = {}
        self._executions: list[Execution] = []  # cached result of get_current_executions()

        queues = [
            (
                self.queue_class(
                    name=q,
                    connection=connection,
                    job_class=self.job_class,
                    serializer=self.serializer,
                    death_penalty_class=self.death_penalty_class,
                )
                if isinstance(q, str)
                else q
            )
            for q in ensure_job_list(queues)
        ]

        self.name: str = name or uuid4().hex
        self.queues: list[Queue] = queues
        self.validate_queues()
        self._ordered_queues = self.queues[:]
        self._exc_handlers: list[Callable] = []
        self._work_horse_killed_handler = work_horse_killed_handler
        self._shutdown_requested_date: datetime | None = None

        self._state: str = 'starting'
        self._is_horse: bool = False
        self._horse_pid: int = 0
        self._stop_requested: bool = False
        self._stopped_job_id: str | None = None

        self.log = logger
        self.log_job_description = log_job_description
        self.last_cleaned_at = None
        self.successful_job_count: int = 0
        self.failed_job_count: int = 0
        self.total_working_time: float = 0
        self.birth_date: datetime | None = None
        self.last_heartbeat: datetime | None = None
        self.scheduler: RQScheduler | None = None
        self.pubsub: PubSub | None = None
        self.pubsub_thread = None
        self._dequeue_strategy: DequeueStrategy | None = DequeueStrategy.DEFAULT

        self.disable_default_exception_handler = disable_default_exception_handler

        if prepare_for_work:
            self.hostname: str | None = socket.gethostname()
            self.pid: int | None = os.getpid()
            self._set_ip_address(connection)
        else:
            self.hostname = None
            self.pid = None
            self.ip_address = 'unknown'

        if isinstance(exception_handlers, list | tuple):
            for handler in exception_handlers:
                self.push_exc_handler(handler)
        elif exception_handlers is not None:
            self.push_exc_handler(exception_handlers)

    def _set_ip_address(self, connection: Redis) -> None:
        """Set the worker's IP address from CLIENT INFO, falling back to CLIENT LIST."""
        try:
            connection.client_setname(self.name)
        except redis.exceptions.ResponseError:
            warnings.warn('CLIENT SETNAME command not supported, setting ip_address to unknown', Warning)
            self.ip_address = 'unknown'
            return

        try:
            self.ip_address = str(connection.client_info()['addr'])
        except (redis.exceptions.ResponseError, KeyError):
            # redis-py < 6.3 fails to parse CLIENT INFO replies that omit integer fields
            # (seen with Redis Enterprise). CLIENT LIST still works there.
            self.ip_address = self._ip_address_from_client_list(connection)

    def _ip_address_from_client_list(self, connection: Redis) -> str:
        """Get this worker's own address from CLIENT LIST, or 'unknown' when unsupported."""
        try:
            client_addresses = [
                client['addr'] for client in connection.client_list() if client.get('name') == self.name
            ]
        except redis.exceptions.ResponseError:
            warnings.warn('CLIENT LIST command not supported, setting ip_address to unknown', Warning)
            return 'unknown'

        if not client_addresses:
            warnings.warn('CLIENT LIST command not supported, setting ip_address to unknown', Warning)
            return 'unknown'
        return client_addresses[0]

    @classmethod
    def find_by_key(
        cls,
        worker_key: str,
        connection: Redis,
        job_class: type[Job] | None = None,
        queue_class: type[Queue] | None = None,
        serializer: Serializer | str | None = None,
    ) -> BaseWorker | None:
        """Returns a Worker instance, based on the naming conventions for
        naming the internal Redis keys.  Can be used to reverse-lookup Workers
        by their Redis keys.

        Args:
            worker_key (str): The worker key
            connection (Optional[Redis], optional): Redis connection. Defaults to None.
            job_class (Optional[Type[Job]], optional): The job class if custom class is being used. Defaults to None.
            queue_class (Optional[Type[Queue]]): The queue class if a custom class is being used. Defaults to None.
            serializer (Optional[Union[Serializer, str]], optional): The serializer to use. Defaults to None.

        Raises:
            ValueError: If the key doesn't start with `rq:worker:`, the default worker namespace prefix.

        Returns:
            worker (Worker): The Worker instance.
        """
        prefix = cls.redis_worker_namespace_prefix
        if not worker_key.startswith(prefix):
            raise ValueError(f'Not a valid RQ worker key: {worker_key}')

        if not connection.exists(worker_key):
            connection.srem(cls.redis_workers_keys, worker_key)
            return None

        name = worker_key[len(prefix) :]
        worker = cls(
            [],
            name,
            connection=connection,
            job_class=job_class,
            queue_class=queue_class,
            prepare_for_work=False,
            serializer=serializer,
        )

        worker.refresh()
        return worker

    @classmethod
    def all(
        cls,
        connection: Redis | None = None,
        job_class: type[Job] | None = None,
        queue_class: type[Queue] | None = None,
        queue: Queue | None = None,
        serializer=None,
    ) -> list[BaseWorker]:
        """Returns an iterable of all Workers.

        Returns:
            workers (List[Worker]): A list of workers
        """
        if queue:
            connection = queue.connection

        assert connection
        worker_keys = worker_registration.get_keys(queue=queue, connection=connection)
        workers = [
            cls.find_by_key(
                key, connection=connection, job_class=job_class, queue_class=queue_class, serializer=serializer
            )
            for key in worker_keys
        ]
        return compact(workers)

    @classmethod
    def all_keys(cls, connection: Redis | None = None, queue: Queue | None = None) -> list[str]:
        """List of worker keys

        Args:
            connection (Optional[Redis], optional): A Redis Connection. Defaults to None.
            queue (Optional[Queue], optional): The Queue. Defaults to None.

        Returns:
            list_keys (List[str]): A list of worker keys
        """
        return [as_text(key) for key in worker_registration.get_keys(queue=queue, connection=connection)]

    @classmethod
    def count(cls, connection: Redis | None = None, queue: Queue | None = None) -> int:
        """Returns the number of workers by queue or connection.

        Args:
            connection (Optional[Redis], optional): Redis connection. Defaults to None.
            queue (Optional[Queue], optional): The queue to use. Defaults to None.

        Returns:
            length (int): The queue length.
        """
        return len(worker_registration.get_keys(queue=queue, connection=connection))

    def refresh(self):
        """Refreshes the worker data.
        It will get the data from the datastore and update the Worker's attributes
        """
        raw_data = self.connection.hgetall(self.key)
        if not raw_data:
            return

        data = decode_redis_hash(raw_data, decode_values=True)

        self.hostname = data.get('hostname') or None
        self.ip_address = data.get('ip_address') or None
        self.pid = int(data['pid']) if data.get('pid') else None
        self.version = data.get('version') or VERSION
        self.python_version = data.get('python_version') or sys.version
        self._state = data.get('state', '?')

        if data.get('last_heartbeat'):
            self.last_heartbeat = utcparse(data['last_heartbeat'])
        else:
            self.last_heartbeat = None

        if data.get('birth'):
            self.birth_date = utcparse(data['birth'])
        else:
            self.birth_date = None

        self.failed_job_count = int(data['failed_job_count']) if data.get('failed_job_count') else 0
        self.successful_job_count = int(data['successful_job_count']) if data.get('successful_job_count') else 0
        self.total_working_time = float(data['total_working_time']) if data.get('total_working_time') else 0

        if data.get('queues'):
            self.queues = [
                self.queue_class(
                    queue, connection=self.connection, job_class=self.job_class, serializer=self.serializer
                )
                for queue in data['queues'].split(',')
            ]

    @property
    def should_run_maintenance_tasks(self):
        """Maintenance tasks should run on first startup or every 10 minutes."""
        if self.last_cleaned_at is None:
            return True
        if (now() - self.last_cleaned_at) > timedelta(seconds=self.maintenance_interval):
            return True
        return False

    def _set_connection(self, connection: Redis) -> Redis:
        """Configures the Redis connection's socket timeout.
        This will timeout the connection in case any specific command hangs at any given time (eg. BLPOP), but
        also ensures that the timeout is long enough for those operations.
        If the connection provided already has an adequate `socket_timeout` defined, skips.

        Args:
            connection (Optional[Redis]): The Redis Connection.
        """
        current_socket_timeout = connection.connection_pool.connection_kwargs.get('socket_timeout')
        if current_socket_timeout is None or current_socket_timeout < self.connection_timeout:
            timeout_config = {'socket_timeout': self.connection_timeout}
            connection.connection_pool.connection_kwargs.update(timeout_config)
        return connection

    @property
    def execution(self) -> Execution | None:
        """One of the worker's active executions, `None` when idle. Falls back to the
        persisted execution index so hydrated workers (`Worker.all()`) also see it."""
        if self.executions:
            return next(iter(self.executions.values()))
        executions = self.get_current_executions()
        return executions[0] if executions else None

    @execution.setter
    def execution(self, execution: Execution | None):
        if execution is None:
            if len(self.executions) > 1:
                raise ValueError(
                    'Cannot clear worker.execution when multiple executions are active, '
                    'remove the entry from worker.executions instead'
                )
            self.executions.clear()
        else:
            self.executions[execution.id] = execution

    @property
    def executions_key(self) -> str:
        """Redis key of the set holding this worker's active execution composite keys."""
        return WORKER_EXECUTIONS_KEY_TEMPLATE.format(self.name)

    @property
    def dequeue_timeout(self) -> int:
        return max(1, self.worker_ttl - 15)

    @property
    def connection_timeout(self) -> int:
        return self.dequeue_timeout + 10

    def clean_registries(self):
        """Runs maintenance jobs on each Queue's registries."""
        for queue in self.queues:
            # If there are multiple workers running, we only want 1 worker
            # to run clean_registries().
            if queue.acquire_maintenance_lock():
                self.log.info('Worker %s: cleaning registries for queue: %s', self.name, queue.name)
                clean_registries(queue, self._exc_handlers)
                worker_registration.clean_worker_registry(queue)
                queue.intermediate_queue.cleanup(self, queue)
                queue.release_maintenance_lock()
        self.last_cleaned_at = now()

    def clean_group_registries(self):
        """Runs maintenance on group registries. Groups are shared by every
        queue, so one lock covers all workers. The lock expires just before
        the next maintenance tick so that tick can take it."""
        # If there are multiple workers running, we only want 1 worker
        # to run clean_registries().
        lock_timeout = max(int(self.maintenance_interval) - 1, 1)
        if Group.acquire_maintenance_lock(self.connection, lock_timeout):
            self.log.info('Worker %s: cleaning group registries', self.name)
            Group.clean_registries(connection=self.connection)

    def get_redis_server_version(self):
        """Return Redis server version of connection"""
        if not self.redis_server_version:
            self.redis_server_version = get_version(self.connection)
        return self.redis_server_version

    def validate_queues(self):
        """Sanity check for the given queues."""
        for queue in self.queues:
            if not isinstance(queue, self.queue_class):
                raise TypeError(f'{queue} is not of type {self.queue_class} or string types')

    def queue_names(self) -> list[str]:
        """Returns the queue names of this worker's queues.

        Returns:
            List[str]: The queue names.
        """
        return [queue.name for queue in self.queues]

    def queue_keys(self) -> list[str]:
        """Returns the Redis keys representing this worker's queues.

        Returns:
            List[str]: The list of strings with queues keys
        """
        return [queue.key for queue in self.queues]

    @property
    def key(self):
        """Returns the worker's Redis hash key."""
        return self.redis_worker_namespace_prefix + self.name

    @property
    def pubsub_channel_name(self):
        """Returns the worker's Redis hash key."""
        return PUBSUB_CHANNEL_TEMPLATE % self.name

    def request_stop(self, signum, frame):
        """Stops the current worker loop but waits for child processes to
        end gracefully (warm shutdown).

        Args:
            signum (Any): Signum
            frame (Any): Frame
        """
        self.log.debug('Worker %s: got signal %s', self.name, signal_name(signum))
        self._shutdown_requested_date = now()

        signal.signal(signal.SIGINT, self.request_force_stop)
        signal.signal(signal.SIGTERM, self.request_force_stop)
        if hasattr(signal, 'SIGBREAK'):
            signal.signal(signal.SIGBREAK, self.request_force_stop)

        self.handle_warm_shutdown_request()
        self._shutdown()

    def _shutdown(self):
        """
        If shutdown is requested in the middle of a job, wait until
        finish before shutting down and save the request in redis
        """
        if self.get_state() == WorkerStatus.BUSY:
            self._stop_requested = True
            self.set_shutdown_requested_date()
            self.log.debug(
                'Worker %s: stopping after current horse is finished. Press Ctrl+C again for a cold shutdown.',
                self.name,
            )
            if self.scheduler:
                self.stop_scheduler()
        else:
            raise StopRequested()

    def request_force_stop(self, signum: int, frame: FrameType | None):
        """Terminates the application (cold shutdown).

        Args:
            signum (int): Signal number
            frame (Optional[FrameType]): Frame

        Raises:
            SystemExit: SystemExit
        """
        # When worker is run through a worker pool, it may receive duplicate signals
        # One is sent by the pool when it calls `pool.stop_worker()` and another is sent by the OS
        # when user hits Ctrl+C. In this case if we receive the second signal within 1 second,
        # we ignore it.
        if (now() - self._shutdown_requested_date) < timedelta(seconds=1):  # type: ignore
            self.log.debug('Worker %s: shutdown signal ignored, received twice in less than 1 second', self.name)
            return

        self.log.warning('Worker %s: cold shut down', self.name)

        # Take down the horse with the worker
        if self.horse_pid:
            self.log.debug('Worker %s: taking down horse %s with me', self.name, self.horse_pid)
            self.kill_horse()
            self.wait_for_horse()
        raise SystemExit()

    def _install_signal_handlers(self):
        """Installs signal handlers for handling SIGINT and SIGTERM gracefully.

        On Windows, SIGBREAK (CTRL_BREAK_EVENT) is registered as well: processes
        started with CREATE_NEW_PROCESS_GROUP do not receive Ctrl+C, so task
        runners use CTRL_BREAK_EVENT to stop them.
        """
        signal.signal(signal.SIGINT, self.request_stop)
        signal.signal(signal.SIGTERM, self.request_stop)
        if hasattr(signal, 'SIGBREAK'):
            signal.signal(signal.SIGBREAK, self.request_stop)

    def execute_job(self, job: Job, queue: Queue):
        """To be implemented by subclasses."""
        raise NotImplementedError

    def work(
        self,
        burst: bool = False,
        logging_level: str | None = None,
        date_format: str = DEFAULT_LOGGING_DATE_FORMAT,
        log_format: str = DEFAULT_LOGGING_FORMAT,
        max_jobs: int | None = None,
        max_idle_time: int | None = None,
        with_scheduler: bool = False,
        dequeue_strategy: DequeueStrategy = DequeueStrategy.DEFAULT,
    ) -> bool:
        """Starts the work loop.

        Pops and performs all jobs on the current list of queues.  When all
        queues are empty, block and wait for new jobs to arrive on any of the
        queues, unless `burst` mode is enabled.
        If `max_idle_time` is provided, worker will die when it's idle for more than the provided value.

        The return value indicates whether any jobs were processed.

        Args:
            burst (bool, optional): Whether to work on burst mode. Defaults to False.
            logging_level (Optional[str], optional): Logging level to use.
                If not provided, defaults to "INFO" unless a class-level logging level is already set.
            date_format (str, optional): Date Format. Defaults to DEFAULT_LOGGING_DATE_FORMAT.
            log_format (str, optional): Log Format. Defaults to DEFAULT_LOGGING_FORMAT.
            max_jobs (Optional[int], optional): Max number of jobs. Defaults to None.
            max_idle_time (Optional[int], optional): Max seconds for worker to be idle. Defaults to None.
            with_scheduler (bool, optional): Whether to run the scheduler in a separate process. Defaults to False.
            dequeue_strategy (DequeueStrategy, optional): Which strategy to use to dequeue jobs.
                Defaults to DequeueStrategy.DEFAULT

        Returns:
            worked (bool): Will return True if any job was processed, False otherwise.
        """
        self.bootstrap(logging_level, date_format, log_format)
        self._dequeue_strategy = dequeue_strategy
        completed_jobs = 0
        if with_scheduler:
            self._start_scheduler(burst, logging_level, date_format, log_format)

        self._install_signal_handlers()
        try:
            while True:
                try:
                    self.check_for_suspension(burst)

                    if self.should_run_maintenance_tasks:
                        self.run_maintenance_tasks()

                    if self._stop_requested:
                        self.log.info('Worker %s: stopping on request', self.name)
                        break

                    timeout = None if burst else self.dequeue_timeout
                    result = self.dequeue_job_and_maintain_ttl(timeout, max_idle_time)
                    if result is None:
                        if burst:
                            self.log.info('Worker %s: done, quitting', self.name)
                        elif max_idle_time is not None:
                            self.log.info('Worker %s: idle for %d seconds, quitting', self.name, max_idle_time)
                        break

                    job, queue = result
                    self.execute_job(job, queue)
                    self.heartbeat()

                    completed_jobs += 1
                    if max_jobs is not None:
                        if completed_jobs >= max_jobs:
                            self.log.info('Worker %s: finished executing %d jobs, quitting', self.name, completed_jobs)
                            break

                except redis.exceptions.TimeoutError:
                    self.log.error('Worker %s: Redis connection timeout, quitting...', self.name)
                    break

                except StopRequested:
                    break

                except SystemExit:
                    # Cold shutdown detected
                    raise

                except:  # noqa
                    self.log.error('Worker %s: found an unhandled exception, quitting...', self.name, exc_info=True)
                    break
        finally:
            self.teardown()
        return bool(completed_jobs)

    def cleanup_execution(self, job: Job, pipeline: Pipeline, execution: Execution | None = None):
        """Cleans up the execution of a job.
        It will remove the job execution record from the `StartedJobRegistry` and delete the Execution object.
        """
        cleanup_execution(self, job, pipeline, execution)

    def handle_warm_shutdown_request(self):
        self.log.info('Worker %s [PID %d]: warm shut down requested', self.name, self.pid)

    def reorder_queues(self, reference_queue: Queue):
        """Reorder the queues according to the strategy.
        As this can be defined both in the `Worker` initialization or in the `work` method,
        it doesn't take the strategy directly, but rather uses the private `_dequeue_strategy` attribute.

        Args:
            reference_queue (Union[Queue, str]): The queues to reorder
        """
        if self._dequeue_strategy is None:
            self._dequeue_strategy = DequeueStrategy.DEFAULT

        if self._dequeue_strategy not in ('default', 'random', 'round_robin'):
            raise ValueError(
                f'Dequeue strategy {self._dequeue_strategy} is not allowed. Use `default`, `random` or `round_robin`.'
            )
        if self._dequeue_strategy == DequeueStrategy.DEFAULT:
            return
        if self._dequeue_strategy == DequeueStrategy.ROUND_ROBIN:
            pos = self._ordered_queues.index(reference_queue)
            self._ordered_queues = self._ordered_queues[pos + 1 :] + self._ordered_queues[: pos + 1]
            return
        if self._dequeue_strategy == DequeueStrategy.RANDOM:
            shuffle(self._ordered_queues)
            return

    def handle_job_failure(
        self, job: Job, queue: Queue, started_job_registry=None, exc_string='', execution: Execution | None = None
    ):
        """Handles the failure of an executing job.

        Retries the job if it has retries left; otherwise marks it stopped or failed and enqueues
        its dependents. Frees its rate limit slot unless the job was requeued.
        """
        self.log.debug('Worker %s: handling failed execution of job %s', self.name, job.id)
        if started_job_registry is None:
            started_job_registry = StartedJobRegistry(
                job.origin, self.connection, job_class=self.job_class, serializer=self.serializer
            )
        # A job stopped on request is marked STOPPED rather than FAILED and is never retried.
        job_is_stopped = self._stopped_job_id == job.id
        retry = job.should_retry and not job_is_stopped
        if job_is_stopped:
            self._stopped_job_id = None
        retries_left = job.retries_left

        with self.connection.pipeline() as pipeline:
            while True:
                try:
                    if execution is not None:
                        # Watching the job key makes the ownership check and the writes below one
                        # transaction: if cleanup reclaims the job and another worker restarts it in
                        # between, execute() raises WatchError and the check runs again.
                        pipeline.watch(job.key)
                        if self._execution_was_reclaimed(pipeline, started_job_registry, job, execution):
                            # Failing or retrying the job now would overlap whoever runs it next.
                            pipeline.reset()
                            self._discard_reclaimed_execution(job, execution)
                            return
                        pipeline.multi()

                    if job_is_stopped:
                        job.set_status(JobStatus.STOPPED, pipeline=pipeline)
                    elif not retry:
                        # A retried job gets its status from job.retry() below.
                        job.set_status(JobStatus.FAILED, pipeline=pipeline)

                    execution_id = execution.id if execution else None
                    execution_started_at = execution.created_at if execution else None
                    execution_ended_at = job.ended_at

                    self.cleanup_execution(job, pipeline=pipeline, execution=execution)

                    if not self.disable_default_exception_handler and not retry:
                        job._handle_failure(
                            exc_string,
                            pipeline=pipeline,
                            worker_name=self.name,
                            execution_id=execution_id,
                            execution_started_at=execution_started_at,
                            execution_ended_at=execution_ended_at,
                        )

                    self.increment_failed_job_count(pipeline)
                    if job.started_at and job.ended_at:
                        self.increment_total_working_time(job.ended_at - job.started_at, pipeline)

                    if retry:
                        job.retry(queue, pipeline)

                    try:
                        pipeline.execute()
                    except redis.exceptions.WatchError:
                        raise
                    except Exception:
                        # Log instead of raising; the failure may not be persisted, so skip follow-up actions.
                        self.log.exception('Worker %s: failed to persist failure of job %s', self.name, job.id)
                        return
                    break
                except redis.exceptions.WatchError:
                    # job.retry() decremented retries_left for the aborted attempt.
                    job.retries_left = retries_left
                    continue

        # Send webhooks once the failure is persisted. send_webhooks never raises.
        if not retry and not job_is_stopped:
            job.send_webhooks(JobStatus.FAILED, exc_string=exc_string)
        if not retry:
            self._enqueue_dependents_safely(queue, job)
        self._release_slot_safely(job)

    def _enqueue_dependents_safely(self, queue: Queue, job: Job) -> None:
        """Enqueue dependents after the failure commits, logging errors so slot release still runs."""
        try:
            queue.enqueue_dependents(job)
        except Exception:
            self.log.exception('Worker %s: failed to enqueue dependents of job %s', self.name, job.id)

    def _release_slot_safely(self, job: Job) -> None:
        """Release the job's rate limit slot, logging errors; maintenance frees any leaked slot."""
        try:
            release_slot(job)
        except Exception:
            self.log.exception('Worker %s: failed to release rate limit slot of job %s', self.name, job.id)

    def get_current_job_id(self) -> str | None:
        """Job id of one of this worker's active executions, `None` when idle.

        Returns:
            job_id (Optional[str]): The job id
        """
        execution = self.execution
        return execution.job_id if execution else None

    def get_current_job(self) -> Job | None:
        """The job one of this worker's active executions is running, `None` when idle.

        Returns:
            job (Optional[Job]): The job instance.
        """
        execution = self.execution
        if not execution:
            return None
        if not execution._job:
            execution._job = self.job_class.fetch(execution.job_id, self.connection, self.serializer)
        return execution._job

    @property
    def current_execution_count(self) -> int:
        """Number of executions this worker is currently handling"""
        return self.connection.scard(self.executions_key)

    def get_current_executions(self, refresh: bool = False) -> list[Execution]:
        """The worker's active executions, read from its execution index in Redis.
        Works on hydrated workers (e.g. `Worker.all()`), so other processes can
        monitor what a worker is running. Stale index members whose execution hash
        has expired are filtered out and removed. The result is cached on the
        instance; pass `refresh=True` to refetch from Redis.

        Args:
            refresh (bool): Whether to refetch from Redis instead of using the cache.

        Returns:
            executions (list[Execution]): The active executions.
        """
        if not refresh and self._executions:
            return self._executions
        active_executions: list[Execution] = []
        composite_keys = [as_text(member) for member in self.connection.smembers(self.executions_key)]
        if composite_keys:
            executions = [Execution.from_composite_key(key, connection=self.connection) for key in composite_keys]
            with self.connection.pipeline() as pipeline:
                for execution in executions:
                    pipeline.hgetall(execution.key)
                results = pipeline.execute()

                for execution, data in zip(executions, results):
                    if not data:
                        pipeline.srem(self.executions_key, execution.composite_key)
                        continue
                    execution.restore(data)
                    active_executions.append(execution)
                pipeline.execute()
        self._executions = active_executions
        return active_executions

    def set_state(self, state: str, pipeline: Pipeline | None = None):
        """Sets the worker's state.

        Args:
            state (str): The state
            pipeline (Optional[Pipeline], optional): The pipeline to use. Defaults to None.
        """
        self._state = state
        connection = pipeline if pipeline is not None else self.connection
        connection.hset(self.key, 'state', state)

    def _set_state(self, state):
        """Raise a DeprecationWarning if ``worker.state = X`` is used"""
        warnings.warn('worker.state is deprecated, use worker.set_state() instead.', DeprecationWarning)
        self.set_state(state)

    def get_state(self) -> str:
        return self._state

    def _get_state(self):
        """Raise a DeprecationWarning if ``worker.state == X`` is used"""
        warnings.warn('worker.state is deprecated, use worker.get_state() instead.', DeprecationWarning)
        return self.get_state()

    state = property(_get_state, _set_state)

    def _start_scheduler(
        self,
        burst: bool = False,
        logging_level: str | None = 'INFO',
        date_format: str = DEFAULT_LOGGING_DATE_FORMAT,
        log_format: str = DEFAULT_LOGGING_FORMAT,
    ):
        """Starts the scheduler process.
        This is specifically designed to be run by the worker when running the `work()` method.
        Instantiates the RQScheduler and tries to acquire a lock.
        If the lock is acquired, start scheduler.
        If worker is on burst mode just enqueues scheduled jobs and quits,
        otherwise, starts the scheduler in a separate process.

        Args:
            burst (bool, optional): Whether to work on burst mode. Defaults to False.
            logging_level (str, optional): Logging level to use. Defaults to "INFO".
            date_format (str, optional): Date Format. Defaults to DEFAULT_LOGGING_DATE_FORMAT.
            log_format (str, optional): Log Format. Defaults to DEFAULT_LOGGING_FORMAT.
        """
        self.scheduler = RQScheduler(
            self.queues,
            connection=self.connection,
            logging_level=logging_level if logging_level is not None else self.log.level,
            date_format=date_format,
            log_format=log_format,
            serializer=self.serializer,
            job_class=self.job_class,
            queue_class=self.queue_class,
        )
        self.scheduler.acquire_locks()
        if self.scheduler.acquired_locks:
            if burst:
                try:
                    self.scheduler.register_birth()
                    self.scheduler.enqueue_scheduled_jobs()
                finally:
                    self.scheduler.release_locks()
                    self.scheduler.register_death()
            else:
                self.scheduler.start()

    def serialize(self) -> dict:
        assert self.birth_date is not None and self.last_heartbeat is not None
        return {
            'birth': utcformat(self.birth_date),
            'last_heartbeat': utcformat(self.last_heartbeat),
            'queues': ','.join(self.queue_names()),
            'pid': self.pid,
            'hostname': self.hostname,
            'ip_address': self.ip_address,
            'version': self.version,
            'python_version': self.python_version,
        }

    def register_birth(self):
        """Registers its own birth."""
        self.log.debug('Worker %s: registering birth', self.name)
        key = self.key
        if self.connection.exists(key) and not self.connection.hexists(key, 'death'):
            msg = 'There exists an active worker named {0!r} already'
            raise ValueError(msg.format(self.name))
        with self.connection.pipeline() as pipeline:
            pipeline.delete(key)

            self.birth_date = self.last_heartbeat = now()
            pipeline.hset(key, mapping=self.serialize())
            worker_registration.register(self, pipeline)
            pipeline.expire(key, self.worker_ttl + 60)
            pipeline.execute()

    def register_death(self):
        """Registers its own death."""
        self.log.debug('Worker %s: registering death', self.name)
        with self.connection.pipeline() as p:
            # We cannot use self.state = 'dead' here, because that would
            # rollback the pipeline
            worker_registration.unregister(self, p)
            p.hset(self.key, 'death', utcformat(now()))
            p.expire(self.key, 60)
            p.delete(self.executions_key)
            p.execute()

    @property
    def horse_pid(self):
        """The horse's process ID.  Only available in the worker.  Will return
        0 in the horse part of the fork.
        """
        return self._horse_pid

    def bootstrap(
        self,
        logging_level: str | None = 'INFO',
        date_format: str = DEFAULT_LOGGING_DATE_FORMAT,
        log_format: str = DEFAULT_LOGGING_FORMAT,
    ):
        """Bootstraps the worker.
        Runs the basic tasks that should run when the worker actually starts working.
        Used so that new workers can focus on the work loop implementation rather
        than the full bootstrapping process.

        Args:
            logging_level (str, optional): Logging level to use. Defaults to "INFO".
            date_format (str, optional): Date Format. Defaults to DEFAULT_LOGGING_DATE_FORMAT.
            log_format (str, optional): Log Format. Defaults to DEFAULT_LOGGING_FORMAT.
        """

        setup_loghandlers(logging_level, date_format, log_format, name='rq.worker')
        setup_loghandlers(logging_level, date_format, log_format, name='rq.job')
        self.register_birth()
        self.log.info('Worker %s: started with PID %d, version %s', self.name, os.getpid(), VERSION)
        self.subscribe()
        self.set_state(WorkerStatus.STARTED)
        qnames = self.queue_names()
        self.log.info('*** Listening on %s...', green(', '.join(qnames)))

    def check_for_suspension(self, burst: bool):
        """Check to see if workers have been suspended by `rq suspend`"""
        before_state = None
        notified = False

        while not self._stop_requested and is_suspended(self.connection, self):
            if burst:
                self.log.info('Worker %s: suspended in burst mode, exiting', self.name)
                self.log.info('Worker %s: note: there could still be unfinished jobs on the queue', self.name)
                raise StopRequested

            if not notified:
                self.log.info('Worker %s: suspended, run `rq resume` to resume', self.name)
                before_state = self.get_state()
                self.set_state(WorkerStatus.SUSPENDED)
                notified = True
            time.sleep(1)

        if before_state:
            self.set_state(before_state)

    def procline(self, message):
        """Changes the current procname for the process.

        This can be used to make `ps -ef` output more readable.
        """
        setprocname(f'rq:worker:{self.name}: {message}')

    def set_shutdown_requested_date(self):
        """Sets the date on which the worker received a (warm) shutdown request"""
        self.connection.hset(self.key, 'shutdown_requested_date', utcformat(self._shutdown_requested_date))

    @property
    def shutdown_requested_date(self):
        """Fetches shutdown_requested_date from Redis."""
        shutdown_requested_timestamp = self.connection.hget(self.key, 'shutdown_requested_date')
        if shutdown_requested_timestamp is not None:
            return utcparse(as_text(shutdown_requested_timestamp))

    @property
    def death_date(self):
        """Fetches death date from Redis."""
        death_timestamp = self.connection.hget(self.key, 'death')
        if death_timestamp is not None:
            return utcparse(as_text(death_timestamp))

    def run_maintenance_tasks(self):
        """
        Runs periodic maintenance tasks, these include:
        1. Check if scheduler should be started. This check should not be run
           on first run since worker.work() already calls
           `scheduler.enqueue_scheduled_jobs()` on startup.
        2. Cleaning registries

        No need to try to start scheduler on first run
        """
        if self.last_cleaned_at:
            if self.scheduler and (not self.scheduler._process or not self.scheduler._process.is_alive()):
                self.scheduler.acquire_locks(auto_start=True)
        self.clean_registries()
        self.clean_group_registries()

    def _pubsub_exception_handler(self, exc: Exception, pubsub: PubSub, pubsub_thread: PubSubWorkerThread) -> None:
        """
        This exception handler allows the pubsub_thread to continue & retry to
        connect after a connection problem the same way the main worker loop
        indefinitely retries.
        redis-py internal mechanism will restore the channels subscriptions
        once the connection is re-established.
        """
        if isinstance(exc, (redis.exceptions.ConnectionError)):
            self.log.error(
                'Worker %s: could not connect to Redis instance: %s retrying in %d seconds...',
                self.name,
                exc,
                2,
            )
            time.sleep(2.0)
        else:
            self.log.warning('Worker %s: pubsub thread exiting on %s', self.name, exc)
            raise

    def handle_payload(self, message):
        """Handle external commands"""
        self.log.debug('Worker %s: received message: %s', self.name, message)
        payload = parse_payload(message)
        handle_command(self, payload)

    def subscribe(self):
        """Subscribe to this worker's channel"""
        self.log.info('Worker %s: subscribing to channel %s', self.name, self.pubsub_channel_name)
        self.pubsub = self.connection.pubsub()
        self.pubsub.subscribe(**{self.pubsub_channel_name: self.handle_payload})
        self.pubsub_thread = self.pubsub.run_in_thread(
            sleep_time=60, daemon=True, exception_handler=self._pubsub_exception_handler
        )

    def get_heartbeat_ttl(self, job: Job, working_time: float = 0.0) -> int:
        """Gets the TTL for the next heartbeat.

        Args:
            job (Job): The Job
            working_time (float): Seconds the job has been running. Defaults to 0.0.

        Returns:
            int: The heartbeat TTL.
        """
        if job.timeout and job.timeout > 0:
            remaining_execution_time = job.timeout - working_time
            return int(min(remaining_execution_time, self.job_monitoring_interval)) + 60
        else:
            return self.job_monitoring_interval + 60

    def prepare_execution(self, job: Job) -> Execution:
        """This method is called by the main `Worker` (not the horse) as it prepares for execution.
        Do not confuse this with worker.prepare_job_execution() which is called by the horse.
        """
        return prepare_execution(self, job)

    def unsubscribe(self):
        """Unsubscribe from pubsub channel"""
        if self.pubsub_thread:
            self.log.info('Worker %s: unsubscribing from channel %s', self.name, self.pubsub_channel_name)
            self.pubsub.unsubscribe()
            self.pubsub_thread.stop()
            self.pubsub_thread.join(timeout=1)
            self.pubsub.close()

    def dequeue_job_and_maintain_ttl(
        self, timeout: int | None, max_idle_time: int | None = None
    ) -> tuple[Job, Queue] | None:
        """Dequeues a job while maintaining the TTL.

        Returns:
            result (Tuple[Job, Queue]): A tuple with the job and the queue.
        """
        result = None
        qnames = ','.join(self.queue_names())

        self.set_state(WorkerStatus.IDLE)
        self.procline('Listening on ' + qnames)
        self.log.debug('Worker %s: *** Listening on %s...', self.name, green(qnames))
        connection_wait_time = 1.0
        idle_since = now()
        idle_time_left = max_idle_time
        while True:
            try:
                self.heartbeat()

                if self.should_run_maintenance_tasks:
                    self.run_maintenance_tasks()

                if timeout is not None and idle_time_left is not None:
                    timeout = min(timeout, idle_time_left)

                self.log.debug(
                    'Worker %s: dequeueing jobs on queues %s and timeout %s', self.name, green(qnames), timeout
                )
                result = self.queue_class.dequeue_any(
                    self._ordered_queues,
                    timeout,
                    connection=self.connection,
                    job_class=self.job_class,
                    serializer=self.serializer,
                    death_penalty_class=self.death_penalty_class,
                )
                if result is not None:
                    job, queue = result
                    self.reorder_queues(reference_queue=queue)
                    self.log.debug('Worker %s: dequeued job %s from %s', self.name, blue(job.id), green(queue.name))
                    job.redis_server_version = self.get_redis_server_version()
                    if self.log_job_description:
                        self.log.info(
                            'Worker %s: %s: %s (%s)', self.name, green(queue.name), blue(job.description), job.id
                        )
                    else:
                        self.log.info('Worker %s: %s: %s', self.name, green(queue.name), job.id)

                break
            except DequeueTimeout:
                if max_idle_time is not None:
                    idle_for = (now() - idle_since).total_seconds()
                    idle_time_left = math.ceil(max_idle_time - idle_for)
                    if idle_time_left <= 0:
                        break
            except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError) as conn_err:
                self.log.error(
                    'Worker %s: could not connect to Redis instance: %s retrying in %d seconds...',
                    self.name,
                    conn_err,
                    connection_wait_time,
                )
                time.sleep(connection_wait_time)
                connection_wait_time *= self.exponential_backoff_factor
                connection_wait_time = min(connection_wait_time, self.max_connection_wait_time)

        self.heartbeat()
        return result

    def heartbeat(self, timeout: int | None = None, pipeline: Pipeline | None = None):
        """Specifies a new worker timeout, typically by extending the
        expiration time of the worker, effectively making this a "heartbeat"
        to not expire the worker until the timeout passes.

        The next heartbeat should come before this time, or the worker will
        die (at least from the monitoring dashboards).

        If no timeout is given, the worker_ttl will be used to update
        the expiration time of the worker.

        Args:
            timeout (Optional[int]): Timeout
            pipeline (Optional[Redis]): A Redis pipeline
        """
        timeout = timeout or self.worker_ttl + 60
        connection: Redis | Pipeline = pipeline if pipeline is not None else self.connection
        self.last_heartbeat = now()
        connection.hset(self.key, 'last_heartbeat', utcformat(self.last_heartbeat))
        connection.expire(self.key, timeout)
        connection.expire(self.executions_key, timeout)
        self.log.debug(
            'Worker %s: sent heartbeat to prevent worker timeout. Next one should arrive in %s seconds.',
            self.name,
            timeout,
        )

    def maintain_heartbeats(self, job: Job, execution: Execution):
        """Updates worker, execution and job's last heartbeat fields."""
        worker_ttl = self.job_monitoring_interval + 60
        with self.connection.pipeline() as pipeline:
            self.heartbeat(worker_ttl, pipeline=pipeline)
            working_time = (now() - job.started_at).total_seconds() if job.started_at else 0.0
            ttl = int(self.get_heartbeat_ttl(job, working_time=working_time))

            # Also need to update execution's heartbeat
            execution.heartbeat(job.started_job_registry, ttl, pipeline=pipeline)

            # After transition to job execution is complete, `job.heartbeat()` is no longer needed
            job_heartbeat_index = len(pipeline)
            job.heartbeat(now(), ttl, pipeline=pipeline, xx=True)
            results = pipeline.execute()

            # If job was enqueued with `result_ttl=0` (job is deleted as soon as it finishes),
            # a race condition could happen where heartbeat arrives after job has been deleted,
            # leaving a job key that contains only `last_heartbeat` field.

            # job.heartbeat() uses hset() to update job's timestamp. This command returns 1 if a new
            # Redis key is created, 0 otherwise. So in this case we check the return of job's
            # heartbeat() command. If a new key was created, this means the job was already
            # deleted. In this case, we simply send another delete command to remove the key.
            # https://github.com/rq/rq/issues/1450
            if results[job_heartbeat_index] == 1:
                pipeline.delete(job.key)

            # like above, check if the worker's hash expired before `self.heartbeat` was able to
            # update the expiration. The hash can expire again before this pipeline runs, so the
            # recreated hash needs its own TTL or it never expires.
            if results[0] == 1:
                pipeline.hset(self.key, mapping=self.serialize())
                pipeline.expire(self.key, worker_ttl)

            pipeline.execute()

    def teardown(self):
        if not self.is_horse:
            if self.scheduler:
                self.stop_scheduler()
            self.register_death()
            self.unsubscribe()

    def stop_scheduler(self):
        """Ensure scheduler process is stopped
        Will send the kill signal to scheduler process,
        if there's an OSError, just passes and `join()`'s the scheduler process,
        waiting for the process to finish.
        """
        if self.scheduler._process and self.scheduler._process.pid:
            try:
                os.kill(self.scheduler._process.pid, signal.SIGTERM)
            except OSError:
                pass
            self.scheduler._process.join()

    def increment_failed_job_count(self, pipeline: Pipeline | None = None):
        """Used to keep the worker stats up to date in Redis.
        Increments the failed job count.

        Args:
            pipeline (Optional[Pipeline], optional): A Redis Pipeline. Defaults to None.
        """
        connection = pipeline if pipeline is not None else self.connection
        connection.hincrby(self.key, 'failed_job_count', 1)

    def increment_successful_job_count(self, pipeline: Pipeline | None = None):
        """Used to keep the worker stats up to date in Redis.
        Increments the successful job count.

        Args:
            pipeline (Optional[Pipeline], optional): A Redis Pipeline. Defaults to None.
        """
        connection = pipeline if pipeline is not None else self.connection
        connection.hincrby(self.key, 'successful_job_count', 1)

    def increment_total_working_time(self, job_execution_time: timedelta, pipeline: Pipeline):
        """Used to keep the worker stats up to date in Redis.
        Increments the time the worker has been working for (in seconds).

        Args:
            job_execution_time (timedelta): A timedelta object.
            pipeline (Optional[Pipeline], optional): A Redis Pipeline. Defaults to None.
        """
        pipeline.hincrbyfloat(self.key, 'total_working_time', job_execution_time.total_seconds())

    def handle_exception(self, job: Job, *exc_info):
        """Walks the exception handler stack to delegate exception handling.
        If the job cannot be deserialized, it will raise when func_name or
        the other properties are accessed, which will stop exceptions from
        being properly logged, so we guard against it here.
        """
        self.log.debug('Worker %s: handling exception for %s.', self.name, job.id)
        exc_string = format_exc_info(exc_info)
        try:
            extra = {'func': job.func_name, 'arguments': job.args, 'kwargs': job.kwargs}
            func_name = job.func_name
        except DeserializationError:
            extra = {}
            func_name = '<DeserializationError>'

        # the properties below should be safe however
        extra.update({'queue': job.origin, 'job_id': job.id})

        # func_name
        self.log.error(
            'Worker %s: job %s: exception raised while executing (%s)\n%s',
            self.name,
            job.id,
            func_name,
            exc_string,
            extra=extra,
        )

        call_exception_handlers(self._exc_handlers, job, *exc_info)

    def push_exc_handler(self, handler_func):
        """Pushes an exception handler onto the exc handler stack."""
        self._exc_handlers.append(handler_func)

    def pop_exc_handler(self):
        """Pops the latest exception handler off of the exc handler stack."""
        return self._exc_handlers.pop()

    @property
    def is_horse(self):
        """Returns whether or not this is the worker or the work horse."""
        return self._is_horse

    def handle_work_horse_killed(self, job, retpid, ret_val, rusage):
        self.log.warning('Work horse killed for job %s: retpid=%s, ret_val=%s', job.id, retpid, ret_val)

        if self._work_horse_killed_handler is None:
            return

        self._work_horse_killed_handler(job, retpid, ret_val, rusage)

    def prepare_job_execution(self, job: Job, remove_from_intermediate_queue: bool = False) -> None:
        """Performs misc bookkeeping like updating states prior to
        job execution.
        """
        self.log.debug('Worker %s: preparing for execution of job ID %s', self.name, job.id)
        with self.connection.pipeline() as pipeline:
            heartbeat_ttl = self.get_heartbeat_ttl(job)
            self.heartbeat(heartbeat_ttl, pipeline=pipeline)
            job.heartbeat(now(), heartbeat_ttl, pipeline=pipeline)

            job.prepare_for_execution(self.name, pipeline=pipeline)
            pipeline.persist(job.key)
            if remove_from_intermediate_queue:
                from ..queue import Queue

                queue = Queue(job.origin, connection=self.connection)
                pipeline.lrem(queue.intermediate_queue_key, 1, job.id)
            pipeline.execute()
            self.log.debug('Worker %s: job preparation finished.', self.name)

        msg = 'Processing {0} from {1} since {2}'
        self.procline(msg.format(job.func_name, job.origin, time.time()))

    def handle_job_retry(
        self,
        job: Job,
        queue: Queue,
        retry: Retry,
        started_job_registry: StartedJobRegistry,
        execution: Execution,
    ):
        """Handles a job that returned a `Retry`.

        Requeues or reschedules the job, or fails it once `retry.max` is reached. Frees its
        rate limit slot unless the job was requeued.

        Args:
            job (Job): The job that will be retried.
            queue (Queue): The queue
            retry (Retry): The retry configuration returned by the job.
            started_job_registry (StartedJobRegistry): The started registry
            execution (Execution): The execution that ran the job.
        """
        self.log.debug('Worker %s: handling retry of job %s', self.name, job.id)

        assert job.ended_at
        execution_id = execution.id
        execution_started_at = execution.created_at
        execution_ended_at = job.ended_at

        if job.number_of_retries and job.number_of_retries >= retry.max:
            # Fail the job, but record a distinct result type so callers can tell it apart from a raised error.
            self.log.warning('Worker %s: job %s has exceeded maximum retry attempts (%d)', self.name, job.id, retry.max)
            with self.connection.pipeline() as pipeline:
                job.set_status(JobStatus.FAILED, pipeline=pipeline)
                self.cleanup_execution(job, pipeline=pipeline, execution=execution)
                job.failed_job_registry.add(job, ttl=job.failure_ttl, exc_string='', pipeline=pipeline)

                Result.create_max_retries_exceeded(
                    job,
                    job.failure_ttl,
                    return_value=retry,
                    worker_name=self.name,
                    pipeline=pipeline,
                    execution_id=execution_id,
                    execution_started_at=execution_started_at,
                    execution_ended_at=execution_ended_at,
                )

                self.increment_failed_job_count(pipeline=pipeline)
                self.increment_total_working_time(job.ended_at - job.started_at, pipeline)  # type: ignore

                try:
                    pipeline.execute()
                except Exception:
                    self.log.exception('Worker %s: failed to persist failure of job %s', self.name, job.id)
                else:
                    # The job returned Retry, so there is no exception traceback.
                    job.send_webhooks(JobStatus.FAILED, exc_string='')
                    self._enqueue_dependents_safely(queue, job)
                    self._release_slot_safely(job)
            return

        with self.connection.pipeline() as pipeline:
            self.increment_failed_job_count(pipeline=pipeline)
            self.increment_total_working_time(job.ended_at - job.started_at, pipeline)  # type: ignore
            job._handle_retry_result(
                queue=queue,
                pipeline=pipeline,
                retry=retry,
                worker_name=self.name,
                execution_id=execution_id,
                execution_started_at=execution_started_at,
                execution_ended_at=execution_ended_at,
            )
            self.cleanup_execution(job, pipeline=pipeline, execution=execution)
            pipeline.execute()

            release_slot(job)

            self.log.debug('Worker %s: finished handling retry of job %s', self.name, job.id)

    def handle_job_success(
        self,
        job: Job,
        queue: Queue,
        started_job_registry: StartedJobRegistry,
        execution: Execution,
    ) -> bool:
        """Handles the successful execution of a job.

        Saves the result unless `result_ttl` is 0, schedules the next repeat if any, enqueues
        ready dependents and frees the rate limit slot unless the job was requeued. The
        transaction is retried on `WatchError` when the job's dependents change.

        If `StartedJobRegistry.cleanup` has already reclaimed this execution (its lease
        expired), the job belongs to whoever runs it next, so it is left untouched. The same
        goes for a job that was deleted while it ran.

        Args:
            job (Job): The job that was successful.
            queue (Queue): The queue
            started_job_registry (StartedJobRegistry): The started registry
            execution (Execution): The execution that ran the job.

        Returns:
            bool: False if the execution had been reclaimed or the job deleted, and the job was not settled.
        """
        self.log.debug('Worker %s: handling successful execution of job %s', self.name, job.id)

        with self.connection.pipeline() as pipeline:
            repeats_left = job.repeats_left
            repeat_intervals = job.repeat_intervals
            while True:
                try:
                    # execute() raises WatchError if a dependent is added after
                    # move_dependents_to_ready reads them, or if the job is reclaimed
                    # or restarted after the check below; the loop then retries.
                    pipeline.watch(job.dependents_key, job.key)
                    if self._execution_was_reclaimed(pipeline, started_job_registry, job, execution):
                        pipeline.reset()
                        self._discard_reclaimed_execution(job, execution)
                        return False
                    self.log.debug('Worker %s: moving dependents of job %s to ready', self.name, job.id)
                    dependent_job_ids_by_queue = queue.move_dependents_to_ready(job, pipeline=pipeline)

                    if not pipeline.explicit_transaction:
                        # move_dependents_to_ready starts the transaction only when it has
                        # dependents to move; start it here otherwise.
                        self.log.debug('Worker %s: calling multi() on pipeline for job %s', self.name, job.id)
                        pipeline.multi()

                    self.increment_successful_job_count(pipeline=pipeline)
                    self.increment_total_working_time(job.ended_at - job.started_at, pipeline)  # type: ignore

                    result_ttl = job.get_result_ttl(self.default_result_ttl)
                    if result_ttl != 0:
                        self.log.debug("Worker %s: saving job %s's successful execution result", self.name, job.id)
                        job._handle_success(
                            result_ttl,
                            pipeline=pipeline,
                            worker_name=self.name,
                            execution_id=execution.id,
                            execution_started_at=execution.created_at,
                            execution_ended_at=job.ended_at,
                        )

                    if job.repeats_left is not None and job.repeats_left > 0:
                        from ..repeat import Repeat

                        self.log.info(
                            'Worker %s: job %s scheduled to repeat (%s left)', self.name, job.id, job.repeats_left
                        )
                        Repeat.schedule(job, queue, pipeline=pipeline)
                    else:
                        job.cleanup(result_ttl, pipeline=pipeline, remove_from_queue=False)
                        # An aborted immediate repeat may have left the cached status QUEUED.
                        job._status = JobStatus.FINISHED

                    self.log.debug('Cleaning up execution of job %s', job.id)
                    self.cleanup_execution(job, pipeline=pipeline, execution=execution)

                    pipeline.execute()

                    # Enqueue the dependents that the commit moved to ready. Per-queue failures
                    # are logged and left for ReadyJobRegistry.cleanup() to recover.
                    queue.enqueue_ready_jobs_by_queue(dependent_job_ids_by_queue)

                    release_slot(job)

                    assert job.started_at
                    assert job.ended_at
                    time_taken = job.ended_at - job.started_at

                    if self.log_job_description:
                        self.log.info(
                            'Successfully completed %s job in %ss on worker %s', job.description, time_taken, self.name
                        )
                    else:
                        self.log.info(
                            'Successfully completed job %s in %ss on worker %s', job.id, time_taken, self.name
                        )

                    self.log.debug('Worker %s: finished handling successful execution of job %s', self.name, job.id)
                    return True
                except redis.exceptions.WatchError:
                    job.repeats_left = repeats_left
                    job.repeat_intervals = repeat_intervals
                    continue

    @staticmethod
    def _execution_was_reclaimed(
        connection: Redis | Pipeline, registry: StartedJobRegistry, job: Job, execution: Execution
    ) -> bool:
        """True if this execution no longer owns the job, e.g. StartedJobRegistry.cleanup handed it on."""
        if connection.zscore(registry.key, execution.composite_key) is not None:
            return False
        # cancel() and stop also drop the entry. They leave the job to this execution only while
        # no other execution has started it since. A job without a status was deleted, or is a
        # hash that a late heartbeat recreated, so there is nothing left to settle.
        status, execution_id = cast('list[bytes | None]', connection.hmget(job.key, ['status', 'execution_id']))
        if status is None:
            return True
        if JobStatus(as_text(status)) not in (JobStatus.CANCELED, JobStatus.STOPPED):
            return True
        return as_text(execution_id or b'') != execution.id

    def _discard_reclaimed_execution(self, job: Job, execution: Execution) -> None:
        """Drops this worker's record of an execution that no longer owns its job."""
        self.log.warning(
            'Worker %s: execution %s of job %s no longer owns the job (reclaimed or deleted); not settling it',
            self.name,
            execution.id,
            job.id,
        )
        with self.connection.pipeline() as pipeline:
            self.cleanup_execution(job, pipeline=pipeline, execution=execution)
            pipeline.execute()
        if job.has_rate_limit:
            # A job deleted while it ran keeps its slot until its execution ends. The stale check
            # leaves the slot alone if another execution holds the job or has already released it.
            RateLimitRegistry.from_job(job).release_stale_and_enqueue(job.id)

    def handle_execution_ended(self, job: Job, queue: Queue, heartbeat_ttl: int):
        """Called after job has finished execution."""
        job.ended_at = now()
        job.heartbeat(now(), heartbeat_ttl)

    def _finalize_success(self, job: Job, queue: Queue, execution: Execution, return_value: Any) -> None:
        """Finalize a job that returned, re-enqueuing it when the result is a `Retry`."""
        self.handle_execution_ended(job, queue, job.success_callback_timeout)
        # Pickle the result in the same try-except block since we need
        # to use the same exc handling when pickling fails
        job._result = return_value

        if isinstance(return_value, Retry):
            self.log.debug('Worker %s: job %s returns a Retry object', self.name, job.id)
            self.handle_job_retry(
                job=job,
                queue=queue,
                retry=return_value,
                started_job_registry=queue.started_job_registry,
                execution=execution,
            )
            return

        job._status = JobStatus.FINISHED
        execute_success_callback(job, self.death_penalty_class, return_value)
        settled = self.handle_job_success(
            job=job, queue=queue, started_job_registry=queue.started_job_registry, execution=execution
        )
        if settled is False:
            return
        job.send_webhooks(JobStatus.FINISHED)

        self.log.info('Worker %s: %s: %s (%s)', self.name, green(job.origin), blue('Job OK'), job.id)
        if return_value is not None:
            self.log.debug('Worker %s: result: %r', self.name, return_value)

        if self.log_result_lifespan:
            result_ttl = job.get_result_ttl(self.default_result_ttl)
            if result_ttl == 0:
                self.log.info('Worker %s: job %s result discarded immediately', self.name, job.id)
            elif result_ttl > 0:
                self.log.info('Worker %s: job %s result is kept for %s seconds', self.name, job.id, result_ttl)
            else:
                self.log.info(
                    'Worker %s: job %s result will never expire, clean up result key manually', self.name, job.id
                )

    def _finalize_failure(
        self,
        job: Job,
        queue: Queue,
        execution: Execution,
        exc_info: tuple[type[BaseException] | None, BaseException | None, TracebackType | None],
    ) -> None:
        """Terminal handling for a job that raised, including its failure callback."""
        self.log.debug('Worker %s: job %s raised an exception.', self.name, job.id)
        job._status = JobStatus.FAILED
        self.handle_execution_ended(job, queue, job.failure_callback_timeout)

        try:
            execute_failure_callback(job, self.death_penalty_class, *exc_info)
        except:  # noqa
            # A failing callback replaces the job's exception as the recorded failure.
            exc_info = sys.exc_info()

        # TODO: reversing the order of handle_job_failure() and handle_exception()
        # causes Sentry test to fail
        self.handle_exception(job, *exc_info)
        self.handle_job_failure(
            job=job,
            exc_string=format_exc_info(exc_info),
            queue=queue,
            started_job_registry=queue.started_job_registry,
            execution=execution,
        )

    def perform_job(self, job: Job, queue: Queue, execution: Execution) -> bool:
        """Performs the actual work of a job.  Will/should only be called
        inside the work horse's process.

        Args:
            job (Job): The Job
            queue (Queue): The Queue
            execution (Execution): The execution running the job

        Returns:
            bool: True after finished.
        """
        try:
            remove_from_intermediate_queue = len(self.queues) == 1
            self.prepare_job_execution(job, remove_from_intermediate_queue)

            job.started_at = now()
            timeout = job.timeout or self.queue_class.DEFAULT_TIMEOUT
            with self.death_penalty_class(timeout, JobTimeoutException, job_id=job.id):
                self.log.debug('Worker %s: performing job %s ...', self.name, job.id)
                return_value = job.perform()
                self.log.debug('Worker %s: finished performing job %s', self.name, job.id)

            self._finalize_success(job, queue, execution, return_value)
        except:  # NOQA
            self._finalize_failure(job, queue, execution, sys.exc_info())
            return False

        return True

    def main_work_horse(self, job: Job, queue: Queue):
        """This is the entry point of the newly spawned work horse.
        After fork()'ing, always assure we are generating random sequences
        that are different from the worker.

        os._exit() is the way to exit from child processes after a fork(), in
        contrast to the regular sys.exit()
        """
        random.seed()
        self.setup_work_horse_signals()
        self._is_horse = True
        self.log = logger
        try:
            # The fork/spawn child boundary: the execution re-enters the child via
            # fork memory copy or the SpawnWorker re-fetch.
            self.perform_job(job, queue, self.execution)  # type: ignore[arg-type]
        except:  # noqa
            os._exit(1)
        os._exit(0)

    def setup_work_horse_signals(self):
        """Setup signal handing for the newly spawned work horse

        Always ignore Ctrl+C in the work horse, as it might abort the
        currently running job.

        The main worker catches the Ctrl+C and requests graceful shutdown
        after the current work is done.  When cold shutdown is requested, it
        kills the current job anyway.
        """
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)

    def kill_horse(self, sig: signal.Signals = SHUTDOWN_SIGNAL):
        """Kill the work horse process. No-op for workers without child processes."""
        pass

    def request_stop_execution(self, execution_id: str):
        """Stop one of this worker's active executions. Called from the pubsub thread.

        Marks the job as intentionally stopped (so `handle_job_failure` sets it to
        STOPPED instead of FAILED) and kills the horse running it.
        """
        execution = self.executions.get(execution_id)
        if not execution:
            self.log.warning('Not running execution %s, command ignored.', execution_id)
            return
        self._stopped_job_id = execution.job_id
        self.kill_horse()

    def wait_for_horse(self) -> tuple[int | None, int | None, struct_rusage | None]:
        """Wait for the work horse process to complete. No-op for workers without child processes."""
        return None, None, None

    def __eq__(self, other):
        """Equality does not take the database/connection into account"""
        if not isinstance(other, self.__class__):
            raise TypeError('Cannot compare workers to other types (of workers)')
        return self.name == other.name

    def __hash__(self):
        """The hash does not take the database/connection into account"""
        return hash(self.name)
