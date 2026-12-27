from __future__ import annotations

import contextlib
import errno
import os
import pickle
import signal
import sys
import time
from random import shuffle
from typing import TYPE_CHECKING, cast

from redis import SSLConnection

from ..callbacks import execute_stopped_callback
from ..connections import get_connection_kwargs
from ..defaults import DEFAULT_LOGGING_DATE_FORMAT, DEFAULT_LOGGING_FORMAT, DEFAULT_WORKER_TTL
from ..exceptions import InvalidJobOperation, ShutDownImminentException
from ..job import Job, JobStatus
from ..timeouts import HorseMonitorTimeoutException
from ..utils import now
from .base import SHUTDOWN_SIGNAL, BaseWorker, WorkerStatus, signal_name

if TYPE_CHECKING:
    from ..executions import Execution
    from ..queue import Queue

    try:
        from resource import struct_rusage
    except ImportError:
        pass


class Worker(BaseWorker):
    def kill_horse(self, sig: signal.Signals = SHUTDOWN_SIGNAL):
        """Kill the horse but catch "No such process" error has the horse could already be dead.

        Args:
            sig (signal.Signals, optional): _description_. Defaults to SIGKILL.
        """
        try:
            os.killpg(os.getpgid(self.horse_pid), sig)
            self.log.info('Worker %s: killed horse pid %s', self.name, self.horse_pid)
        except OSError as e:
            if e.errno == errno.ESRCH:
                # "No such process" is fine with us
                self.log.debug('Worker %s: horse already dead', self.name)
            else:
                raise

    def wait_for_horse(self) -> tuple[int | None, int | None, struct_rusage | None]:
        """Waits for the horse process to complete.
        Uses `0` as argument as to include "any child in the process group of the current process".
        """
        pid = stat = rusage = None
        with contextlib.suppress(ChildProcessError):  # ChildProcessError: [Errno 10] No child processes
            pid, stat, rusage = os.wait4(self.horse_pid, 0)
        return pid, stat, rusage

    def fork_work_horse(self, job: Job, queue: Queue):
        """Spawns a work horse to perform the actual work and passes it a job.
        This is where the `fork()` actually happens.

        Args:
            job (Job): The Job that will be ran
            queue (Queue): The queue
        """
        child_pid = os.fork()
        os.environ['RQ_WORKER_ID'] = self.name
        os.environ['RQ_JOB_ID'] = job.id
        if child_pid == 0:
            os.setpgrp()
            self.main_work_horse(job, queue)
            os._exit(0)  # just in case
        else:
            self._horse_pid = child_pid
            self.procline(f'Forked {child_pid} at {time.time()}')

    def monitor_work_horse(self, job: Job, queue: Queue, execution: Execution):
        """The worker will monitor the work horse and make sure that it
        either executes successfully or the status of the job is set to
        failed

        Args:
            job (Job): The job being run by the work horse
            queue (Queue): The queue the job was dequeued from
            execution (Execution): The execution running the job
        """
        retpid = ret_val = rusage = None
        job.started_at = now()
        while True:
            try:
                with self.death_penalty_class(self.job_monitoring_interval, HorseMonitorTimeoutException):
                    retpid, ret_val, rusage = self.wait_for_horse()
                break
            except HorseMonitorTimeoutException:
                # Horse has not exited yet and is still running.
                working_time = (now() - job.started_at).total_seconds()

                # Kill the job from this side if something is really wrong (interpreter lock/etc).
                if job.timeout != -1 and working_time > (job.timeout + 60):  # type: ignore
                    self.heartbeat(self.job_monitoring_interval + 60)
                    self.kill_horse()
                    retpid, ret_val, rusage = self.wait_for_horse()
                    break

                self.maintain_heartbeats(job, execution)

            except OSError as e:
                # In case we encountered an OSError due to EINTR (which is
                # caused by a SIGINT or SIGTERM signal during
                # os.waitpid()), we simply ignore it and enter the next
                # iteration of the loop, waiting for the child to end.  In
                # any other case, this is some other unexpected OS error,
                # which we don't want to catch, so we re-raise those ones.
                if e.errno != errno.EINTR:
                    raise
                # Send a heartbeat to keep the worker alive.
                self.heartbeat()

        self._horse_pid = 0  # Set horse PID to 0, horse has finished working

        # The horse's cleanup_execution() only popped its own copy of `executions`,
        # so the parent process drops its entry here
        self.executions.pop(execution.id, None)

        self.log.debug(
            'Worker %s: work horse finished for job %s: retpid=%s, ret_val=%s', self.name, job.id, retpid, ret_val
        )

        if ret_val == os.EX_OK:  # The process exited normally.
            return

        try:
            job_status = job.get_status()
        except InvalidJobOperation:
            return  # Job completed and its ttl has expired

        if self._stopped_job_id == job.id:
            # Work-horse killed deliberately
            self._handle_stopped_job(job, queue, execution)
        elif job_status not in [JobStatus.FINISHED, JobStatus.FAILED]:
            job.ended_at = now()

            # Unhandled failure: work-horse terminated unexpectedly
            signal_msg = f' (signal {os.WTERMSIG(ret_val)})' if ret_val and os.WIFSIGNALED(ret_val) else ''
            exc_string = f'Work-horse terminated unexpectedly; waitpid returned {ret_val}{signal_msg}; '
            self.log.warning('Worker %s: job %s failed (%s)', self.name, job.id, exc_string)

            self.handle_work_horse_killed(job, retpid, ret_val, rusage)
            self.handle_job_failure(job, queue=queue, exc_string=exc_string, execution=execution)

    def _handle_stopped_job(self, job: Job, queue: Queue, execution: Execution):
        """Move a deliberately stopped job to the FailedJobRegistry.

        A raising stopped callback must not prevent the job from being failed, so it is
        logged and swallowed here.
        """
        self.log.warning('Worker %s: job %s stopped by user, moving job to FailedJobRegistry', self.name, job.id)
        self.handle_execution_ended(job, queue, job.stopped_callback_timeout)
        try:
            execute_stopped_callback(job, self.death_penalty_class)
        except Exception:
            self.log.exception('Worker %s: stopped callback for job %s raised', self.name, job.id)
        self.handle_job_failure(
            job, queue=queue, exc_string='Job stopped by user, work-horse terminated.', execution=execution
        )

    def execute_job(self, job: Job, queue: Queue):
        """Spawns a work horse to perform the actual work and passes it a job.
        The worker will wait for the work horse and make sure it executes
        within the given timeout bounds, or will end the work horse with
        SIGALRM.
        """
        execution = self.prepare_execution(job)
        self.fork_work_horse(job, queue)
        self.monitor_work_horse(job, queue, execution)
        self.set_state(WorkerStatus.IDLE)


class SpawnWorker(Worker):
    """Worker implementation that uses `os.posix_spawn()` instead of `os.fork()`.
    This implementation is intended for POSIX environments where `os.fork()` is unsafe, like macOS.
    """

    # The settings are part of the horse's source code, and Linux limits one program argument to 128 KiB
    max_config_size = 120 * 1024

    def bootstrap(
        self,
        logging_level: str | None = 'INFO',
        date_format: str = DEFAULT_LOGGING_DATE_FORMAT,
        log_format: str = DEFAULT_LOGGING_FORMAT,
    ):
        for obj in (
            type(self),
            self.job_class,
            self.queue_class,
            self.death_penalty_class,
            self.serializer,
            *self._exc_handlers,
        ):
            if getattr(obj, '__module__', None) == '__main__':
                raise ValueError(
                    f'SpawnWorker cannot use {obj!r}: objects defined in __main__ are not importable by the work horse'
                )
        # Reject unpicklable or oversized configuration before registering or dequeuing work.
        size = len(repr(self._dump_worker_config()))
        if size > self.max_config_size:
            raise ValueError(
                f'SpawnWorker cannot pass {size} bytes of settings to the work horse, the limit is '
                f'{self.max_config_size}. Check the state of {self.serializer!r} and of the exception handlers'
            )
        super().bootstrap(logging_level, date_format, log_format)

    def _dump_worker_config(self) -> bytes:
        """Serialize the worker class and supported horse settings for this job."""
        # The horse imports a serializer from its path, only an instance has to be pickled
        serializer = {} if self._serializer_arg else {'serializer': self.serializer}
        return pickle.dumps(
            (
                type(self),
                {
                    'job_class': self.job_class,
                    'queue_class': self.queue_class,
                    'death_penalty_class': self.death_penalty_class,
                    '_exc_handlers': self._exc_handlers,
                    'default_result_ttl': self.default_result_ttl,
                    'job_monitoring_interval': self.job_monitoring_interval,
                    'log_job_description': self.log_job_description,
                    'log_result_lifespan': self.log_result_lifespan,
                    'disable_default_exception_handler': self.disable_default_exception_handler,
                    **serializer,
                },
            )
        )

    def fork_work_horse(self, job: Job, queue: Queue):
        """Spawns a work horse to perform the actual work using `os.posix_spawn()`."""
        os.environ['RQ_WORKER_ID'] = self.name
        os.environ['RQ_JOB_ID'] = job.id
        os.environ['RQ_EXECUTION_ID'] = cast('Execution', self.execution).id

        redis_kwargs = get_connection_kwargs(self.connection)
        if 'path' in redis_kwargs:
            redis_kwargs['unix_socket_path'] = redis_kwargs.pop('path')
        if issubclass(self.connection.connection_pool.connection_class, SSLConnection):
            # Redis() only uses the ssl_* settings, and SSLConnection, when ssl is set
            redis_kwargs['ssl'] = True
        if redis_kwargs.get('retry'):
            # Remove retry from connection kwargs so they can be embedded in the child source
            del redis_kwargs['retry']
        if redis_kwargs.get('driver_info'):
            del redis_kwargs['driver_info']

        worker_config_payload = self._dump_worker_config()
        child_source = f"""
import os
import pickle
import sys

sys.path[:] = {sys.path!r}

from redis import Redis
from rq.executions import Execution

worker_class, worker_attributes = pickle.loads({worker_config_payload!r})

# Recreate worker instance
redis = Redis(**{redis_kwargs!r})
worker = worker_class.find_by_key(
    {self.key!r},
    connection=redis,
    job_class=worker_attributes['job_class'],
    queue_class=worker_attributes['queue_class'],
    serializer={self._serializer_arg!r},
)
if not worker:
    sys.exit(1)
for name, value in worker_attributes.items():
    setattr(worker, name, value)

# Reconstruct job, queue and execution objects
job = worker.job_class.fetch({job.id!r}, connection=worker.connection, serializer=worker.serializer)
queue = worker.queue_class(
    {queue.name!r},
    connection=worker.connection,
    job_class=worker.job_class,
    serializer=worker.serializer,
    death_penalty_class=worker.death_penalty_class,
)
execution = Execution.fetch(os.environ['RQ_EXECUTION_ID'], job.id, connection=worker.connection)
execution._job = job
worker.execution = execution

worker.main_work_horse(job, queue)
"""
        # setpgroup=0 puts the horse in its own process group before any of its code runs
        child_pid = os.posix_spawn(sys.executable, [sys.executable, '-c', child_source], os.environ, setpgroup=0)

        self._horse_pid = child_pid
        self.procline(f'Spawned {child_pid} at {time.time()}')


class SimpleWorker(BaseWorker):
    def execute_job(self, job: Job, queue: Queue):
        """Execute job in same thread/process, do not fork()"""
        execution = self.prepare_execution(job)
        self.perform_job(job, queue, execution)
        self.set_state(WorkerStatus.IDLE)

    def get_heartbeat_ttl(self, job: Job, working_time: float = 0.0) -> int:
        """-1" means that jobs never timeout. In this case, we should _not_ do -1 + 60 = 59.
        We should just stick to DEFAULT_WORKER_TTL.

        Args:
            job (Job): The Job
            working_time (float): Unused; accepted for signature compatibility.

        Returns:
            ttl (int): TTL
        """
        if job.timeout == -1:
            return DEFAULT_WORKER_TTL
        else:
            return int(job.timeout or DEFAULT_WORKER_TTL) + 60


class HerokuWorker(Worker):
    """
    Modified version of rq worker which:
    * stops work horses getting killed with SIGTERM
    * sends SIGRTMIN to work horses on SIGTERM to the main process which in turn
    causes the horse to crash `imminent_shutdown_delay` seconds later
    """

    imminent_shutdown_delay = 6
    frame_properties = ['f_code', 'f_lasti', 'f_lineno', 'f_locals', 'f_trace']

    def setup_work_horse_signals(self):
        """Modified to ignore SIGINT and SIGTERM and only handle SIGRTMIN"""
        signal.signal(signal.SIGRTMIN, self.request_stop_sigrtmin)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)

    def handle_warm_shutdown_request(self):
        """If horse is alive send it SIGRTMIN"""
        if self.horse_pid != 0:
            self.log.info('Worker %s: warm shut down requested, sending horse SIGRTMIN signal', self.key)
            self.kill_horse(sig=signal.SIGRTMIN)
        else:
            self.log.warning('Warm shut down requested, no horse found')

    def request_stop_sigrtmin(self, signum, frame):
        if self.imminent_shutdown_delay == 0:
            self.log.warning('Imminent shutdown, raising ShutDownImminentException immediately')
            self.request_force_stop_sigrtmin(signum, frame)
        else:
            self.log.warning(
                'Imminent shutdown, raising ShutDownImminentException in %d seconds', self.imminent_shutdown_delay
            )
            signal.signal(signal.SIGRTMIN, self.request_force_stop_sigrtmin)
            signal.signal(signal.SIGALRM, self.request_force_stop_sigrtmin)
            signal.alarm(self.imminent_shutdown_delay)

    def request_force_stop_sigrtmin(self, signum, frame):
        info = {attr: getattr(frame, attr) for attr in self.frame_properties}
        self.log.warning('raising ShutDownImminentException to cancel job...')
        raise ShutDownImminentException(f'shut down imminent (signal: {signal_name(signum)})', info)


class RoundRobinWorker(Worker):
    """
    Modified version of Worker that dequeues jobs from the queues using a round-robin strategy.
    """

    def reorder_queues(self, reference_queue):
        pos = self._ordered_queues.index(reference_queue)
        self._ordered_queues = self._ordered_queues[pos + 1 :] + self._ordered_queues[: pos + 1]


class RandomWorker(Worker):
    """
    Modified version of Worker that dequeues jobs from the queues using a random strategy.
    """

    def reorder_queues(self, reference_queue):
        shuffle(self._ordered_queues)
