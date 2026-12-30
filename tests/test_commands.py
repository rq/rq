import json
import time
import unittest
from multiprocessing import Process
from unittest import mock

from redis import Redis
from redis.exceptions import ResponseError

from rq import Queue, Worker
from rq.command import (
    send_command,
    send_kill_horse_command,
    send_shutdown_command,
    send_stop_execution_command,
    send_stop_job_command,
)
from rq.connections import get_connection_kwargs
from rq.exceptions import InvalidJobOperation, NoSuchJobError
from rq.job import Job
from rq.serializers import JSONSerializer
from rq.worker import WorkerStatus
from tests import RQTestCase
from tests.fixtures import _send_kill_horse_command, _send_shutdown_command, long_running_job, raise_exc_mock


def start_work(queue_name, worker_name, connection_kwargs):
    worker = Worker(queue_name, name=worker_name, connection=Redis(**connection_kwargs))
    worker.work()


def start_work_burst(queue_name, worker_name, connection_kwargs):
    worker = Worker(queue_name, name=worker_name, connection=Redis(**connection_kwargs), serializer=JSONSerializer)
    worker.work(burst=True)


class TestCommands(RQTestCase):
    def test_shutdown_command(self):
        """Ensure that shutdown command works properly."""
        connection = self.connection
        worker = Worker('foo', connection=connection)

        p = Process(target=_send_shutdown_command, args=(worker.name, get_connection_kwargs(connection)))
        p.start()
        worker.work()
        p.join(1)

    def test_pubsub_thread_survives_connection_error(self):
        """Ensure that the pubsub thread is still alive after its Redis connection is killed"""
        connection = self.connection
        worker = Worker('foo', connection=connection)
        worker.subscribe()

        assert worker.pubsub_thread.is_alive()

        # Kill the Redis connection
        for client in connection.client_list():
            try:
                connection.client_kill(client['addr'])
            except ResponseError:
                pass

        time.sleep(0.0)  # Allow other threads to run
        assert worker.pubsub_thread.is_alive()

    def test_pubsub_thread_exits_other_error(self):
        """Ensure that the pubsub thread  exits on other than redis.exceptions.ConnectionError"""
        connection = self.connection
        worker = Worker('foo', connection=connection)

        with mock.patch('redis.client.PubSub.get_message', new_callable=raise_exc_mock):
            worker.subscribe()
            worker.pubsub_thread.join()

        assert not worker.pubsub_thread.is_alive()

    def test_kill_horse_command(self):
        """Ensure that shutdown command works properly."""
        connection = self.connection
        queue = Queue('foo', connection=connection)
        job = queue.enqueue(long_running_job, 4)
        worker = Worker('foo', connection=connection)

        p = Process(target=_send_kill_horse_command, args=(worker.name, get_connection_kwargs(connection)))
        p.start()
        worker.work(burst=True)
        p.join(1)
        job.refresh()
        self.assertIn(job.id, queue.failed_job_registry)

        p = Process(target=start_work, args=('foo', worker.name, get_connection_kwargs(connection)))
        p.start()
        p.join(2)

        send_kill_horse_command(connection, worker.name)
        worker.refresh()
        # Since worker is not busy, command will be ignored
        self.assertEqual(worker.get_state(), WorkerStatus.IDLE)
        send_shutdown_command(connection, worker.name)

    def test_stop_job_command(self):
        """Ensure that stop_job command works properly."""

        connection = self.connection
        queue = Queue('foo', connection=connection, serializer=JSONSerializer)
        job = queue.enqueue(long_running_job, 3)
        worker = Worker('foo', connection=connection, serializer=JSONSerializer)

        # If job is not executing, an error is raised
        with self.assertRaises(InvalidJobOperation):
            send_stop_job_command(connection, job_id=job.id, serializer=JSONSerializer)

        # An exception is raised if job ID is invalid
        with self.assertRaises(NoSuchJobError):
            send_stop_job_command(connection, job_id='1', serializer=JSONSerializer)

        p = Process(target=start_work_burst, args=('foo', worker.name, get_connection_kwargs(connection)))
        p.start()
        p.join(1)

        time.sleep(0.1)

        send_command(connection, worker.name, 'stop-job', job_id=1)
        time.sleep(0.25)
        # Worker still working due to job_id mismatch
        worker.refresh()
        self.assertEqual(worker.get_state(), WorkerStatus.BUSY)

        send_stop_job_command(connection, job_id=job.id, serializer=JSONSerializer)
        time.sleep(0.25)

        # Job status is set appropriately
        self.assertTrue(job.is_stopped)

        # Worker has stopped working
        worker.refresh()
        self.assertEqual(worker.get_state(), WorkerStatus.IDLE)

    def test_stop_execution_command(self):
        """Ensure that stop-execution targets one specific execution."""
        connection = self.connection
        queue = Queue('foo', connection=connection, serializer=JSONSerializer)
        job = queue.enqueue(long_running_job, 3)
        worker = Worker('foo', connection=connection, serializer=JSONSerializer)

        # An error is raised if the execution doesn't exist
        with self.assertRaises(InvalidJobOperation):
            send_stop_execution_command(connection, job_id=job.id, execution_id='nonexistent')

        p = Process(target=start_work_burst, args=('foo', worker.name, get_connection_kwargs(connection)))
        p.start()
        p.join(1)

        time.sleep(0.1)

        execution = job.get_executions()[0]

        # A non-matching execution id is ignored by the worker
        send_command(connection, worker.name, 'stop-execution', job_id=job.id, execution_id='nonexistent')
        time.sleep(0.1)
        worker.refresh()
        self.assertEqual(worker.get_state(), WorkerStatus.BUSY)

        send_stop_execution_command(connection, job_id=job.id, execution_id=execution.id)
        time.sleep(0.1)

        # Job status is set appropriately
        self.assertTrue(job.is_stopped)

        # Worker has stopped working
        worker.refresh()
        self.assertEqual(worker.get_state(), WorkerStatus.IDLE)

    def test_stopped_job_records_ended_at(self):
        """A job stopped by the user records its end time like any other terminal outcome."""
        connection = self.connection
        queue = Queue('foo', connection=connection, serializer=JSONSerializer)
        job = queue.enqueue(long_running_job, 3)
        worker = Worker('foo', connection=connection, serializer=JSONSerializer)

        p = Process(target=start_work_burst, args=('foo', worker.name, get_connection_kwargs(connection)))
        p.start()
        p.join(1)

        time.sleep(0.1)

        send_stop_job_command(connection, job_id=job.id, serializer=JSONSerializer)
        time.sleep(0.5)

        job.refresh()
        self.assertTrue(job.is_stopped)
        self.assertIsNotNone(job.ended_at)

        # The failure result of a stopped job reports when its execution ended
        self.assertIsNotNone(job.latest_result().execution_ended_at)

        # The worker's working time accounting includes the stopped job
        worker.refresh()
        self.assertGreater(worker.total_working_time, 0)


class TestStopJobCommandJobClass(unittest.TestCase):
    """send_stop_job_command should fetch via a custom job class when given one."""
    def test_stop_job_command_uses_custom_job_class(self):
        fetch_calls = []

        class CustomJob(Job):
            @classmethod
            def fetch(cls, id, connection=None, serializer=None):
                fetch_calls.append((id, connection, serializer))
                job = mock.Mock()
                job.worker_name = 'worker-1'
                return job

        connection = mock.Mock()
        send_stop_job_command(connection, job_id='job-1', serializer=JSONSerializer, job_class=CustomJob)

        self.assertEqual(fetch_calls, [('job-1', connection, JSONSerializer)])
        connection.publish.assert_called_once()
        channel, payload = connection.publish.call_args.args
        self.assertTrue(channel.endswith(':pubsub:worker-1'))
        self.assertEqual(json.loads(payload), {'command': 'stop-job', 'job_id': 'job-1'})
