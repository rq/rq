import tempfile
import time
from datetime import timedelta

from redis import ConnectionPool, Redis

from rq.defaults import DEFAULT_FAILURE_TTL, UNSERIALIZABLE_RETURN_VALUE_PAYLOAD
from rq.executions import prepare_execution
from rq.job import Job, Retry
from rq.queue import Queue
from rq.registry import StartedJobRegistry
from rq.results import Result
from rq.serializers import JSONSerializer, PickleSerializer
from rq.utils import now
from rq.worker import Worker
from tests import RQTestCase

from .fixtures import div_by_zero, say_hello


class TestResult(RQTestCase):
    def test_restore_preserves_serializer(self):
        """Restoring a result retains the serializer used to read its payload."""
        for serializer in ('json', 'rq.serializers.JSONSerializer', JSONSerializer, JSONSerializer(), None):
            with self.subTest(serializer=serializer):
                queue = Queue(connection=self.connection, serializer=serializer)
                job = queue.enqueue(say_hello)
                Result.create(job, Result.Type.SUCCESSFUL, ttl=120, return_value={'message': 'hello 😀'})

                result = job.latest_result()
                self.assertEqual(result.return_value, {'message': 'hello 😀'})
                self.assertIs(result.serializer, job.serializer)

    def test_restored_json_result_can_be_saved_again(self):
        """Saving a restored JSON result keeps its payload readable as JSON."""
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(say_hello)
        value = {'message': 'hello 😀', 'items': [True, 1, None]}
        Result.create(job, Result.Type.SUCCESSFUL, ttl=120, return_value=value)

        result = job.latest_result()
        result.save(ttl=120)

        self.assertEqual(job.latest_result().return_value, value)
        self.assertEqual(len(job.results()), 2)

    def test_restored_pickle_result_can_be_saved_again(self):
        """The default serializer remains compatible with restored results."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        value = {'items': (True, 1, None)}
        Result.create(job, Result.Type.SUCCESSFUL, ttl=120, return_value=value)

        result = job.latest_result()
        result.save(ttl=120)

        self.assertIs(result.serializer, PickleSerializer)
        self.assertEqual(job.latest_result().return_value, value)

    def test_all_uses_job_serializer_by_default(self):
        """Result.all() defaults to the serializer configured on the Job.

        Regression test for https://github.com/rq/rq/issues/2594: the
        classmethod used to resolve serializer=None to the default pickle
        serializer even when the job used JSONSerializer.
        """
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(say_hello, 'Mo')
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value='hello')

        results = Result.all(job)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].return_value, 'hello')
        self.assertIs(results[0].serializer, JSONSerializer)

    def test_fetch_latest_uses_job_serializer_by_default(self):
        """Result.fetch_latest() defaults to the serializer configured on the Job."""
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(say_hello, 'Mo')
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value='hello')

        latest = Result.fetch_latest(job)
        self.assertIsNotNone(latest)
        self.assertEqual(latest.return_value, 'hello')
        self.assertIs(latest.serializer, JSONSerializer)

    def test_save_and_get_result(self):
        """Ensure data is saved properly"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        result = Result.fetch_latest(job)
        self.assertIsNone(result)

        started = now().replace(microsecond=0)
        ended = started + timedelta(seconds=1)
        Result.create(
            job,
            Result.Type.SUCCESSFUL,
            ttl=10,
            return_value=1,
            worker_name='a',
            execution_id='exec-abc',
            execution_started_at=started,
            execution_ended_at=ended,
        )
        result = Result.fetch_latest(job)
        self.assertEqual(result.return_value, 1)
        self.assertEqual(result.worker_name, 'a')
        self.assertEqual(job.latest_result().return_value, 1)
        self.assertEqual(result.execution_id, 'exec-abc')
        self.assertEqual(result.execution_started_at, started)
        self.assertEqual(result.execution_ended_at, ended)

        # Check that ttl is properly set
        key = Result.get_key(job.id)
        ttl = self.connection.pttl(key)
        self.assertTrue(5000 < ttl <= 10000)

        # Check job with None return value
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=None)
        result = Result.fetch_latest(job)
        self.assertIsNone(result.return_value)
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=2)
        result = Result.fetch_latest(job)
        self.assertEqual(result.return_value, 2)

    def test_execution_info_backwards_compatible(self):
        """Results without execution info restore with None fields (old data compat)."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        # Create a result without any execution info (simulates pre-upgrade data).
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1, worker_name='a')
        result = Result.fetch_latest(job)
        self.assertIsNone(result.execution_id)
        self.assertIsNone(result.execution_started_at)
        self.assertIsNone(result.execution_ended_at)

        # Same for failure results.
        Result.create_failure(job, ttl=10, exc_string='boom', worker_name='a')
        result = Result.fetch_latest(job)
        self.assertIsNone(result.execution_id)
        self.assertIsNone(result.execution_started_at)
        self.assertIsNone(result.execution_ended_at)

    def test_create_failure(self):
        """Ensure data is saved properly"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        Result.create_failure(job, ttl=10, exc_string='exception', worker_name='a')
        result = Result.fetch_latest(job)
        self.assertEqual(result.worker_name, 'a')
        self.assertEqual(result.exc_string, 'exception')

        # Check that ttl is properly set
        key = Result.get_key(job.id)
        ttl = self.connection.pttl(key)
        self.assertTrue(5000 < ttl <= 10000)

        # ttl=None falls back to DEFAULT_FAILURE_TTL
        Result.create_failure(job, ttl=None, exc_string='exception')
        self.assertTrue(DEFAULT_FAILURE_TTL - 5 < self.connection.ttl(key) <= DEFAULT_FAILURE_TTL)

        # ttl=-1 persists the stream
        Result.create_failure(job, ttl=-1, exc_string='exception')
        self.assertEqual(self.connection.ttl(key), -1)

        # ttl=0 expires the stream immediately
        Result.create_failure(job, ttl=0, exc_string='exception')
        self.assertEqual(self.connection.exists(key), 0)

    def test_create_retried(self):
        """Ensure retried result preserves returned Retry object"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        retry = Retry(max=1)

        started = now()
        ended = started + timedelta(seconds=1)
        Result.create_retried(
            job,
            ttl=10,
            return_value=retry,
            worker_name='a',
            execution_id='exec-1',
            execution_started_at=started,
            execution_ended_at=ended,
        )
        result = Result.fetch_latest(job)
        self.assertEqual(result.type, Result.Type.RETRIED)
        self.assertEqual(result.worker_name, 'a')
        self.assertEqual(result.execution_id, 'exec-1')
        self.assertIsInstance(result.return_value, Retry)
        self.assertEqual(result.return_value.max, retry.max)
        self.assertEqual(result.return_value.intervals, retry.intervals)

        # ttl=None falls back to DEFAULT_FAILURE_TTL
        Result.create_retried(
            job,
            ttl=None,
            return_value=retry,
            worker_name='a',
            execution_id='exec-1',
            execution_started_at=started,
            execution_ended_at=ended,
        )
        ttl = self.connection.ttl(Result.get_key(job.id))
        self.assertTrue(DEFAULT_FAILURE_TTL - 5 < ttl <= DEFAULT_FAILURE_TTL)

    def test_create_max_retries_exceeded(self):
        """Ensure max retries exceeded result preserves returned Retry object"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        retry = Retry(max=1)

        started = now()
        ended = started + timedelta(seconds=1)
        Result.create_max_retries_exceeded(
            job,
            ttl=10,
            return_value=retry,
            worker_name='a',
            execution_id='exec-2',
            execution_started_at=started,
            execution_ended_at=ended,
        )
        result = Result.fetch_latest(job)
        self.assertEqual(result.type, Result.Type.MAX_RETRIES_EXCEEDED)
        self.assertEqual(result.execution_id, 'exec-2')
        self.assertEqual(result.worker_name, 'a')
        self.assertIsNone(result.exc_string)
        self.assertIsInstance(result.return_value, Retry)
        self.assertEqual(result.return_value.max, retry.max)
        self.assertEqual(result.return_value.intervals, retry.intervals)

        # ttl=None falls back to DEFAULT_FAILURE_TTL
        Result.create_max_retries_exceeded(
            job,
            ttl=None,
            return_value=retry,
            worker_name='a',
            execution_id='exec-2',
            execution_started_at=started,
            execution_ended_at=ended,
        )
        ttl = self.connection.ttl(Result.get_key(job.id))
        self.assertTrue(DEFAULT_FAILURE_TTL - 5 < ttl <= DEFAULT_FAILURE_TTL)

    def test_getting_results(self):
        """Check getting all execution results"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        # latest_result() returns None when there's no result
        self.assertIsNone(job.latest_result())

        result_1 = Result.create_failure(job, ttl=10, exc_string='exception')
        result_2 = Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        result_3 = Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)

        # Result.fetch_latest() returns the latest result
        result = Result.fetch_latest(job)
        self.assertEqual(result, result_3)
        self.assertEqual(job.latest_result(), result_3)

        # Result.all() and job.results() returns all results, newest first
        results = Result.all(job)
        self.assertEqual(results, [result_3, result_2, result_1])
        self.assertEqual(job.results(), [result_3, result_2, result_1])

    def test_count(self):
        """Result.count(job) returns number of results"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        self.assertEqual(Result.count(job), 0)
        Result.create_failure(job, ttl=10, exc_string='exception')
        self.assertEqual(Result.count(job), 1)
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        self.assertEqual(Result.count(job), 2)

    def test_delete_all(self):
        """Result.delete_all(job) deletes all results from Redis"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        Result.create_failure(job, ttl=10, exc_string='exception')
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        Result.delete_all(job)
        self.assertEqual(Result.count(job), 0)

    def test_job_successful_result(self):
        """Test job successful result handling."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        worker = Worker([queue], connection=self.connection)
        worker.register_birth()

        self.assertEqual(worker.failed_job_count, 0)
        self.assertEqual(worker.successful_job_count, 0)
        self.assertEqual(worker.total_working_time, 0)

        # These should only run on workers that supports Redis streams
        registry = StartedJobRegistry(connection=self.connection)
        job.started_at = now()
        job.ended_at = job.started_at + timedelta(seconds=0.75)
        job._result = 'Success'
        execution = prepare_execution(worker, job)
        worker.handle_job_success(job, queue, registry, execution)

        payload = self.connection.hgetall(job.key)
        self.assertNotIn(b'result', payload.keys())
        self.assertEqual(job.result, 'Success')

        # Result carries execution metadata populated by the worker.
        result = job.latest_result()
        self.assertEqual(result.execution_id, execution.id)
        self.assertEqual(result.execution_ended_at, job.ended_at)
        self.assertIsNotNone(result.execution_started_at)

    def test_job_failed_result(self):
        """Test job failure result handling."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        worker = Worker([queue], connection=self.connection)
        worker.register_birth()

        self.assertEqual(worker.failed_job_count, 0)
        self.assertEqual(worker.successful_job_count, 0)
        self.assertEqual(worker.total_working_time, 0)

        registry = StartedJobRegistry(connection=self.connection)
        job.started_at = now()
        job.ended_at = job.started_at + timedelta(seconds=0.75)
        execution = prepare_execution(worker, job)
        worker.handle_job_failure(
            job, exc_string='Error', queue=queue, started_job_registry=registry, execution=execution
        )

        job = Job.fetch(job.id, connection=self.connection)
        payload = self.connection.hgetall(job.key)
        self.assertNotIn(b'exc_info', payload.keys())
        self.assertEqual(job.exc_info, 'Error')

        # Result carries execution metadata populated by the worker.
        result = job.latest_result()
        self.assertEqual(result.execution_id, execution.id)
        self.assertEqual(result.execution_ended_at, job.ended_at)
        self.assertIsNotNone(result.execution_started_at)

        # Without failure_ttl, the job hash and result stream both expire after DEFAULT_FAILURE_TTL.
        job_ttl = self.connection.ttl(job.key)
        result_ttl = self.connection.ttl(Result.get_key(job.id))
        self.assertTrue(DEFAULT_FAILURE_TTL - 5 < job_ttl <= DEFAULT_FAILURE_TTL)
        self.assertTrue(DEFAULT_FAILURE_TTL - 5 < result_ttl <= DEFAULT_FAILURE_TTL)

    def test_job_return_value(self):
        """Test job.return_value"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        # Returns None when there's no result
        self.assertIsNone(job.return_value())

        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        self.assertEqual(job.return_value(), 1)

        # Returns None if latest result is a failure
        Result.create_failure(job, ttl=10, exc_string='exception')
        self.assertIsNone(job.return_value(refresh=True))

    def test_refresh_invalidates_cached_result(self):
        """A job that succeeds after a failure should expose the new result on refresh."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        Result.create_failure(job, ttl=10, exc_string='exception')
        self.assertIsNone(job.return_value())

        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value='hello')
        job.refresh()
        self.assertEqual(job.return_value(), 'hello')

    def test_job_return_value_sync(self):
        """Test job.return_value when queue.is_async=False"""
        queue = Queue(connection=self.connection, is_async=False)
        job = queue.enqueue(say_hello)

        # Returns None when there's no result
        self.assertIsNotNone(job.return_value())

        job = queue.enqueue(div_by_zero)
        self.assertEqual(job.latest_result().type, Result.Type.FAILED)

    def test_job_return_value_result_ttl_infinity(self):
        """Test job.return_value when queue.result_ttl=-1"""
        queue = Queue(connection=self.connection, result_ttl=-1)
        job = queue.enqueue(say_hello)

        # Returns None when there's no result
        self.assertIsNone(job.return_value())

        Result.create(job, Result.Type.SUCCESSFUL, ttl=-1, return_value=1)
        self.assertEqual(job.return_value(), 1)

    def test_job_return_value_result_ttl_zero(self):
        """Test job.return_value when queue.result_ttl=0"""
        queue = Queue(connection=self.connection, result_ttl=0)
        job = queue.enqueue(say_hello)

        # Returns None when there's no result
        self.assertIsNone(job.return_value())

        Result.create(job, Result.Type.SUCCESSFUL, ttl=0, return_value=1)
        self.assertIsNone(job.return_value())

    def test_job_return_value_unserializable(self):
        """Test job.return_value when it is not serializable"""
        queue = Queue(connection=self.connection, result_ttl=0)
        job = queue.enqueue(say_hello)

        # Returns None when there's no result
        self.assertIsNone(job.return_value())

        # tempfile.NamedTemporaryFile() is not picklable
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=tempfile.NamedTemporaryFile())
        self.assertEqual(job.return_value(), UNSERIALIZABLE_RETURN_VALUE_PAYLOAD)
        self.assertEqual(Result.count(job), 1)

        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        self.assertEqual(Result.count(job), 2)

    def test_blocking_results(self):
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        # Should block if there's no result.
        timeout = 1
        self.assertIsNone(Result.fetch_latest(job))
        started_at = time.time()
        self.assertIsNone(Result.fetch_latest(job, timeout=timeout))
        blocked_for = time.time() - started_at
        self.assertGreaterEqual(blocked_for, timeout)

        # Shouldn't block if there's already a result present.
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        timeout = 1
        result_sync = Result.fetch_latest(job)
        started_at = time.time()
        result_blocking = Result.fetch_latest(job, timeout=timeout)
        blocked_for = time.time() - started_at
        self.assertEqual(result_sync.return_value, result_blocking.return_value)
        self.assertGreater(timeout, blocked_for)

        # Should return the latest result if there are multiple.
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=2)
        result_blocking = Result.fetch_latest(job, timeout=1)
        self.assertEqual(result_blocking.return_value, 2)

    def test_blocking_result_with_resp3(self):
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        Result.create(job, Result.Type.SUCCESSFUL, ttl=10, return_value=1)
        kwargs = {**self.connection.connection_pool.connection_kwargs, 'protocol': 3}
        client = Redis(connection_pool=ConnectionPool(**kwargs))
        self.addCleanup(client.connection_pool.disconnect)
        job = Job.fetch(job.id, connection=client)

        self.assertEqual(job.latest_result(timeout=1).return_value, 1)
