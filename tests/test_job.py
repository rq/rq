import asyncio
import gc
import json
import queue
import signal
import threading
import time
import warnings
import zlib
from datetime import datetime, timezone
from pickle import dumps, loads
from unittest import mock
from uuid import uuid4

from rq.defaults import CALLBACK_TIMEOUT, DEFAULT_FAILURE_TTL
from rq.exceptions import DeserializationError, InvalidJobOperation, NoSuchJobError
from rq.executions import Execution
from rq.job import Callback, Job, JobStatus, cancel_job, get_current_job
from rq.queue import Queue
from rq.registry import (
    CanceledJobRegistry,
    DeferredJobRegistry,
    FailedJobRegistry,
    FinishedJobRegistry,
    ScheduledJobRegistry,
    StartedJobRegistry,
)
from rq.results import Result
from rq.serializers import JSONSerializer
from rq.timeouts import JobTimeoutException, TimerDeathPenalty, UnixSignalDeathPenalty
from rq.utils import as_text, now, utcformat
from rq.worker import Worker
from tests import RQTestCase, fixtures


def close_test_loop(loop):
    """Clean up resources even when testing an implementation that leaks its loop."""
    if not loop.is_closed():
        tasks = asyncio.all_tasks(loop)
        for task in tasks:
            task.cancel()
        if tasks:
            loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()


class TestJob(RQTestCase):
    def test_unicode(self):
        """Unicode in job description [issue405]"""
        job = Job.create(
            'myfunc',
            args=[12, '☃'],
            kwargs=dict(snowman='☃', null=None),
            connection=self.connection,
        )
        self.assertEqual(
            job.description,
            "myfunc(12, '☃', null=None, snowman='☃')",
        )

    def test_create_empty_job(self):
        """Creation of new empty jobs."""
        job = Job(uuid4().hex, connection=self.connection)
        job.description = 'test job'

        # Jobs have a random UUID and a creation date
        self.assertIsNotNone(job.id)
        self.assertIsNotNone(job.created_at)
        self.assertEqual(str(job), f'<Job {job.id}: test job>')

        # ...and nothing else
        self.assertEqual(job.origin, '')
        self.assertIsNone(job.enqueued_at)
        self.assertIsNone(job.started_at)
        self.assertIsNone(job.ended_at)
        self.assertIsNone(job.result)
        self.assertIsNone(job._exc_info)

        with self.assertRaises(DeserializationError):
            job.func
        with self.assertRaises(DeserializationError):
            job.instance
        with self.assertRaises(DeserializationError):
            job.args
        with self.assertRaises(DeserializationError):
            job.kwargs

    def test_deserialization_error_message(self):
        """DeserializationError shows the serializer's original error."""
        job = Job.create(fixtures.say_hello, serializer=JSONSerializer, connection=self.connection)
        job.data = b'invalid'

        with self.assertRaises(DeserializationError) as context:
            job.func_name
        self.assertEqual(str(context.exception), 'JSONDecodeError: Expecting value: line 1 column 1 (char 0)')
        self.assertIsInstance(context.exception.__cause__, json.JSONDecodeError)

    def test_create_param_errors(self):
        """Creation of jobs may result in errors"""
        self.assertRaises(TypeError, Job.create, fixtures.say_hello, args='string')
        self.assertRaises(TypeError, Job.create, fixtures.say_hello, kwargs='string')
        self.assertRaises(TypeError, Job.create, func=42)

    def test_create_typical_job(self):
        """Creation of jobs for function calls."""
        job = Job.create(func=fixtures.some_calculation, args=(3, 4), kwargs=dict(z=2), connection=self.connection)

        # Jobs have a random UUID
        self.assertIsNotNone(job.id)
        self.assertIsNotNone(job.created_at)
        self.assertIsNotNone(job.description)
        self.assertIsNone(job.instance)

        # Job data is set...
        self.assertEqual(job.func, fixtures.some_calculation)
        self.assertEqual(job.args, (3, 4))
        self.assertEqual(job.kwargs, {'z': 2})

        # ...but metadata is not
        self.assertEqual(job.origin, '')
        self.assertIsNone(job.enqueued_at)
        self.assertIsNone(job.result)

    def test_create_instance_method_job(self):
        """Creation of jobs for instance methods."""
        n = fixtures.Number(2)
        job = Job.create(func=n.div, args=(4,), connection=self.connection)

        # Job data is set
        self.assertEqual(job.func, n.div)
        self.assertEqual(job.instance, n)
        self.assertEqual(job.args, (4,))

    def test_create_job_with_serializer(self):
        """Creation of jobs with serializer for instance methods."""
        # Test using json serializer
        n = fixtures.Number(2)
        job = Job.create(func=n.div, args=(4,), serializer=json, connection=self.connection)

        self.assertIsNotNone(job.serializer)
        self.assertEqual(job.func, n.div)
        self.assertEqual(job.instance, n)
        self.assertEqual(job.args, (4,))

    def test_create_job_from_string_function(self):
        """Creation of jobs using string specifier."""
        job = Job.create(func='tests.fixtures.say_hello', args=('World',), connection=self.connection)

        # Job data is set
        self.assertEqual(job.func, fixtures.say_hello)
        self.assertIsNone(job.instance)
        self.assertEqual(job.args, ('World',))

    def test_create_job_from_callable_class(self):
        """Creation of jobs using a callable class specifier."""
        kallable = fixtures.CallableObject()
        job = Job.create(func=kallable, connection=self.connection)

        self.assertEqual(job.func, kallable.__call__)
        self.assertEqual(job.instance, kallable)

    def test_job_properties_set_data_property(self):
        """Data property gets derived from the job tuple."""
        job = Job(id=uuid4().hex, connection=self.connection)
        job.func_name = 'foo'
        fname, instance, args, kwargs = loads(job.data)

        self.assertEqual(fname, job.func_name)
        self.assertEqual(instance, None)
        self.assertEqual(args, ())
        self.assertEqual(kwargs, {})

    def test_data_property_sets_job_properties(self):
        """Job tuple gets derived lazily from data property."""
        job = Job(id=uuid4().hex, connection=self.connection)
        job.data = dumps(('foo', None, (1, 2, 3), {'bar': 'qux'}))

        self.assertEqual(job.func_name, 'foo')
        self.assertEqual(job.instance, None)
        self.assertEqual(job.args, (1, 2, 3))
        self.assertEqual(job.kwargs, {'bar': 'qux'})

    def test_save(self):  # noqa
        """Storing jobs."""
        job = Job.create(func=fixtures.some_calculation, args=(3, 4), kwargs=dict(z=2), connection=self.connection)

        # Saving creates a Redis hash
        self.assertEqual(self.connection.exists(job.key), False)
        job.save()
        self.assertEqual(self.connection.type(job.key), b'hash')

        # Saving writes pickled job data
        unpickled_data = loads(zlib.decompress(self.connection.hget(job.key, 'data')))
        self.assertEqual(unpickled_data[0], 'tests.fixtures.some_calculation')

    def test_fetch(self):
        """Fetching jobs."""
        # Prepare test
        self.connection.hset(
            'rq:job:some_id', 'data', "(S'tests.fixtures.some_calculation'\nN(I3\nI4\nt(dp1\nS'z'\nI2\nstp2\n."
        )
        self.connection.hset('rq:job:some_id', 'created_at', '2012-02-07T22:13:24.123456Z')

        # Fetch returns a job
        job = Job.fetch('some_id', connection=self.connection)
        self.assertEqual(job.id, 'some_id')
        self.assertEqual(job.func_name, 'tests.fixtures.some_calculation')
        self.assertIsNone(job.instance)
        self.assertEqual(job.args, (3, 4))
        self.assertEqual(job.kwargs, dict(z=2))
        self.assertEqual(job.created_at, datetime(2012, 2, 7, 22, 13, 24, 123456, tzinfo=timezone.utc))

        # Job.fetch also works with execution IDs
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        worker = Worker([queue], connection=self.connection)
        worker.prepare_execution(job=job)
        worker.prepare_job_execution(job=job)
        execution = worker.execution
        self.assertEqual(Job.fetch(execution.composite_key, self.connection), job)  # type: ignore
        self.assertEqual(Job.fetch(job.id, self.connection), job)

    def test_fetch_many(self):
        """Fetching many jobs at once."""
        data = {
            'func': fixtures.some_calculation,
            'args': (3, 4),
            'kwargs': dict(z=2),
            'connection': self.connection,
        }
        job = Job.create(**data)
        job.save()

        job2 = Job.create(**data)
        job2.save()

        jobs = Job.fetch_many([job.id, job2.id, 'invalid_id'], self.connection)
        self.assertEqual(jobs, [job, job2, None])

        # Job.fetch_many also works with execution IDs
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        worker = Worker([queue], connection=self.connection)
        worker.prepare_execution(job=job)
        worker.prepare_job_execution(job=job)
        execution = worker.execution
        self.assertEqual(Job.fetch_many([execution.composite_key], self.connection), [job])  # type: ignore
        self.assertEqual(Job.fetch_many([job.id], self.connection), [job])

    def test_persistence_of_empty_jobs(self):  # noqa
        """Storing empty jobs."""
        job = Job(id='foo', connection=self.connection)
        with self.assertRaises(ValueError):
            job.save()

    def test_persistence_of_typical_jobs(self):
        """Storing typical jobs."""
        job = Job.create(func=fixtures.some_calculation, args=(3, 4), kwargs=dict(z=2), connection=self.connection)
        job.save()

        stored_date = self.connection.hget(job.key, 'created_at').decode('utf-8')
        self.assertEqual(stored_date, utcformat(job.created_at))

        # ... and no other keys are stored
        self.assertEqual(
            {
                b'created_at',
                b'data',
                b'description',
                b'ended_at',
                b'last_heartbeat',
                b'started_at',
                b'worker_name',
                b'success_callback_name',
                b'failure_callback_name',
                b'stopped_callback_name',
                b'group_id',
                b'status',
            },
            set(self.connection.hkeys(job.key)),
        )

        self.assertEqual(job.last_heartbeat, None)
        self.assertEqual(job.last_heartbeat, None)

        ts = now()
        job.heartbeat(ts, 0)
        self.assertEqual(job.last_heartbeat, ts)

    def test_persistence_of_parent_job(self):
        """Storing jobs with parent job, either instance or key."""
        parent_job = Job.create(func=fixtures.some_calculation, connection=self.connection)
        parent_job.save()
        job = Job.create(func=fixtures.some_calculation, depends_on=parent_job, connection=self.connection)
        job.save()
        stored_job = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(stored_job._dependency_id, parent_job.id)
        self.assertEqual(stored_job._dependency_ids, [parent_job.id])
        self.assertEqual(stored_job.dependency.id, parent_job.id)
        self.assertEqual(stored_job.dependency, parent_job)

        job = Job.create(func=fixtures.some_calculation, depends_on=parent_job.id, connection=self.connection)
        job.save()
        stored_job = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(stored_job._dependency_id, parent_job.id)
        self.assertEqual(stored_job._dependency_ids, [parent_job.id])
        self.assertEqual(stored_job.dependency.id, parent_job.id)
        self.assertEqual(stored_job.dependency, parent_job)

        # Invalid dependency types should raise ValueError
        with self.assertRaises(ValueError):
            Job.create(
                func=fixtures.some_calculation,
                depends_on=[{'id': 'not-a-job'}, parent_job.id],
                connection=self.connection,
            )

        with self.assertRaises(ValueError):
            Job.create(func=fixtures.some_calculation, depends_on=[parent_job, 12345], connection=self.connection)

    def test_persistence_of_callbacks(self):
        """Storing jobs with success and/or failure callbacks."""
        job = Job.create(
            func=fixtures.some_calculation,
            on_success=Callback(fixtures.say_hello, timeout=10),
            on_failure=fixtures.say_pid,
            on_stopped=fixtures.say_hello,
            connection=self.connection,
        )  # deprecated callable
        job.save()
        stored_job = Job.fetch(job.id, connection=self.connection)

        self.assertEqual(fixtures.say_hello, stored_job.success_callback)
        self.assertEqual(10, stored_job.success_callback_timeout)
        self.assertEqual(fixtures.say_pid, stored_job.failure_callback)
        self.assertEqual(fixtures.say_hello, stored_job.stopped_callback)
        self.assertEqual(CALLBACK_TIMEOUT, stored_job.failure_callback_timeout)
        self.assertEqual(CALLBACK_TIMEOUT, stored_job.stopped_callback_timeout)

        # None(s)
        job = Job.create(func=fixtures.some_calculation, on_failure=None, connection=self.connection)
        job.save()
        stored_job = Job.fetch(job.id, connection=self.connection)
        self.assertIsNone(stored_job.success_callback)
        self.assertEqual(CALLBACK_TIMEOUT, job.success_callback_timeout)  # timeout should be never none
        self.assertEqual(CALLBACK_TIMEOUT, stored_job.success_callback_timeout)
        self.assertIsNone(stored_job.failure_callback)
        self.assertEqual(CALLBACK_TIMEOUT, job.failure_callback_timeout)  # timeout should be never none
        self.assertEqual(CALLBACK_TIMEOUT, stored_job.failure_callback_timeout)
        self.assertEqual(CALLBACK_TIMEOUT, job.stopped_callback_timeout)  # timeout should be never none
        self.assertIsNone(stored_job.stopped_callback)

    def test_store_then_fetch(self):
        """Store, then fetch."""
        job = Job.create(
            func=fixtures.some_calculation, timeout=3600, args=(3, 4), kwargs=dict(z=2), connection=self.connection
        )
        job.save()

        job2 = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.func, job2.func)
        self.assertEqual(job.args, job2.args)
        self.assertEqual(job.kwargs, job2.kwargs)
        self.assertEqual(job.timeout, job2.timeout)

        # Mathematical equation
        self.assertEqual(job, job2)

    def test_fetching_can_fail(self):
        """Fetching fails for non-existing jobs."""
        with self.assertRaises(NoSuchJobError):
            Job.fetch('b4a44d44-da16-4620-90a6-798e8cd72ca0', connection=self.connection)

    def test_fetching_unreadable_data(self):
        """Fetching succeeds on unreadable data, but lazy props fail."""
        # Set up
        job = Job.create(func=fixtures.some_calculation, args=(3, 4), kwargs=dict(z=2), connection=self.connection)
        job.save()

        # Just replace the data hkey with some random noise
        self.connection.hset(job.key, 'data', 'this is no pickle string')
        job.refresh()

        for attr in ('func_name', 'instance', 'args', 'kwargs'):
            with self.assertRaises(Exception):
                getattr(job, attr)

    def test_job_is_unimportable(self):
        """Jobs that cannot be imported throw exception on access."""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()

        # Now slightly modify the job to make it unimportable (this is
        # equivalent to a worker not having the most up-to-date source code
        # and unable to import the function)
        job_data = job.data
        unimportable_data = job_data.replace(b'say_hello', b'nay_hello')

        self.connection.hset(job.key, 'data', zlib.compress(unimportable_data))

        job.refresh()
        with self.assertRaises(ValueError):
            job.func  # accessing the func property should fail

    def test_compressed_exc_info_handling(self):
        """Jobs handle both compressed and uncompressed exc_info"""
        exception_string = 'Some exception'

        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job._exc_info = exception_string
        job.save()

        # exc_info is stored in compressed format
        exc_info = self.connection.hget(job.key, 'exc_info')
        self.assertEqual(as_text(zlib.decompress(exc_info)), exception_string)

        job.refresh()
        self.assertEqual(job.exc_info, exception_string)

        # Uncompressed exc_info is also handled
        self.connection.hset(job.key, 'exc_info', exception_string)

        job.refresh()
        self.assertEqual(job.exc_info, exception_string)

    def test_compressed_job_data_handling(self):
        """Jobs handle both compressed and uncompressed data"""

        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()

        # Job data is stored in compressed format
        job_data = job.data
        self.assertEqual(zlib.compress(job_data), self.connection.hget(job.key, 'data'))

        self.connection.hset(job.key, 'data', job_data)
        job.refresh()
        self.assertEqual(job.data, job_data)

    def test_custom_meta_is_persisted(self):
        """Additional meta data on jobs are stored persisted correctly."""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.meta['foo'] = 'bar'
        job.save()

        raw_data = self.connection.hget(job.key, 'meta')
        self.assertEqual(loads(raw_data)['foo'], 'bar')

        job2 = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job2.meta['foo'], 'bar')

    def test_get_meta(self):
        """Test get_meta() function"""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.meta['foo'] = 'bar'
        job.save()
        self.assertEqual(job.get_meta()['foo'], 'bar')

        # manually write different data in meta
        self.connection.hset(job.key, 'meta', dumps({'fee': 'boo'}))

        # check if refresh=False keeps old data
        self.assertEqual(job.get_meta(False)['foo'], 'bar')

        # check if meta is updated
        self.assertEqual(job.get_meta()['fee'], 'boo')

    def test_custom_meta_is_rewriten_by_save_meta(self):
        """New meta data can be stored by save_meta."""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()
        serialized = job.to_dict()

        job.meta['foo'] = 'bar'
        job.save_meta()

        raw_meta = self.connection.hget(job.key, 'meta')
        self.assertEqual(loads(raw_meta)['foo'], 'bar')

        job2 = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job2.meta['foo'], 'bar')

        # nothing else was changed
        serialized2 = job2.to_dict()
        serialized2.pop('meta')
        self.assertDictEqual(serialized, serialized2)

    def test_unreadable_meta(self):
        """Meta this process could not deserialize is written back by save() and save_meta() until it is changed."""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()
        # Pickled meta naming a module this process cannot import (e.g. a type only the enqueuing app has)
        unreadable_meta = b'cnot_an_importable_module\nOwner\n.'
        self.connection.hset(job.key, 'meta', unreadable_meta)
        job.refresh()
        self.assertEqual(job.meta, {'unserialized': unreadable_meta})

        job.save()
        self.assertEqual(self.connection.hget(job.key, 'meta'), unreadable_meta)

        job.save_meta()
        self.assertEqual(self.connection.hget(job.key, 'meta'), unreadable_meta)

        # Changed meta is saved as usual
        job.meta['foo'] = 'bar'
        job.save_meta()
        self.assertEqual(loads(self.connection.hget(job.key, 'meta')), {'unserialized': unreadable_meta, 'foo': 'bar'})

        job.meta = {'foo': 'baz'}
        job.save()
        self.assertEqual(loads(self.connection.hget(job.key, 'meta')), {'foo': 'baz'})

    def test_unpickleable_result(self):
        """Unpickleable job result doesn't crash job.save() and job.refresh()"""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job._result = queue.Queue()
        job.save()

        self.assertEqual(self.connection.hget(job.key, 'result').decode('utf-8'), 'Unserializable return value')

        job = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.result, 'Unserializable return value')

    def test_result_ttl_is_persisted(self):
        """Ensure that job's result_ttl is set properly"""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), result_ttl=10, connection=self.connection)
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.result_ttl, 10)

        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.result_ttl, None)

    def test_failure_ttl_is_persisted(self):
        """Ensure job.failure_ttl is set and restored properly"""
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), failure_ttl=15, connection=self.connection)
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.failure_ttl, 15)

        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.failure_ttl, None)

    def test_description_is_persisted(self):
        """Ensure that job's custom description is set properly"""
        job = Job.create(
            func=fixtures.say_hello, args=('Lionel',), description='Say hello!', connection=self.connection
        )
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.description, 'Say hello!')

        # Ensure job description is constructed from function call string
        job = Job.create(func=fixtures.say_hello, args=('Lionel',), connection=self.connection)
        job.save()
        Job.fetch(job.id, connection=self.connection)
        self.assertEqual(job.description, "tests.fixtures.say_hello('Lionel')")

    def test_prepare_for_execution(self):
        """job.prepare_for_execution works properly"""
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job.save()
        with self.connection.pipeline() as pipeline:
            job.prepare_for_execution('worker_name', pipeline)
            pipeline.execute()
        job.refresh()
        self.assertEqual(job.worker_name, 'worker_name')
        self.assertEqual(job.get_status(), JobStatus.STARTED)
        self.assertIsNotNone(job.last_heartbeat)
        self.assertIsNotNone(job.started_at)

    def test_job_status_always_exists(self):
        """Job status is always guaranteed to exist, defaulting to CREATED."""
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        self.assertEqual(job.get_status(refresh=False), JobStatus.CREATED)
        job.save()
        self.assertEqual(job.get_status(refresh=True), JobStatus.CREATED)

    def test_get_status_fails_when_job_deleted_from_redis(self):
        """get_status() raises InvalidJobOperation when job hash is deleted from Redis."""
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job.save()
        # Delete the job hash from Redis
        self.connection.delete(job.key)
        # Now get_status with refresh should raise an exception
        self.assertRaises(InvalidJobOperation, job.get_status, refresh=True)

    def test_job_access_outside_job_fails(self):
        """The current job is accessible only within a job context."""
        self.assertIsNone(get_current_job())

    def test_job_access_within_job_function(self):
        """The current job is accessible within the job function."""
        q = Queue(connection=self.connection)
        job = q.enqueue(fixtures.access_self)
        w = Worker([q])
        w.work(burst=True)
        # access_self calls get_current_job() and executes successfully
        self.assertEqual(job.get_status(), JobStatus.FINISHED)

    def test_job_access_within_synchronous_job_function(self):
        queue = Queue(is_async=False, connection=self.connection)
        queue.enqueue(fixtures.access_self)

    def test_job_async_status_finished(self):
        queue = Queue(is_async=False, connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        self.assertEqual(job.result, 'Hi there, Stranger!')
        self.assertEqual(job.get_status(), JobStatus.FINISHED)

    def test_enqueue_job_async_status_finished(self):
        queue = Queue(is_async=False, connection=self.connection)
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job = queue.enqueue_job(job)
        self.assertEqual(job.result, 'Hi there, Stranger!')
        self.assertEqual(job.get_status(), JobStatus.FINISHED)

    def test_get_result_ttl(self):
        """Getting job result TTL."""
        job_result_ttl = 1
        default_ttl = 2
        job = Job.create(func=fixtures.say_hello, result_ttl=job_result_ttl, connection=self.connection)
        job.save()
        self.assertEqual(job.get_result_ttl(default_ttl=default_ttl), job_result_ttl)
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job.save()
        self.assertEqual(job.get_result_ttl(default_ttl=default_ttl), default_ttl)

    def test_get_failure_ttl(self):
        """Getting job failure TTL."""
        job = Job.create(func=fixtures.say_hello, failure_ttl=1, connection=self.connection)
        job.save()
        self.assertEqual(job.get_failure_ttl(), 1)
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job.save()
        self.assertEqual(job.get_failure_ttl(), DEFAULT_FAILURE_TTL)

    def test_get_job_ttl(self):
        """Getting job TTL."""
        ttl = 1
        job = Job.create(func=fixtures.say_hello, ttl=ttl, connection=self.connection)
        job.save()
        self.assertEqual(job.get_ttl(), ttl)
        job = Job.create(func=fixtures.say_hello, connection=self.connection)
        job.save()
        self.assertEqual(job.get_ttl(), None)

    def test_ttl_via_enqueue(self):
        ttl = 1
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello, ttl=ttl)
        self.assertEqual(job.get_ttl(), ttl)

    def test_cleanup(self):
        """Test that jobs and results are expired properly."""
        job = Job.create(func=fixtures.say_hello, connection=self.connection, status=JobStatus.QUEUED)
        job.save()

        # Jobs with negative TTLs don't expire
        job.cleanup(ttl=-1)
        self.assertEqual(self.connection.ttl(job.key), -1)

        # Jobs with positive TTLs are eventually deleted
        job.cleanup(ttl=100)
        self.assertEqual(self.connection.ttl(job.key), 100)

        # Jobs with 0 TTL are immediately deleted
        job.cleanup(ttl=0)
        self.assertRaises(NoSuchJobError, Job.fetch, job.id, self.connection)

    def test_job_get_position(self):
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        job2 = queue.enqueue(fixtures.say_hello)
        job3 = Job(uuid4().hex, connection=self.connection)

        self.assertEqual(0, job.get_position())
        self.assertEqual(1, job2.get_position())
        self.assertEqual(None, job3.get_position())

    def test_job_delete_removes_itself_from_registries(self):
        """job.delete() should remove itself from job registries"""
        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.FAILED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()
        registry = FailedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        registry.add(job, 500)

        job.delete()
        self.assertNotIn(job, registry)

        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.STOPPED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()
        registry = FailedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        registry.add(job, 500)

        job.delete()
        self.assertNotIn(job, registry)

        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.FINISHED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()

        registry = FinishedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        registry.add(job, 500)

        job.delete()
        self.assertNotIn(job, registry)

        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.STARTED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()

        registry = StartedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        with self.connection.pipeline() as pipe:
            # this will also add the execution to the registry
            Execution.create(job, ttl=500, pipeline=pipe)
            pipe.execute()

        job.delete()
        self.assertNotIn(job, registry)

        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.DEFERRED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()

        registry = DeferredJobRegistry(connection=self.connection, serializer=JSONSerializer)
        registry.add(job, 500)

        job.delete()
        self.assertNotIn(job, registry)

        job = Job.create(
            func=fixtures.say_hello,
            status=JobStatus.SCHEDULED,
            connection=self.connection,
            origin='default',
            serializer=JSONSerializer,
        )
        job.save()

        registry = ScheduledJobRegistry(connection=self.connection, serializer=JSONSerializer)
        registry.add(job, 500)

        job.delete()
        self.assertNotIn(job, registry)

    def test_job_delete_removes_results(self):
        """Deleting a job also removes its stored execution results."""
        job = Job.create(fixtures.say_hello, connection=self.connection, status=JobStatus.FINISHED)
        job.save()
        Result.create_failure(job, ttl=-1, exc_string='failed attempt')
        Result.create(job, Result.Type.SUCCESSFUL, ttl=-1, return_value='Hello')
        other_job = Job.create(fixtures.say_hello, connection=self.connection, status=JobStatus.FINISHED)
        other_job.save()
        Result.create(other_job, Result.Type.SUCCESSFUL, ttl=-1, return_value='Other result')

        self.assertEqual(Result.count(job), 2)
        job.delete()

        self.assertFalse(self.connection.exists(job.key))
        self.assertFalse(self.connection.exists(Result.get_key(job.id)))
        self.assertEqual(job.results(), [])
        self.assertEqual(other_job.return_value(), 'Other result')

    def test_job_delete_results_with_pipeline(self):
        """Result deletion waits for the caller's pipeline to execute."""
        job = Job.create(fixtures.say_hello, connection=self.connection, status=JobStatus.FINISHED)
        job.save()
        Result.create(job, Result.Type.SUCCESSFUL, ttl=500, return_value='Hello')

        with self.connection.pipeline() as pipeline:
            job.delete(pipeline=pipeline)
            self.assertTrue(self.connection.exists(job.key))
            self.assertEqual(job.return_value(), 'Hello')
            pipeline.execute()

        self.assertFalse(self.connection.exists(job.key))
        self.assertFalse(self.connection.exists(Result.get_key(job.id)))

    def test_job_delete_execution_registry(self):
        """job.delete() also deletes ExecutionRegistry and all job executions"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        worker = Worker([queue], connection=self.connection)

        execution = worker.prepare_execution(job=job)

        self.assertTrue(self.connection.exists(job.execution_registry.key))
        self.assertTrue(self.connection.exists(execution.key))
        job.delete()
        self.assertFalse(self.connection.exists(job.execution_registry.key))
        self.assertFalse(self.connection.exists(execution.key))

    def test_create_job_with_id(self):
        """test creating jobs with a custom ID"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello, job_id='1234')
        self.assertEqual(job.id, '1234')
        job.perform()

        self.assertRaises(TypeError, queue.enqueue, fixtures.say_hello, job_id=1234)

    def test_create_job_with_invalid_id(self):
        """test creating jobs with invalid custom IDs"""
        queue = Queue(connection=self.connection)

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='1234:4321')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='bad id')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='bad\\id')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='bad"id')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id="bad'id")

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='bad;id')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='bad\nid')

        with self.assertRaises(ValueError):
            queue.enqueue(fixtures.say_hello, job_id='')

    def test_create_job_with_async(self):
        """test creating jobs with async function"""
        queue = Queue(connection=self.connection)

        async_job = queue.enqueue(fixtures.say_hello_async, job_id='async_job')
        sync_job = queue.enqueue(fixtures.say_hello, job_id='sync_job')

        self.assertEqual(async_job.id, 'async_job')
        self.assertEqual(sync_job.id, 'sync_job')

        async_task_result = async_job.perform()
        sync_task_result = sync_job.perform()

        self.assertEqual(sync_task_result, async_task_result)

    def test_coroutine_job_closes_event_loop(self):
        """Successful coroutine jobs close their event loop and restore job context."""
        state = {}
        job = Job.create(fixtures.record_job_loop, args=(state,), connection=self.connection)
        try:
            self.assertEqual(job.perform(), 42)
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            close_test_loop(state['loop'])

    def test_coroutine_job_closes_event_loop_on_failure(self):
        """Failing coroutine jobs close their event loop and propagate the exception."""
        state = {}
        error = ValueError('job failed')
        job = Job.create(fixtures.record_job_loop, args=(state, error), connection=self.connection)
        try:
            with self.assertRaises(ValueError) as raised:
                job.perform()
            self.assertIs(raised.exception, error)
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            close_test_loop(state['loop'])

    def test_coroutine_job_closes_event_loop_on_cancellation(self):
        """Cancelled coroutine jobs close their event loop and propagate cancellation."""
        state = {}
        job = Job.create(fixtures.record_job_loop, args=(state, asyncio.CancelledError()), connection=self.connection)
        try:
            with self.assertRaises(asyncio.CancelledError):
                job.perform()
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            close_test_loop(state['loop'])

    def test_coroutine_job_finalizes_async_resources(self):
        """Coroutine jobs finalize pending tasks and asynchronous generators."""
        state = {}
        job = Job.create(fixtures.leave_async_resources, args=(state,), connection=self.connection)
        try:
            self.assertEqual(job.perform(), 42)
            self.assertIs(state.get('task_closed'), True)
            self.assertIs(state.get('generator_closed'), True)
            self.assertTrue(state['task'].done())
        finally:
            close_test_loop(state['loop'])

    def test_coroutine_job_runs_inside_running_event_loop(self):
        """Coroutine jobs execute cleanly when called from an already running event loop [issue1697]."""
        state = {}
        job = Job.create(fixtures.record_job_loop, args=(state,), connection=self.connection)

        async def run():
            outer_loop = asyncio.get_running_loop()
            result = job.perform()
            self.assertIsNot(state['loop'], outer_loop)
            self.assertTrue(outer_loop.is_running())
            return result

        try:
            self.assertEqual(asyncio.run(run()), 42)
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            if 'loop' in state:
                close_test_loop(state['loop'])

    def test_coroutine_job_propagates_exception_inside_running_event_loop(self):
        """Failing coroutine jobs propagate exceptions and close their loop inside a running event loop."""
        state = {}
        error = ValueError('job failed')
        job = Job.create(fixtures.record_job_loop, args=(state, error), connection=self.connection)

        async def run():
            return job.perform()

        try:
            with self.assertRaises(ValueError) as raised:
                asyncio.run(run())
            self.assertIs(raised.exception, error)
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            if 'loop' in state:
                close_test_loop(state['loop'])

    def test_coroutine_job_propagates_cancellation_inside_running_event_loop(self):
        """Cancelled coroutine jobs propagate CancelledError inside a running event loop."""
        state = {}
        job = Job.create(fixtures.record_job_loop, args=(state, asyncio.CancelledError()), connection=self.connection)

        async def run():
            return job.perform()

        try:
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(run())
            self.assertIs(state['job'], job)
            self.assertIsNone(get_current_job())
            self.assertTrue(state['loop'].is_closed())
        finally:
            if 'loop' in state:
                close_test_loop(state['loop'])

    def test_coroutine_job_enqueue_sync_queue_inside_running_event_loop(self):
        """Synchronous queues (is_async=False) can run async jobs from an async context [issue1697]."""
        q = Queue(is_async=False, connection=self.connection)

        async def run():
            return q.enqueue(fixtures.say_hello_async, name='Async')

        job = asyncio.run(run())
        self.assertEqual(job.return_value(), 'Hi there, Async!')

    def test_coroutine_job_closes_coroutine_on_thread_start_failure(self):
        """If starting the worker thread fails, the created coroutine is closed without RuntimeWarning."""
        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with mock.patch('rq.job.threading.Thread.start', side_effect=RuntimeError('cannot start thread')):
                job.perform()

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            with self.assertRaisesRegex(RuntimeError, 'cannot start thread'):
                asyncio.run(run())
            gc.collect()

        unawaited = [
            w for w in caught if issubclass(w.category, RuntimeWarning) and 'was never awaited' in str(w.message)
        ]
        self.assertEqual(unawaited, [])

    def test_coroutine_job_closes_coroutine_on_asyncio_run_failure(self):
        """If asyncio.run fails before awaiting the coroutine, both coroutines are closed cleanly."""
        job = Job.create(fixtures.say_hello_async, connection=self.connection)
        real_asyncio_run = asyncio.run

        async def run():
            with mock.patch('rq.job.asyncio.run', side_effect=OSError('too many open files')):
                job.perform()

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            with self.assertRaisesRegex(OSError, 'too many open files'):
                real_asyncio_run(run())
            gc.collect()

        unawaited = [
            w for w in caught if issubclass(w.category, RuntimeWarning) and 'was never awaited' in str(w.message)
        ]
        self.assertEqual(unawaited, [])

    def test_coroutine_job_cancels_worker_task_on_interrupt_inside_running_event_loop(self):
        """Interrupting an in-flight coroutine inside a running loop cancels and waits for the worker thread."""
        started = threading.Event()
        cancelled = threading.Event()
        worker_loop: list[asyncio.AbstractEventLoop] = []

        async def slow_coro():
            worker_loop.append(asyncio.get_running_loop())
            started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancelled.set()
                raise

        job = Job.create(fixtures.say_hello_async, connection=self.connection)
        caller_thread = threading.current_thread()
        original_wait = threading.Event.wait
        interrupted = False

        def interrupting_wait(event_self, timeout=None):
            nonlocal interrupted
            if not interrupted and threading.current_thread() is caller_thread and timeout is not None:
                interrupted = True
                self.assertTrue(original_wait(started, timeout=5))
                raise KeyboardInterrupt('interrupted')
            return original_wait(event_self, timeout=timeout)

        async def run():
            with (
                mock.patch('tests.fixtures.say_hello_async', slow_coro),
                mock.patch('rq.job.threading.Event.wait', interrupting_wait),
            ):
                job.perform()

        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(run())

        self.assertTrue(cancelled.is_set())
        self.assertTrue(worker_loop[0].is_closed())

    def test_coroutine_job_respects_timer_death_penalty_inside_running_event_loop(self):
        """TimerDeathPenalty cancels an in-flight coroutine promptly instead of waiting for completion."""
        cancelled = threading.Event()
        side_effect = threading.Event()
        worker_loop: list[asyncio.AbstractEventLoop] = []

        class _LocalJobTimeout(JobTimeoutException):
            pass

        async def slow_coro():
            worker_loop.append(asyncio.get_running_loop())
            try:
                for _ in range(100):
                    await asyncio.sleep(0.05)
                side_effect.set()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with mock.patch('tests.fixtures.say_hello_async', slow_coro):
                with TimerDeathPenalty(0.2, exception=_LocalJobTimeout):
                    job.perform()

        start = time.monotonic()
        with self.assertRaises(_LocalJobTimeout):
            asyncio.run(run())
        elapsed = time.monotonic() - start

        self.assertLess(elapsed, 4.0)
        self.assertTrue(cancelled.is_set())
        self.assertFalse(side_effect.is_set())
        self.assertTrue(worker_loop[0].is_closed())

    def test_coroutine_job_respects_unix_signal_death_penalty_inside_running_event_loop(self):
        """UnixSignalDeathPenalty interrupts the wait safely and cancels the coroutine worker."""
        if not hasattr(signal, 'SIGALRM'):
            self.skipTest('SIGALRM is not available on this platform')

        cancelled = threading.Event()
        worker_loop: list[asyncio.AbstractEventLoop] = []

        async def slow_coro():
            worker_loop.append(asyncio.get_running_loop())
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled.set()
                raise

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with mock.patch('tests.fixtures.say_hello_async', slow_coro):
                with UnixSignalDeathPenalty(1, exception=JobTimeoutException):
                    job.perform()

        with self.assertRaises(JobTimeoutException):
            asyncio.run(run())

        self.assertTrue(cancelled.is_set())
        self.assertTrue(worker_loop[0].is_closed())

    def test_coroutine_job_handles_cancel_before_runner_starts(self):
        """If interrupted before target starts the runner, target exits cleanly and closes the coroutine."""
        allow_target = threading.Event()
        caller_thread = threading.current_thread()
        original_wait = threading.Event.wait
        interrupted = False

        class _GatedContext:
            def run(self, fn):
                original_wait(allow_target, timeout=5)
                return fn()

        def interrupting_wait(event_self, timeout=None):
            nonlocal interrupted
            if threading.current_thread() is caller_thread and timeout is not None:
                if not interrupted:
                    interrupted = True
                    raise KeyboardInterrupt('interrupted before runner')
                allow_target.set()
            return original_wait(event_self, timeout=timeout)

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with (
                mock.patch('rq.job.copy_context', return_value=_GatedContext()),
                mock.patch('rq.job.threading.Event.wait', interrupting_wait),
            ):
                job.perform()

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            with self.assertRaises(KeyboardInterrupt):
                asyncio.run(run())
            gc.collect()

        unawaited = [
            w for w in caught if issubclass(w.category, RuntimeWarning) and 'was never awaited' in str(w.message)
        ]
        self.assertEqual(unawaited, [])

    def test_coroutine_job_handles_cancel_before_task_registered(self):
        """If interrupted after runner starts but before lock acquisition, runner closes the coroutine and cancels."""
        runner_entered = threading.Event()
        cancel_set = threading.Event()
        coro_entered = False
        caller_thread = threading.current_thread()
        original_current_task = asyncio.current_task
        original_wait = threading.Event.wait
        interrupted = False

        async def slow_coro():
            nonlocal coro_entered
            coro_entered = True
            await asyncio.sleep(60)

        def gated_current_task():
            task = original_current_task()
            runner_entered.set()
            original_wait(cancel_set, timeout=5)
            return task

        def interrupting_wait(event_self, timeout=None):
            nonlocal interrupted
            if threading.current_thread() is caller_thread and timeout is not None:
                if not interrupted:
                    interrupted = True
                    self.assertTrue(original_wait(runner_entered, timeout=5))
                    raise KeyboardInterrupt('interrupted before registration')
                cancel_set.set()
            return original_wait(event_self, timeout=timeout)

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with (
                mock.patch('tests.fixtures.say_hello_async', slow_coro),
                mock.patch('rq.job.asyncio.current_task', gated_current_task),
                mock.patch('rq.job.threading.Event.wait', interrupting_wait),
            ):
                job.perform()

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            with self.assertRaises(KeyboardInterrupt):
                asyncio.run(run())
            gc.collect()

        self.assertFalse(coro_entered)
        unawaited = [
            w for w in caught if issubclass(w.category, RuntimeWarning) and 'was never awaited' in str(w.message)
        ]
        self.assertEqual(unawaited, [])

    def test_coroutine_job_all_tasks_matches_asyncio_run_inside_running_event_loop(self):
        """Running a coroutine job inside an active event loop does not leave an extra wrapper task in all_tasks()."""

        async def inspect_and_manage_sibling_tasks():
            other = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            gathered = await asyncio.wait_for(asyncio.gather(*other), timeout=1)

            bg_cancelled = False

            async def background():
                nonlocal bg_cancelled
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    bg_cancelled = True
                    raise

            bg = asyncio.create_task(background())
            await asyncio.sleep(0)
            siblings = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            for t in siblings:
                t.cancel()
            await asyncio.gather(*siblings, return_exceptions=True)
            return len(other), gathered, len(siblings), bg_cancelled, bg.cancelled()

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with mock.patch('tests.fixtures.say_hello_async', inspect_and_manage_sibling_tasks):
                return job.perform()

        result = asyncio.run(run())
        self.assertEqual(result, (0, [], 1, True, True))

    def test_coroutine_job_handles_closed_loop_on_cancel_and_logs_timeout_warning(self):
        """Cancellation handles RuntimeError from call_soon_threadsafe and warns when cleanup exceeds timeout."""
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()
        caller_thread = threading.current_thread()
        original_wait = threading.Event.wait
        interrupted = False

        async def stuck_coro():
            loop = asyncio.get_running_loop()
            original_call_soon_threadsafe = loop.call_soon_threadsafe
            loop.call_soon_threadsafe = mock.Mock(side_effect=RuntimeError('Event loop is closed'))  # type: ignore[method-assign]
            try:
                started.set()
                original_wait(release, timeout=5)
            finally:
                loop.call_soon_threadsafe = original_call_soon_threadsafe  # type: ignore[method-assign]
                finished.set()

        def interrupting_wait(event_self, timeout=None):
            nonlocal interrupted
            if not interrupted and threading.current_thread() is caller_thread and timeout is not None:
                interrupted = True
                self.assertTrue(original_wait(started, timeout=5))
                raise KeyboardInterrupt('interrupted')
            return original_wait(event_self, timeout=timeout)

        job = Job.create(fixtures.say_hello_async, connection=self.connection)

        async def run():
            with (
                mock.patch('tests.fixtures.say_hello_async', stuck_coro),
                mock.patch('rq.job.threading.Event.wait', interrupting_wait),
                mock.patch('rq.job._COROUTINE_THREAD_CANCEL_TIMEOUT', 0.05),
                mock.patch('rq.job.logger.warning') as mock_warning,
            ):
                try:
                    job.perform()
                finally:
                    self.assertTrue(mock_warning.called)

        try:
            with self.assertRaises(KeyboardInterrupt):
                asyncio.run(run())
        finally:
            release.set()
            self.assertTrue(finished.wait(timeout=5))

    def test_get_call_string_unicode(self):
        """test call string with unicode keyword arguments"""
        queue = Queue(connection=self.connection)

        job = queue.enqueue(fixtures.echo, arg_with_unicode=fixtures.UnicodeStringObject())
        self.assertIsNotNone(job.get_call_string())
        job.perform()

    def test_create_job_from_static_method(self):
        """test creating jobs with static method"""
        queue = Queue(connection=self.connection)

        job = queue.enqueue(fixtures.ClassWithAStaticMethod.static_method)
        self.assertIsNotNone(job.get_call_string())
        job.perform()

    def test_create_job_with_ttl_should_have_ttl_after_enqueued(self):
        """test creating jobs with ttl and checks if get_jobs returns it properly [issue502]"""
        queue = Queue(connection=self.connection)
        queue.enqueue(fixtures.say_hello, job_id='1234', ttl=10)
        job = queue.get_jobs()[0]
        self.assertEqual(job.ttl, 10)

    def test_create_job_with_ttl_should_expire(self):
        """test if a job created with ttl expires [issue502]"""
        queue = Queue(connection=self.connection)
        queue.enqueue(fixtures.say_hello, job_id='1234', ttl=1)
        time.sleep(1.1)
        self.assertEqual(0, len(queue.get_jobs()))

    def test_create_and_cancel_job(self):
        """Ensure job.cancel() works properly"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello)
        self.assertEqual(1, len(queue.get_jobs()))
        cancel_job(job.id, connection=self.connection)
        self.assertEqual(0, len(queue.get_jobs()))
        registry = CanceledJobRegistry(connection=self.connection, queue=queue)
        self.assertIn(job, registry)
        self.assertEqual(job.get_status(), JobStatus.CANCELED)

        # If job is deleted, it's also removed from CanceledJobRegistry
        job.delete()
        self.assertNotIn(job, registry)

    def test_create_and_cancel_job_fails_already_canceled(self):
        """Ensure job.cancel() fails on already canceled job"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(fixtures.say_hello, job_id='fake_job_id')
        self.assertEqual(1, len(queue.get_jobs()))

        # First cancel should be fine
        cancel_job(job.id, connection=self.connection)
        self.assertEqual(0, len(queue.get_jobs()))
        registry = CanceledJobRegistry(connection=self.connection, queue=queue)
        self.assertIn(job, registry)
        self.assertEqual(job.get_status(), JobStatus.CANCELED)

        # Second cancel should fail
        self.assertRaisesRegex(
            InvalidJobOperation,
            r'Cannot cancel already canceled job: fake_job_id',
            cancel_job,
            job.id,
            connection=self.connection,
        )

    def test_create_and_cancel_job_with_serializer(self):
        """test creating and using cancel_job (with serializer) deletes job properly"""
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(fixtures.say_hello)
        self.assertEqual(1, len(queue.get_jobs()))
        cancel_job(job.id, serializer=JSONSerializer, connection=self.connection)
        self.assertEqual(0, len(queue.get_jobs()))

    def test_key_for_should_return_prefixed_job_id(self):
        """test redis key to store job hash under"""
        job_id = 'random'
        key = Job.key_for(job_id=job_id)

        assert key == Job.redis_job_namespace_prefix + job_id

    def test_blocking_result_fetch(self):
        # Ensure blocking waits for the time to run the job, but not right up until the timeout.
        job_sleep_seconds = 2
        block_seconds = 5
        queue_name = 'test_blocking_queue'
        q = Queue(queue_name, connection=self.connection)
        job = q.enqueue(fixtures.long_running_job, job_sleep_seconds)
        started_at = time.time()
        fixtures.start_worker_process(queue_name, connection=self.connection, burst=True)
        result = job.latest_result(timeout=block_seconds)
        blocked_for = time.time() - started_at
        self.assertEqual(job.get_status(), JobStatus.FINISHED)
        self.assertIsNotNone(result)
        self.assertGreaterEqual(blocked_for, job_sleep_seconds)
        self.assertLess(blocked_for, block_seconds)

    def test_should_enqueue_at_front(self):
        job = Job.create(fixtures.say_hello, connection=self.connection)

        job.enqueue_at_front_on_retry = True
        job.enqueue_at_front = False
        job.ended_at = now()
        self.assertTrue(job.should_enqueue_at_front())

        job.enqueue_at_front_on_retry = False
        job.enqueue_at_front = True
        job.ended_at = None

        self.assertTrue(job.should_enqueue_at_front())

        job.enqueue_at_front_on_retry = False
        job.enqueue_at_front = False
        job.ended_at = None

        self.assertFalse(job.should_enqueue_at_front())

        job.enqueue_at_front_on_retry = True
        job.enqueue_at_front = False
        job.ended_at = None

        self.assertFalse(job.should_enqueue_at_front())
