import math
from datetime import timedelta
from unittest import mock
from unittest.mock import ANY

import pytest
from redis import ConnectionPool, Redis

from rq.defaults import DEFAULT_FAILURE_TTL
from rq.exceptions import AbandonedJobError, InvalidJobOperation
from rq.executions import Execution
from rq.group import Group
from rq.job import Dependency, Job, JobStatus, Retry, requeue_job
from rq.queue import Queue
from rq.registry import (
    BaseRegistry,
    CanceledJobRegistry,
    DeferredJobRegistry,
    FailedJobRegistry,
    FinishedJobRegistry,
    ReadyJobRegistry,
    StartedJobRegistry,
    clean_registries,
)
from rq.serializers import JSONSerializer
from rq.utils import as_text, current_timestamp, now
from rq.worker import Worker
from tests import RQTestCase
from tests.fixtures import div_by_zero, say_hello


class CustomJob(Job):
    """A custom job class just to test it"""


class TestRegistry(RQTestCase):
    """Test all the BaseRegistry functionality"""

    def setUp(self):
        super().setUp()
        self.registry = BaseRegistry(connection=self.connection)

    def test_init(self):
        """Registry can be instantiated with queue or name/Redis connection"""
        queue = Queue('foo', connection=self.connection)
        registry = BaseRegistry(queue=queue)
        self.assertEqual(registry.name, queue.name)
        self.assertEqual(registry.connection, queue.connection)
        self.assertEqual(registry.serializer, queue.serializer)

        registry = BaseRegistry('bar', self.connection, serializer=JSONSerializer)
        self.assertEqual(registry.name, 'bar')
        self.assertEqual(registry.connection, self.connection)
        self.assertEqual(registry.serializer, JSONSerializer)

    def test_key(self):
        self.assertEqual(self.registry.key, 'rq:registry:default')

    def test_custom_job_class(self):
        registry = BaseRegistry(job_class=CustomJob)
        self.assertIsNot(registry.job_class, self.registry.job_class)

    def test_contains(self):
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        self.assertNotIn(job, self.registry)
        self.assertNotIn(job.id, self.registry)

        self.registry.add(job, 5)

        self.assertIn(job, self.registry)
        self.assertIn(job.id, self.registry)

    def test_get_expiration_time(self):
        """registry.get_expiration_time() returns correct datetime objects"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        self.registry.add(job, 5)
        time = self.registry.get_expiration_time(job)
        expected_time = (now() + timedelta(seconds=5)).replace(microsecond=0)
        self.assertGreaterEqual(time, expected_time - timedelta(seconds=2))
        self.assertLessEqual(time, expected_time + timedelta(seconds=2))

    def test_get_expiration_time_without_ttl(self):
        """registry.get_expiration_time() returns None for jobs that never expire"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        self.registry.add(job, -1)
        self.assertIsNone(self.registry.get_expiration_time(job))

        failed_job_registry = FailedJobRegistry(connection=self.connection)
        failed_job_registry.add(job, ttl=-1)
        self.assertIsNone(failed_job_registry.get_expiration_time(job))

    def test_add_and_remove(self):
        """Adding and removing job from BaseRegistry."""
        timestamp = current_timestamp()

        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        # Test that job is added with the right score
        self.registry.add(job, 1000)
        self.assertLess(self.connection.zscore(self.registry.key, job.id), timestamp + 1002)

        # Ensure that a timeout of -1 results in a score of inf
        self.registry.add(job, -1)
        self.assertEqual(self.connection.zscore(self.registry.key, job.id), float('inf'))

        # Ensure that job is removed from sorted set, but job key is not deleted
        self.registry.remove(job)
        self.assertIsNone(self.connection.zscore(self.registry.key, job.id))
        self.assertTrue(self.connection.exists(job.key))

        self.registry.add(job, -1)

        # registry.remove() also accepts job.id
        self.registry.remove(job.id)
        self.assertIsNone(self.connection.zscore(self.registry.key, job.id))

        self.registry.add(job, -1)

        # delete_job = True deletes job key
        self.registry.remove(job, delete_job=True)
        self.assertIsNone(self.connection.zscore(self.registry.key, job.id))
        self.assertFalse(self.connection.exists(job.key))

        job = queue.enqueue(say_hello)

        self.registry.add(job, -1)

        # delete_job = True also works with job.id
        self.registry.remove(job.id, delete_job=True)
        self.assertIsNone(self.connection.zscore(self.registry.key, job.id))
        self.assertFalse(self.connection.exists(job.key))

    def test_add_and_remove_with_serializer(self):
        """Adding and removing job from BaseRegistry (with serializer)."""
        # delete_job = True also works with job.id and custom serializer
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        registry = BaseRegistry(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(say_hello)
        registry.add(job, -1)
        registry.remove(job.id, delete_job=True)
        self.assertIsNone(self.connection.zscore(registry.key, job.id))
        self.assertFalse(self.connection.exists(job.key))

    def test_get_job_ids(self):
        """Getting job ids from BaseRegistry."""
        timestamp = current_timestamp()
        self.connection.zadd(self.registry.key, {'will-be-cleaned-up': 1})
        self.connection.zadd(self.registry.key, {'foo': timestamp + 10})
        self.connection.zadd(self.registry.key, {'bar': timestamp + 20})
        self.assertEqual(self.registry.get_job_ids(), ['will-be-cleaned-up', 'foo', 'bar'])

    def test_get_expired_job_ids(self):
        """Getting expired job ids form BaseRegistry."""
        timestamp = current_timestamp()

        self.connection.zadd(self.registry.key, {'foo': 1})
        self.connection.zadd(self.registry.key, {'bar': timestamp + 10})
        self.connection.zadd(self.registry.key, {'baz': timestamp + 30})

        self.assertEqual(self.registry.get_expired_job_ids(), ['foo'])
        self.assertEqual(self.registry.get_expired_job_ids(timestamp + 20), ['foo', 'bar'])

        # CanceledJobRegistry does not implement get_expired_job_ids()
        registry = CanceledJobRegistry(connection=self.connection)
        self.assertRaises(NotImplementedError, registry.get_expired_job_ids)

    def test_count(self):
        """BaseRegistry returns the right number of job count."""
        timestamp = current_timestamp() + 10
        self.connection.zadd(self.registry.key, {'will-be-cleaned-up': 1})
        self.connection.zadd(self.registry.key, {'foo': timestamp})
        self.connection.zadd(self.registry.key, {'bar': timestamp})
        self.assertEqual(self.registry.count, 3)
        self.assertEqual(len(self.registry), 3)

    def test_get_job_count(self):
        """Ensure cleanup is not called and does not affect the reported number of jobs.

        Note, the original motivation to stop calling cleanup was to make the count operation O(1) to allow usage of
        monitoring tools and avoid side effects of failure callbacks that cleanup triggers.
        """
        timestamp = current_timestamp() + 10
        self.connection.zadd(self.registry.key, {'will-be-counted-despite-outdated': 1})
        self.connection.zadd(self.registry.key, {'foo': timestamp})
        self.connection.zadd(self.registry.key, {'bar': timestamp})
        with mock.patch.object(self.registry, 'cleanup') as mock_cleanup:
            self.assertEqual(self.registry.get_job_count(cleanup=False), 3)
        mock_cleanup.assert_not_called()

    def test_clean_registries(self):
        """clean_registries() cleans Started and Finished job registries."""

        queue = Queue(connection=self.connection)

        finished_job_registry = FinishedJobRegistry(connection=self.connection)
        self.connection.zadd(finished_job_registry.key, {'foo': 1})

        started_job_registry = StartedJobRegistry(connection=self.connection)
        self.connection.zadd(started_job_registry.key, {'foo:execution_id': 1})

        failed_job_registry = FailedJobRegistry(connection=self.connection)
        self.connection.zadd(failed_job_registry.key, {'foo': 1})

        clean_registries(queue)
        self.assertEqual(self.connection.zcard(finished_job_registry.key), 0)
        self.assertEqual(self.connection.zcard(started_job_registry.key), 0)
        self.assertEqual(self.connection.zcard(failed_job_registry.key), 0)

    def test_clean_registries_with_serializer(self):
        """clean_registries() cleans Started and Finished job registries (with serializer)."""

        queue = Queue(connection=self.connection, serializer=JSONSerializer)

        finished_job_registry = FinishedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        self.connection.zadd(finished_job_registry.key, {'foo': 1})

        started_job_registry = StartedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        self.connection.zadd(started_job_registry.key, {'foo:execution_id': 1})

        failed_job_registry = FailedJobRegistry(connection=self.connection, serializer=JSONSerializer)
        self.connection.zadd(failed_job_registry.key, {'foo': 1})

        clean_registries(queue)
        self.assertEqual(self.connection.zcard(finished_job_registry.key), 0)
        self.assertEqual(self.connection.zcard(started_job_registry.key), 0)
        self.assertEqual(self.connection.zcard(failed_job_registry.key), 0)

    def test_get_queue(self):
        """registry.get_queue() returns the right Queue object."""
        registry = BaseRegistry(connection=self.connection)
        self.assertEqual(registry.get_queue(), Queue(connection=self.connection))

        registry = BaseRegistry('foo', connection=self.connection, serializer=JSONSerializer)
        self.assertEqual(registry.get_queue(), Queue('foo', connection=self.connection, serializer=JSONSerializer))


class TestFinishedJobRegistry(RQTestCase):
    def setUp(self):
        super().setUp()
        self.registry = FinishedJobRegistry(connection=self.connection)

    def test_key(self):
        self.assertEqual(self.registry.key, 'rq:finished:default')

    def test_cleanup(self):
        """Finished job registry removes expired jobs."""
        timestamp = current_timestamp()
        self.connection.zadd(self.registry.key, {'foo': 1})
        self.connection.zadd(self.registry.key, {'bar': timestamp + 10})
        self.connection.zadd(self.registry.key, {'baz': timestamp + 30})

        self.registry.cleanup()
        self.assertEqual(self.registry.get_job_ids(), ['bar', 'baz'])

        self.registry.cleanup(timestamp + 20)
        self.assertEqual(self.registry.get_job_ids(), ['baz'])

        # CanceledJobRegistry now implements noop cleanup, should not raise exception
        registry = CanceledJobRegistry(connection=self.connection)
        registry.cleanup()

    def test_jobs_are_put_in_registry(self):
        """Completed jobs are added to FinishedJobRegistry."""
        self.assertEqual(self.registry.get_job_ids(), [])
        queue = Queue(connection=self.connection)
        worker = Worker([queue], connection=self.connection)

        # Completed jobs are put in FinishedJobRegistry
        job = queue.enqueue(say_hello)
        worker.perform_job(job, queue, worker.prepare_execution(job))
        self.assertEqual(self.registry.get_job_ids(), [job.id])

        # When job is deleted, it should be removed from FinishedJobRegistry
        self.assertEqual(job.get_status(), JobStatus.FINISHED)
        job.delete()
        self.assertEqual(self.registry.get_job_ids(), [])

        # Failed jobs are not put in FinishedJobRegistry
        failed_job = queue.enqueue(div_by_zero)
        worker.perform_job(failed_job, queue, worker.prepare_execution(failed_job))
        self.assertEqual(self.registry.get_job_ids(), [])


class TestDeferredRegistry(RQTestCase):
    def setUp(self):
        super().setUp()
        self.registry = DeferredJobRegistry(connection=self.connection)

    def test_key(self):
        self.assertEqual(self.registry.key, 'rq:deferred:default')

    def test_add(self):
        """Adding a job to DeferredJobsRegistry."""
        job = Job(connection=self.connection)
        self.registry.add(job)
        job_ids = [as_text(job_id) for job_id in self.connection.zrange(self.registry.key, 0, -1)]
        self.assertEqual(job_ids, [job.id])

    def test_add_with_deferred_ttl(self):
        """Job score is set to current timestamp (creation time), ttl is ignored."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        key = self.registry.key
        timestamp = current_timestamp()

        self.registry.add(job)
        score = self.connection.zscore(key, job.id)
        self.assertGreater(score, timestamp - 2)
        self.assertLess(score, timestamp + 2)

        # ttl parameter is ignored for deferred jobs
        self.registry.add(job, ttl=5)
        score = self.connection.zscore(key, job.id)
        self.assertGreater(score, timestamp - 2)
        self.assertLess(score, timestamp + 2)

    def test_register_dependency(self):
        """Ensure job creation and deletion works with DeferredJobRegistry."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        job2 = queue.enqueue(say_hello, depends_on=job)

        registry = DeferredJobRegistry(connection=self.connection)
        self.assertEqual(registry.get_job_ids(), [job2.id])

        # When deleted, job removes itself from DeferredJobRegistry
        job2.delete()
        self.assertEqual(registry.get_job_ids(), [])

    def test_cleanup_is_noop(self):
        """Deferred jobs don't expire based on time, so cleanup is a no-op."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        self.registry.add(job)

        self.assertEqual(self.registry.count, 1)
        self.registry.cleanup()
        self.assertEqual(self.registry.count, 1)


class TestReadyJobRegistry(RQTestCase):
    def setUp(self):
        super().setUp()
        self.registry = ReadyJobRegistry(connection=self.connection)

    def test_add_and_remove(self):
        """Adding/removing a job to ReadyJobRegistry."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(job)
        self.assertIn(job, self.registry)
        self.assertEqual(self.registry.get_job_ids(cleanup=False), [job.id])

        self.registry.remove(job)
        self.assertNotIn(job, self.registry)
        self.assertEqual(self.registry.get_job_ids(cleanup=False), [])

    def test_queue_property(self):
        """Queue.ready_job_registry returns a ReadyJobRegistry bound to the queue."""
        queue = Queue('foo', connection=self.connection)
        registry = queue.ready_job_registry
        self.assertIsInstance(registry, ReadyJobRegistry)
        self.assertEqual(registry.key, 'rq:ready:foo')

    def test_delete_removes_ready_job_from_registry(self):
        """Deleting a READY_TO_ENQUEUE job removes it from ReadyJobRegistry."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(job)
        self.assertIn(job, self.registry)

        job.delete()
        self.assertNotIn(job, self.registry)

    def test_job_is_ready_to_enqueue(self):
        """Job.is_ready_to_enqueue reflects the READY_TO_ENQUEUE status."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        self.assertFalse(job.is_ready_to_enqueue)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.assertTrue(job.is_ready_to_enqueue)

    def test_enqueue_jobs_moves_ready_jobs_to_queue(self):
        """enqueue_jobs() enqueues READY_TO_ENQUEUE jobs (respecting enqueue_at_front),
        sets their status to QUEUED, and removes them from the registry."""
        queue = Queue(connection=self.connection)
        sentinel = queue.enqueue(say_hello)

        back_job = queue.enqueue(say_hello)
        queue.remove(back_job)
        back_job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(back_job)

        enqueued_jobs = self.registry.enqueue_jobs([back_job.id])
        self.assertEqual(enqueued_jobs, [back_job])
        self.assertNotIn(back_job.id, self.registry.get_job_ids(cleanup=False))
        self.assertEqual(Job.fetch(back_job.id, connection=self.connection).get_status(), JobStatus.QUEUED)
        self.assertEqual(queue.get_job_ids(), [sentinel.id, back_job.id])

        front_job = queue.enqueue(say_hello)
        queue.remove(front_job)
        front_job.enqueue_at_front = True
        front_job.save()
        front_job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(front_job)

        self.registry.enqueue_jobs([front_job.id])
        self.assertEqual(queue.get_job_ids(), [front_job.id, sentinel.id, back_job.id])

    def test_enqueue_jobs_drops_stale_entries(self):
        """Stale entries — wrong status or missing job — are removed without enqueuing."""
        queue = Queue(connection=self.connection)

        # Wrong status: registry says ready, but job's status was changed
        stale_status_job = queue.enqueue(say_hello)
        queue.remove(stale_status_job)
        self.registry.add(stale_status_job)
        stale_status_job.set_status(JobStatus.CANCELED)

        # Missing job: dangling registry entry pointing at a deleted job
        missing_job = queue.enqueue(say_hello)
        missing_job.delete()
        self.connection.zadd(self.registry.key, {missing_job.id: current_timestamp()})

        self.assertEqual(self.connection.zcard(self.registry.key), 2)

        enqueued_jobs = self.registry.enqueue_jobs([stale_status_job.id, missing_job.id])

        self.assertEqual(enqueued_jobs, [])
        self.assertEqual(self.connection.zcard(self.registry.key), 0)
        self.assertEqual(queue.get_job_ids(), [])

    def test_enqueue_jobs_isolates_failures(self):
        """A failure on one job leaves it in the registry; other jobs still enqueue."""
        queue = Queue(connection=self.connection)
        job_a = queue.enqueue(say_hello)
        job_b = queue.enqueue(say_hello)
        queue.remove(job_a)
        queue.remove(job_b)
        for job in (job_a, job_b):
            job.set_status(JobStatus.READY_TO_ENQUEUE)
            self.registry.add(job)

        original = Queue._enqueue_job

        def fake_enqueue(self_queue, job, *args, **kwargs):
            if job.id == job_b.id:
                raise RuntimeError()
            return original(self_queue, job, *args, **kwargs)

        with mock.patch.object(Queue, '_enqueue_job', fake_enqueue):
            enqueued_jobs = self.registry.enqueue_jobs([job_a.id, job_b.id])

        self.assertEqual(enqueued_jobs, [job_a])
        self.assertIn(job_b.id, self.registry.get_job_ids(cleanup=False))
        self.assertNotIn(job_a.id, self.registry.get_job_ids(cleanup=False))

    def test_cleanup_recovers_ready_jobs(self):
        """ReadyJobRegistry.cleanup() enqueues anything left in the registry."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        queue.remove(job)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(job)

        self.registry.cleanup()

        self.assertEqual(self.registry.count, 0)
        self.assertIn(job.id, queue.get_job_ids())

    def test_enqueue_jobs_concedes_on_watcherror(self):
        """On WatchError, the loser returns [] and does not enqueue the job."""
        from redis.client import Pipeline
        from redis.exceptions import WatchError

        queue = Queue(connection=self.connection)
        job = Job.create(say_hello, connection=self.connection, origin=queue.name, status=JobStatus.READY_TO_ENQUEUE)
        job.save()
        self.registry.add(job)

        original_execute = Pipeline.execute

        def fake_execute(self_pipe, *args, **kwargs):
            if getattr(self_pipe, 'watching', False):
                raise WatchError('simulated contention')
            return original_execute(self_pipe, *args, **kwargs)

        with mock.patch('redis.client.Pipeline.execute', fake_execute):
            enqueued_jobs = self.registry.enqueue_jobs([job.id])

        self.assertEqual(enqueued_jobs, [])
        # Loser did not enqueue — no duplicate
        self.assertEqual(queue.get_job_ids().count(job.id), 0)
        # EXEC aborted, so the watched zrem didn't fire — entry remains for next cleanup
        self.assertIn(job.id, self.registry.get_job_ids(cleanup=False))

    def test_enqueue_jobs_drops_stale_status_under_watch(self):
        """If the watched re-read finds non-READY status, the entry is dropped inside MULTI."""
        from redis.client import Pipeline

        queue = Queue(connection=self.connection)
        job = Job.create(say_hello, connection=self.connection, origin=queue.name, status=JobStatus.READY_TO_ENQUEUE)
        job.save()
        self.registry.add(job)

        original_hget = Pipeline.hget

        def fake_hget(self_pipe, name, key):
            if name == job.key and key == 'status':
                return b'canceled'
            return original_hget(self_pipe, name, key)

        with mock.patch('redis.client.Pipeline.hget', fake_hget):
            enqueued_jobs = self.registry.enqueue_jobs([job.id])

        self.assertEqual(enqueued_jobs, [])
        self.assertEqual(self.connection.zcard(self.registry.key), 0)
        self.assertNotIn(job.id, queue.get_job_ids())

    def test_register_jobs_moves_deferred_jobs_to_ready(self):
        """register_jobs() appends deferred-remove + status-set + ready-add to the caller's pipeline."""
        queue = Queue(connection=self.connection)
        deferred_registry = DeferredJobRegistry(connection=self.connection)

        job = Job.create(say_hello, connection=self.connection, origin=queue.name, status=JobStatus.DEFERRED)
        job.save()
        deferred_registry.add(job)
        self.assertIn(job.id, deferred_registry.get_job_ids())

        with self.connection.pipeline() as pipeline:
            pipeline.watch(self.registry.key)
            pipeline.multi()
            self.registry.register_jobs([job], pipeline=pipeline)
            pipeline.execute()

        self.assertNotIn(job.id, deferred_registry.get_job_ids())
        self.assertIn(job.id, self.registry.get_job_ids(cleanup=False))
        self.assertEqual(Job.fetch(job.id, connection=self.connection).get_status(), JobStatus.READY_TO_ENQUEUE)

    def test_clean_registries_invokes_ready_cleanup(self):
        """clean_registries(queue) recovers jobs from the ready registry."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        queue.remove(job)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(job)

        clean_registries(queue)

        self.assertEqual(self.registry.count, 0)
        self.assertIn(job.id, queue.get_job_ids())

    def test_enqueue_ready_jobs_by_queue_isolates_drain_failure(self):
        """A drain failure is swallowed; the job stays ready and is recovered by cleanup."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)
        queue.remove(job)
        job.set_status(JobStatus.READY_TO_ENQUEUE)
        self.registry.add(job)

        # Patch scoped to ONLY the drain call — if it leaked into clean_registries below,
        # recovery would fail for the wrong reason.
        with mock.patch.object(ReadyJobRegistry, 'enqueue_jobs', side_effect=RuntimeError()):
            queue.enqueue_ready_jobs_by_queue({queue.name: [job.id]})  # must not raise

        self.assertEqual(Job.fetch(job.id, connection=self.connection).get_status(), JobStatus.READY_TO_ENQUEUE)
        self.assertNotIn(job.id, queue.get_job_ids())
        self.assertIn(job.id, self.registry.get_job_ids(cleanup=False))

        # Real enqueue_jobs (patch lifted) recovers the job.
        clean_registries(queue)
        self.assertEqual(self.registry.count, 0)
        self.assertIn(job.id, queue.get_job_ids())


class TestFailedJobRegistry(RQTestCase):
    def test_default_failure_ttl(self):
        """Job TTL defaults to DEFAULT_FAILURE_TTL"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        registry = FailedJobRegistry(connection=self.connection)
        key = registry.key

        timestamp = current_timestamp()
        registry.add(job)
        score = self.connection.zscore(key, job.id)
        self.assertLess(score, timestamp + DEFAULT_FAILURE_TTL + 2)
        self.assertGreater(score, timestamp + DEFAULT_FAILURE_TTL - 2)

        # Job key will also expire
        job_ttl = self.connection.ttl(job.key)
        self.assertLess(job_ttl, DEFAULT_FAILURE_TTL + 2)
        self.assertGreater(job_ttl, DEFAULT_FAILURE_TTL - 2)

        timestamp = current_timestamp()
        ttl = 5
        registry.add(job, ttl=ttl)
        score = self.connection.zscore(key, job.id)
        self.assertLess(score, timestamp + ttl + 2)
        self.assertGreater(score, timestamp + ttl - 2)

        job_ttl = self.connection.ttl(job.key)
        self.assertLess(job_ttl, ttl + 2)
        self.assertGreater(job_ttl, ttl - 2)

    def test_requeue(self):
        """FailedJobRegistry.requeue works properly"""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(div_by_zero, failure_ttl=5)

        worker = Worker([queue], connection=self.connection)
        worker.work(burst=True)

        registry = FailedJobRegistry(connection=worker.connection)
        self.assertIn(job, registry)

        registry.requeue(job.id)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)
        self.assertEqual(job.started_at, None)
        self.assertEqual(job.ended_at, None)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # Should also work with job instance
        registry.requeue(job)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # requeue_job should work the same way
        requeue_job(job.id, connection=self.connection)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # And so does job.requeue()
        job.requeue()
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

    def test_requeue_with_serializer(self):
        """FailedJobRegistry.requeue works properly (with serializer)"""
        queue = Queue(connection=self.connection, serializer=JSONSerializer)
        job = queue.enqueue(div_by_zero, failure_ttl=5)

        worker = Worker([queue], serializer=JSONSerializer, connection=self.connection)
        worker.work(burst=True)

        registry = FailedJobRegistry(connection=worker.connection, serializer=JSONSerializer)
        self.assertIn(job, registry)

        registry.requeue(job.id)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)
        self.assertEqual(job.started_at, None)
        self.assertEqual(job.ended_at, None)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # Should also work with job instance
        registry.requeue(job)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # requeue_job should work the same way
        requeue_job(job.id, connection=self.connection, serializer=JSONSerializer)
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

        worker.work(burst=True)
        self.assertIn(job, registry)

        # And so does job.requeue()
        job.requeue()
        self.assertNotIn(job, registry)
        self.assertIn(job.id, queue.get_job_ids())

        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

    def test_invalid_job(self):
        """Requeuing a job that's not in FailedJobRegistry raises an error."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello)

        registry = FailedJobRegistry(connection=self.connection)
        with self.assertRaises(InvalidJobOperation):
            registry.requeue(job)

    def test_worker_handle_job_failure(self):
        """Failed jobs are added to FailedJobRegistry"""
        q = Queue(connection=self.connection)

        w = Worker([q], connection=self.connection)
        registry = FailedJobRegistry(connection=w.connection)

        timestamp = current_timestamp()

        job = q.enqueue(div_by_zero, failure_ttl=5)
        w.handle_job_failure(job, q)
        # job is added to FailedJobRegistry with default failure ttl
        self.assertIn(job.id, registry.get_job_ids())
        self.assertLess(self.connection.zscore(registry.key, job.id), timestamp + DEFAULT_FAILURE_TTL + 5)

        # job is added to FailedJobRegistry with specified ttl
        job = q.enqueue(div_by_zero, failure_ttl=5)
        w.handle_job_failure(job, q)
        self.assertLess(self.connection.zscore(registry.key, job.id), timestamp + 7)


class TestStartedJobRegistry(RQTestCase):
    def setUp(self):
        super().setUp()
        self.registry = StartedJobRegistry(connection=self.connection)
        self.queue = Queue(connection=self.connection)

    def test_job_deletion(self):
        """Ensure job is removed from StartedJobRegistry when deleted."""
        worker = Worker([self.queue], connection=self.connection)

        job = self.queue.enqueue(say_hello)
        self.assertTrue(job.is_queued)

        execution = worker.prepare_execution(job)
        worker.prepare_job_execution(job)
        self.assertIn(execution.job_id, self.registry.get_job_ids())

        pipeline = self.connection.pipeline()
        job.delete(pipeline=pipeline)
        pipeline.execute()
        self.assertNotIn(execution.job_id, self.registry.get_job_ids())

    def test_contains(self):
        """Test the StartedJobRegistry __contains__ method. It is slightly different
        because the entries in the registry are {job_id}:{execution_id} format."""
        job = self.queue.enqueue(say_hello)

        self.assertNotIn(job, self.registry)
        self.assertNotIn(job.id, self.registry)

        with self.connection.pipeline() as pipe:
            self.registry.add_execution(
                Execution(id='execution', job_id=job.id, connection=self.connection), pipeline=pipe, ttl=5
            )
            pipe.execute()
        self.assertIn(job, self.registry)
        self.assertIn(job.id, self.registry)

    def test_infinite_score(self):
        """Test the StartedJobRegistry __contains__ method. It is slightly different
        because the entries in the registry are {job_id}:{execution_id} format."""
        job = self.queue.enqueue(say_hello)

        self.assertNotIn(job, self.registry)
        self.assertNotIn(job.id, self.registry)

        with self.connection.pipeline() as pipe:
            execution = Execution(id='execution', job_id=job.id, connection=self.connection)
            self.registry.add_execution(execution=execution, pipeline=pipe, ttl=-1)
            pipe.execute()
        self.assertIn(job, self.registry)
        self.assertIn(job.id, self.registry)
        self.assertEqual(self.connection.zscore(self.registry.key, execution.composite_key), math.inf)

    def test_remove_executions(self):
        """Ensure all executions for a job are removed from registry."""
        worker = Worker([self.queue], connection=self.connection)
        job = self.queue.enqueue(say_hello)

        execution_1 = worker.prepare_execution(job)
        execution_2 = worker.prepare_execution(job)
        self.assertIn((job.id, execution_1.id), self.registry.get_job_and_execution_ids())
        self.assertIn((job.id, execution_2.id), self.registry.get_job_and_execution_ids())

        self.registry.remove_executions(job)

        self.assertNotIn((job.id, execution_1.id), self.registry.get_job_and_execution_ids())
        self.assertNotIn((job.id, execution_2.id), self.registry.get_job_and_execution_ids())

        job.delete()

    def test_job_execution(self):
        """Job is removed from StartedJobRegistry after execution."""
        worker = Worker([self.queue], connection=self.connection)

        job = self.queue.enqueue(say_hello)
        self.assertTrue(job.is_queued)
        execution = worker.prepare_execution(job)
        worker.prepare_job_execution(job)
        self.assertIn(job.id, self.registry.get_job_ids())
        self.assertIn((job.id, execution.id), self.registry.get_job_and_execution_ids())
        self.assertTrue(job.is_started)

        worker.perform_job(job, self.queue, execution)
        self.assertNotIn(job.id, self.registry.get_job_ids())
        self.assertNotIn((job.id, execution.id), self.registry.get_job_and_execution_ids())
        self.assertTrue(job.is_finished)

        # Job that fails
        job = self.queue.enqueue(div_by_zero)
        execution = worker.prepare_execution(job)
        worker.prepare_job_execution(job)
        self.assertIn(job.id, self.registry.get_job_ids())
        self.assertIn((job.id, execution.id), self.registry.get_job_and_execution_ids())

        worker.perform_job(job, self.queue, execution)
        self.assertNotIn(job.id, self.registry.get_job_ids())
        self.assertNotIn((job.id, execution.id), self.registry.get_job_and_execution_ids())

    def test_get_job_ids(self):
        """Getting job ids with cleanup."""
        timestamp = current_timestamp()
        self.connection.zadd(self.registry.key, {'will-be-cleaned-up:execution_id1': 1})
        self.connection.zadd(self.registry.key, {'foo:execution_id2': timestamp + 10})
        self.connection.zadd(self.registry.key, {'bar:execution_id3': timestamp + 20})
        self.assertEqual(self.registry.get_job_ids(), ['foo', 'bar'])

    def test_get_job_ids_does_not_cleanup(self):
        """Getting job ids without a cleanup."""
        timestamp = current_timestamp()
        self.connection.zadd(self.registry.key, {'will-be-returned-despite-outdated:execution_id1': 1})
        self.connection.zadd(self.registry.key, {'foo:execution_id2': timestamp + 10})
        self.connection.zadd(self.registry.key, {'bar:execution_id3': timestamp + 20})
        self.assertEqual(self.registry.get_job_ids(cleanup=False), ['will-be-returned-despite-outdated', 'foo', 'bar'])

    def test_count(self):
        """Return the right number of job count (cleanup should be performed)"""
        timestamp = current_timestamp() + 10
        self.connection.zadd(self.registry.key, {'will-be-cleaned-up': 1})
        self.connection.zadd(self.registry.key, {'foo': timestamp})
        self.connection.zadd(self.registry.key, {'bar': timestamp})
        self.assertEqual(self.registry.count, 2)
        self.assertEqual(len(self.registry), 2)

    def test_cleanup_moves_jobs_to_failed_job_registry(self):
        """Moving expired jobs to FailedJobRegistry."""

        failed_job_registry = FailedJobRegistry(connection=self.connection)
        job = self.queue.enqueue(say_hello)
        job.set_status(JobStatus.STARTED)

        self.connection.zadd(self.registry.key, {f'{job.id}:execution_id': 100})

        # Job has not been moved to FailedJobRegistry
        self.registry.cleanup(1)
        self.assertNotIn(job, failed_job_registry)
        self.assertIn(job, self.registry)

        with mock.patch('rq.registry.execute_failure_callback') as mocked:
            mock_handler = mock.MagicMock()
            mock_handler.return_value = False
            mock_handler_no_return = mock.MagicMock()
            mock_handler_no_return.return_value = None
            self.registry.cleanup(exception_handlers=[mock_handler_no_return, mock_handler])
            mocked.assert_called_once_with(job, self.queue.death_penalty_class, AbandonedJobError, ANY, None)
            mock_handler.assert_called_once_with(job, AbandonedJobError, ANY, None)
            mock_handler_no_return.assert_called_once_with(job, AbandonedJobError, ANY, None)
        self.assertIn(job.id, failed_job_registry)
        self.assertNotIn(job, self.registry)
        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.FAILED)
        latest_result = job.latest_result()
        self.assertIsNotNone(latest_result)
        self.assertTrue(latest_result.exc_string)  # explanation is written to exc_info

    def test_cleanup_fails_job_abandoned_before_work_horse_starts(self):
        """A job whose worker dies right after prepare_execution() is only recovered by StartedJobRegistry."""
        worker = Worker([self.queue], connection=self.connection)
        job = self.queue.enqueue(say_hello)
        Queue.dequeue_any([self.queue], timeout=None, connection=self.connection)
        worker.prepare_execution(job)

        self.registry.cleanup(current_timestamp() + worker.get_heartbeat_ttl(job) + 1)

        self.assertEqual(job.get_status(), JobStatus.FAILED)
        self.assertIn(job, FailedJobRegistry(connection=self.connection))
        # Otherwise the intermediate queue's cleanup() would fail or retry it again
        self.assertEqual(self.queue.intermediate_queue.get_job_ids(), [])

    def test_cleanup_skips_finished_jobs(self):
        """Finished jobs leftover in StartedJobRegistry are dropped, not abandoned."""
        failed_job_registry = FailedJobRegistry(connection=self.connection)
        job = self.queue.enqueue(say_hello)
        job.set_status(JobStatus.FINISHED)
        self.connection.zadd(self.registry.key, {f'{job.id}:execution_id': 1})

        self.registry.cleanup()

        self.assertNotIn(job.id, failed_job_registry)
        self.assertNotIn(job, self.registry)
        job.refresh()
        self.assertEqual(job.get_status(), JobStatus.FINISHED)

    def test_overlapping_cleanups_retry_job_once(self):
        """A cleanup that starts while another is running does not retry the same job again."""
        job = Job.create(
            say_hello, connection=self.connection, origin=self.queue.name, status=JobStatus.STARTED, retry=Retry(max=1)
        )
        job.save()
        self.connection.zadd(self.registry.key, {f'{job.id}:execution_id': 1})

        original_fetch = Job.fetch
        other_registry = StartedJobRegistry(connection=self.connection)
        overlapped = []

        # The second cleanup runs after the first has read the job as STARTED with a retry left.
        def fetch_with_overlapping_cleanup(*args, **kwargs):
            fetched_job = original_fetch(*args, **kwargs)
            if not overlapped:
                overlapped.append(True)
                other_registry.cleanup()
            return fetched_job

        with mock.patch.object(Job, 'fetch', side_effect=fetch_with_overlapping_cleanup):
            self.registry.cleanup()

        self.assertEqual(self.queue.get_job_ids(), [job.id])
        self.assertEqual(Job.fetch(job.id, connection=self.connection).retries_left, 0)
        self.assertFalse(self.connection.exists(self.registry.cleanup_lock_key))

    def _create_abandoned_job(self, **kwargs) -> Job:
        """Create a STARTED job whose only execution has expired."""
        job = self.queue.enqueue(say_hello, **kwargs)
        self.queue.remove(job)
        job.set_status(JobStatus.STARTED)
        self.connection.zadd(self.registry.key, {f'{job.id}:execution_id': 1})
        return job

    def test_cleanup_leaves_replaced_job_alone(self):
        """A job that reuses the ID of an abandoned job during cleanup isn't overwritten."""
        other_queue = Queue('other', connection=self.connection)

        for retry in (Retry(max=1), Retry(max=1, interval=60), None):
            with self.subTest(retry=retry):
                job = self._create_abandoned_job(args=('old',), retry=retry)

                def replace_job(*args):
                    Job.fetch(job.id, connection=self.connection).delete()
                    other_queue.enqueue(say_hello, args=('new',), job_id=job.id, unique=True)

                with mock.patch('rq.registry.execute_failure_callback', side_effect=replace_job):
                    self.registry.cleanup()

                new_job = Job.fetch(job.id, connection=self.connection)
                self.assertEqual(new_job.args, ('new',))
                self.assertEqual(new_job.origin, other_queue.name)
                self.assertEqual(new_job.get_status(), JobStatus.QUEUED)
                self.assertEqual(other_queue.get_job_ids(), [job.id])
                self.assertEqual(self.queue.get_job_ids(), [])
                self.assertNotIn(job, self.queue.scheduled_job_registry)
                self.assertNotIn(job, self.queue.failed_job_registry)
                self.assertEqual(self.registry.get_job_ids(cleanup=False), [])
                other_queue.empty()

    def test_cleanup_leaves_deleted_job_alone(self):
        """A job that is deleted during cleanup isn't recreated."""
        for has_late_heartbeat in (False, True):
            with self.subTest(has_late_heartbeat=has_late_heartbeat):
                job = self._create_abandoned_job(retry=Retry(max=1))

                def delete_job(*args):
                    job.delete()
                    if has_late_heartbeat:
                        # Leaves a hash that only has last_heartbeat
                        job.heartbeat(now(), 60)

                with mock.patch('rq.registry.execute_failure_callback', side_effect=delete_job):
                    self.registry.cleanup()

                self.assertIsNone(self.connection.hget(job.key, 'data'))
                self.assertEqual(self.queue.get_job_ids(), [])

    def test_cleanup_handles_job_whose_status_is_set_by_callback(self):
        """A failure callback that sets the job's status doesn't prevent the job from being retried."""

        def set_status(callback_job, *args):
            callback_job.set_status(JobStatus.FAILED)

        def fetch_and_set_status(callback_job, *args):
            Job.fetch(callback_job.id, connection=self.connection).set_status(JobStatus.FAILED)

        for callback in (set_status, fetch_and_set_status):
            with self.subTest(callback=callback.__name__):
                job = self._create_abandoned_job(retry=Retry(max=1))

                with mock.patch('rq.registry.execute_failure_callback', side_effect=callback):
                    self.registry.cleanup()

                self.assertEqual(self.queue.get_job_ids(), [job.id])
                self.assertEqual(job.get_status(), JobStatus.QUEUED)
                self.queue.empty()

    def test_cleanup_leaves_job_canceled_by_callback_alone(self):
        """A job that its failure callback cancels stays canceled."""
        for retry in (Retry(max=1), None):
            with self.subTest(retry=retry):
                job = self._create_abandoned_job(retry=retry)

                with mock.patch(
                    'rq.registry.execute_failure_callback',
                    side_effect=lambda callback_job, *args: callback_job.cancel(),
                ):
                    self.registry.cleanup()

                self.assertEqual(job.get_status(), JobStatus.CANCELED)
                self.assertEqual(self.queue.get_job_ids(), [])
                self.assertNotIn(job, self.queue.failed_job_registry)

    def test_cleanup_leaves_job_failed_by_its_worker_alone(self):
        """A job that its worker fails during cleanup isn't failed twice."""
        job = self._create_abandoned_job()

        def fail_job(callback_job, *args):
            worker_job = Job.fetch(job.id, connection=self.connection)
            with self.connection.pipeline() as pipeline:
                worker_job.set_status(JobStatus.FAILED, pipeline=pipeline)
                worker_job._handle_failure('worker error', pipeline)
                pipeline.zrem(self.registry.key, f'{job.id}:execution_id')
                pipeline.execute()

        with mock.patch('rq.registry.execute_failure_callback', side_effect=fail_job):
            self.registry.cleanup()

        self.assertEqual([result.exc_string for result in job.results()], ['worker error'])

    def test_cleanup_retry_keeps_updated_meta(self):
        """Retrying keeps meta that was saved during cleanup or changed by a callback."""

        def save_meta(callback_job, *args):
            other_job = Job.fetch(callback_job.id, connection=self.connection)
            other_job.meta['new'] = 1
            other_job.save_meta()

        def change_meta(callback_job, *args):
            callback_job.meta['new'] = 1

        for retry in (Retry(max=1), Retry(max=1, interval=10)):
            for callback in (save_meta, change_meta):
                with self.subTest(retry=retry, callback=callback):
                    job = self._create_abandoned_job(retry=retry, meta={'old': 1})
                    with mock.patch('rq.registry.execute_failure_callback', side_effect=callback):
                        self.registry.cleanup()
                    self.assertEqual(job.get_meta(), {'old': 1, 'new': 1})

    def test_cleanup_deletes_job_with_single_connection(self):
        """Failing a job with failure_ttl=0 doesn't need a second connection."""
        pool = ConnectionPool(max_connections=1, **self.connection.connection_pool.connection_kwargs)
        group = Group.create(connection=self.connection)
        for group_id in (None, group.name):
            with self.subTest(group_id=group_id):
                job = self._create_abandoned_job(failure_ttl=0)
                with self.connection.pipeline() as pipeline:
                    execution = Execution.create(job, ttl=100, pipeline=pipeline, worker_name='worker')
                    pipeline.execute()
                if group_id:
                    group._add_jobs([job], pipeline=self.connection.pipeline())
                    job.group_id = group_id
                    job.save()

                StartedJobRegistry(self.queue.name, connection=Redis(connection_pool=pool)).cleanup()

                self.assertFalse(Job.exists(job.id, connection=self.connection))
                self.assertFalse(self.connection.exists(execution.key))

    def test_cleanup_sends_webhook_when_slot_release_raises(self):
        """A job whose failure is committed gets its webhook even if its slot can't be released."""
        self._create_abandoned_job()

        with (
            mock.patch('rq.registry.release_slot', side_effect=ValueError),
            mock.patch.object(Job, 'send_webhooks') as send_webhooks,
        ):
            self.assertRaises(ValueError, self.registry.cleanup)

        send_webhooks.assert_called_once()

    def test_cleanup_retries_job_with_single_connection(self):
        """Retrying an abandoned job doesn't need more than one connection."""
        job = self._create_abandoned_job(retry=Retry(max=1))
        pool_kwargs = {**self.connection.connection_pool.connection_kwargs, 'max_connections': 1}
        connection = Redis(connection_pool=ConnectionPool(**pool_kwargs))

        StartedJobRegistry(connection=connection).cleanup()

        self.assertEqual(self.queue.get_job_ids(), [job.id])

    def test_cleanup_checks_job_again_when_it_changes_before_commit(self):
        """A job that changes right before the commit is only written to if it's still abandoned."""
        retry_job = Job.retry

        for is_replaced in (False, True):
            with self.subTest(is_replaced=is_replaced):
                job = self._create_abandoned_job(retry=Retry(max=2))
                changed = []

                def retry_with_concurrent_change(self_, queue, pipeline):
                    if not changed:
                        changed.append(True)
                        if is_replaced:
                            job.set_status(JobStatus.FINISHED)
                        else:
                            self.connection.hset(job.key, 'worker_name', 'other')
                    retry_job(self_, queue, pipeline)

                with mock.patch.object(Job, 'retry', retry_with_concurrent_change):
                    self.registry.cleanup()

                job.refresh()
                self.assertEqual(self.queue.get_job_ids(), [] if is_replaced else [job.id])
                self.assertEqual(job.get_status(), JobStatus.FINISHED if is_replaced else JobStatus.QUEUED)
                self.assertEqual(job.retries_left, 2 if is_replaced else 1)
                self.queue.empty()

    def test_cleanup_leaves_job_alone_when_its_execution_is_renewed(self):
        """A job whose worker sends a late heartbeat during cleanup isn't abandoned."""
        for retry in (Retry(max=1), None):
            with self.subTest(retry=retry):
                job = self._create_abandoned_job(retry=retry)
                entry = f'{job.id}:execution_id'

                def renew_execution(*args):
                    self.connection.zadd(self.registry.key, {entry: current_timestamp() + 60}, xx=True)

                with mock.patch('rq.registry.execute_failure_callback', side_effect=renew_execution):
                    self.registry.cleanup()

                self.assertEqual(job.get_status(), JobStatus.STARTED)
                self.assertEqual(self.queue.get_job_ids(), [])
                self.assertNotIn(job, self.queue.failed_job_registry)
                self.assertEqual(self.registry.get_job_ids(cleanup=False), [job.id])
                self.connection.zrem(self.registry.key, entry)

    def test_cleanup_sends_webhooks_after_handling_all_jobs(self):
        """A slow webhook doesn't delay the recovery of other abandoned jobs."""
        jobs = [self._create_abandoned_job() for _ in range(2)]
        statuses = []

        def send_webhooks(*args, **kwargs):
            statuses.append([job.get_status() for job in jobs])

        with mock.patch.object(Job, 'send_webhooks', side_effect=send_webhooks):
            self.registry.cleanup()

        self.assertEqual(statuses, [[JobStatus.FAILED, JobStatus.FAILED]] * 2)

    def test_cleanup_sends_webhooks_when_a_later_job_raises(self):
        """The webhooks of jobs that are already failed are sent even if cleanup doesn't finish."""
        for _ in range(2):
            self._create_abandoned_job()
        exception_handler = mock.Mock(side_effect=[True, ValueError()])

        with mock.patch.object(Job, 'send_webhooks') as send_webhooks:
            with self.assertRaises(ValueError):
                self.registry.cleanup(exception_handlers=[exception_handler])

        send_webhooks.assert_called_once()
        self.assertFalse(self.connection.exists(self.registry.cleanup_lock_key))

    def test_cleanup_handles_job_with_multiple_expired_executions_once(self):
        """A job with several expired executions is only retried once."""
        job = self._create_abandoned_job(retry=Retry(max=2))
        self.connection.zadd(self.registry.key, {f'{job.id}:execution_2': 2})

        self.registry.cleanup()

        self.assertEqual(self.queue.get_job_ids(), [job.id])
        self.assertEqual(self.registry.get_job_ids(cleanup=False), [])

    def test_cleanup_continues_when_failure_callback_raises(self):
        """A raising failure callback must not stop the job from being moved to the
        FailedJobRegistry."""
        failed_job_registry = FailedJobRegistry(connection=self.connection)
        job = self.queue.enqueue(say_hello)
        job.set_status(JobStatus.STARTED)
        self.connection.zadd(self.registry.key, {f'{job.id}:execution_id': 1})

        with mock.patch('rq.registry.execute_failure_callback', side_effect=Exception()):
            self.registry.cleanup()

        self.assertIn(job.id, failed_job_registry)
        self.assertNotIn(job, self.registry)

    def test_enqueue_dependents_when_parent_job_is_abandoned(self):
        """Enqueuing parent job's dependencies after moving it to FailedJobRegistry due to AbandonedJobError."""
        queue = Queue(connection=self.connection)
        worker = Worker([queue])
        failed_job_registry = FailedJobRegistry(connection=self.connection)
        finished_job_registry = FinishedJobRegistry(connection=self.connection)
        deferred_job_registry = DeferredJobRegistry(connection=self.connection)

        parent_job = queue.enqueue(say_hello)
        job_to_be_executed = queue.enqueue_call(say_hello, depends_on=Dependency(jobs=[parent_job], allow_failure=True))
        job_not_to_be_executed = queue.enqueue_call(
            say_hello, depends_on=Dependency(jobs=[parent_job], allow_failure=False)
        )
        self.assertIn(job_to_be_executed, deferred_job_registry)
        self.assertIn(job_not_to_be_executed, deferred_job_registry)

        self.connection.zadd(self.registry.key, {f'{parent_job.id}:execution': 2})
        queue.remove(parent_job.id)
        parent_job.set_status(JobStatus.STARTED)

        with mock.patch('rq.registry.execute_failure_callback') as mocked:
            self.registry.cleanup()
            mocked.assert_called_once_with(parent_job, queue.death_penalty_class, AbandonedJobError, ANY, ANY)

        # check that parent job was moved to FailedJobRegistry and has correct status
        self.assertIn(parent_job, failed_job_registry)
        self.assertNotIn(parent_job, self.registry)
        self.assertTrue(parent_job.is_failed)

        # check that only job_to_be_executed has been queued and executed
        self.assertEqual(len(queue.get_job_ids()), 1)
        self.assertTrue(job_to_be_executed.is_queued)
        self.assertFalse(job_not_to_be_executed.is_queued)

        worker.work(burst=True)
        self.assertTrue(job_to_be_executed.is_finished)
        self.assertNotIn(job_to_be_executed, deferred_job_registry)
        self.assertIn(job_to_be_executed, finished_job_registry)

        self.assertFalse(job_not_to_be_executed.is_finished)
        self.assertNotIn(job_not_to_be_executed, finished_job_registry)

    def test_warnings_on_add_remove_and_exception(self):
        """Test backwards compatibility of the .add and .remove methods for
        the StartedJobRegistry."""
        with pytest.raises(NotImplementedError):
            self.registry.add('job_id')

        with pytest.raises(NotImplementedError):
            self.registry.remove('job_id')
