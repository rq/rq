import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from redis import WatchError
from redis.client import Pipeline

from rq.exceptions import DuplicateJobError, InvalidJobOperation
from rq.executions import Execution, ExecutionRegistry
from rq.job import Job, JobStatus, Retry
from rq.queue import Queue
from rq.rate_limit import RateLimit, RateLimitMode, RateLimitRegistry, release_slot
from rq.registry import ScheduledJobRegistry, StartedJobRegistry
from rq.repeat import Repeat
from rq.scheduler import RQScheduler
from rq.time_based_rate_limit import TIME_BASED_HORIZON_MS, time_based_key
from rq.utils import now
from rq.worker import SimpleWorker
from tests import RQTestCase
from tests.fixtures import CustomJob, div_by_zero, returns_retry, returns_retry_with_delay, say_hello


class TestRateLimit(unittest.TestCase):
    def test_init(self):
        """RateLimit can be created with valid key and concurrency."""
        rl = RateLimit(key='test', concurrency=2)
        self.assertEqual(rl.key, 'test')
        self.assertEqual(rl.concurrency, 2)
        self.assertEqual(rl.mode, RateLimitMode.CONCURRENCY)

    def test_empty_key_raises(self):
        """RateLimit raises ValueError for empty key."""
        with self.assertRaises(ValueError):
            RateLimit(key='', concurrency=1)

    def test_invalid_concurrency_raises(self):
        """RateLimit raises ValueError for concurrency that isn't an integer >= 1."""
        with self.assertRaises(ValueError):
            RateLimit(key='test', concurrency=0)
        with self.assertRaises(ValueError):
            RateLimit(key='test', concurrency=-1)
        with self.assertRaises(ValueError):
            RateLimit(key='test', concurrency=1.5)

    def test_time_based_mode(self):
        """Time-based mode derives a whole-millisecond interval, rounded up."""
        rate_limit = RateLimit('test', max=10, duration=1)
        self.assertEqual(rate_limit.mode, RateLimitMode.TIME_BASED)
        self.assertIsNone(rate_limit.concurrency)
        self.assertEqual(rate_limit.interval_ms, 100)
        self.assertEqual(RateLimit('test', max=3, duration=timedelta(seconds=1)).interval_ms, 334)

        self.assertEqual(RateLimit('test', max=1, duration=0.1).interval_ms, 100)
        # 0.75 µs rounds to 1 µs, then up to 1 ms
        self.assertEqual(RateLimit('test', max=1, duration=0.75e-6).interval_ms, 1)

    def test_invalid_time_based_mode_raises(self):
        """Mixed modes, booleans and out-of-range durations raise ValueError."""
        with self.assertRaises(ValueError):
            RateLimit('test', concurrency=2, max=10, duration=1)
        with self.assertRaises(ValueError):
            RateLimit('test', max=True, duration=1)
        with self.assertRaises(ValueError):
            RateLimit('test', max=1, duration=True)
        with self.assertRaises(ValueError):
            RateLimit('test', max=10, duration=-1)
        # 0.4 µs rounds to 0
        with self.assertRaises(ValueError):
            RateLimit('test', max=1, duration=0.4e-6)
        with self.assertRaises(ValueError):
            RateLimit('test', max=1, duration=timedelta(milliseconds=TIME_BASED_HORIZON_MS))


class TestRateLimitJob(RQTestCase):
    """Test rate limit fields on Job."""

    def test_rate_limit_job_persistence(self):
        """Rate limit fields survive save/fetch round-trip."""
        job = Job.create(func='tests.fixtures.say_hello', connection=self.connection)
        job.rate_limit_key = 'my_key'
        job.rate_limit_concurrency = 3
        job.save()

        fetched = Job.fetch(job.id, connection=self.connection)
        self.assertEqual(fetched.rate_limit_key, 'my_key')
        self.assertEqual(fetched.rate_limit_concurrency, 3)

        queue = Queue(connection=self.connection)
        time_based_job = queue.create_job(say_hello, rate_limit=RateLimit('my_key', max=3, duration=1))
        time_based_job.save()

        fetched = Job.fetch(time_based_job.id, connection=self.connection)
        self.assertEqual(fetched.rate_limit_key, 'my_key')
        self.assertIsNone(fetched.rate_limit_concurrency)
        self.assertEqual(fetched.rate_limit_interval_ms, 334)

    def test_has_rate_limit(self):
        """Predicates distinguish concurrency, time and no rate limit."""
        job = Job.create(func='tests.fixtures.say_hello', connection=self.connection)
        job.rate_limit_key = 'key'
        self.assertFalse(job.has_rate_limit)
        self.assertFalse(job.has_concurrency_rate_limit)
        self.assertFalse(job.has_time_based_rate_limit)

        job.rate_limit_concurrency = 2
        self.assertTrue(job.has_rate_limit)
        self.assertTrue(job.has_concurrency_rate_limit)
        self.assertFalse(job.has_time_based_rate_limit)

        job.rate_limit_concurrency = None
        job.rate_limit_interval_ms = 100
        self.assertTrue(job.has_rate_limit)
        self.assertFalse(job.has_concurrency_rate_limit)
        self.assertTrue(job.has_time_based_rate_limit)

    def test_release_slot(self):
        """A rate-limited job releases its slot unless queued or started, returning the promoted job ids."""
        registry = RateLimitRegistry(key='key', connection=self.connection)
        waiting_job = Job.create(
            func='tests.fixtures.say_hello', connection=self.connection, origin='default', status=JobStatus.RATE_LIMITED
        )
        waiting_job.rate_limit_key = 'key'
        waiting_job.rate_limit_concurrency = 1
        waiting_job.save()
        with self.connection.pipeline() as pipe:
            registry.register(1, pipe)
            registry.add_to_rate_limited(waiting_job.id, pipe)
            pipe.execute()

        job = Job.create(func='tests.fixtures.say_hello', connection=self.connection)
        job.rate_limit_key = 'key'
        job.rate_limit_concurrency = 1
        self.connection.zadd(registry.allowed_key, {job.id: 1})

        job.set_status(JobStatus.QUEUED)
        release_slot(job)
        self.assertIn(job.id, registry.get_allowed_job_ids())

        job.set_status(JobStatus.STARTED)
        release_slot(job)
        self.assertIn(job.id, registry.get_allowed_job_ids())

        job.set_status(JobStatus.FINISHED)
        self.assertEqual(release_slot(job), [waiting_job.id])
        self.assertNotIn(job.id, registry.get_allowed_job_ids())

        self.connection.zadd(registry.allowed_key, {job.id: 1})
        job.set_status(JobStatus.SCHEDULED)
        release_slot(job)
        self.assertNotIn(job.id, registry.get_allowed_job_ids())

        unlimited_job = Job.create(
            func='tests.fixtures.say_hello', connection=self.connection, status=JobStatus.FINISHED
        )
        self.assertEqual(release_slot(unlimited_job), [])


class TestRateLimitRegistry(RQTestCase):
    """Test the RateLimitRegistry class."""

    def setUp(self):
        super().setUp()
        self.rate_limit_registry = RateLimitRegistry(key='test', connection=self.connection)
        with self.connection.pipeline() as pipe:
            self.rate_limit_registry.register(2, pipe)
            pipe.execute()
        self.queue = Queue('default', connection=self.connection)

    def _add_to_rate_limited(self, job_id, timestamp=None):
        """Helper to add a job to the rate_limited set using a pipeline."""
        with self.connection.pipeline() as pipe:
            self.rate_limit_registry.add_to_rate_limited(job_id, pipe, timestamp=timestamp)
            pipe.execute()

    def _make_job(self, status: JobStatus, origin: str = 'default') -> Job:
        """Helper to create and save a job with the given status."""
        job = Job.create(func='tests.fixtures.say_hello', connection=self.connection, origin=origin, status=status)
        job.save()
        return job

    def test_add_to_rate_limited(self):
        """Jobs added to rate_limited are ordered by timestamp."""
        self._add_to_rate_limited('job1', timestamp=1)
        self._add_to_rate_limited('job2', timestamp=2)
        self._add_to_rate_limited('job3', timestamp=3)
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_ids(), ['job1', 'job2', 'job3'])

    def test_subsecond_waiters_are_promoted_in_enqueue_order(self):
        """Distinct enqueue times within a second must not be ordered by job ID."""
        job_ids = ['job-z', 'job-m', 'job-a']
        for job_id in job_ids:
            job = Job.create(
                func='tests.fixtures.say_hello',
                id=job_id,
                connection=self.connection,
                origin='default',
                status=JobStatus.RATE_LIMITED,
            )
            job.save()
        enqueue_times = [
            datetime(2026, 11, 22, 12, 0, 0, microsecond, timezone.utc) for microsecond in (100000, 200000, 300000)
        ]
        with (
            mock.patch('rq.utils.now', side_effect=enqueue_times),
            mock.patch('rq.rate_limit.now', side_effect=enqueue_times),
        ):
            for job_id in job_ids:
                self._add_to_rate_limited(job_id)

        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_ids(), job_ids)
        self.assertEqual(self.rate_limit_registry.acquire_and_enqueue(concurrency=2), job_ids[:2])
        self.assertEqual(self.queue.job_ids, job_ids[:2])
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_ids(), job_ids[2:])

    def test_acquire_and_enqueue(self):
        """acquire_and_enqueue enqueues a rate_limited job when capacity is available,
        returns [] when at capacity or no rate_limited jobs."""
        # No rate_limited jobs, nothing happens
        result = self.rate_limit_registry.acquire_and_enqueue(concurrency=2)
        self.assertEqual(result, [])

        job = self._make_job(status=JobStatus.RATE_LIMITED)

        self._add_to_rate_limited(job.id)
        result = self.rate_limit_registry.acquire_and_enqueue(concurrency=2)

        self.assertEqual(result, [job.id])
        self.assertEqual(self.rate_limit_registry.get_allowed_job_count(), 1)
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_count(), 0)
        self.assertIn(job.id, self.rate_limit_registry.get_allowed_job_ids())
        self.assertIn(job.id, self.queue.job_ids)
        self.assertEqual(job.get_status(), 'queued')
        self.assertIsNotNone(self.connection.hget(job.key, 'enqueued_at'))

        # Now fill allowed set to capacity and verify nothing is enqueued
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'allowed2': 2})
        self._add_to_rate_limited('job2')
        result = self.rate_limit_registry.acquire_and_enqueue(concurrency=2)

        self.assertEqual(result, [])
        self.assertEqual(self.rate_limit_registry.get_allowed_job_count(), 2)
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_count(), 1)

    def test_acquire_and_enqueue_fills_free_slots_oldest_first(self):
        """acquire_and_enqueue promotes the oldest waiting jobs until the key is full,
        skipping stale entries."""
        job1 = self._make_job(status=JobStatus.RATE_LIMITED)
        job2 = self._make_job(status=JobStatus.RATE_LIMITED)
        job3 = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited('missing', timestamp=1)
        self._add_to_rate_limited(job1.id, timestamp=2)
        self._add_to_rate_limited(job2.id, timestamp=3)
        self._add_to_rate_limited(job3.id, timestamp=4)

        result = self.rate_limit_registry.acquire_and_enqueue(concurrency=2)
        self.assertEqual(result, [job1.id, job2.id])
        self.assertEqual(self.queue.job_ids, [job1.id, job2.id])
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_ids(), [job3.id])

    def test_release_and_enqueue(self):
        """release_and_enqueue removes from allowed and enqueues next rate_limited job."""
        # Releasing a nonexistent job is a no-op
        result = self.rate_limit_registry.release_and_enqueue('nonexistent')
        self.assertEqual(result, [])

        # Releasing with no rate_limited jobs returns []
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'allowed1': 1})
        result = self.rate_limit_registry.release_and_enqueue('allowed1')
        self.assertEqual(result, [])
        self.assertEqual(self.rate_limit_registry.get_allowed_job_count(), 0)

        # Releasing with a rate_limited job enqueues it
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'allowed2': 1})
        job = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited(job.id)

        result = self.rate_limit_registry.release_and_enqueue('allowed2')
        self.assertEqual(result, [job.id])
        self.assertNotIn('allowed2', self.rate_limit_registry.get_allowed_job_ids())
        self.assertIn(job.id, self.rate_limit_registry.get_allowed_job_ids())
        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_count(), 0)
        self.assertIn(job.id, self.queue.job_ids)
        self.assertEqual(job.get_status(), 'queued')
        self.assertIsNotNone(self.connection.hget(job.key, 'enqueued_at'))

    def test_cancel_allowed_job(self):
        """cancel removes an allowed job and enqueues the next rate_limited job."""
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'allowed1': 1})

        job2 = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited(job2.id)

        result = self.rate_limit_registry.cancel('allowed1')

        self.assertEqual(result, [job2.id])
        self.assertNotIn('allowed1', self.rate_limit_registry.get_allowed_job_ids())
        self.assertIn(job2.id, self.rate_limit_registry.get_allowed_job_ids())

    def test_cancel_rate_limited_job(self):
        """cancel removes a rate_limited job. It holds no slot, so nothing is promoted, even into a spare slot."""
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'allowed1': 1})
        self._add_to_rate_limited('rate_limited1')
        waiting_job = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited(waiting_job.id)

        self.rate_limit_registry.cancel('rate_limited1')

        self.assertEqual(self.rate_limit_registry.get_rate_limited_job_ids(), [waiting_job.id])

    def test_cancel_nonexistent_job(self):
        """cancel is a no-op for jobs not in any set."""
        result = self.rate_limit_registry.cancel('nonexistent')
        self.assertEqual(result, [])

    def test_cleanup_releases_missing_allowed_job(self):
        """cleanup() frees an allowed slot whose job no longer exists."""
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'gone': 1})

        self.rate_limit_registry.cleanup()

        self.assertNotIn('gone', self.rate_limit_registry.get_allowed_job_ids())

    def test_cleanup_releases_terminal_allowed_jobs(self):
        """cleanup() frees allowed slots held by jobs in a terminal state."""
        finished_job = self._make_job(status=JobStatus.FINISHED)
        failed_job = self._make_job(status=JobStatus.FAILED)
        canceled_job = self._make_job(status=JobStatus.CANCELED)
        stopped_job = self._make_job(status=JobStatus.STOPPED)
        self.connection.zadd(
            self.rate_limit_registry.allowed_key,
            {finished_job.id: 1, failed_job.id: 2, canceled_job.id: 3, stopped_job.id: 4},
        )

        self.rate_limit_registry.cleanup()

        allowed_ids = self.rate_limit_registry.get_allowed_job_ids()
        self.assertNotIn(finished_job.id, allowed_ids)
        self.assertNotIn(failed_job.id, allowed_ids)
        self.assertNotIn(canceled_job.id, allowed_ids)
        self.assertNotIn(stopped_job.id, allowed_ids)

    def test_cleanup_releases_scheduled_allowed_job(self):
        """cleanup() frees an allowed slot held by a scheduled job (a delayed
        retry whose slot release failed); a terminal-only check would miss it."""
        scheduled_job = self._make_job(status=JobStatus.SCHEDULED)
        self.connection.zadd(self.rate_limit_registry.allowed_key, {scheduled_job.id: 1})

        self.rate_limit_registry.cleanup()

        self.assertNotIn(scheduled_job.id, self.rate_limit_registry.get_allowed_job_ids())

    def test_cleanup_releases_malformed_status_allowed_jobs(self):
        """cleanup() frees allowed slots with a malformed or missing status
        without crashing (no full Job hydration)."""
        bogus_status_job = self._make_job(status=JobStatus.QUEUED)
        self.connection.hset(bogus_status_job.key, 'status', 'bogus')
        missing_status_job = self._make_job(status=JobStatus.QUEUED)
        self.connection.hdel(missing_status_job.key, 'status')
        self.connection.zadd(self.rate_limit_registry.allowed_key, {bogus_status_job.id: 1, missing_status_job.id: 2})

        self.rate_limit_registry.cleanup()

        allowed_ids = self.rate_limit_registry.get_allowed_job_ids()
        self.assertNotIn(bogus_status_job.id, allowed_ids)
        self.assertNotIn(missing_status_job.id, allowed_ids)

    def test_cleanup_keeps_legitimately_allowed_jobs(self):
        """cleanup() does not evict jobs that are queued or started."""
        queued_job = self._make_job(status=JobStatus.QUEUED)
        started_job = self._make_job(status=JobStatus.STARTED)
        self.connection.zadd(self.rate_limit_registry.allowed_key, {queued_job.id: 1, started_job.id: 2})

        self.rate_limit_registry.cleanup()

        allowed_ids = self.rate_limit_registry.get_allowed_job_ids()
        self.assertIn(queued_job.id, allowed_ids)
        self.assertIn(started_job.id, allowed_ids)

    def test_cleanup_promotes_rate_limited_after_releasing_stale_allowed(self):
        """Freeing a stale allowed slot makes room to promote a rate_limited job."""
        registry = RateLimitRegistry(key='solo', connection=self.connection)
        with self.connection.pipeline() as pipe:
            registry.register(1, pipe)
            pipe.execute()

        self.connection.zadd(registry.allowed_key, {'gone': 1})
        rate_limited_job = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited_for(registry, rate_limited_job.id)

        registry.cleanup()

        self.assertNotIn('gone', registry.get_allowed_job_ids())
        self.assertIn(rate_limited_job.id, registry.get_allowed_job_ids())
        self.assertEqual(registry.get_rate_limited_job_count(), 0)
        self.assertIn(rate_limited_job.id, self.queue.job_ids)
        self.assertEqual(rate_limited_job.get_status(), JobStatus.QUEUED)

    def test_release_stale_and_enqueue(self):
        """release_stale_and_enqueue keeps the slot of a queued or started job and
        releases it otherwise, promoting the next rate_limited job."""
        registry = self.rate_limit_registry  # concurrency 2
        queued_job = self._make_job(status=JobStatus.QUEUED)
        started_job = self._make_job(status=JobStatus.STARTED)
        waiting_job = self._make_job(status=JobStatus.RATE_LIMITED)
        self.connection.zadd(registry.allowed_key, {queued_job.id: 1, started_job.id: 2})
        self._add_to_rate_limited(waiting_job.id)

        self.assertEqual(registry.release_stale_and_enqueue(queued_job.id), [])
        self.assertEqual(registry.get_allowed_job_ids(), [queued_job.id, started_job.id])

        self.assertEqual(registry.release_stale_and_enqueue(started_job.id), [])
        self.assertEqual(registry.get_allowed_job_ids(), [queued_job.id, started_job.id])

        self.connection.hset(started_job.key, 'status', JobStatus.FAILED)
        self.assertEqual(registry.release_stale_and_enqueue(started_job.id), [waiting_job.id])
        self.assertEqual(registry.get_allowed_job_ids(), [queued_job.id, waiting_job.id])

    def test_cleanup_keeps_slot_reacquired_after_status_read(self):
        """A job that re-acquires its slot after cleanup reads its stale status keeps the slot."""
        registry = RateLimitRegistry(key='solo', connection=self.connection)
        with self.connection.pipeline() as pipe:
            registry.register(1, pipe)
            pipe.execute()

        reacquired_job = self._make_job(status=JobStatus.SCHEDULED)
        waiting_job = self._make_job(status=JobStatus.RATE_LIMITED)
        self.connection.zadd(registry.allowed_key, {reacquired_job.id: 1})
        self._add_to_rate_limited_for(registry, waiting_job.id)

        original_execute = Pipeline.execute

        # Mark the job queued right after cleanup's status read, as if it re-acquired its slot.
        def execute_then_mark_queued(self_pipe, *args, **kwargs):
            result = original_execute(self_pipe, *args, **kwargs)
            self.connection.hset(reacquired_job.key, 'status', JobStatus.QUEUED)
            return result

        with mock.patch('redis.client.Pipeline.execute', execute_then_mark_queued):
            registry.cleanup()

        self.assertEqual(registry.get_allowed_job_ids(), [reacquired_job.id])

    def test_cleanup_skips_non_rate_limited_entry(self):
        """A rate_limited entry that can't be promoted — a stale id with no job hash,
        or a job in a non-rate_limited state (e.g. canceled) — is pruned without being
        promoted or crashing; the next valid rate_limited job is still promoted."""
        registry = RateLimitRegistry(key='solo', connection=self.connection)
        with self.connection.pipeline() as pipe:
            registry.register(1, pipe)
            pipe.execute()

        canceled_job = self._make_job(status=JobStatus.CANCELED)
        rate_limited_job = self._make_job(status=JobStatus.RATE_LIMITED)
        self._add_to_rate_limited_for(registry, 'stale-missing-hash', timestamp=1)
        self._add_to_rate_limited_for(registry, canceled_job.id, timestamp=2)
        self._add_to_rate_limited_for(registry, rate_limited_job.id, timestamp=3)

        registry.cleanup()

        self.assertNotIn('stale-missing-hash', registry.get_rate_limited_job_ids())
        self.assertNotIn(canceled_job.id, registry.get_rate_limited_job_ids())
        self.assertNotIn(canceled_job.id, registry.get_allowed_job_ids())
        self.assertNotIn(canceled_job.id, self.queue.job_ids)
        self.assertIn(rate_limited_job.id, registry.get_allowed_job_ids())
        self.assertIn(rate_limited_job.id, self.queue.job_ids)

    def test_cleanup_removes_registry_with_only_stale_allowed(self):
        """cleanup() deletes the registry when allowed holds only stale ids and
        rate_limited is empty."""
        self.connection.zadd(self.rate_limit_registry.allowed_key, {'gone1': 1, 'gone2': 2})

        self.rate_limit_registry.cleanup()

        self.assertEqual(RateLimitRegistry.all(self.connection), [])
        self.assertFalse(self.connection.sismember(RateLimitRegistry.rl_keys_key, 'test'))
        self.assertFalse(self.connection.exists(self.rate_limit_registry.config_key))

    def _add_to_rate_limited_for(self, registry, job_id, timestamp=None):
        """Helper to add a job to a given registry's rate_limited set."""
        with self.connection.pipeline() as pipe:
            registry.add_to_rate_limited(job_id, pipe, timestamp=timestamp)
            pipe.execute()

    def test_different_keys_are_independent(self):
        """Registries with different keys don't interfere with each other."""
        registry_a = RateLimitRegistry(key='key_a', connection=self.connection)
        registry_b = RateLimitRegistry(key='key_b', connection=self.connection)

        job_a = self._make_job(status=JobStatus.RATE_LIMITED)
        job_b = self._make_job(status=JobStatus.RATE_LIMITED)

        with self.connection.pipeline() as pipe:
            registry_a.add_to_rate_limited(job_a.id, pipe)
            registry_b.add_to_rate_limited(job_b.id, pipe)
            pipe.execute()

        # Fill key_a to capacity
        self.connection.zadd(registry_a.allowed_key, {'x': 1})
        result_a = registry_a.acquire_and_enqueue(concurrency=1)
        # key_a is full, should not enqueue
        self.assertEqual(result_a, [])

        # key_b still has capacity
        result_b = registry_b.acquire_and_enqueue(concurrency=1)
        self.assertEqual(result_b, [job_b.id])


class TestRateLimitEnqueue(RQTestCase):
    """Test rate limiting through Queue.enqueue()."""

    def setUp(self):
        super().setUp()
        self.queue = Queue('default', connection=self.connection)

    def test_rate_limit_rejected_on_sync_queue(self):
        """RateLimit is not supported on synchronous (is_async=False) queues."""
        sync_queue = Queue('default', connection=self.connection, is_async=False)
        with self.assertRaises(ValueError):
            sync_queue.enqueue(say_hello, rate_limit=RateLimit(key='test', concurrency=1))

    def test_rate_limit_requires_default_key_prefixes(self):
        """Rate-limited jobs are rejected when the job or queue class overrides its key prefix."""

        class PrefixedJob(Job):
            redis_job_namespace_prefix = 'custom:job:'

        class PrefixedQueue(Queue):
            redis_queue_namespace_prefix = 'custom:queue:'

        rate_limit = RateLimit(key='test', concurrency=1)

        # Custom job prefix, via enqueue()
        queue = Queue('default', connection=self.connection, job_class=PrefixedJob)
        with self.assertRaises(ValueError):
            queue.enqueue(say_hello, job_id='rl', rate_limit=rate_limit)
        self.assertFalse(self.connection.exists(PrefixedJob.key_for('rl')))

        # Custom queue prefix, via enqueue_at()
        prefixed_queue = PrefixedQueue('default', connection=self.connection)
        with self.assertRaises(ValueError):
            prefixed_queue.enqueue_at(datetime(2100, 1, 1), say_hello, job_id='rl', rate_limit=rate_limit)
        self.assertFalse(self.connection.exists(Job.key_for('rl')))
        self.assertEqual(ScheduledJobRegistry(queue=prefixed_queue).count, 0)

        # A job subclass that keeps the default prefix is accepted
        queue = Queue('default', connection=self.connection, job_class=CustomJob)
        job = queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job.get_status(refresh=False), JobStatus.QUEUED)
        self.assertEqual(queue.job_ids, [job.id])

    def test_promotion_uses_base_class_namespace_prefixes(self):
        """Promotion and cleanup use the prefixes set on the base Job and Queue classes."""
        rate_limit = RateLimit(key='test', concurrency=1)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        with (
            mock.patch.object(Job, 'redis_job_namespace_prefix', 'custom:job:'),
            mock.patch.object(Queue, 'redis_queue_namespace_prefix', 'custom:queue:'),
        ):
            queue = Queue('default', connection=self.connection)
            job_1 = queue.enqueue(say_hello, rate_limit=rate_limit)
            job_2 = queue.enqueue(say_hello, rate_limit=rate_limit)
            self.assertEqual(queue.job_ids, [job_1.id])

            self.assertEqual(registry.release_and_enqueue(job_1.id), [job_2.id])
            self.assertEqual(queue.job_ids, [job_1.id, job_2.id])

            registry.cleanup()
            self.assertEqual(registry.get_allowed_job_ids(), [job_2.id])

    def test_enqueue_with_rate_limit(self):
        """Jobs exceeding concurrency limit are deferred, others are queued."""
        rate_limit = RateLimit(key='test', concurrency=2)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        job3 = self.queue.enqueue(say_hello, rate_limit=rate_limit)

        # A job that immediately acquires capacity returns an object already
        # reflecting QUEUED status and enqueued_at — no refresh() needed.
        self.assertEqual(job1.get_status(refresh=False), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(refresh=False), JobStatus.QUEUED)
        self.assertEqual(job3.get_status(refresh=False), JobStatus.RATE_LIMITED)
        self.assertIsNotNone(job1.enqueued_at)

        # Verify rate limit fields are persisted
        self.assertTrue(job1.has_rate_limit)
        self.assertEqual(job1.rate_limit_key, 'test')
        self.assertEqual(job1.rate_limit_concurrency, 2)

        # Verify the registry state
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(registry.get_allowed_job_count(), 2)
        self.assertEqual(registry.get_rate_limited_job_count(), 1)

        # Only the first 2 jobs should be in the queue
        self.assertEqual(len(self.queue.job_ids), 2)

    def test_enqueue_at_front_promotes_to_queue_front(self):
        """at_front promotes a rate-limited job to the front of its queue; the default is the back."""
        rate_limit = RateLimit(key='test', concurrency=5)

        back_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        front_job = self.queue.enqueue(say_hello, rate_limit=rate_limit, at_front=True)

        self.assertEqual(front_job.get_status(refresh=False), JobStatus.QUEUED)
        self.assertEqual(self.queue.job_ids, [front_job.id, back_job.id])

    def test_enqueue_with_rate_limit_and_dependencies(self):
        """Rate limit check happens after dependencies are met."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # First job takes the only slot
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)

        # Second job depends on job1 and also has rate limit
        job2 = self.queue.enqueue(say_hello, depends_on=job1, rate_limit=rate_limit)
        # Should be deferred due to dependency (not rate limit)
        self.assertEqual(job2.get_status(), JobStatus.DEFERRED)

        # Simulate job1 completion: enqueue dependents
        job1._status = JobStatus.FINISHED
        job1.save()
        self.queue.enqueue_dependents(job1)

        # job2's dependency is met, but rate limit slot is still held by job1
        # in the allowed set. So job2 should go to RL rate_limited.
        registry = RateLimitRegistry(key='test', connection=self.connection)
        # job1 is still in allowed (not released yet), job2 should be rate_limited
        self.assertEqual(registry.get_allowed_job_count(), 1)
        self.assertEqual(registry.get_rate_limited_job_count(), 1)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

    def test_enqueue_registers_rate_limiter(self):
        """Enqueueing a rate-limited job registers the key in rq:rate-limiters."""
        rate_limit = RateLimit(key='my_key', concurrency=3)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)

        registries = RateLimitRegistry.all(self.connection)
        self.assertEqual(len(registries), 1)
        self.assertEqual(registries[0].key, 'my_key')
        self.assertEqual(registries[0].concurrency, 3)

    def test_cleanup_removes_empty_registry(self):
        """cleanup() removes registry from rq:rate-limiters when both sets are empty."""
        rate_limit = RateLimit(key='test', concurrency=1)
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit)

        # Registry should be registered
        self.assertEqual(len(RateLimitRegistry.all(self.connection)), 1)

        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Active set has the job, cleanup should not remove
        registry.cleanup()
        self.assertEqual(len(RateLimitRegistry.all(self.connection)), 1)

        # Remove the job from allowed to simulate completion
        self.connection.zrem(registry.allowed_key, job.id)
        registry.cleanup()

        # Registry should be removed since both sets are empty
        self.assertEqual(len(RateLimitRegistry.all(self.connection)), 0)

    def test_cleanup_enqueues_stuck_rate_limited_jobs(self):
        """cleanup() enqueues rate_limited jobs when there is capacity."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # Enqueue 2 jobs: first gets queued, second is rate limited
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Simulate job1 completing but release not happening (e.g., worker crash)
        self.connection.zrem(registry.allowed_key, job1.id)

        # job2 is stuck in rate_limited with capacity available
        self.assertEqual(registry.get_allowed_job_count(), 0)
        self.assertEqual(registry.get_rate_limited_job_count(), 1)

        # cleanup should enqueue job2
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_count(), 1)
        self.assertEqual(registry.get_rate_limited_job_count(), 0)
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)

    def test_release_on_success(self):
        """Completing a rate-limited job releases capacity and enqueues the next rate_limited job."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 completed, job2 should now be enqueued
        self.assertEqual(job1.get_status(), JobStatus.FINISHED)
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        rate_limit_registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(rate_limit_registry.get_allowed_job_count(), 1)
        self.assertIn(job2.id, rate_limit_registry.get_allowed_job_ids())

    def test_release_when_ttl_zero_deletes_job(self):
        """A job deleted on completion (result_ttl=0 or failure_ttl=0) still promotes
        the next rate_limited job."""
        rate_limit = RateLimit(key='test', concurrency=1)
        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Success with result_ttl=0
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit, result_ttl=0)
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        SimpleWorker([self.queue], connection=self.connection).work(max_jobs=1)
        self.assertFalse(self.connection.exists(job.key))
        self.assertEqual(waiting_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

        self.connection.flushdb()

        # Failure with failure_ttl=0
        job = self.queue.enqueue(div_by_zero, rate_limit=rate_limit, failure_ttl=0)
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        SimpleWorker([self.queue], connection=self.connection).work(max_jobs=1)
        self.assertFalse(self.connection.exists(job.key))
        self.assertEqual(waiting_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

        self.connection.flushdb()

        # Returned Retry exhausted with failure_ttl=0: the first run retries, the second fails.
        job = self.queue.enqueue(returns_retry, rate_limit=rate_limit, failure_ttl=0)
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        SimpleWorker([self.queue], connection=self.connection).work(max_jobs=2)
        self.assertFalse(self.connection.exists(job.key))
        self.assertEqual(waiting_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

        self.connection.flushdb()

        # Abandoned job with failure_ttl=0, failed by StartedJobRegistry.cleanup()
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit, failure_ttl=0)
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.queue.remove(job.id)
        job.set_status(JobStatus.STARTED)
        started_registry = StartedJobRegistry(connection=self.connection)
        execution = Execution(id='execution', job_id=job.id, connection=self.connection)
        with self.connection.pipeline() as pipe:
            started_registry.add_execution(execution, pipe, ttl=0)
            pipe.execute()
        started_registry.cleanup()
        self.assertFalse(self.connection.exists(job.key))
        self.assertEqual(waiting_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

    def test_release_after_aborted_immediate_repeat(self):
        """An aborted success transaction preserves the repeat and its rate limit slot."""
        rate_limit = RateLimit(key='test', concurrency=1)
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit, result_ttl=0, repeat=Repeat(times=1))
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)

        original_execute = Pipeline.execute
        calls = {'n': 0}

        def flaky_execute(self_pipe, *args, **kwargs):
            # Only handle_job_success's transaction watches a key; abort it once.
            if getattr(self_pipe, 'watching', False) and calls['n'] == 0:
                calls['n'] += 1
                # Real Pipeline.execute resets the pipe even on WatchError.
                self_pipe.reset()
                raise WatchError('simulated contention')
            return original_execute(self_pipe, *args, **kwargs)

        with mock.patch('redis.client.Pipeline.execute', flaky_execute):
            SimpleWorker([self.queue], connection=self.connection).work(max_jobs=1)

        self.assertEqual(calls['n'], 1)
        job.refresh()
        self.assertEqual(job.repeats_left, 0)
        self.assertEqual(job.get_status(), JobStatus.QUEUED)
        self.assertEqual(self.queue.get_job_ids(), [job.id])
        self.assertEqual(waiting_job.get_status(), JobStatus.RATE_LIMITED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(registry.get_allowed_job_ids(), [job.id])

        SimpleWorker([self.queue], connection=self.connection).work(max_jobs=1)

        self.assertFalse(self.connection.exists(job.key))
        self.assertEqual(waiting_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

    def test_release_on_failure(self):
        """Failing a rate-limited job releases capacity and enqueues the next rate_limited job."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(div_by_zero, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 failed, job2 should now be enqueued
        self.assertEqual(job1.get_status(), JobStatus.FAILED)
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        rate_limit_registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(rate_limit_registry.get_allowed_job_count(), 1)
        self.assertIn(job2.id, rate_limit_registry.get_allowed_job_ids())

    def test_requeue_waits_for_capacity(self):
        """A requeued rate-limited job waits for a slot instead of bypassing the limiter, and
        its promotion ignores the original front-placement flag."""
        rate_limit = RateLimit(key='test', concurrency=1)
        registry = RateLimitRegistry(key='test', connection=self.connection)

        failed_job = self.queue.enqueue(div_by_zero, 1, rate_limit=rate_limit, at_front=True)
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)
        self.assertEqual(failed_job.get_status(), JobStatus.FAILED)

        blocking_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        plain_job = self.queue.enqueue(say_hello)
        requeued_job = failed_job.requeue()
        self.assertEqual(requeued_job.get_status(refresh=False), JobStatus.RATE_LIMITED)
        self.assertEqual(self.queue.job_ids, [blocking_job.id, plain_job.id])
        self.assertEqual(registry.get_allowed_job_ids(), [blocking_job.id])
        self.assertEqual(registry.get_rate_limited_job_ids(), [failed_job.id])

        # Finishing blocking_job promotes the requeued job to the back of the queue.
        worker.work(max_jobs=1)
        self.assertEqual(failed_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(self.queue.job_ids, [plain_job.id, failed_job.id])
        self.assertEqual(registry.get_allowed_job_ids(), [failed_job.id])

    def test_requeue_at_front(self):
        """requeue(at_front=True) places a rate-limited job at the front of its queue."""
        rate_limit = RateLimit(key='test', concurrency=1)

        failed_job = self.queue.enqueue(div_by_zero, 1, rate_limit=rate_limit)
        SimpleWorker([self.queue], connection=self.connection).work(max_jobs=1)

        plain_job = self.queue.enqueue(say_hello)
        failed_job.requeue(at_front=True)
        self.assertEqual(self.queue.job_ids, [failed_job.id, plain_job.id])

    def test_cancel_removes_from_registry_and_promotes_rate_limited(self):
        """Canceling a rate_limited rate-limited job removes it (without promotion);
        canceling the allowed job frees its slot and promotes the next rate_limited job.
        Promoting job3 — not the older job2 — proves the canceled job2 is gone
        from rate_limited and cannot be resurrected."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # allowed
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        job3 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Canceling a rate_limited job removes it without promoting (it wasn't allowed).
        job2.cancel()
        self.assertNotIn(job2.id, registry.get_rate_limited_job_ids())
        self.assertIn(job1.id, registry.get_allowed_job_ids())

        # Canceling the allowed job frees its slot and promotes the next rate_limited job.
        job1.cancel()
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job3.id, registry.get_allowed_job_ids())
        self.assertEqual(job3.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.CANCELED)

    def test_delete_removes_from_registry_and_promotes_rate_limited(self):
        """Deleting a rate_limited rate-limited job removes it (without promotion);
        deleting the allowed job frees its slot and promotes the next rate_limited job.
        Promoting job3 — not the older job2 — proves the deleted job2 is gone."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # allowed
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        job3 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Deleting a rate_limited job removes it without promoting (it wasn't allowed).
        job2.delete()
        self.assertNotIn(job2.id, registry.get_rate_limited_job_ids())
        self.assertIn(job1.id, registry.get_allowed_job_ids())

        # Deleting the allowed job frees its slot and promotes the next rate_limited job.
        job1.delete()
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job3.id, registry.get_allowed_job_ids())
        self.assertEqual(job3.get_status(), JobStatus.QUEUED)

    def _start_rate_limited_job(self) -> tuple[SimpleWorker, Job, Execution, Job]:
        """Start a job that holds the only slot, with a second job waiting for it.

        Returns the worker, the horse's copy of the started job, its execution and the waiting job.
        """
        rate_limit = RateLimit(key='test', concurrency=1)
        started_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        waiting_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        worker = SimpleWorker([self.queue], connection=self.connection)
        execution = worker.prepare_execution(started_job)
        worker.prepare_job_execution(started_job)
        return worker, started_job, execution, waiting_job

    def test_cancel_started_job_keeps_slot_until_finished(self) -> None:
        """If a started job is canceled, it keeps its slot, even through cleanup, until its horse finishes."""
        worker, started_job, execution, waiting_job = self._start_rate_limited_job()
        registry = RateLimitRegistry(key='test', connection=self.connection)

        Job.fetch(started_job.id, connection=self.connection).cancel()
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_ids(), [started_job.id])

        started_job.ended_at = now()
        worker.handle_job_success(started_job, self.queue, StartedJobRegistry(connection=self.connection), execution)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

    def test_delete_started_job_keeps_slot_until_finished(self) -> None:
        """If a started job is deleted, it keeps its slot, even through cleanup, until its horse finishes."""
        worker, started_job, execution, waiting_job = self._start_rate_limited_job()
        registry = RateLimitRegistry(key='test', connection=self.connection)

        Job.fetch(started_job.id, connection=self.connection).delete()
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_ids(), [started_job.id])

        started_job.ended_at = now()
        worker.handle_job_success(started_job, self.queue, StartedJobRegistry(connection=self.connection), execution)
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

    def test_delete_started_job_with_pipeline_keeps_slot(self) -> None:
        """If a started job is deleted via a pipeline, it keeps its slot, even through cleanup."""
        _, started_job, _, _ = self._start_rate_limited_job()
        registry = RateLimitRegistry(key='test', connection=self.connection)

        pipe = self.connection.pipeline()
        Job.fetch(started_job.id, connection=self.connection).delete(pipeline=pipe)
        pipe.execute()
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_ids(), [started_job.id])

    def test_cancel_started_job_frees_slot_after_execution_expires(self) -> None:
        """If a canceled job's execution expires (e.g. its worker died), cleanup frees its slot."""
        _, started_job, execution, waiting_job = self._start_rate_limited_job()
        registry = RateLimitRegistry(key='test', connection=self.connection)

        Job.fetch(started_job.id, connection=self.connection).cancel()
        self.connection.zadd(ExecutionRegistry(started_job.id, connection=self.connection).key, {execution.id: 1})
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_ids(), [waiting_job.id])

    def test_cancel_with_pipeline_is_disallowed(self):
        """Canceling a rate-limited job with a caller-owned pipeline is forbidden: promotion
        could only run after the caller's EXEC, leaving a freed slot with nobody promoted
        until cleanup, so the combination raises instead."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # allowed
        registry = RateLimitRegistry(key='test', connection=self.connection)

        pipe = self.connection.pipeline()
        with self.assertRaises(InvalidJobOperation):
            job1.cancel(pipeline=pipe)

        # The job is untouched — still allowed, not canceled.
        self.assertIn(job1.id, registry.get_allowed_job_ids())
        self.assertNotEqual(job1.get_status(refresh=True), JobStatus.CANCELED)

    def test_delete_with_pipeline_removes_from_registry(self):
        """Deleting via a caller-owned pipeline drops a rate_limited job, so it cannot be
        resurrected. A deleted allowed job keeps its slot until cleanup releases it."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # allowed
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        job3 = self.queue.enqueue(say_hello, rate_limit=rate_limit)  # rate_limited
        registry = RateLimitRegistry(key='test', connection=self.connection)

        # Delete the rate_limited job via a pipeline → dropped from rate_limited on EXEC.
        pipe = self.connection.pipeline()
        job2.delete(pipeline=pipe)
        pipe.execute()
        self.assertNotIn(job2.id, registry.get_rate_limited_job_ids())
        self.assertIn(job1.id, registry.get_allowed_job_ids())

        # Delete the allowed job via a pipeline → it keeps its slot until cleanup.
        pipe = self.connection.pipeline()
        job1.delete(pipeline=pipe)
        pipe.execute()
        self.assertEqual(registry.get_allowed_job_ids(), [job1.id])

        # Cleanup releases job1's slot and promotes job3 — not the deleted job2 — proving job2 is gone.
        registry.cleanup()
        self.assertEqual(registry.get_allowed_job_ids(), [job3.id])
        self.assertEqual(job3.get_status(), JobStatus.QUEUED)

    def test_enqueue_with_pipeline_is_rejected(self):
        """enqueue() rejects a caller pipeline for rate-limited jobs before buffering anything."""
        rate_limit = RateLimit(key='test', concurrency=1)
        with self.connection.pipeline() as pipe:
            with self.assertRaises(ValueError):
                self.queue.enqueue_call(say_hello, rate_limit=rate_limit, pipeline=pipe)
            self.assertEqual(len(pipe), 0)

    def test_enqueue_rate_limited_job_with_pipeline(self):
        """With a pipeline, _enqueue_rate_limited_job's promotion runs when the pipeline executes."""
        job = self.queue.create_job(say_hello, rate_limit=RateLimit(key='test', concurrency=1))
        with self.connection.pipeline() as pipe:
            self.queue._enqueue_rate_limited_job(job, pipeline=pipe)
            self.assertEqual(self.queue.job_ids, [])
            pipe.execute()
        self.assertEqual(self.queue.job_ids, [job.id])

    def test_release_on_abandoned_job_cleanup(self):
        """When StartedJobRegistry cleans up an abandoned rate-limited job,
        capacity is released and the next rate_limited job is enqueued."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        # Simulate job1 being picked up by a worker that then dies:
        # remove from queue, add to StartedJobRegistry with an expired ttl
        self.queue.remove(job1.id)
        job1.set_status(JobStatus.STARTED)
        started_registry = StartedJobRegistry(connection=self.connection)
        execution = Execution(id='execution', job_id=job1.id, connection=self.connection)
        with self.connection.pipeline() as pipe:
            started_registry.add_execution(execution, pipe, ttl=0)
            pipe.execute()

        # Cleanup should detect the abandoned job, fail it, and release capacity
        started_registry.cleanup()

        self.assertEqual(job1.get_status(), JobStatus.FAILED)
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        rate_limit_registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(rate_limit_registry.get_allowed_job_count(), 1)
        self.assertIn(job2.id, rate_limit_registry.get_allowed_job_ids())


class TestRateLimitScheduledJobs(RQTestCase):
    """Test that scheduled jobs honor rate limits when they become due."""

    def setUp(self):
        super().setUp()
        self.queue = Queue('default', connection=self.connection)

    def _run_scheduler_tick_for_due_job(self, rate_limit):
        """Enqueue a rate-limited job for the past and run one scheduler tick.
        Returns the scheduled job after the tick."""
        scheduled_job = self.queue.enqueue_at(datetime(2019, 1, 1), say_hello, rate_limit=rate_limit)
        scheduler = RQScheduler([self.queue], connection=self.connection)
        scheduler.acquire_locks()
        scheduler.enqueue_scheduled_jobs()
        # ScheduledJobRegistry should be drained.
        self.assertEqual(len(ScheduledJobRegistry(queue=self.queue)), 0)
        return scheduled_job

    def test_scheduled_rate_limited_job_routes_through_registry(self):
        """A due rate-limited job goes through RateLimitRegistry: it lands in allowed
        (and on the queue) when capacity is free, or in rate_limited when capacity is exhausted."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # Capacity free: due job acquires the slot and lands on the queue.
        scheduled_job = self._run_scheduler_tick_for_due_job(rate_limit)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(scheduled_job.get_status(), JobStatus.QUEUED)
        self.assertIn(scheduled_job.id, self.queue.job_ids)
        self.assertIn(scheduled_job.id, registry.get_allowed_job_ids())

        self.connection.flushdb()

        # Capacity exhausted: due job lands in rate_limited, not on the queue.
        self.queue.enqueue(say_hello, rate_limit=rate_limit)
        scheduled_job = self._run_scheduler_tick_for_due_job(rate_limit)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(scheduled_job.get_status(), JobStatus.RATE_LIMITED)
        self.assertNotIn(scheduled_job.id, self.queue.job_ids)
        self.assertIn(scheduled_job.id, registry.get_rate_limited_job_ids())


class TestRateLimitRetry(RQTestCase):
    """Test rate-limit slot management during job retries."""

    def setUp(self):
        super().setUp()
        self.queue = Queue('default', connection=self.connection)

    def test_delayed_retry_releases_slot(self):
        """A delayed retry of a rate-limited job releases its slot, which lets
        a rate_limited same-key job promote into the freed capacity. The retry
        keeps its front-of-queue priority while waiting for capacity."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # job1 will fail with delayed retry; job2 sits in rate_limited.
        job1 = self.queue.enqueue(
            div_by_zero, rate_limit=rate_limit, retry=Retry(max=1, interval=30, enqueue_at_front=True)
        )
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 is scheduled for retry, slot released; job2 promoted to allowed.
        self.assertEqual(job1.get_status(), JobStatus.SCHEDULED)
        self.assertIn(job1.id, ScheduledJobRegistry(queue=self.queue).get_job_ids())
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_allowed_job_ids())

        # Due retry waits behind job2's slot.
        regular_job = self.queue.enqueue(say_hello)
        ScheduledJobRegistry(queue=self.queue).schedule(job1, datetime(2019, 1, 1, tzinfo=timezone.utc))
        scheduler = RQScheduler([self.queue], connection=self.connection)
        scheduler.acquire_locks()
        scheduler.enqueue_scheduled_jobs()
        self.assertEqual(job1.get_status(), JobStatus.RATE_LIMITED)

        # Finishing job2 promotes job1 to the front of the queue.
        worker.work(burst=True, max_jobs=1)
        self.assertEqual(self.queue.job_ids, [job1.id, regular_job.id])

    def test_immediate_retry_keeps_slot(self):
        """A rate-limited job retrying with interval=0 keeps its allowed slot."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(div_by_zero, rate_limit=rate_limit, retry=Retry(max=1, interval=0))
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        # Run just the failing job — it'll requeue itself for immediate retry.
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 should be back on the queue holding its slot; job2 still rate_limited.
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertIn(job1.id, registry.get_allowed_job_ids())
        self.assertNotIn(job2.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_rate_limited_job_ids())

    def test_returned_delayed_retry_releases_slot(self):
        """A job that returns Retry(interval>0) releases its slot, which lets
        a rate_limited same-key job promote into the freed capacity."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(returns_retry_with_delay, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 is scheduled for retry, slot released; job2 promoted to allowed.
        self.assertEqual(job1.get_status(), JobStatus.SCHEDULED)
        self.assertIn(job1.id, ScheduledJobRegistry(queue=self.queue).get_job_ids())
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_allowed_job_ids())

    def test_returned_immediate_retry_keeps_slot(self):
        """A job that returns Retry(interval=0) keeps its allowed slot."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(returns_retry, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        # job1 is back on the queue holding its slot; job2 still rate_limited.
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertIn(job1.id, registry.get_allowed_job_ids())
        self.assertNotIn(job2.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_rate_limited_job_ids())

    def test_returned_retry_exhausted_releases_slot(self):
        """When a returned-Retry job exhausts its retries, the terminal failure
        releases its slot and the next rate_limited same-key job is promoted."""
        rate_limit = RateLimit(key='test', concurrency=1)

        job1 = self.queue.enqueue(returns_retry, rate_limit=rate_limit)
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        # First run retries immediately (keeps slot), second run exhausts retries.
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=2)

        # job1 terminally failed, slot released; job2 promoted to allowed.
        self.assertEqual(job1.get_status(), JobStatus.FAILED)
        self.assertIn(job1.id, self.queue.failed_job_registry.get_job_ids())
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_allowed_job_ids())

    def test_repeat_slot_management(self):
        """Immediate repeats keep the allowed slot (otherwise a rate_limited
        same-key job would promote and exceed the cap), delayed repeats release it."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # Immediate repeat: job1 is requeued on its slot, job2 stays rate_limited.
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit, repeat=Repeat(times=1))
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        self.assertEqual(job1.get_status(), JobStatus.QUEUED)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertIn(job1.id, registry.get_allowed_job_ids())
        self.assertEqual(registry.get_allowed_job_count(), 1)

        self.connection.flushdb()

        # Delayed repeat: job1 is scheduled, slot freed, job2 promoted.
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit, repeat=Repeat(times=1, interval=30))
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(max_jobs=1)

        self.assertEqual(job1.get_status(), JobStatus.SCHEDULED)
        self.assertIn(job1.id, ScheduledJobRegistry(queue=self.queue).get_job_ids())
        self.assertEqual(job2.get_status(), JobStatus.QUEUED)
        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertNotIn(job1.id, registry.get_allowed_job_ids())
        self.assertIn(job2.id, registry.get_allowed_job_ids())

    def _simulate_abandoned_job(self, job):
        """Put `job` into a state where it's execution has expired without
        completing (worker crash, OOM, etc.): remove job from queue and register
        an expired execution in StartedJobRegistry."""
        self.queue.remove(job.id)
        job.set_status(JobStatus.STARTED)
        started_registry = StartedJobRegistry(connection=self.connection)
        execution = Execution(id='execution', job_id=job.id, connection=self.connection)
        with self.connection.pipeline() as pipe:
            started_registry.add_execution(execution, pipe, ttl=0)
            pipe.execute()

    def test_abandoned_retry_slot_management(self):
        """StartedJobRegistry.cleanup honors retry-interval slot semantics:
        immediate retries keep the slot (otherwise a rate_limited same-key job
        would promote and exceed the cap), delayed retries release it."""
        rate_limit = RateLimit(key='test', concurrency=1)

        # Immediate retry: job1 keeps the slot, job2 stays rate_limited.
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit, retry=Retry(max=1, interval=0))
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self._simulate_abandoned_job(job1)
        StartedJobRegistry(connection=self.connection).cleanup()

        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertIn(job1.id, registry.get_allowed_job_ids())
        self.assertEqual(registry.get_allowed_job_count(), 1)
        self.assertIn(job1.id, self.queue.job_ids)
        self.assertEqual(job2.get_status(), JobStatus.RATE_LIMITED)

        self.connection.flushdb()

        # Delayed retry: job1 is scheduled, slot freed, job2 promoted.
        job1 = self.queue.enqueue(say_hello, rate_limit=rate_limit, retry=Retry(max=1, interval=30))
        job2 = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self._simulate_abandoned_job(job1)
        StartedJobRegistry(connection=self.connection).cleanup()

        registry = RateLimitRegistry(key='test', connection=self.connection)
        self.assertEqual(job1.get_status(), JobStatus.SCHEDULED)
        self.assertIn(job1.id, ScheduledJobRegistry(queue=self.queue).get_job_ids())
        self.assertIn(job2.id, registry.get_allowed_job_ids())


class TestTimeBasedEnqueue(RQTestCase):
    """Test time-based reservation through Queue.enqueue()."""

    def setUp(self):
        super().setUp()
        self.queue = Queue('default', connection=self.connection)
        self.time_based_key = time_based_key('test')

    def get_next_eligible_ms(self) -> int:
        return int(self.connection.get(self.time_based_key))

    def get_redis_time_ms(self) -> int:
        seconds, microseconds = self.connection.time()
        return seconds * 1000 + microseconds // 1000

    def get_scheduled_ms(self, job: Job) -> int:
        return round(self.connection.zscore(self.queue.scheduled_job_registry.key, job.id) * 1000)

    def test_enqueue_queues_then_schedules(self):
        """The first job is queued now; the next is scheduled at the next eligible time the first one left."""
        rate_limit = RateLimit('test', max=1, duration=60)

        queued_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        next_eligible_ms = self.get_next_eligible_ms()
        scheduled_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)

        self.assertEqual(queued_job.get_status(refresh=False), JobStatus.QUEUED)
        self.assertEqual(queued_job.get_status(), JobStatus.QUEUED)
        self.assertIsNotNone(queued_job.enqueued_at)
        self.assertEqual(self.queue.job_ids, [queued_job.id])
        self.assertIn(self.queue.key.encode(), self.connection.smembers(Queue.redis_queues_keys))

        self.assertEqual(scheduled_job.get_status(refresh=False), JobStatus.SCHEDULED)
        self.assertEqual(scheduled_job.get_status(), JobStatus.SCHEDULED)
        self.assertIsNone(scheduled_job.enqueued_at)
        self.assertEqual(self.get_scheduled_ms(scheduled_job), next_eligible_ms)
        self.assertEqual(self.get_next_eligible_ms(), next_eligible_ms + 60_000)

    def test_reservations_spaced_by_interval(self):
        """Scheduled jobs are spaced by the rounded-up interval."""
        rate_limit = RateLimit('test', max=3, duration=1000)
        jobs = [self.queue.enqueue(say_hello, rate_limit=rate_limit) for _ in range(4)]

        scores = [self.get_scheduled_ms(job) for job in jobs[1:]]
        self.assertEqual(scores[1] - scores[0], 333_334)
        self.assertEqual(scores[2] - scores[1], 333_334)

    def test_keys_are_independent_and_shared_across_queues(self):
        """Different keys don't delay each other; one key is shared across queues."""
        other_queue = Queue('other', connection=self.connection)

        job_a = self.queue.enqueue(say_hello, rate_limit=RateLimit('a', max=1, duration=60))
        job_b = self.queue.enqueue(say_hello, rate_limit=RateLimit('b', max=1, duration=60))
        self.assertEqual(self.queue.job_ids, [job_a.id, job_b.id])

        rate_limit = RateLimit('test', max=1, duration=60)
        first_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        second_job = other_queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(first_job.get_status(), JobStatus.QUEUED)
        self.assertEqual(second_job.get_status(), JobStatus.SCHEDULED)
        self.assertEqual(other_queue.scheduled_job_registry.get_job_ids(), [second_job.id])

    def test_seeded_next_eligible_time(self):
        """A future next eligible time is honored and a past one is ignored."""
        rate_limit = RateLimit('test', max=1, duration=60)

        seeded_next_eligible_ms = self.get_redis_time_ms() + 10 * 60_000
        self.connection.set(self.time_based_key, seeded_next_eligible_ms)
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(self.get_scheduled_ms(job), seeded_next_eligible_ms)

        self.connection.set(self.time_based_key, self.get_redis_time_ms() - 1000)
        job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

    def test_time_based_key_expires_at_next_eligible_time(self):
        """The time-based key expires at the next eligible time it stores."""
        rate_limit = RateLimit('test', max=1, duration=60)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)

        expires_at_ms = self.get_next_eligible_ms()
        before_ms = self.get_redis_time_ms()
        pttl = self.connection.pttl(self.time_based_key)
        after_ms = self.get_redis_time_ms()
        # PTTL is measured at some Redis time between the two readings.
        self.assertGreaterEqual(pttl, expires_at_ms - after_ms)
        self.assertLessEqual(pttl, expires_at_ms - before_ms)

    def test_concurrent_enqueues(self):
        """Concurrent enqueues get exactly one immediate slot and distinct slots spaced one interval apart."""
        rate_limit = RateLimit('test', max=1, duration=60)
        jobs: list[Job] = []

        def enqueue_jobs():
            queue = Queue('default', connection=self.connection)
            jobs.extend(queue.enqueue(say_hello, rate_limit=rate_limit) for _ in range(25))

        threads = [threading.Thread(target=enqueue_jobs) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        queued_jobs = [job for job in jobs if job.get_status(refresh=False) == JobStatus.QUEUED]
        self.assertEqual(len(queued_jobs), 1)
        scores = sorted(
            self.get_scheduled_ms(job) for job in jobs if job.get_status(refresh=False) == JobStatus.SCHEDULED
        )
        self.assertEqual(len(scores), 99)
        self.assertEqual({later - earlier for earlier, later in zip(scores, scores[1:])}, {60_000})

    def test_duplicate_job_id(self):
        """A live id raises DuplicateJobError and leaves the next eligible time and the original job unchanged."""
        rate_limit = RateLimit('test', max=1, duration=60)

        job = self.queue.enqueue(say_hello, job_id='dup', rate_limit=rate_limit)
        self.connection.set(self.time_based_key, TIME_BASED_HORIZON_MS - 1)
        with self.assertRaises(DuplicateJobError):
            self.queue.enqueue(say_hello, 'other', job_id='dup', rate_limit=rate_limit)
        self.assertEqual(self.get_next_eligible_ms(), TIME_BASED_HORIZON_MS - 1)
        self.assertEqual(Job.fetch('dup', connection=self.connection).args, ())
        self.assertEqual(self.queue.job_ids, [job.id])

        # A deferred job isn't overwritten by a second deferred enqueue
        parent_job = self.queue.enqueue(say_hello)
        self.queue.enqueue(say_hello, job_id='child', depends_on=parent_job, rate_limit=rate_limit)
        with self.assertRaises(DuplicateJobError):
            self.queue.enqueue(say_hello, 'other', job_id='child', depends_on=parent_job, rate_limit=rate_limit)
        child_job = Job.fetch('child', connection=self.connection)
        self.assertEqual(child_job.get_status(), JobStatus.DEFERRED)
        self.assertEqual(child_job.args, ())

    def test_unique_enqueue(self):
        """unique=True is accepted, since the reservation script already rejects duplicates."""
        job = self.queue.enqueue(
            say_hello, job_id='unique', unique=True, rate_limit=RateLimit('test', max=1, duration=60)
        )
        self.assertEqual(job.get_status(), JobStatus.QUEUED)

    def test_rejected_reservation_writes_nothing(self):
        """A next eligible time past the horizon or a malformed one raises ValueError without saving the job."""
        rate_limit = RateLimit('test', max=1, duration=60)

        self.connection.set(self.time_based_key, TIME_BASED_HORIZON_MS - 1)
        with self.assertRaises(ValueError):
            self.queue.enqueue(say_hello, job_id='rejected', rate_limit=rate_limit)
        self.assertEqual(self.get_next_eligible_ms(), TIME_BASED_HORIZON_MS - 1)

        self.connection.set(self.time_based_key, 'invalid')
        with self.assertRaises(ValueError):
            self.queue.enqueue(say_hello, job_id='rejected', rate_limit=rate_limit)
        self.assertEqual(self.connection.get(self.time_based_key), b'invalid')

        self.assertFalse(self.connection.exists(Job.key_for('rejected')))
        self.assertEqual(self.queue.job_ids, [])
        self.assertEqual(self.queue.scheduled_job_registry.count, 0)
        self.assertFalse(self.connection.exists(Queue.redis_queues_keys))

    def test_unsupported_enqueue_options_raise(self):
        """Pipelines, sync queues, scheduling and custom key prefixes are rejected."""
        rate_limit = RateLimit('test', max=1, duration=60)

        with self.connection.pipeline() as pipeline:
            with self.assertRaises(ValueError):
                self.queue.enqueue(say_hello, rate_limit=rate_limit, pipeline=pipeline)
        with self.assertRaises(ValueError):
            Queue('default', connection=self.connection, is_async=False).enqueue(say_hello, rate_limit=rate_limit)
        with self.assertRaises(ValueError):
            self.queue.enqueue_at(datetime(2100, 1, 1), say_hello, rate_limit=rate_limit)
        with self.assertRaises(ValueError):
            self.queue.enqueue_in(timedelta(seconds=10), say_hello, rate_limit=rate_limit)
        with self.assertRaises(ValueError):
            self.queue.schedule_job(self.queue.create_job(say_hello, rate_limit=rate_limit), datetime(2100, 1, 1))
        self.assertEqual(self.queue.scheduled_job_registry.count, 0)

        class PrefixedQueue(Queue):
            redis_queue_namespace_prefix = 'custom:queue:'

        with self.assertRaises(ValueError):
            PrefixedQueue('default', connection=self.connection).enqueue(say_hello, rate_limit=rate_limit)
        self.assertFalse(self.connection.exists(self.time_based_key))

    def test_at_front_with_unfinished_parent(self):
        """at_front survives deferral, putting the dependent at the head of the queue once promoted."""
        parent_job = self.queue.enqueue(say_hello)
        other_job = self.queue.enqueue(say_hello)
        child_job = self.queue.enqueue(
            say_hello, depends_on=parent_job, at_front=True, rate_limit=RateLimit('test', max=1, duration=60)
        )

        parent_job._status = JobStatus.FINISHED
        parent_job.save()
        self.queue.enqueue_dependents(parent_job)
        self.assertEqual(self.queue.job_ids, [child_job.id, parent_job.id, other_job.id])

    def make_ready_dependent(self, rate_limit: RateLimit) -> Job:
        """Enqueue a rate-limited dependent of a plain job, then finish the parent so the dependent is ready."""
        parent_job = self.queue.enqueue(say_hello)
        child_job = self.queue.enqueue(say_hello, depends_on=parent_job, rate_limit=rate_limit)
        parent_job._status = JobStatus.FINISHED
        parent_job.save()
        self.queue.move_dependents_to_ready(parent_job)
        return child_job

    def test_delayed_retry_and_repeat_are_scheduled(self):
        """Delayed retries and repeats skip the time-based limit, so they are scheduled despite the
        guard on `schedule_job()`."""
        retry_job = self.queue.enqueue(
            div_by_zero, rate_limit=RateLimit('retry', max=1, duration=60), retry=Retry(max=1, interval=30)
        )
        repeat_job = self.queue.enqueue(
            say_hello, rate_limit=RateLimit('repeat', max=1, duration=60), repeat=Repeat(times=1, interval=30)
        )
        worker = SimpleWorker([self.queue], connection=self.connection)
        worker.work(burst=True)

        self.assertEqual(retry_job.get_status(), JobStatus.SCHEDULED)
        self.assertEqual(repeat_job.get_status(), JobStatus.SCHEDULED)
        self.assertEqual(set(self.queue.scheduled_job_registry.get_job_ids()), {retry_job.id, repeat_job.id})
        worker.register_death()

    def test_scheduler_promotes_without_reserving_again(self):
        """A due time-based rate-limited job is queued by the scheduler without reserving again."""
        rate_limit = RateLimit('test', max=1, duration=60)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)
        scheduled_job = self.queue.enqueue(say_hello, rate_limit=rate_limit)
        next_eligible_ms = self.get_next_eligible_ms()

        self.connection.zadd(self.queue.scheduled_job_registry.key, {scheduled_job.id: 1})
        scheduler = RQScheduler([self.queue], connection=self.connection)
        scheduler.acquire_locks()
        scheduler.enqueue_scheduled_jobs()

        self.assertEqual(scheduled_job.get_status(), JobStatus.QUEUED)
        self.assertIn(scheduled_job.id, self.queue.job_ids)
        self.assertEqual(self.get_next_eligible_ms(), next_eligible_ms)

    def test_ready_dependent_is_reserved(self):
        """A ready dependent is reserved: scheduled at the next eligible time while the key is reserved ahead."""
        rate_limit = RateLimit('test', max=1, duration=60)
        self.queue.enqueue(say_hello, rate_limit=rate_limit)
        child_job = self.make_ready_dependent(rate_limit)
        next_eligible_ms = self.get_next_eligible_ms()

        enqueued_jobs = self.queue.ready_job_registry.enqueue_jobs([child_job.id])

        self.assertEqual([job.id for job in enqueued_jobs], [child_job.id])
        self.assertEqual(enqueued_jobs[0].get_status(refresh=False), JobStatus.SCHEDULED)
        self.assertEqual(child_job.get_status(), JobStatus.SCHEDULED)
        self.assertEqual(self.get_scheduled_ms(child_job), next_eligible_ms)
        self.assertEqual(self.get_next_eligible_ms(), next_eligible_ms + 60_000)
        self.assertNotIn(child_job.id, self.queue.ready_job_registry)

    def test_rejected_ready_dependent_stays_ready(self):
        """A rejected reservation leaves the dependent ready in ReadyJobRegistry and doesn't return it."""
        child_job = self.make_ready_dependent(RateLimit('test', max=1, duration=60))
        self.connection.set(self.time_based_key, TIME_BASED_HORIZON_MS - 1)

        self.assertEqual(self.queue.ready_job_registry.enqueue_jobs([child_job.id]), [])
        self.assertEqual(child_job.get_status(), JobStatus.READY_TO_ENQUEUE)
        self.assertIn(child_job.id, self.queue.ready_job_registry)
        self.assertEqual(self.get_next_eligible_ms(), TIME_BASED_HORIZON_MS - 1)
