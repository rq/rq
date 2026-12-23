"""Tests for Queue unique job enqueue behavior."""

from datetime import datetime, timedelta, timezone

from rq import Queue
from rq.exceptions import DuplicateJobError
from rq.job import JobStatus
from rq.rate_limit import RateLimit
from rq.scheduler import RQScheduler
from tests import RQTestCase
from tests.fixtures import say_hello


class TestEnqueueJobUnique(RQTestCase):
    """Tests for Queue unique enqueue integration."""

    def test_unique_with_dependencies_raises_exception(self):
        """unique=True with job dependencies raises ValueError."""
        queue = Queue(connection=self.connection)

        # First create a dependency job
        dependency_job = queue.enqueue(say_hello, job_id='dependency-job')

        # Try to enqueue a unique job with dependencies
        with self.assertRaises(ValueError) as context:
            queue.enqueue(say_hello, job_id='dependent-job', depends_on=dependency_job, unique=True)

        self.assertIn('unique=True is not supported with job dependencies', str(context.exception))

    def test_schedule_job_unique_raises_on_duplicate(self):
        """schedule_job with unique=True raises DuplicateJobError for duplicate job_id."""
        queue = Queue(connection=self.connection)

        # Create and schedule first job
        job1 = queue.create_job(say_hello, job_id='scheduled-unique-job')
        scheduled_time = datetime.now(timezone.utc) + timedelta(hours=1)
        queue.schedule_job(job1, scheduled_time, unique=True)

        # Verify job is scheduled
        self.assertEqual(job1.get_status(), JobStatus.SCHEDULED)

        # Try to schedule second job with same ID
        job2 = queue.create_job(say_hello, job_id='scheduled-unique-job')
        with self.assertRaises(DuplicateJobError) as context:
            queue.schedule_job(job2, scheduled_time, unique=True)

        self.assertIn('scheduled-unique-job', str(context.exception))

    def test_enqueue_at_unique_raises_on_duplicate(self):
        """enqueue_at and enqueue_in with unique=True raise DuplicateJobError for duplicate job_id."""
        queue = Queue(connection=self.connection)
        scheduled_time = datetime.now(timezone.utc) + timedelta(hours=1)

        job = queue.enqueue_at(scheduled_time, say_hello, job_id='enqueue-at-unique-job', unique=True)
        self.assertEqual(job.get_status(), JobStatus.SCHEDULED)
        self.assertIn(job.id, queue.scheduled_job_registry)

        with self.assertRaises(DuplicateJobError):
            queue.enqueue_at(scheduled_time, say_hello, job_id='enqueue-at-unique-job', unique=True)

        with self.assertRaises(DuplicateJobError):
            queue.enqueue_in(timedelta(hours=1), say_hello, job_id='enqueue-at-unique-job', unique=True)

    def test_scheduler_enqueues_unique_scheduled_job(self):
        """RQScheduler moves a job scheduled with unique=True to its queue."""
        queue = Queue(connection=self.connection)
        scheduled_time = datetime.now(timezone.utc) - timedelta(seconds=1)
        job = queue.enqueue_at(scheduled_time, say_hello, job_id='due-unique-job', unique=True)

        scheduler = RQScheduler([queue], connection=self.connection)
        scheduler.acquire_locks()
        scheduler.enqueue_scheduled_jobs()

        self.assertEqual(queue.job_ids, [job.id])
        self.assertEqual(job.get_status(), JobStatus.QUEUED)
        self.assertNotIn(job.id, queue.scheduled_job_registry)

        with self.assertRaises(DuplicateJobError):
            queue.enqueue(say_hello, job_id='due-unique-job', unique=True)

    def test_enqueue_at_unique_requires_job_id(self):
        """enqueue_at with unique=True without an explicit job_id raises ValueError."""
        queue = Queue(connection=self.connection)
        scheduled_time = datetime.now(timezone.utc) + timedelta(hours=1)

        with self.assertRaises(ValueError):
            queue.enqueue_at(scheduled_time, say_hello, unique=True)

    def test_unique_with_rate_limit_raises(self):
        """unique=True with a rate-limited job raises ValueError."""
        queue = Queue(connection=self.connection)
        rate_limit = RateLimit(key='rl', concurrency=1)

        with self.assertRaises(ValueError) as context:
            queue.enqueue(say_hello, job_id='unique-rl-job', unique=True, rate_limit=rate_limit)

        self.assertIn('rate-limited jobs', str(context.exception))

    def test_unique_requires_job_id(self):
        """unique=True without an explicit job_id raises ValueError."""
        queue = Queue(connection=self.connection)

        # enqueue
        with self.assertRaises(ValueError):
            queue.enqueue(say_hello, unique=True)

        # enqueue_job
        job = queue.create_job(say_hello)
        with self.assertRaises(ValueError):
            queue.enqueue_job(job, unique=True)

        # schedule_job
        job = queue.create_job(say_hello)
        scheduled_time = datetime.now(timezone.utc) + timedelta(hours=1)
        with self.assertRaises(ValueError):
            queue.schedule_job(job, scheduled_time, unique=True)

    def test_duplicate_does_not_register_another_queue(self):
        first = Queue('first', connection=self.connection)
        second = Queue('second', connection=self.connection)
        first.enqueue(say_hello, job_id='shared-id', unique=True)

        with self.assertRaises(DuplicateJobError):
            second.enqueue(say_hello, job_id='shared-id', unique=True)

        self.assertEqual(first.job_ids, ['shared-id'])
        self.assertEqual(second.job_ids, [])
        self.assertEqual(Queue.all(connection=self.connection), [first])

    def test_unique_enqueue_registers_queue_without_executing_caller_pipeline(self):
        queue = Queue('first', connection=self.connection)
        job = queue.create_job(say_hello, job_id='pipelined-id')
        with self.connection.pipeline() as pipe:
            queue.enqueue_job(job, unique=True, pipeline=pipe)
            self.assertEqual(queue.job_ids, [job.id])
            self.assertEqual(Queue.all(connection=self.connection), [queue])

    def test_sync_unique_enqueue_registers_only_the_accepted_queue(self):
        first = Queue('first', connection=self.connection, is_async=False)
        second = Queue('second', connection=self.connection, is_async=False)

        job = first.enqueue(say_hello, job_id='sync-shared-id', unique=True)
        self.assertEqual(job.get_status(), JobStatus.FINISHED)
        self.assertEqual(first.job_ids, [])

        with self.assertRaises(DuplicateJobError):
            second.enqueue(say_hello, job_id=job.id, unique=True)

        self.assertEqual(Queue.all(connection=self.connection), [first])
