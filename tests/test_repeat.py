from datetime import datetime, timedelta, timezone
from unittest import mock

from rq import Queue, SimpleWorker, Worker
from rq.job import Job
from rq.registry import ScheduledJobRegistry
from rq.repeat import Repeat
from rq.utils import now, utcformat
from tests import RQTestCase
from tests.fixtures import div_by_zero, say_hello


class TestRepeat(RQTestCase):
    """Tests for the Repeat class"""

    def test_repeat_class_initialization(self):
        """Repeat correctly parses `times` and `interval` parameters"""
        # Test with single interval value
        repeat = Repeat(times=3, interval=5)
        self.assertEqual(repeat.times, 3)
        self.assertEqual(repeat.intervals, [5])

        # Test with list of intervals
        repeat = Repeat(times=4, interval=[5, 10, 15])
        self.assertEqual(repeat.times, 4)
        self.assertEqual(repeat.intervals, [5, 10, 15])

        # Test validation errors
        # times must be at least 1
        self.assertRaises(ValueError, Repeat, times=0, interval=5)
        self.assertRaises(ValueError, Repeat, times=-1, interval=5)

        # interval can't be negative
        self.assertRaises(ValueError, Repeat, times=1, interval=-5)
        self.assertRaises(ValueError, Repeat, times=3, interval=[5, -10])

        # interval must be int or iterable
        self.assertRaises(TypeError, Repeat, times=3, interval='not_a_number')

    def test_get_interval(self):
        """get_interval() returns the right repeat interval"""
        # Test with intervals list shorter than needed
        intervals = [5, 10, 15]

        # First interval
        self.assertEqual(Repeat.get_interval(0, intervals), 5)

        # Second interval
        self.assertEqual(Repeat.get_interval(1, intervals), 10)

        # Third interval
        self.assertEqual(Repeat.get_interval(2, intervals), 15)

        # Beyond the list length, should return the last interval
        self.assertEqual(Repeat.get_interval(3, intervals), 15)

        # Test with single interval
        intervals = [7]
        self.assertEqual(Repeat.get_interval(0, intervals), 7)
        self.assertEqual(Repeat.get_interval(1, intervals), 7)

        # Test with empty intervals list (edge case that shouldn't happen in practice)
        # This would cause an IndexError in get_interval
        with self.assertRaises(IndexError):
            Repeat.get_interval(0, [])

    def test_persistence_of_repeat_data(self):
        """Repeat related data is stored and restored properly"""
        # Create a job with repeat settings
        job = Job.create(func=say_hello, connection=self.connection)
        job.repeats_left = 3
        job.repeat_intervals = [5, 10, 15]
        job.save()

        # Clear the job's local state and reload from Redis
        job.repeats_left = None
        job.repeat_intervals = None
        job.refresh()

        # Verify the repeat settings were restored correctly
        self.assertEqual(job.repeats_left, 3)
        self.assertEqual(job.repeat_intervals, [5, 10, 15])


class TestRepeatEnqueue(RQTestCase):
    """Test that Repeat objects are correctly handled when enqueuing jobs"""

    def setUp(self):
        super().setUp()
        self.queue = Queue(connection=self.connection)

    def test_enqueue_with_repeat(self):
        """Test that repeat parameters are stored when enqueuing a job with Repeat object"""
        repeat = Repeat(times=3, interval=[5, 10, 15])

        # Enqueue a job with a Repeat object
        job = self.queue.enqueue(say_hello, repeat=repeat)

        # Verify the job has the repeat attributes set correctly
        self.assertEqual(job.repeats_left, 3)
        self.assertEqual(job.repeat_intervals, [5, 10, 15])

        # Verify the job is persisted with the repeat attributes
        job_id = job.id
        loaded_job = Job.fetch(job_id, connection=self.connection)
        self.assertEqual(loaded_job.repeats_left, 3)
        self.assertEqual(loaded_job.repeat_intervals, [5, 10, 15])

    def test_enqueue_at_with_repeat(self):
        """Test that repeat parameters are stored when using enqueue_at with Repeat object"""
        repeat = Repeat(times=2, interval=[60, 120])

        # Use enqueue_at method
        job = self.queue.enqueue_at(now(), say_hello, repeat=repeat)

        # Verify the job has the repeat attributes set correctly
        self.assertEqual(job.repeats_left, 2)
        self.assertEqual(job.repeat_intervals, [60, 120])

    def test_enqueue_many_with_repeat(self):
        """Test that repeat parameters are stored when using enqueue_many with Repeat objects"""
        # Create different Repeat objects

        # Prepare job data with repeat parameters
        job_data1 = self.queue.prepare_data(func=say_hello, repeat=Repeat(times=3, interval=10))

        job_data2 = self.queue.prepare_data(func=say_hello, repeat=Repeat(times=2, interval=[30, 60]))

        # Enqueue multiple jobs
        job_1, job_2 = self.queue.enqueue_many([job_data1, job_data2])

        job_1.refresh()
        self.assertEqual(job_1.repeats_left, 3)
        self.assertEqual(job_1.repeat_intervals, [10])

        self.assertEqual(job_2.repeats_left, 2)
        self.assertEqual(job_2.repeat_intervals, [30, 60])

    def test_repeat_schedule_interval_zero(self):
        """Test the Repeat.schedule method properly schedules job repeats"""

        # Test 1: Job with zero interval should be executed immediately
        repeat = Repeat(times=2, interval=0)
        job = self.queue.enqueue(say_hello, repeat=repeat)

        Repeat.schedule(job, self.queue)

        # Job was enqueued immediately since interval is 0
        self.assertIn(job.id, self.queue.get_job_ids())
        job.refresh()
        self.assertEqual(job.repeats_left, 1)

        Repeat.schedule(job, self.queue)
        self.assertEqual(job.repeats_left, 0)

        # Job can only be repeated twice
        with self.assertRaises(ValueError):
            Repeat.schedule(job, self.queue)

    def test_repeat_schedule_interval_greater_than_zero(self):
        """Test the Repeat.schedule method properly schedules job repeats"""

        queue = self.queue
        registry = ScheduledJobRegistry(queue=queue)

        repeat = Repeat(times=3, interval=30)  # 30 second interval
        job = queue.enqueue(say_hello, repeat=repeat)

        # Clear the queue so we can verify the job is not enqueued immediately
        queue.empty()
        # Get current time for reference
        before_schedule = now()

        # Schedule the job
        Repeat.schedule(job, queue)

        after_schedule = now()

        # Verify job was not enqueued immediately
        self.assertNotIn(job.id, queue.get_job_ids())

        # Verify job was added to scheduled registry
        self.assertIn(job.id, registry.get_job_ids())

        # Scheduled time should be approximately 30 seconds from now
        scheduled_time = registry.get_scheduled_time(job.id)
        expected_min = before_schedule + timedelta(seconds=25)  # Allow 1 sec buffer
        expected_max = after_schedule + timedelta(seconds=35)  # Allow 1 sec buffer

        self.assertTrue(
            expected_min <= scheduled_time <= expected_max,
            f'Job not scheduled in expected window: {expected_min} <= {scheduled_time} <= {expected_max}',
        )

        # Check repeats_left was decremented
        job.refresh()
        self.assertEqual(job.repeats_left, 2)

    def test_repeat_schedule_is_not_shifted_by_local_timezone(self):
        """Repeat.schedule() schedules against UTC, not the server's wall clock"""
        queue = self.queue
        registry = ScheduledJobRegistry(queue=queue)

        job = queue.enqueue(say_hello, repeat=Repeat(times=3, interval=30))
        queue.empty()

        # Simulate a server whose timezone observes DST but is currently on
        # standard time. For a naive datetime, ScheduledJobRegistry.schedule()
        # falls back to time.altzone whenever time.daylight is set, so it
        # guesses an offset an hour away from the real one. An aware datetime
        # never reaches that fallback.
        standard_offset = int(-datetime.now().astimezone().utcoffset().total_seconds())
        daylight = mock.patch('time.daylight', 1)
        timezone = mock.patch('time.timezone', standard_offset)
        altzone = mock.patch('time.altzone', standard_offset - 3600)

        with daylight, timezone, altzone:
            before_schedule = now()
            Repeat.schedule(job, queue)
            after_schedule = now()

        scheduled_time = registry.get_scheduled_time(job.id)
        expected_min = before_schedule + timedelta(seconds=25)
        expected_max = after_schedule + timedelta(seconds=35)
        self.assertTrue(
            expected_min <= scheduled_time <= expected_max,
            f'Job not scheduled in expected window: {expected_min} <= {scheduled_time} <= {expected_max}',
        )

    def test_repeat_schedule_interval_order(self):
        current_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
        for times, intervals, expected in (
            (5, [5, 10, 15], [5, 10, 15, 15, 15]),
            (3, [0, 10], [0, 10, 10]),
        ):
            with self.subTest(times=times, intervals=intervals):
                repeat = Repeat(times=times, interval=intervals)
                job = self.queue.enqueue(say_hello, repeat=repeat)
                registry = ScheduledJobRegistry(queue=self.queue)
                for interval in expected:
                    self.queue.empty()
                    with mock.patch('rq.repeat.now', return_value=current_time):
                        scheduled_time = Repeat.schedule(job, self.queue)
                    if interval:
                        expected_time = current_time + timedelta(seconds=interval)
                        self.assertEqual(scheduled_time, expected_time)
                        self.assertEqual(registry.get_scheduled_time(job.id), expected_time)
                    else:
                        self.assertIsNone(scheduled_time)
                        self.assertIn(job.id, self.queue.get_job_ids())
                    job = Job.fetch(job.id, connection=self.connection)
                self.assertEqual(job.repeats_left, 0)
                self.assertEqual(repeat.intervals, intervals)


class TestWorkerRepeat(RQTestCase):
    def test_repeat_state_survives_transaction_retry(self):
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello, repeat=Repeat(times=2, interval=[5, 10]))
        worker = SimpleWorker([queue], connection=self.connection)
        move_dependents = Queue.move_dependents_to_ready
        added_dependency = False

        def add_dependency(queue, parent_job, *args, **kwargs):
            nonlocal added_dependency
            result = move_dependents(queue, parent_job, *args, **kwargs)
            if not added_dependency:
                added_dependency = True
                # Changing the watched dependents key aborts the first transaction.
                queue.enqueue(say_hello, depends_on=parent_job)
            return result

        current_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
        with (
            mock.patch.object(Queue, 'move_dependents_to_ready', add_dependency),
            mock.patch('rq.repeat.now', return_value=current_time),
        ):
            worker.work(burst=True, max_jobs=1)

        self.assertTrue(added_dependency)
        job.refresh()
        self.assertEqual(job.repeats_left, 1)
        registry = ScheduledJobRegistry(queue=queue)
        self.assertEqual(registry.get_scheduled_time(job.id), current_time + timedelta(seconds=5))

    def test_successful_job_repeat(self):
        """Test that successful jobs are repeated according to Repeat settings"""
        queue = Queue(connection=self.connection)

        job = queue.enqueue(say_hello, repeat=Repeat(times=1))

        worker = Worker([queue], connection=self.connection)
        worker.work(burst=True, max_jobs=1)

        # The original job should have been processed and repeated
        self.assertIn(job.id, queue.get_job_ids())

        worker = Worker([queue], connection=self.connection)
        worker.work(burst=True, max_jobs=1)

        # No repeats left
        self.assertNotIn(job.id, queue.get_job_ids())

        # Failed jobs don't trigger repeats
        job = queue.enqueue(div_by_zero, repeat=Repeat(times=1))

        self.assertEqual(job.repeats_left, 1)
        worker.work(burst=True)
        # Job shouldn't be repeated
        self.assertNotIn(job.id, queue.get_job_ids())

    def test_repeat_survives_a_retried_settlement(self):
        """A write to the job hash aborts the first settlement attempt. The retry must still repeat the job."""
        queue = Queue(connection=self.connection)
        job = queue.enqueue(say_hello, repeat=Repeat(times=1))
        schedule = Repeat.schedule
        repeats_left_seen = []

        def schedule_after_a_heartbeat(job, queue, pipeline=None):
            if not repeats_left_seen:
                # Lands between WATCH and EXEC, the way a heartbeat from the monitoring loop would.
                self.connection.hset(job.key, 'last_heartbeat', utcformat(now()))
            repeats_left_seen.append(job.repeats_left)
            return schedule(job, queue, pipeline=pipeline)

        with mock.patch.object(Repeat, 'schedule', side_effect=schedule_after_a_heartbeat):
            SimpleWorker([queue], connection=self.connection).work(burst=True, max_jobs=1)

        self.assertEqual(repeats_left_seen, [1, 1])
        self.assertIn(job.id, queue.get_job_ids())
        self.assertEqual(Job.fetch(job.id, connection=self.connection).repeats_left, 0)
