import pickle
import time
import unittest
from unittest.mock import patch

from rq import Queue, SimpleWorker
from rq.registry import FailedJobRegistry, FinishedJobRegistry
from rq.timeouts import (
    JobTimeoutException,
    TimerDeathPenalty,
    UnixSignalDeathPenalty,
    get_default_death_penalty_class,
)
from tests import RQTestCase


class TimerBasedWorker(SimpleWorker):
    death_penalty_class = TimerDeathPenalty


def thread_friendly_sleep_func(seconds):
    end_at = time.time() + seconds
    while True:
        if time.time() > end_at:
            break
        time.sleep(0)


class TestTimeouts(RQTestCase):
    def test_timer_death_penalty(self):
        """Ensure TimerDeathPenalty works correctly."""
        q = Queue(connection=self.connection)
        q.empty()
        finished_job_registry = FinishedJobRegistry(connection=self.connection)
        failed_job_registry = FailedJobRegistry(connection=self.connection)

        # make sure death_penalty_class persists
        w = TimerBasedWorker([q], connection=self.connection)
        self.assertIsNotNone(w)
        self.assertEqual(w.death_penalty_class, TimerDeathPenalty)

        # Test short-running job doesn't raise JobTimeoutException
        job = q.enqueue(thread_friendly_sleep_func, args=(1,), job_timeout=3)
        w.work(burst=True)
        job.refresh()
        self.assertIn(job, finished_job_registry)

        # Test long-running job raises JobTimeoutException
        job = q.enqueue(thread_friendly_sleep_func, args=(5,), job_timeout=3)
        w.work(burst=True)
        self.assertIn(job, failed_job_registry)
        job.refresh()
        self.assertIn('rq.timeouts.JobTimeoutException', job.exc_info)

        # Test negative timeout doesn't raise JobTimeoutException,
        # which implies an unintended immediate timeout.
        job = q.enqueue(thread_friendly_sleep_func, args=(1,), job_timeout=-1)
        w.work(burst=True)
        job.refresh()
        self.assertIn(job, finished_job_registry)

    @patch('rq.timeouts.signal')
    def test_get_default_death_penalty_class(self, mock_signal):
        """get_default_death_penalty_class() returns the correct class."""
        # By default, the mock object has a SIGALRM attribute, so
        # get_default_death_penalty_class returns UnixSignalDeathPenalty
        self.assertTrue(hasattr(mock_signal, 'SIGALRM'))
        self.assertEqual(get_default_death_penalty_class(), UnixSignalDeathPenalty)

        # It should return TimerDeathPenalty when SIGALRM is not available
        delattr(mock_signal, 'SIGALRM')
        self.assertFalse(hasattr(mock_signal, 'SIGALRM'))
        self.assertEqual(get_default_death_penalty_class(), TimerDeathPenalty)


class TestTimerDeathPenaltyIsolatesException(unittest.TestCase):
    def test_timer_death_penalty_leaves_exception_class_unchanged(self):
        TimerDeathPenalty(2)
        self.assertEqual(str(JobTimeoutException('custom message')), 'custom message')

        with self.assertRaises(JobTimeoutException) as context:
            with TimerDeathPenalty(1):
                thread_friendly_sleep_func(3)

        self.assertIs(type(context.exception), JobTimeoutException)
        self.assertEqual(
            str(context.exception),
            'Task exceeded maximum timeout value (1 seconds)',
        )
        unpickled = pickle.loads(pickle.dumps(context.exception))
        self.assertEqual(
            str(unpickled),
            'Task exceeded maximum timeout value (1 seconds)',
        )

        with self.assertRaises(JobTimeoutException) as context:
            with TimerDeathPenalty(30):
                with TimerDeathPenalty(1):
                    thread_friendly_sleep_func(3)

        self.assertEqual(
            str(context.exception),
            'Task exceeded maximum timeout value (1 seconds)',
        )

        with self.assertRaises(JobTimeoutException) as context:
            with TimerDeathPenalty(1):
                with TimerDeathPenalty(30):
                    thread_friendly_sleep_func(3)

        self.assertEqual(
            str(context.exception),
            'Task exceeded maximum timeout value (1 seconds)',
        )
