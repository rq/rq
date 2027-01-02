import os
import re


def validate_key_prefix(prefix: str) -> str:
    """Return `prefix` if it is safe to use as RQ_KEY_PREFIX, else raise ValueError.

    The prefix is spliced into %-templates, str.format() templates and Lua source, so only allow safe characters.
    """
    if not re.fullmatch(r'[A-Za-z0-9_.:/{}-]+', prefix):
        raise ValueError(f'Invalid RQ_KEY_PREFIX {prefix!r}: only letters, digits, and _ . : / - {{ }} are allowed')
    return prefix


RQ_KEY_PREFIX = validate_key_prefix(os.environ.get('RQ_KEY_PREFIX', 'rq'))
"""The prefix used for all Redis keys managed by RQ.
Override via the RQ_KEY_PREFIX environment variable before importing rq."""

FORMAT_KEY_PREFIX = RQ_KEY_PREFIX.replace('{', '{{').replace('}', '}}')
"""Prefix with braces escaped for templates consumed by `str.format()`."""

DEFAULT_JOB_CLASS = 'rq.job.Job'
""" The path for the default Job class to use.
Defaults to the main `Job` class within the `rq.job` module
"""


DEFAULT_QUEUE_CLASS = 'rq.Queue'
""" The path for the default Queue class to use.
Defaults to the main `Queue` class within the `rq.queue` module
"""


DEFAULT_WORKER_CLASS = 'rq.Worker'
""" The path for the default Worker class to use.
Defaults to the main `Worker` class within the `rq.worker` module
"""


DEFAULT_SERIALIZER_CLASS = 'rq.serializers.DefaultSerializer'
""" The path for the default Serializer class to use.
Defaults to the main `DefaultSerializer` class within the `rq.serializers` module
"""


DEFAULT_CONNECTION_CLASS = 'redis.Redis'
""" The path for the default Redis client class to use.
Defaults to the main `Redis` class within the `redis` module
As imported like `from redis import Redis`
"""


DEFAULT_WORKER_TTL = 420
""" The default Time To Live (TTL) for the Worker in seconds
Defines the effective timeout period for a worker
"""


DEFAULT_JOB_DESCRIPTION_MAX_LENGTH = 75
""" The maximum representation length per argument in a generated job description.
"""


DEFAULT_JOB_MONITORING_INTERVAL = 30
""" The interval in seconds for Job monitoring
"""


DEFAULT_RESULT_TTL = 500
""" The Time To Live (TTL) in seconds to keep job results
Means that the results will be expired from Redis
after `DEFAULT_RESULT_TTL` seconds
"""


DEFAULT_FAILURE_TTL = 31536000
""" The Time To Live (TTL) in seconds to keep job failure information
Means that the failure information will be expired from Redis
after `DEFAULT_FAILURE_TTL` seconds.
Defaults to 1 YEAR in seconds
"""


DEFAULT_CRON_JOB_HISTORY_LIMIT = 1000
""" The maximum number of spawned job IDs to keep in a cron job's history
"""


DEFAULT_CRON_JOB_HISTORY_TTL = 31536000
""" The Time To Live (TTL) in seconds to keep a cron job's history of spawned jobs.
Refreshed on every write, so history expires if the cron job spawns no jobs for 1 YEAR
"""


DEFAULT_CRON_SCHEDULER_TTL = 120
""" The Time To Live (TTL) in seconds for a CronScheduler's Redis hash.
Refreshed on every heartbeat. Also used as the staleness threshold when
pruning dead schedulers from the scheduler registry.
"""


DEFAULT_SCHEDULER_FALLBACK_PERIOD = 120
""" The amount in seconds it will take for a new scheduler
to pickup tasks after a scheduler has died.
This is used as a safety net to avoid race conditions and duplicates
when using multiple schedulers
"""


DEFAULT_MAINTENANCE_TASK_INTERVAL = 10 * 60
""" The interval to run maintenance tasks
in seconds. Defaults to 10 minutes.
"""


CALLBACK_TIMEOUT = 60
""" The timeout period in seconds for Callback functions
Means that Functions used in `success_callback`, `stopped_callback`,
and `failure_callback` will timeout after N seconds
"""


DEFAULT_LOGGING_DATE_FORMAT = '%H:%M:%S'
""" The Date Format to use for RQ logging.
Defaults to Hour:Minute:Seconds on 24hour format
eg.: `15:45:23`
"""


DEFAULT_LOGGING_FORMAT = '%(asctime)s %(message)s'
""" The default Logging Format to use
Uses Python's default attributes as defined
https://docs.python.org/3/library/logging.html#logrecord-attributes
"""


DEFAULT_DEATH_PENALTY_CLASS = 'rq.timeouts.UnixSignalDeathPenalty'
""" The path for the default Death Penalty class to use.
Defaults to the `UnixSignalDeathPenalty` class within the `rq.timeouts` module
"""


UNSERIALIZABLE_RETURN_VALUE_PAYLOAD = 'Unserializable return value'
""" The value that we store in the job's _result property or in the Result's return_value
in case the return value of the actual job is not serializable
"""
