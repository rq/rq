---
title: "RQ: Workers"
layout: docs
---

A worker is a Python process that typically runs in the background and exists
solely as a work horse to perform lengthy or blocking tasks that you don't want
to perform inside web processes.


## Starting Workers

To start crunching work, simply start a worker from the root of your project
directory:

```console
$ rq worker high default low
*** Listening for work on high, default, low
Got send_newsletter('me@nvie.com') from default
Job ended normally without result
*** Listening for work on high, default, low
...
```

Workers will read jobs from the given queues (the order is important) in an
endless loop, waiting for new work to arrive when all jobs are done.

Each worker will process a single job at a time.  Within a worker, there is no
concurrent processing going on.  If you want to perform jobs concurrently,
simply start more workers.

You should use process managers like [Supervisor](/patterns/supervisor/) or
[systemd](/patterns/systemd/) to run RQ workers in production.


### Burst Mode

By default, workers will start working immediately and will block and wait for
new work when they run out of work. Workers can also be started in _burst
mode_ to finish all currently available work and quit as soon as all given
queues are emptied.

```console
$ rq worker --burst high default low
*** Listening for work on high, default, low
Got send_newsletter('me@nvie.com') from default
Job ended normally without result
No more work, burst finished.
Registering death.
```

This can be useful for batch work that needs to be processed periodically, or
just to scale up your workers temporarily during peak periods.


### Worker Arguments

In addition to `--burst`, `rq worker` also accepts these arguments:

* `--url` or `-u`: URL describing Redis connection details (e.g `rq worker --url redis://:secrets@example.com:1234/9` or `rq worker --url unix:///var/run/redis/redis.sock`)
* `--burst` or `-b`: run worker in burst mode (stops after all jobs in queue have been processed).
* `--path` or `-P`: multiple import paths are supported (e.g `rq worker --path foo --path bar`)
* `--config` or `-c`: path to module containing RQ settings.
* `--results-ttl`: job results will be kept for this number of seconds (defaults to 500).
* `--worker-class` or `-w`: RQ Worker class to use (e.g `rq worker --worker-class 'foo.bar.MyWorker'`)
* `--job-class` or `-j`: RQ Job class to use.
* `--queue-class`: RQ Queue class to use.
* `--connection-class`: Redis connection class to use, defaults to `redis.StrictRedis`.
* `--log-format`: Format for the worker logs, defaults to `'%(asctime)s %(message)s'`
* `--date-format`: Datetime format for the worker logs, defaults to `'%H:%M:%S'`
* `--disable-job-desc-logging`: Turn off job description logging.
* `--max-jobs`: Maximum number of jobs to execute.
* `--serializer`: Serializer to use. Accepts `json` or `pickle`, or a dotted import path to your own serializer (e.g. `rq.serializers.JSONSerializer`).

_New in version 1.14.0._
* `--dequeue-strategy`: The strategy to dequeue jobs from multiple queues (one of `default`, `random` or `round_robin`,  defaults to `default`)
* `--max-idle-time`: if specified, worker will wait for X seconds for a job to arrive before shutting down.
* `--maintenance-interval`: defaults to 600 seconds. Runs maintenance tasks every X seconds.


## Inside the Worker

### The Worker Lifecycle

The life-cycle of a worker consists of a few phases:

1. _Boot_. Loading the Python environment.
2. _Birth registration_. The worker registers itself to the system so it knows
   of this worker.
3. _Start listening_. A job is popped from any of the given Redis queues.
   If all queues are empty and the worker is running in burst mode, quit now.
   Else, wait until jobs arrive.
4. _Prepare job execution_. The worker tells the system that it will begin work
   by setting its status to `busy` and registers job in the `StartedJobRegistry`.
5. _Fork a child process._
   A child process (the "work horse") is forked off to do the actual work in
   a fail-safe context.
6. _Process work_. This performs the actual job work in the work horse.
7. _Cleanup job execution_. The worker sets its status to `idle` and sets both
   the job and its result to expire based on `result_ttl`. Job is also removed
   from `StartedJobRegistry` and added to to `FinishedJobRegistry` in the case
   of successful execution, or `FailedJobRegistry` in the case of failure.
8. _Loop_.  Repeat from step 3.


### Performance Notes

Basically the `rq worker` shell script is a simple fetch-fork-execute loop.
When a lot of your jobs do lengthy setups, or they all depend on the same set
of modules, you pay this overhead each time you run a job (since you're doing
the import _after_ the moment of forking).  This is clean, because RQ won't
ever leak memory this way, but also slow.

A pattern you can use to improve the throughput performance for these kind of
jobs can be to import the necessary modules _before_ the fork.  There is no way
of telling RQ workers to perform this set up for you, but you can do it
yourself before starting the work loop.

To do this, provide your own worker script (instead of using `rq worker`).
A simple implementation example:

```python
#!/usr/bin/env python
from redis import Redis
from rq import Worker

# Preload libraries
import library_that_you_want_preloaded

# Provide the worker with the list of queues (str) to listen to.
w = Worker(['default'], connection=Redis())
w.work()
```


### Worker Names

Workers are registered to the system under their names, which are generated
randomly during instantiation (see [monitoring][m]). To override this default,
specify the name when starting the worker, or use the `--name` cli option.

```python
from redis import Redis
from rq import Queue, Worker

redis = Redis()
queue = Queue('queue_name', connection=redis)

# Start a worker with a custom name
worker = Worker([queue], connection=redis, name='foo')
```

[m]: /docs/monitoring/


### Retrieving Worker Information

`Worker` instances store their runtime information in Redis. Here's how to
retrieve them:

```python
from redis import Redis
from rq import Queue, Worker

# Returns all workers registered in this connection
redis = Redis()
workers = Worker.all(connection=redis)

# Returns all workers in this queue (new in version 0.10.0)
queue = Queue('queue_name', connection=redis)
workers = Worker.all(queue=queue)
worker = workers[0]
print(worker.name)

print('Successful jobs:', worker.successful_job_count)
print('Failed jobs:', worker.failed_job_count)
print('Total working time:', worker.total_working_time)  # In seconds
```

`worker` also have the following properties:
* `hostname` - the host where this worker is run
* `pid` - worker's process ID
* `queues` - queues on which this worker is listening for jobs
* `state` - possible states are `suspended`, `started`, `busy` and `idle`
* `get_current_executions()` - the executions the worker is currently running, cached after the first call; pass `refresh=True` to refetch from Redis
* `last_heartbeat` - the last time this worker was seen
* `birth_date` - time of worker's instantiation
* `successful_job_count` - number of jobs finished successfully
* `failed_job_count` - number of failed jobs processed
* `current_execution_count` - number of executions the worker currently handling
* `total_working_time` - amount of time spent executing jobs, in seconds

If you only want to know the number of workers for monitoring purposes,
`Worker.count()` is much more performant.

```python
from redis import Redis
from rq import Queue, Worker

redis = Redis()

# Count the number of workers in this Redis connection
workers = Worker.count(connection=redis)

# Count the number of workers for a specific queue
queue = Queue('queue_name', connection=redis)
workers = Worker.count(queue=queue)
```

## Worker with Custom Serializer

When creating a worker, you can pass in a custom serializer that will be used when loading jobs from Redis. Serializers must implement `loads` and `dumps`; see `rq.serializers.JSONSerializer` for an example. The default serializer is `pickle`.

> **Warning:** RQ uses [`pickle`](https://docs.python.org/3/library/pickle.html#module-pickle) as its default serializer, which **is not secure**. Only run RQ against Redis instances that you trust. It is possible to construct malicious pickle data that will execute arbitrary code during unpickling.

To process jobs that were enqueued with the JSON serializer, pass either the `'json'` shorthand or the `JSONSerializer` class itself:

```python
from redis import Redis
from rq import Worker
from rq.serializers import JSONSerializer

worker = Worker('foo', connection=Redis(), serializer='json')  # or: serializer=JSONSerializer
```

You can also use the same serializer when creating the queue object:

```python
from redis import Redis
from rq import Queue, Worker
from rq.serializers import JSONSerializer

queue = Queue('foo', connection=Redis(), serializer='json')  # or: serializer=JSONSerializer
worker = Worker([queue], serializer='json')  # or: serializer=JSONSerializer
```

When starting workers from the command line, pass the serializer (the shorthand `json` resolves to `rq.serializers.JSONSerializer`; a dotted import path also works):

```console
$ rq worker --serializer json
```


## Better worker process title
Worker process will have a better title (as displayed by system tools such as ps and top)
after you installed a third-party package `setproctitle`:
```sh
pip install setproctitle
```

## Taking Down Workers

If, at any time, the worker receives `SIGINT` (via Ctrl+C) or `SIGTERM` (via
`kill`), the worker wait until the currently running task is finished, stop
the work loop and gracefully register its own death.

If, during this takedown phase, `SIGINT` or `SIGTERM` is received again, the
worker will forcefully terminate the child process (sending it `SIGKILL`), but
will still try to register its own death.


## Using a Config File

If you'd like to configure `rq worker` via a configuration file instead of
through command line arguments, you can do this by creating a Python file like
`settings.py`:

```python
REDIS_URL = 'redis://localhost:6379/1'

# You can also specify the Redis DB to use
# REDIS_HOST = 'redis.example.com'
# REDIS_PORT = 6380
# REDIS_DB = 3
# REDIS_PASSWORD = 'very secret'

# Queues to listen on
QUEUES = ['high', 'default', 'low']

# If you're using Sentry to collect your runtime exceptions, you can use this
# to configure RQ for it in a single step
# The 'sync+' prefix is required for raven: https://github.com/nvie/rq/issues/350#issuecomment-43592410
SENTRY_DSN = 'sync+http://public:secret@example.com/1'

# If you want custom worker name
# NAME = 'worker-1024'

# If you want to use a dictConfig <https://docs.python.org/3/library/logging.config.html#logging-config-dictschema>
# for more complex/consistent logging requirements.
DICT_CONFIG = {
    'version': 1,
    'disable_existing_loggers': False,
    'formatters': {
        'standard': {'format': '%(asctime)s [%(levelname)s] %(name)s: %(message)s'},
    },
    'handlers': {
        'default': {
            'level': 'INFO',
            'formatter': 'standard',
            'class': 'logging.StreamHandler',
            'stream': 'ext://sys.stderr',  # Default is stderr
        },
    },
    'loggers': {
        'root': {  # root logger
            'handlers': ['default'],
            'level': 'INFO',
            'propagate': False,
        },
    },
}
```

The example above shows all the options that are currently supported.

To specify which module to read settings from, use the `-c` option:

```console
$ rq worker -c settings
```

Alternatively, you can also pass in these options via environment variables.

## Logging

RQ logs to the `rq.worker`, `rq.job`, `rq.queue`, `rq.scheduler`, `rq.cron` and `rq.worker_pool` loggers. RQ only sets up its own log handlers when no handler is configured anywhere in the logger hierarchy, so if your application configures logging first, RQ leaves it untouched.

## Custom Worker Classes

There are times when you want to customize the worker's behavior. Some of the
more common requests so far are:

1. Managing database connectivity prior to running a job.
2. Using a job execution model that does not require `os.fork`.
3. The ability to use different concurrency models such as
   `multiprocessing` or `gevent`.
4. Using a custom strategy for dequeuing jobs from different queues.

You can use the `-w` option to specify a different worker class to use:

```console
$ rq worker -w 'path.to.GeventWorker'
```

By default, RQ also ships with a few worker classes.

### SimpleWorker

A worker implementation that executes jobs in the same process, without using `fork()`, useful for:
- Testing and debugging jobs
- Environments where `fork()` is not available or desired

`SimpleWorker` does not provide periodic heartbeats during job execution.
This means long-running jobs may appear to be "stuck" from monitoring tools' perspective.

Because jobs run in the worker process, imported Python modules stay loaded between jobs. Source code
changes made while a `SimpleWorker` is running are therefore not reloaded automatically; restart the
worker to make subsequent jobs use the updated code.

`SimpleWorker` is not recommended for production use unless you fully understand these limitations.

Usage:
```python
from redis import Redis
from rq import SimpleWorker, Queue

queue = Queue('default', connection=Redis())
worker = SimpleWorker([queue])
worker.work()
```

Or via CLI:
```bash
rq worker -w rq.worker.SimpleWorker
```

### RoundRobinWorker

The `RoundRobinWorker` dequeues jobs from multiple queues in a round-robin fashion.
For example, if you have queues `q1`, `q2`, `q3`:

- First job is taken from `q1`
- Second job from `q2`
- Third job from `q3`
- Fourth job from `q1` again
- And so on...

This provides fair scheduling across queues rather than strict priority ordering.

Usage:
```python
from rq import RoundRobinWorker, Queue

queues = [Queue('q1'), Queue('q2'), Queue('q3')]
worker = RoundRobinWorker(queues)
worker.work()
```

Or via CLI:
```bash
rq worker -w rq.worker.RoundRobinWorker q1 q2 q3
```

### RandomWorker
The `RandomWorker` dequeues jobs from queues randomly rather than in a fixed order.
This can be useful for load balancing across queues.

Usage:
```python
from rq import RandomWorker, Queue

queues = [Queue('q1'), Queue('q2'), Queue('q3')]
worker = RandomWorker(queues)
worker.work()
```

Or via CLI:
```bash
rq worker -w rq.worker.RandomWorker q1 q2 q3
```

### SpawnWorker
_New in version 2.2.0._

`SpawnWorker` uses `os.posix_spawn()` to avoid unsafe forking on platforms such as macOS.
It requires POSIX; use `SimpleWorker` on Windows.

Usage:
```python
from redis import Redis
from rq import SpawnWorker, Queue

queue = Queue('default', connection=Redis())
worker = SpawnWorker([queue])
worker.work()
```

Or via CLI:
```bash
rq worker -w rq.worker.SpawnWorker
```

The main differences between these workers are:

- SimpleWorker: No process forking, simpler but less isolated execution. Also no periodic heartbeats during job executions.
- RoundRobinWorker: Fair scheduling across queues
- RandomWorker: Random queue selection for load balancing
- SpawnWorker: Spawns instead of forking, for platforms where `fork()` is unsafe

Choose the appropriate worker type based on your needs for job isolation, queue scheduling, and platform compatibility.

## Custom Job and Queue Classes

You can customize how a worker picks a queue and how it runs a job. Here
`CustomQueue` checks `interactive` first from 09:00 to 17:00 local time and
`batch` first at other times. `CustomJob` prints the queue name before it
runs each job.

Save this as `custom.py` and run `python custom.py` with an empty local Redis
database. The example uses [`SimpleWorker`](#simpleworker) to run both jobs
in the same process, then exits.

```python
from datetime import datetime

from redis import Redis
from rq import Queue, SimpleWorker
from rq.job import Job


class CustomJob(Job):
    def perform(self):
        print(self.origin, flush=True)
        return super().perform()


class CustomQueue(Queue):
    job_class = CustomJob

    @classmethod
    def dequeue_any(cls, queues, *args, **kwargs):
        first = 'interactive' if 9 <= datetime.now().hour < 17 else 'batch'
        queues = sorted(queues, key=lambda q: q.name != first)
        return super().dequeue_any(queues, *args, **kwargs)


if __name__ == '__main__':
    connection = Redis()
    names = ['batch', 'interactive']
    for name in names:
        CustomQueue(name, connection=connection).enqueue(sum, [1, 2, 3])

    worker = SimpleWorker(
        names, connection=connection, queue_class=CustomQueue, job_class=CustomJob
    )
    worker.work(burst=True, logging_level='WARNING')
```

`dequeue_any()` changes the order in which the worker checks queues. Jobs
within each queue keep their order. A worker already waiting for a job
checks the time again on the next call to `dequeue_any()`.

Pass both classes to the worker. It calls `dequeue_any()` on its
`queue_class`, even when you pass queue instances, and uses its own
`job_class` when fetching jobs. This command starts a worker with the same
classes from the directory containing `custom.py`.

```console
$ rq worker --job-class custom.CustomJob --queue-class custom.CustomQueue batch interactive
```

On Windows, add `-w rq.SimpleWorker` to avoid forking.

To limit how many jobs per user can be queued or running at once, use a
[concurrency rate limit](/docs/#concurrency-rate-limits) keyed by user ID.


## Custom DeathPenalty Classes

When a Job times-out, the worker will try to kill it using the supplied
`death_penalty_class` (default: `UnixSignalDeathPenalty`). This can be overridden
if you wish to attempt to kill jobs in an application specific or 'cleaner' manner.

DeathPenalty classes are constructed with the following arguments
`BaseDeathPenalty(timeout, JobTimeoutException, job_id=job.id)`


## Custom Exception Handlers

If you need to handle errors differently for different types of jobs, or simply want to customize
RQ's default error handling behavior, run `rq worker` using the `--exception-handler` option:

```console
$ rq worker --exception-handler 'path.to.my.ErrorHandler'

# Multiple exception handlers is also supported
$ rq worker --exception-handler 'path.to.my.ErrorHandler' --exception-handler 'another.ErrorHandler'
```

If you want to disable RQ's default exception handler, use the `--disable-default-exception-handler` option:

```console
$ rq worker --exception-handler 'path.to.my.ErrorHandler' --disable-default-exception-handler
```


## Sending Commands to Worker
_New in version 1.6.0._

Starting in version 1.6.0, workers use Redis' pubsub mechanism to listen to external commands while
they're working. Two commands are currently implemented:

### Shutting Down a Worker

`send_shutdown_command()` instructs a worker to shutdown. This is similar to sending a SIGINT
signal to a worker.

```python
from redis import Redis
from rq.command import send_shutdown_command
from rq.worker import Worker

redis = Redis()

workers = Worker.all(redis)
for worker in workers:
    send_shutdown_command(redis, worker.name)  # Tells worker to shutdown
```

### Killing a Horse

`send_kill_horse_command()` tells a worker to cancel a currently executing job. If worker is
not currently working, this command will be ignored.

```python
from redis import Redis
from rq.command import send_kill_horse_command
from rq.worker import Worker, WorkerStatus

redis = Redis()

workers = Worker.all(redis)
for worker in workers:
    if worker.state == WorkerStatus.BUSY:
        send_kill_horse_command(redis, worker.name)
```


### Stopping a Job
_New in version 1.7.0._

You can use `send_stop_job_command()` to tell a worker to immediately stop a currently executing job. A job that's stopped will be sent to [FailedJobRegistry](/docs/results/#dealing-with-exceptions).

```python
from redis import Redis
from rq.command import send_stop_job_command

redis = Redis()

# This will raise an exception if job is invalid or not currently executing
send_stop_job_command(redis, job_id)
```

## Worker Pool

_New in version 1.14.0._

WorkerPool allows you to run multiple workers in a single CLI command.

Usage:

```shell
rq worker-pool high default low -n 3
```

Options:
* `-u` or `--url <Redis connection URL>`: as defined in [redis-py's docs](https://redis.readthedocs.io/en/stable/connections.html#redis.Redis.from_url).
* `-w` or `--worker-class <path.to.Worker>`: defaults to `rq.worker.Worker`. `rq.worker.SimpleWorker` is also an option.
* `-n` or `--num-workers <number of worker>`: defaults to 1.
* `-b` or `--burst`: run workers in burst mode (stops after all jobs in queue have been processed).
* `-l` or `--logging-level <level>`: defaults to `INFO`. `DEBUG`, `WARNING`, `ERROR` and `CRITICAL` are supported.
* `-S` or `--serializer <serializer>`: accepts the shorthand `json` or `pickle`, or a dotted import path. Defaults to `rq.serializers.PickleSerializer`.
* `-P` or `--path <path>`: multiple import paths are supported (e.g `rq worker --path foo --path bar`).
* `-j` or `--job-class <path.to.Job>`: defaults to `rq.job.Job`.
* `--queue-class <path.to.Queue>`: defaults to `rq.Queue`.
* `--exception-handler`: path to exception handler class. Multiple exception handlers are supported (e.g `rq worker-pool --exception-handler 'path.to.my.ErrorHandler' --exception-handler 'another.ErrorHandler'`).
* `-c` or `--config <module>`: module containing RQ settings, in the same format as [`rq worker`](#using-a-config-file). `rq worker-pool` honors the connection settings (`REDIS_URL`, `REDIS_HOST`, `SENTINEL`, etc.), `QUEUES` and `DICT_CONFIG`. Command line arguments take precedence over settings read from the config file.
