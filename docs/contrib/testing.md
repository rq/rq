---
title: "Testing"
layout: contrib
---

### Testing RQ locally

Use Python 3.10 or newer and run the following commands from the repository root.
The tests need a Redis server (6.2 or newer), or a compatible Valkey server (7.2 or newer),
running on `localhost:6379`.
Use a dedicated test server: the suite selects an empty database and flushes it before and after tests.

Install [Hatch](https://hatch.pypa.io/latest/install/) to use the test environment configured in `pyproject.toml`.
Use an isolated installation method from its installation guide, or install it in a virtual environment.
For example, in a POSIX shell:

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install hatch
```

Keep this virtual environment activated for the Hatch commands below.

Hatch installs RQ and the test dependencies in an isolated environment. To run the suite with coverage, as CI does:

```sh
hatch run test:cov
```

### Running selected tests

For a faster feedback loop, run pytest in the same environment with a test path or keyword:

```sh
hatch run test:pytest tests/test_queue.py -k test_create_queue
```

The coverage command also accepts pytest arguments:

```sh
hatch run test:cov tests/test_queue.py -k test_create_queue
```

### Testing multiple Python versions

The current `tox.ini` defines Python 3.10, 3.11, 3.12 and 3.13 environments.
Install the interpreters you want to test, then run tox through Hatch:

```sh
hatch run -- test:tox -e py312 -- tests/test_queue.py -k test_create_queue
```

The first `--` keeps Hatch from consuming the separator used to pass arguments to tox.
Run `hatch run test:tox` to run the complete tox matrix.
The GitHub Actions matrix is configured separately in `.github/workflows/workflow.yml`
and also covers Python 3.14 and 3.15.

### Skipped Tests

Some tests are skipped for particular interpreters or operating systems.
Slow tests are skipped by default and enabled in CI. To include them locally, set
`RUN_SLOW_TESTS_TOO=1`. For example, in a POSIX shell:

```sh
RUN_SLOW_TESTS_TOO=1 hatch run test:cov
```

The coverage command writes `coverage.xml`. Pass another `--cov-report` option for
an additional report, such as HTML:

```sh
hatch run test:cov --cov-report=html
```

Check the skipped-test summary when interpreting your results. SSL tests require
the separate stunnel setup used by the Docker test environment and are not covered by a plain Redis server.

### Using Vagrant

If you rather use Vagrant, see [these instructions][v].

[v]: /contrib/vagrant/
