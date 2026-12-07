FROM ubuntu:22.04

ARG DEBIAN_FRONTEND=noninteractive
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8

# See: https://launchpad.net/~deadsnakes/+archive/ubuntu/ppa for supported versions of Python.
RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y \
    build-essential \
    zlib1g-dev \
    libncurses5-dev \
    libgdbm-dev \
    libnss3-dev \
    libssl-dev \
    libreadline-dev \
    libffi-dev \
    wget \
    gpg \
    software-properties-common && \
    add-apt-repository ppa:deadsnakes/ppa && \
    # Ubuntu 22.04 ships Redis 6.0, below RQ's minimum of 6.2.
    wget -qO- https://packages.redis.io/gpg | gpg --dearmor -o /usr/share/keyrings/redis-archive-keyring.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/redis-archive-keyring.gpg] https://packages.redis.io/deb jammy main" \
        > /etc/apt/sources.list.d/redis.list && \
    apt-get update

RUN apt-get install -y \
    redis-server \
    python3-pip \
    stunnel \
    python3.10 \
    python3.10-dev

RUN apt-get clean && \
    rm -rf /var/lib/apt/lists/*

COPY tests/ssl_config/private.pem tests/ssl_config/stunnel.conf /etc/stunnel/

COPY . /tmp/rq
WORKDIR /tmp/rq

RUN set -e && \
    python3 -m pip install --upgrade pip && \
    python3 -m pip install --no-cache-dir hatch tox

CMD stunnel \
    & redis-server \
    & RUN_SLOW_TESTS_TOO=1 RUN_SSL_TESTS=1 hatch run tox
