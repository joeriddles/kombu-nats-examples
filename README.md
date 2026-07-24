# Kombu NATS examples

Examples from the [Kombu user guide][docs], ported from AMQP to the NATS
JetStream transport added in [celery/kombu#2541][pr].

| Example | Description |
| --- | --- |
| [`hello-world`](./hello-world) | Send a `helloworld` message through the broker and print it |
| [`task-queue`](./task-queue) | A simple task queue with priorities using different queues |
| [`delayed-delivery`](./delayed-delivery) | Publish with a per-message TTL and watch the broker expire it |

The transport is unreleased, so `requirements.txt` installs kombu from the PR
branch rather than PyPI.

[docs]: https://docs.celeryq.dev/projects/kombu/en/stable/userguide/examples.html
[pr]: https://github.com/celery/kombu/pull/2541
[task]: https://taskfile.dev

## Requirements

- Python 3.9+
- a NATS server with JetStream enabled (`nats-server -js`)
- [Task][task], optionally — every example is also a plain script you can run
  directly

## Run

Start a NATS server (`task server` runs `nats-server -js` for you), then:

```console
$ task run             # every example
$ task hello-world     # just one
```

The first run creates `.venv` and installs the dependencies.

## Without Task

```console
$ python3 -m venv .venv
$ .venv/bin/pip install -r requirements.txt
$ cd hello-world && ../.venv/bin/python hello_publisher.py
```

## Adding an example

Create a directory with your scripts, then add a task named after it in
`Taskfile.yml` and reference it from `run`.
