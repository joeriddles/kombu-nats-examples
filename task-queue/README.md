# Task Queue (NATS JetStream)

The [Task Queue example][docs] from the Kombu user guide, ported from AMQP to
the NATS JetStream transport added in [celery/kombu#2541][pr].

A very simple task queue using pickle, with primitive support for priorities
using different queues (`hipri`, `midpri`, `lopri`).

[docs]: https://docs.celeryq.dev/projects/kombu/en/stable/userguide/examples.html#task-queue-example
[pr]: https://github.com/celery/kombu/pull/2541

## Run

Requires a NATS server with JetStream enabled:

```console
$ nats-server -js
```

Then, from `nats-examples/`:

```console
$ task task-queue
Connected to nats://:**@localhost:4222//
Got task: hello_task('Kombu')
```

The worker runs until interrupted, so the task stops it after a timeout. To run
the two halves yourself, from this directory:

```console
$ ../.venv/bin/python -m simple_task_queue.worker   # in one terminal
$ ../.venv/bin/python -m simple_task_queue.client   # in another
```

## Changes from the upstream example

`queues.py`, `tasks.py`, and `worker.py` are unchanged except for the
connection URL. `client.py` needed one further change.

Upstream publishes declaring only the exchange:

```python
producer.publish(payload, ..., exchange=task_exchange,
                 declare=[task_exchange], routing_key=routing_key)
```

That works on AMQP because RabbitMQ stores exchange-to-queue bindings
server-side: the worker declares and binds the queues, and the broker resolves
`tasks` + `hipri` to the `hipri` queue for any client.

Virtual transports (NATS, Redis, memory, ...) instead keep the binding table in
memory on the channel, so it is empty in a client process that only declares the
exchange. `Channel._lookup('tasks', 'hipri')` returns an empty set, and because
`deadletter_queue` is `None` the message is dropped **silently** — `publish()`
returns normally, no exception and no `UndeliverableWarning`. Pre-declaring the
queues from another process does not help; the table is per-channel.

So the client declares the queues, which creates the bindings in its own channel:

```python
producer.publish(payload, ..., exchange=task_exchange,
                 declare=task_queues, routing_key=routing_key)
```

This is standard Kombu virtual-transport behaviour rather than anything specific
to NATS — the in-memory transport resolves the same publish to an empty set —
but it is worth knowing when porting AMQP examples, since the failure is silent.

## Notes

Each queue maps onto its own JetStream stream (`STREAM_hipri`, `STREAM_midpri`,
`STREAM_lopri`) with a matching durable consumer, using `WORK_QUEUE` retention
so acked messages are removed. Inspect them with the [NATS CLI][cli]:

```console
$ nats stream ls
$ nats stream info STREAM_hipri
```

[cli]: https://github.com/nats-io/natscli
