# Hello World (NATS JetStream)

The [Hello World example][docs] from the Kombu user guide, ported from AMQP to
the NATS JetStream transport added in [celery/kombu#2541][pr].

Only the connection URL changes from the upstream example:

```diff
-with Connection('amqp://guest:guest@localhost:5672//') as conn:
+with Connection('nats://localhost:4222') as conn:
```

[docs]: https://docs.celeryq.dev/projects/kombu/en/stable/userguide/examples.html#hello-world-example
[pr]: https://github.com/celery/kombu/pull/2541

## Run

Requires a NATS server with JetStream enabled:

```console
$ nats-server -js
```

Then, from `nats-examples/`:

```console
$ task hello-world
Sent: helloworld, sent at 2026-07-24 16:11:28.026636
Received: helloworld, sent at 2026-07-24 16:11:28.026636
```

Or run the scripts directly from this directory, once the virtualenv exists (see
the top-level README):

```console
$ ../.venv/bin/python hello_publisher.py
$ ../.venv/bin/python hello_consumer.py
```

Running the consumer against an empty queue raises `queue.Empty` after the
timeout, which is the same behaviour as the AMQP original.

## Notes

`SimpleQueue('simple_queue')` maps onto a JetStream stream named
`STREAM_simple_queue` with a durable consumer `CONSUMER_simple_queue` (the
`stream_name_prefix` / `consumer_name_prefix` transport options control those
names). The stream uses `WORK_QUEUE` retention, so acked messages are removed.

The consumer passes `wait_time_seconds` because the transport's default fetch
wait is 5s — longer than the `timeout=1` in `simple_queue.get()`, which would
otherwise make the client-side timeout unreachable:

```python
Connection('nats://localhost:4222', transport_options={'wait_time_seconds': 1})
```

Inspect the stream with the [NATS CLI][cli]:

```console
$ nats stream ls
$ nats stream info STREAM_simple_queue
```

[cli]: https://github.com/nats-io/natscli
