# Delayed Delivery / per-message TTL (NATS JetStream)

The [Native Delayed Delivery example][docs] from the Kombu user guide **cannot
be ported** to the NATS JetStream transport ([celery/kombu#2541][pr]).

`kombu.transport.native_delayed_delivery` is documented as "Only relevant for
RabbitMQ": it builds a 28-level cascade of topic exchanges chained by
`x-message-ttl` + `x-dead-letter-exchange`. Those are RabbitMQ broker features,
and the chaining needs `exchange_bind`, which virtual transports do not
implement. Running the upstream example against NATS fails immediately:

```
NotImplementedError: transport does not support exchange_bind
```

`delayed_infra.py` instead demonstrates the NATS equivalent of the same
underlying idea: a message the broker expires on its own, no consumer involved.

[docs]: https://docs.celeryq.dev/projects/kombu/en/stable/userguide/examples.html#native-delayed-delivery
[pr]: https://github.com/celery/kombu/pull/2541

## Run

From `nats-examples/`:

```console
$ task delayed-delivery
Published with expiration=3s (Nats-TTL: 3000ms), queue size: 1
After 5s, queue size: 0
OK: the broker expired the message without a consumer
```

The script asserts on both sizes, so it fails loudly if the transport stops
honouring TTLs.

## How it works

Kombu's `expiration` publish argument is in **seconds**; Kombu converts it to
milliseconds and the transport forwards it as the JetStream `Nats-TTL` header:

```python
producer.publish('delayed msg', ..., expiration=3)   # -> Nats-TTL: 3000ms
```

Per-message TTL is opt-in per stream. Without it the publish is rejected with
`BadRequestError: code=400 err_code=10166 description='per-message TTL is
disabled'`, so the example enables it:

```python
transport_options = {'stream_config': {'allow_msg_ttl': True}}
```

It requires a NATS server new enough to support per-message TTL.

Publishing the same message *without* `expiration` leaves it in the queue
indefinitely, which confirms the TTL — not stream retention — is what removes
it.
