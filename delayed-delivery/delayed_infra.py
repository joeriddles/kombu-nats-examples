"""Per-message TTL on the NATS JetStream transport.

The upstream Native Delayed Delivery example cannot be ported: it builds a
28-level cascade of RabbitMQ dead-letter exchanges and fails on this transport
with ``NotImplementedError: transport does not support exchange_bind``. See the
README.

This is the NATS equivalent of the same underlying idea -- a message that the
broker expires on its own, with no consumer involved. Kombu's ``expiration``
publish argument (in seconds) becomes the JetStream ``Nats-TTL`` header.
"""

from __future__ import annotations

import time

from kombu import Connection, Exchange, Queue

TTL_SECONDS = 3

exchange = Exchange('delayed_exchange', type='direct')
queue = Queue('delayed_demo', exchange=exchange, routing_key='delayed_demo')

# Per-message TTL is opt-in per stream. Without allow_msg_ttl the server
# rejects the publish with "per-message TTL is disabled" (err_code=10166).
transport_options = {'stream_config': {'allow_msg_ttl': True}}

with Connection('nats://localhost:4222',
                transport_options=transport_options) as connection:
    channel = connection.default_channel

    # Start from a clean stream so a rerun does not count leftover messages.
    channel._delete('delayed_demo')

    with connection.Producer() as producer:
        producer.publish(
            'delayed msg',
            exchange=exchange,
            routing_key='delayed_demo',
            declare=[queue],
            expiration=TTL_SECONDS,
        )

    published = channel._size('delayed_demo')
    print(f'Published with expiration={TTL_SECONDS}s '
          f'(Nats-TTL: {TTL_SECONDS * 1000}ms), queue size: {published}')
    assert published == 1, f'expected the message to be queued, got {published}'

    # Nothing consumes the message: the server drops it once the TTL passes.
    time.sleep(TTL_SECONDS + 2)

    remaining = channel._size('delayed_demo')
    print(f'After {TTL_SECONDS + 2}s, queue size: {remaining}')
    assert remaining == 0, f'expected the message to expire, got {remaining}'

    print('OK: the broker expired the message without a consumer')
