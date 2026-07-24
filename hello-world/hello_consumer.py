from __future__ import annotations

from kombu import Connection

with Connection(
    'nats://localhost:4222',
    transport_options={'wait_time_seconds': 1},
) as conn:
    simple_queue = conn.SimpleQueue('simple_queue')
    message = simple_queue.get(block=True, timeout=1)
    print(f'Received: {message.payload}')
    message.ack()
    simple_queue.close()
