from __future__ import annotations

from kombu.pools import producers

from .queues import task_exchange, task_queues

priority_to_routing_key = {
    'high': 'hipri',
    'mid': 'midpri',
    'low': 'lopri',
}


def send_as_task(connection, fun, args=(), kwargs={}, priority='mid'):
    payload = {'fun': fun, 'args': args, 'kwargs': kwargs}
    routing_key = priority_to_routing_key[priority]

    with producers[connection].acquire(block=True) as producer:
        producer.publish(payload,
                         serializer='pickle',
                         compression='bzip2',
                         exchange=task_exchange,
                         # The upstream AMQP example declares only the
                         # exchange, because the broker stores the
                         # exchange-to-queue bindings server-side. Virtual
                         # transports keep the binding table in memory per
                         # channel, so a client process that declares only the
                         # exchange has an empty table: the routing key matches
                         # nothing and the message is dropped silently. Declare
                         # the queues so the binding exists in this process too.
                         declare=task_queues,
                         routing_key=routing_key)


if __name__ == '__main__':
    from kombu import Connection

    from .tasks import hello_task

    connection = Connection('nats://localhost:4222')
    send_as_task(connection, fun=hello_task, args=('Kombu',), kwargs={},
                 priority='high')
