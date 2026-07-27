"""Hello World against Synadia Cloud instead of a local nats-server.

Same SimpleQueue round trip as the hello-world example, but the connection is
authenticated with a .creds file (see creds_transport.py for why a subclassed
transport is needed).

Set the connection details in the environment:

    export SYNADIA_CREDS=~/.local/share/nats/nsc/keys/creds/synadia/MyAccount/MyUser.creds
    export SYNADIA_URL=nats://connect.ngs.global:4222   # optional, this is the default

The transport reuses a stream that already exists rather than reconfiguring it,
so if an earlier run left a STREAM_simple_queue behind with different settings,
delete it first::

    nats --context synadia stream rm STREAM_simple_queue
"""

from __future__ import annotations

import datetime
import os
import sys

from kombu import Connection
from nats.js.api import StorageType

from creds_transport import CredsTransport

DEFAULT_URL = 'nats://connect.ngs.global:4222'

# Plenty for one hello-world message, and small enough to fit any tier.
MAX_BYTES = 1024 * 1024  # 1 MiB

creds = os.environ.get('SYNADIA_CREDS')
if not creds:
    sys.exit(
        'SYNADIA_CREDS is not set: point it at the .creds file downloaded '
        'from Synadia Cloud (see the README)'
    )
url = os.environ.get('SYNADIA_URL', DEFAULT_URL)

with Connection(
    url,
    transport=CredsTransport,
    transport_options={
        'creds': creds,
        # The default fetch wait is 5s, longer than the timeout below, which
        # would make the client-side timeout unreachable.
        'wait_time_seconds': 1,
        # Synadia Cloud accounts are provisioned with a JetStream tier that
        # refuses streams without an explicit size cap, so the transport's
        # default of max_bytes=-1 (unlimited) is rejected with
        # "account requires a stream config to have max bytes set"
        # (err_code=10113). These kwargs are passed through to
        # js.add_stream(), overriding the transport's defaults.
        'stream_config': {
            'max_bytes': MAX_BYTES,
            # MEMORY (the transport default) counts against a smaller quota
            # than FILE on most tiers.
            'storage': StorageType.FILE,
        },
    },
) as conn:
    # The connection is established lazily, so force it before reporting
    # success -- otherwise auth failures print "Connected" and then traceback.
    conn.connect()
    print(f'Connected to {url}')

    simple_queue = conn.SimpleQueue('simple_queue')
    try:
        message = f'helloworld, sent at {datetime.datetime.today()}'
        simple_queue.put(message)
        print(f'Sent: {message}')

        received = simple_queue.get(block=True, timeout=1)
        print(f'Received: {received.payload}')
        received.ack()
        assert received.payload == message
    finally:
        simple_queue.close()

    print('OK: round trip through Synadia Cloud')
