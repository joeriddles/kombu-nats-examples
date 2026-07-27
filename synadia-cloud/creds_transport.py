"""A NATS transport that authenticates with a ``.creds`` file.

Synadia Cloud does not accept user/password auth: every connection presents a
user JWT plus an NKey signature, distributed together as a single ``.creds``
file, over TLS.

The transport from celery/kombu#2541 builds its connection like this::

    self._nats_client.connect(
        f"nats://{host}:{port}",
        user=self.conninfo.userid,
        password=self.conninfo.password,
        connect_timeout=self.connection_wait_time_seconds,
    )

The URL scheme is hardcoded to ``nats://`` and the only credentials passed are
``user``/``password``, so there is no way to hand it a creds file through
``Connection(...)``.  Until the transport grows that option, this module
subclasses the channel and overrides ``_open`` to call ``nats-py`` with
``user_credentials``.

``nats-py`` upgrades the socket to TLS on its own when the URL scheme is
``tls://``, and Synadia Cloud is TLS-only, so the URL is rewritten too.

Creds auth signs a server nonce with an NKey, which ``nats-py`` imports lazily:
without the ``nkeys`` extra installed, ``connect`` fails with
``ModuleNotFoundError: No module named 'nkeys'``.  The top-level
``requirements.txt`` installs ``nats-py[nkeys]`` for this reason.

The creds path comes from the ``creds`` transport option::

    Connection(
        'nats://connect.ngs.global:4222',
        transport=CredsTransport,
        transport_options={'creds': '/path/to/user.creds'},
    )
"""

from __future__ import annotations

import os

from kombu.transport import nats as kombu_nats


class CredsChannel(kombu_nats.Channel):
    """Channel that connects with a creds file over TLS."""

    def _open(self):
        if self._nats_client is not None:
            return self._nats_client

        creds = self.options.get('creds')
        if not creds:
            raise ValueError(
                "the 'creds' transport option is required: point it at the "
                '.creds file downloaded from Synadia Cloud'
            )
        creds = os.path.expanduser(creds)
        if not os.path.isfile(creds):
            raise FileNotFoundError(f'creds file not found: {creds}')

        host = self.conninfo.hostname or kombu_nats.DEFAULT_HOST
        port = self.conninfo.port or kombu_nats.DEFAULT_PORT

        self._nats_client = kombu_nats.Client()
        # tls:// so nats-py wraps the socket in TLS. Synadia Cloud presents a
        # publicly-trusted certificate, so the system trust store is enough and
        # no tls_context is needed.
        kombu_nats.get_event_loop().run_until_complete(
            self._nats_client.connect(
                f'tls://{host}:{port}',
                user_credentials=creds,
                connect_timeout=self.connection_wait_time_seconds,
            )
        )
        self._js = self._nats_client.jetstream()
        return self._nats_client


class CredsTransport(kombu_nats.Transport):
    """NATS JetStream transport using ``.creds`` authentication."""

    Channel = CredsChannel

    def verify_connection(self, connection):
        # The upstream implementation opens a *second*, bare nats:// connection
        # with no credentials, which Synadia Cloud always rejects. Check the
        # channel that is already authenticated instead.
        #
        # Note `connection` here is the Transport itself: the virtual base's
        # establish_connection() returns `self`, and stashes the channel it
        # created in _avail_channels.
        for channel in connection._avail_channels:
            client = channel._nats_client
            return client is not None and client.is_connected
        return False
