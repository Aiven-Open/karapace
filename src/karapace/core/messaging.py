"""
karapace - Karapace producer

Copyright (c) 2023 Aiven Ltd
See LICENSE for details
"""

from aiokafka.errors import MessageSizeTooLargeError
from karapace.core.config import Config
from karapace.core.errors import SchemaTooLargeException
from karapace.core.kafka.producer import KafkaProducer
from karapace.core.kafka_utils import get_oauth_token_provider
from karapace.core.key_format import KeyFormatter
from karapace.core.offset_watcher import OffsetWatcher
from karapace.core.utils import json_encode
from karapace.version import __version__
from typing import Any, Final

import logging
import time

LOG = logging.getLogger(__name__)
X_REGISTRY_VERSION_HEADER = ("X-Registry-Version", f"karapace-{__version__}".encode())


class KarapaceProducer:
    def __init__(self, *, config: Config, offset_watcher: OffsetWatcher, key_formatter: KeyFormatter):
        self._producer: KafkaProducer | None = None
        self._config = config
        self._offset_watcher = offset_watcher
        self._key_formatter = key_formatter
        self._kafka_timeout = 10
        self._schemas_topic = self._config.topic_name
        self._x_origin_host_header: Final = ("X-Origin-Host", self._config.host.encode())

    def initialize_karapace_producer(
        self,
    ) -> None:
        # When the operator configures `sasl_oauth_token_provider_class`,
        # surface the same provider here so writes to `_schemas` can
        # authenticate against an OAUTHBEARER-secured broker. Without
        # this, OAUTHBEARER deployments time out at the producer's
        # SASL handshake even though the master coordinator and schema
        # reader paths succeed.
        oauth_kwargs: dict[str, Any] = {}
        oauth_token_provider = get_oauth_token_provider(self._config)
        if oauth_token_provider is not None:
            oauth_kwargs["sasl_oauth_token_provider"] = oauth_token_provider

        while True:
            try:
                self._producer = KafkaProducer(
                    bootstrap_servers=self._config.bootstrap_uri,
                    client_id=self._config.client_id,
                    verify_connection=False,
                    security_protocol=self._config.security_protocol,
                    ssl_check_hostname=self._config.ssl_check_hostname,
                    ssl_cafile=self._config.ssl_cafile,
                    ssl_certfile=self._config.ssl_certfile,
                    ssl_keyfile=self._config.ssl_keyfile,
                    sasl_mechanism=self._config.sasl_mechanism,
                    sasl_plain_username=self._config.sasl_plain_username,
                    sasl_plain_password=self._config.sasl_plain_password,
                    metadata_max_age_ms=self._config.metadata_max_age_ms,
                    socket_timeout_ms=2000,  # missing topics will block unless we cache cluster metadata and pre-check
                    connections_max_idle_ms=self._config.connections_max_idle_ms,  # helps through cluster upgrades ??
                    debug=self._config.librdkafka_debug,
                    **oauth_kwargs,
                )
                return
            except Exception:
                LOG.exception("Unable to create producer, retrying")
                time.sleep(1)

    def close(self) -> None:
        LOG.info("Closing karapace_producer")
        if self._producer is not None:
            self._producer.flush()

    def _send_kafka_message(self, key: bytes | str, value: bytes | str) -> None:
        assert self._producer is not None

        if isinstance(key, str):
            key = key.encode("utf8")
        if isinstance(value, str):
            value = value.encode("utf8")

        future = self._producer.send(
            self._schemas_topic,
            key=key,
            value=value,
            headers=[X_REGISTRY_VERSION_HEADER, self._x_origin_host_header],
        )
        self._producer.flush(timeout=self._kafka_timeout)
        try:
            msg = future.result(self._kafka_timeout)
        except MessageSizeTooLargeError as ex:
            raise SchemaTooLargeException from ex

        sent_offset = msg.offset()

        LOG.info(
            "Waiting for schema reader to catch up. key: %r, value: %r, offset: %r",
            key,
            value,
            sent_offset,
        )

        if sent_offset is not None and self._offset_watcher.wait_for_offset(sent_offset, timeout=60) is True:
            LOG.info(
                "Schema reader has found key. key: %r, value: %r, offset: %r",
                key,
                value,
                sent_offset,
            )
        else:
            raise RuntimeError(
                "Schema reader timed out while looking for key. key: {!r}, value: {!r}, offset: {}".format(
                    key, value, sent_offset
                )
            )

    def send_message(self, *, key: dict[str, Any], value: dict[str, Any] | None) -> None:
        key_bytes = self._key_formatter.format_key(key)
        value_bytes: bytes | str = b""
        if value is not None:
            value_bytes = json_encode(value, binary=True, compact=True)
        self._send_kafka_message(key=key_bytes, value=value_bytes)
