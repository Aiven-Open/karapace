"""
karapace - Kafka schema reader

Copyright (c) 2023 Aiven Ltd
See LICENSE for details
"""

from __future__ import annotations, with_statement

from aiokafka.errors import (
    GroupAuthorizationFailedError,
    InvalidReplicationFactorError,
    KafkaConfigurationError,
    KafkaTimeoutError,
    KafkaUnavailableError,
    LeaderNotAvailableError,
    NoBrokersAvailable,
    NodeNotReadyError,
    NotLeaderForPartitionError,
    TopicAlreadyExistsError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)
from avro.schema import Schema as AvroSchema
from collections.abc import Mapping, Sequence
from confluent_kafka import Message, TopicCollection, TopicPartition
from contextlib import closing, ExitStack
from enum import Enum
from karapace.core.instrumentation.tracer import Tracer
from karapace.core import constants
from karapace.core.config import Config
from karapace.core.coordinator.master_coordinator import MasterCoordinator
from karapace.core.dependency import Dependency
from karapace.core.errors import InvalidReferences, InvalidSchema, InvalidVersion, ShutdownException
from karapace.core.in_memory_database import KarapaceDatabase
from karapace.core.kafka.admin import KafkaAdminClient
from karapace.core.kafka.common import translate_from_kafkaerror
from karapace.core.kafka.consumer import KafkaConsumer
from karapace.core.kafka_error_handler import KafkaErrorHandler, KafkaErrorLocation
from karapace.core.kafka_utils import get_oauth_token_provider
from karapace.core.key_format import is_key_in_canonical_format, KeyFormatter, KeyMode
from karapace.core.offset_watcher import OffsetWatcher
from karapace.core.protobuf.exception import ProtobufException
from karapace.core.protobuf.schema import ProtobufSchema
from karapace.core.schema_models import parse_protobuf_schema_definition, SchemaType, TypedSchema, ValidatedTypedSchema
from karapace.core.schema_references import LatestVersionReference, Reference, reference_from_mapping, Referents

from karapace.core.stats import StatsClient
from karapace.core.typing import JsonObject, JsonSchemaValidator, Mode, SchemaReaderStoppper, Subject, Version
from karapace.core.utils import json_decode, JSONDecodeError, shutdown
from threading import Event, Lock, Thread
from typing import Final, cast

import asyncio
import json
import logging
import time

LOG = logging.getLogger(__name__)

# The value `0` is a valid offset and it represents the first message produced
# to a topic, therefore it can not be used.
OFFSET_UNINITIALIZED: Final = -2
OFFSET_EMPTY: Final = -1

KAFKA_CLIENT_CREATION_TIMEOUT_SECONDS: Final = 2.0
SCHEMA_TOPIC_CREATION_TIMEOUT_SECONDS: Final = 5.0

# If handle_messages throws at least UNHEALTHY_CONSECUTIVE_ERRORS
# for UNHEALTHY_TIMEOUT_SECONDS the SchemaReader will be reported unhealthy
UNHEALTHY_TIMEOUT_SECONDS: Final = 10.0
UNHEALTHY_CONSECUTIVE_ERRORS: Final = 3

# For good startup performance the consumption of multiple
# records for each consume round is essential.
# Consumer default is 1 message for each consume call and after
# startup the default is a good value. If consumer would expect
# more messages it would return control back after timeout and
# Making schema storing latency to be `processing time + timeout`.
MAX_MESSAGES_TO_CONSUME_ON_STARTUP: Final = 1000
MAX_MESSAGES_TO_CONSUME_AFTER_STARTUP: Final = 1
MESSAGE_CONSUME_TIMEOUT_SECONDS: Final = 0.2


class MessageType(Enum):
    config = "CONFIG"
    schema = "SCHEMA"
    delete_subject = "DELETE_SUBJECT"
    no_operation = "NOOP"
    mode = "MODE"


def _create_consumer_from_config(config: Config) -> KafkaConsumer:
    # Group not set on purpose, all consumers read the same data
    # NOTE: Don't pass topic= here to avoid subscribing before the topic exists
    # (causes issues with confluent-kafka 2.13+). Subscribe after topic creation instead.
    session_timeout_ms = config.session_timeout_ms
    kwargs: dict = dict(
        bootstrap_servers=config.bootstrap_uri,
        enable_auto_commit=False,
        client_id=config.client_id,
        fetch_max_wait_ms=50,
        security_protocol=config.security_protocol,
        ssl_check_hostname=config.ssl_check_hostname,
        ssl_cafile=config.ssl_cafile,
        ssl_certfile=config.ssl_certfile,
        ssl_keyfile=config.ssl_keyfile,
        sasl_mechanism=config.sasl_mechanism,
        sasl_plain_username=config.sasl_plain_username,
        sasl_plain_password=config.sasl_plain_password,
        debug=config.librdkafka_debug,
        auto_offset_reset="earliest",
        session_timeout_ms=session_timeout_ms,
        metadata_max_age_ms=config.metadata_max_age_ms,
    )
    token_provider = get_oauth_token_provider(config)
    if token_provider is not None:
        kwargs["sasl_oauth_token_provider"] = token_provider
    return KafkaConsumer(**kwargs)


def _create_admin_client_from_config(config: Config) -> KafkaAdminClient:
    kwargs: dict = dict(
        bootstrap_servers=config.bootstrap_uri,
        client_id=config.client_id,
        security_protocol=config.security_protocol,
        ssl_check_hostname=config.ssl_check_hostname,
        ssl_cafile=config.ssl_cafile,
        ssl_certfile=config.ssl_certfile,
        ssl_keyfile=config.ssl_keyfile,
        sasl_mechanism=config.sasl_mechanism,
        sasl_plain_username=config.sasl_plain_username,
        sasl_plain_password=config.sasl_plain_password,
        debug=config.librdkafka_debug,
    )
    token_provider = get_oauth_token_provider(config)
    if token_provider is not None:
        kwargs["sasl_oauth_token_provider"] = token_provider
    return KafkaAdminClient(**kwargs)


class KafkaSchemaReader(Thread, SchemaReaderStoppper):
    def __init__(
        self,
        config: Config,
        offset_watcher: OffsetWatcher,
        key_formatter: KeyFormatter,
        database: KarapaceDatabase,
        stats: StatsClient,
        master_coordinator: MasterCoordinator | None = None,
    ) -> None:
        Thread.__init__(self, name="schema-reader")
        self.master_coordinator = master_coordinator
        self.timeout_s = MESSAGE_CONSUME_TIMEOUT_SECONDS
        self.max_messages_to_process = MAX_MESSAGES_TO_CONSUME_ON_STARTUP
        self.config = config

        self.database = database
        self.admin_client: KafkaAdminClient | None = None
        self.topic_replication_factor = self.config.replication_factor
        self.consumer: KafkaConsumer | None = None
        self._offset_watcher = offset_watcher
        self.stats = stats
        self.kafka_error_handler: KafkaErrorHandler = KafkaErrorHandler(config=config)
        self._tracer = Tracer()

        # indicate whether karapace created the schema_topic
        self._karapace_created_schema_topic: bool = False

        # Thread synchronization objects
        # - offset is used by the REST API to wait until this thread has
        # consumed the produced messages. This makes the REST APIs more
        # consistent (e.g. a request to a schema that was just produced will
        # return the correct data.)
        # - highest_offset's last seen value is stored by the REST API to
        # expose reader loading progress for health status endpoint.
        # - ready is used by the REST API to wait until this thread has
        # synchronized with data in the schema topic. This prevents the server
        # from returning stale data (e.g. a schemas has been soft deleted, but
        # the topic has not been compacted yet, waiting allows this to consume
        # the soft delete message and return the correct data instead of the
        # old stale version that has not been deleted yet.)
        self.offset = OFFSET_UNINITIALIZED
        self._highest_offset = OFFSET_UNINITIALIZED
        # when a master its elected as master we should read the last arrived messages at least
        # once. This lock prevent the concurrent modification of the `ready` flag.
        self._ready_lock = Lock()
        self._ready = False

        # This event controls when the Reader should stop running, it will be
        # set by another thread (e.g. `KarapaceSchemaRegistry`)
        self._stop_schema_reader = Event()

        self.key_formatter = key_formatter

        # Metrics
        self.processed_canonical_keys_total = 0
        self.processed_deprecated_karapace_keys_total = 0
        self.last_check = time.monotonic()
        self.start_time = time.monotonic()
        self.startup_previous_processed_offset = 0
        # Set once, on the first catch-up with the end of the schemas topic
        # after this process started. Unlike `_ready`, it is never cleared by a
        # rebalance or master transition (set_not_ready), so it tells whether
        # the in-memory database has ever held the complete topic content.
        self._initial_load_completed = Event()

        self.consecutive_unexpected_errors: int = 0
        self.consecutive_unexpected_errors_start: float = 0

    def close(self) -> None:
        LOG.info("Closing schema_reader")
        self._stop_schema_reader.set()

    def run(self) -> None:
        with ExitStack() as stack:
            while not self._stop_schema_reader.is_set() and self.admin_client is None:
                try:
                    self.admin_client = _create_admin_client_from_config(self.config)
                except (NodeNotReadyError, NoBrokersAvailable, AssertionError):
                    LOG.warning("[Admin Client] No Brokers available yet. Retrying")
                    self._stop_schema_reader.wait(timeout=KAFKA_CLIENT_CREATION_TIMEOUT_SECONDS)
                except KafkaConfigurationError:
                    LOG.warning("[Admin Client] Invalid configuration. Bailing")
                    self._stop_schema_reader.set()
                    raise
                except Exception as e:
                    LOG.exception("[Admin Client] Unexpected exception. Retrying")
                    self.stats.unexpected_exception(ex=e, where="admin_client_instantiation")
                    self._stop_schema_reader.wait(timeout=KAFKA_CLIENT_CREATION_TIMEOUT_SECONDS)

            assert self.admin_client is not None

            while not self._stop_schema_reader.is_set() and self.consumer is None:
                try:
                    self.consumer = _create_consumer_from_config(self.config)
                    stack.enter_context(closing(self.consumer))
                except (NodeNotReadyError, NoBrokersAvailable, AssertionError):
                    LOG.warning("[Consumer] No Brokers available yet. Retrying")
                    self._stop_schema_reader.wait(timeout=KAFKA_CLIENT_CREATION_TIMEOUT_SECONDS)
                except KafkaConfigurationError:
                    LOG.warning("[Consumer] Invalid configuration. Bailing")
                    self._stop_schema_reader.set()
                    raise
                except Exception as e:
                    LOG.exception("[Consumer] Unexpected exception. Retrying")
                    self.stats.unexpected_exception(ex=e, where="consumer_instantiation")
                    self._stop_schema_reader.wait(timeout=KAFKA_CLIENT_CREATION_TIMEOUT_SECONDS)

            assert self.consumer is not None

            # Perform a metadata list, which is allowed in a describe permission, whereas
            # topic-create permissions are a coarser permission grant, not typically given out
            #
            # check if schema topic is already created, if not try to create it
            try:
                schema_topic_exists = self.config.topic_name in self.admin_client.list_topics(timeout=1).topics.keys()
            except Exception as e:
                schema_topic_exists = False
                LOG.exception(
                    "[Schema Topic] unable to list topics, failed when looking for topic: %r", self.config.topic_name
                )
                self.stats.unexpected_exception(ex=e, where="config_topic_existence")
            while not self._stop_schema_reader.is_set() and not schema_topic_exists:
                try:
                    LOG.debug("[Schema Topic] Creating %r", self.config.topic_name)
                    topic = self.admin_client.new_topic(
                        name=self.config.topic_name,
                        num_partitions=constants.SCHEMA_TOPIC_NUM_PARTITIONS,
                        replication_factor=self.config.replication_factor,
                        config={"cleanup.policy": "compact"},
                    )
                    LOG.debug("[Schema Topic] Successfully created %r", topic.topic)
                    self._karapace_created_schema_topic = True
                    schema_topic_exists = True
                except TopicAlreadyExistsError:
                    LOG.warning("[Schema Topic] Already exists %r", self.config.topic_name)
                    schema_topic_exists = True
                except InvalidReplicationFactorError:
                    LOG.debug(
                        "[Schema Topic] Failed to create topic %r, not enough Kafka brokers ready yet, retrying",
                        self.config.topic_name,
                    )
                    self._stop_schema_reader.wait(timeout=SCHEMA_TOPIC_CREATION_TIMEOUT_SECONDS)
                except Exception:
                    LOG.exception("[Schema Topic] Failed to create %r, retrying", self.config.topic_name)
                    self._stop_schema_reader.wait(timeout=SCHEMA_TOPIC_CREATION_TIMEOUT_SECONDS)

            # Subscribe to topic AFTER it has been created
            # This is critical with confluent-kafka 2.13+ where subscribing to a non-existent topic
            # causes the consumer to not pick up messages even after the topic is created
            if schema_topic_exists:
                LOG.debug("[Consumer] Subscribing to topic %r after creation", self.config.topic_name)
                self.consumer.subscribe([self.config.topic_name])

                # Wait for partition assignment to complete by doing an initial poll
                # The subscribe() call is asynchronous and partitions are assigned during poll/consume
                LOG.debug("[Consumer] Waiting for partition assignment")
                for _ in range(10):  # Try up to 10 times with 100ms timeout each = 1 second total
                    assignment = self.consumer.assignment()
                    if assignment:
                        LOG.debug("[Consumer] Partitions assigned: %s", assignment)
                        break
                    # Trigger partition assignment by polling
                    self.consumer.poll(0.1)
                else:
                    LOG.warning("[Consumer] No partitions assigned after waiting, will retry during consumption")

            while not self._stop_schema_reader.is_set():
                if self.offset == OFFSET_UNINITIALIZED:
                    # Handles also a unusual case of purged schemas topic where starting offset can be > 0
                    # and no records to process.
                    self.offset = self._get_beginning_offset()
                try:
                    self.handle_messages()
                    self.consecutive_unexpected_errors = 0
                except ShutdownException:
                    self._stop_schema_reader.set()
                    shutdown()
                except KafkaUnavailableError:
                    self.consecutive_unexpected_errors += 1
                    LOG.warning("Kafka cluster is unavailable or broker can't be resolved.")
                except Exception as e:
                    self.stats.unexpected_exception(ex=e, where="schema_reader_loop")
                    self.consecutive_unexpected_errors += 1
                    if self.consecutive_unexpected_errors == 1:
                        self.consecutive_unexpected_errors_start = time.monotonic()
                    LOG.warning("Unexpected exception in schema reader loop - %s", e)

    async def is_healthy(self) -> bool:
        with self._tracer.get_tracer().start_as_current_span(
            self._tracer.get_name_from_caller_with_class(self, self.is_healthy)
        ):
            if (
                self.consecutive_unexpected_errors >= UNHEALTHY_CONSECUTIVE_ERRORS
                and (duration := time.monotonic() - self.consecutive_unexpected_errors_start) >= UNHEALTHY_TIMEOUT_SECONDS
            ):
                LOG.warning(
                    "Health check failed with %s consecutive errors in %s seconds",
                    self.consecutive_unexpected_errors,
                    duration,
                )
                return False

            try:
                # Explicitly check if topic exists.
                # This needs to be done because in case of missing topic the consumer will not repeat the error
                # on conscutive consume calls and instead will return empty list.
                assert self.admin_client is not None
                topic = self.config.topic_name
                res = self.admin_client.describe_topics(TopicCollection([topic]))
                await asyncio.wrap_future(res[topic])
            except Exception as e:
                LOG.warning("Health check failed with %r", e)
                return False

            return True

    def _get_beginning_offset(self) -> int:
        assert self.consumer is not None, "Thread must be started"

        try:
            beginning_offset, _ = self.consumer.get_watermark_offsets(TopicPartition(self.config.topic_name, 0))
            # The `-1` decrement here is due to historical reasons (evolution of schema reader and offset watcher):
            # * The first `OffsetWatcher` implementation needed this for flagging empty offsets
            # * Then synchronization and locking was changed and this remained
            # * See https://github.com/Aiven-Open/karapace/pull/364/files
            # * See `OFFSET_EMPTY` and `OFFSET_UNINITIALIZED`
            return beginning_offset - 1
        except KafkaTimeoutError:
            LOG.warning("Reading begin offsets timed out.")
        except UnknownTopicOrPartitionError:
            LOG.warning("Topic: %r does not yet exist.", self.config.topic_name)
        except (LeaderNotAvailableError, NotLeaderForPartitionError):
            LOG.warning("Retrying to find leader for schema topic partition.")
        except Exception as e:
            self.stats.unexpected_exception(ex=e, where="_get_beginning_offset")
            LOG.exception("Unexpected exception when reading begin offsets.")
        return OFFSET_UNINITIALIZED

    def _is_ready(self, consumed_batch_empty: bool = True) -> bool:
        """
        Always call `_is_ready` only if `self._ready` is False.
        Removed the check since now with the Lock the lookup it's a costly operation.
        """
        assert self.consumer is not None, "Thread must be started"

        try:
            _, end_offset = self.consumer.get_watermark_offsets(TopicPartition(self.config.topic_name, 0))
        except KafkaTimeoutError:
            LOG.warning("Reading end offsets timed out.")
            return False
        except UnknownTopicOrPartitionError:
            LOG.warning("Topic does not yet exist.")
            return False
        except (LeaderNotAvailableError, NotLeaderForPartitionError):
            LOG.warning("Retrying to find leader for schema topic partition.")
            return False
        except Exception as e:
            self.stats.unexpected_exception(ex=e, where="_is_ready")
            LOG.exception("Unexpected exception when reading end offsets.")
            return False
        # Offset in the response is the offset for the next upcoming message.
        # Reduce by one for actual highest offset.
        self._highest_offset = end_offset - 1

        # Log when replay starts (first time we know how many messages to process)
        if self.startup_previous_processed_offset == 0 and self._highest_offset > 0:
            LOG.info(
                "Starting schema replay: %s messages to process (offset 0 to %s)",
                self._highest_offset + 1,
                self._highest_offset,
            )

        cur_time = time.monotonic()
        time_from_last_check = cur_time - self.last_check
        progress_pct = 0 if not self._highest_offset else round((self.offset / self._highest_offset) * 100, 2)
        startup_processed_message_per_second = (self.offset - self.startup_previous_processed_offset) / time_from_last_check
        LOG.debug(
            "Replay progress (%s): %s/%s (%s %%) (recs/s %s)",
            round(time_from_last_check, 2),
            self.offset,
            self._highest_offset,
            progress_pct,
            startup_processed_message_per_second,
        )
        self.last_check = cur_time
        self.startup_previous_processed_offset = self.offset
        ready = self.offset >= self._highest_offset

        # The consumer never delivers transaction control records (or aborted
        # transactional messages) to the application, so `self.offset` can stall
        # one or more offsets short of `_highest_offset` when the topic tail is
        # such a record (e.g. a topic replicated via MirrorMaker with EOS). The
        # consumer's fetch position does advance past these, so use it as a
        # fallback catch-up signal. Only trust it when the last consume returned
        # an empty batch: otherwise pending unprocessed messages could flip the
        # reader ready before they are stored.
        if not ready and consumed_batch_empty:
            try:
                positions = self.consumer.position([TopicPartition(self.config.topic_name, 0)])
                position_offset = positions[0].offset if positions else None
                if isinstance(position_offset, int) and position_offset >= end_offset:
                    if not self._initial_load_completed.is_set():
                        LOG.info(
                            "Reader caught up via consumer position %s (offset %s, end %s); "
                            "topic tail is a non-deliverable record",
                            position_offset,
                            self.offset,
                            end_offset,
                        )
                    ready = True
            except Exception as e:  # noqa: BLE001
                self.stats.unexpected_exception(ex=e, where="_is_ready_position")
                LOG.warning("Unexpected exception when reading consumer position.")

        if ready:
            self.max_messages_to_process = MAX_MESSAGES_TO_CONSUME_AFTER_STARTUP
            # Log completion only once, not on every re-readiness after a
            # rebalance / master transition that flipped the flag back.
            if not self._initial_load_completed.is_set():
                LOG.info(
                    "Schema replay completed in %.2f seconds (processed %s messages)",
                    time.monotonic() - self.start_time,
                    self.offset,
                )
                self._initial_load_completed.set()
            # Initialize metrics with current database state when becoming ready
            self._initialize_metrics()
        return ready

    def highest_offset(self) -> int:
        with self._tracer.get_tracer().start_as_current_span(
            self._tracer.get_name_from_caller_with_class(self, self.highest_offset)
        ):
            return max(self._highest_offset, self._offset_watcher.greatest_offset())

    @property
    def initial_load_completed(self) -> bool:
        """Whether the reader has caught up with the schemas topic at least once since it started.

        Unlike `ready()`, this stays true across rebalances and master transitions. Until it is
        true, the in-memory database may be empty or partial and must not be used to answer
        requests.
        """
        return self._initial_load_completed.is_set()

    def ready(self) -> bool:
        with self._tracer.get_tracer().start_as_current_span(self._tracer.get_name_from_caller_with_class(self, self.ready)):
            with self._ready_lock:
                return self._ready

    def set_not_ready(self) -> None:
        with self._ready_lock:
            self._ready = False

    @staticmethod
    def _parse_message_value(raw_value: str | bytes) -> JsonObject | None:
        value = json_decode(raw_value)
        if isinstance(value, dict):
            return value
        if value is None or value == "":
            return None
        raise TypeError("Invalid type for value")

    def handle_messages(self) -> None:
        assert self.consumer is not None, "Thread must be started"
        msgs: list[Message] = self.consumer.consume(timeout=self.timeout_s, num_messages=self.max_messages_to_process)
        self._update_is_ready_flag(consumed_batch_empty=not msgs)

        watch_offsets = False
        if self.master_coordinator is not None:
            primary_info = self.master_coordinator.get_master_info()
            # keep old behavior for True. When are_we_master is False, then we are a follower, so we should not accept direct
            # writes anyway. When are_we_master is None, then this particular node is waiting for a stable value, so any
            # messages off the topic are writes performed by another node
            # Also if master_eligibility is disabled by configuration, disable writes too
            if primary_info.primary:
                watch_offsets = True

        self.consume_messages(msgs, watch_offsets)

    def consume_messages(self, msgs: list[Message], watch_offsets: bool) -> None:
        schema_records_processed_keymode_canonical = 0
        schema_records_processed_keymode_deprecated_karapace = 0
        for msg in msgs:
            try:
                message_key = msg.key()
                message_value = msg.value()
                message_error = msg.error()
                if message_error is not None:
                    raise translate_from_kafkaerror(message_error)

                # Skip empty control/placeholder records (no key and no value)
                if (message_key is None or message_key == b"") and (message_value is None or message_value == b""):
                    LOG.debug("Skipping empty message at offset %s", msg.offset())
                    self.offset = cast(int, msg.offset())
                    continue

                assert message_key is not None
                key = json_decode(message_key)
            except AssertionError as exc:
                LOG.warning("Empty msg.key() at offset %s", msg.offset())
                self.offset = cast(int, msg.offset())  # Invalid entry shall also move the offset so Karapace makes progress.
                self.kafka_error_handler.handle_error(location=KafkaErrorLocation.SCHEMA_READER, error=exc)
                continue  # [non-strict mode]
            except JSONDecodeError as exc:
                non_bytes_key = msg.key().decode()  # type: ignore[union-attr]
                LOG.warning("Invalid JSON in msg.key(): %s at offset %s", non_bytes_key, msg.offset())
                self.offset = cast(int, msg.offset())  # Invalid entry shall also move the offset so Karapace makes progress.
                self.kafka_error_handler.handle_error(location=KafkaErrorLocation.SCHEMA_READER, error=exc)
                continue  # [non-strict mode]
            except (GroupAuthorizationFailedError, TopicAuthorizationFailedError) as exc:
                LOG.error(
                    "Kafka authorization error when consuming from %s: %s %s",
                    self.config.topic_name,
                    exc,
                    msg.error(),
                )
                if self.kafka_error_handler.schema_reader_strict_mode:
                    raise ShutdownException from exc
                continue

            assert isinstance(key, dict)
            msg_keymode = KeyMode.CANONICAL if is_key_in_canonical_format(key) else KeyMode.DEPRECATED_KARAPACE
            # Key mode detection happens on startup.
            # Default keymode is CANONICAL and preferred unless any data consumed
            # has key in non-canonical format. If keymode is set to DEPRECATED_KARAPACE
            # the subsequent keys are omitted from detection.
            if self.key_formatter.get_keymode() == KeyMode.CANONICAL and msg_keymode == KeyMode.DEPRECATED_KARAPACE:
                self.key_formatter.set_keymode(KeyMode.DEPRECATED_KARAPACE)

            value = None
            if message_value:
                try:
                    value = self._parse_message_value(message_value)
                except (JSONDecodeError, TypeError) as exc:
                    LOG.warning("Invalid JSON in msg.value() at offset %s", msg.offset())
                    self.offset = cast(
                        int, msg.offset()
                    )  # Invalid entry shall also move the offset so Karapace makes progress.
                    self.kafka_error_handler.handle_error(location=KafkaErrorLocation.SCHEMA_READER, error=exc)
                    continue  # [non-strict mode]

            try:
                self.handle_msg(key, value)
            except (InvalidSchema, InvalidVersion, TypeError) as exc:
                self.kafka_error_handler.handle_error(location=KafkaErrorLocation.SCHEMA_READER, error=exc)
                continue
            finally:
                self.offset = cast(int, msg.offset())

            if msg_keymode == KeyMode.CANONICAL:
                schema_records_processed_keymode_canonical += 1
            else:
                schema_records_processed_keymode_deprecated_karapace += 1

            with self._ready_lock:
                if self._ready and watch_offsets:
                    self._offset_watcher.offset_seen(self.offset)

        self._report_schema_metrics(
            schema_records_processed_keymode_canonical,
            schema_records_processed_keymode_deprecated_karapace,
        )

    def _update_is_ready_flag(self, consumed_batch_empty: bool = True) -> None:
        update_ready_flag = False

        # to keep the lock as few as possible.
        with self._ready_lock:
            if self._ready is False:
                update_ready_flag = True

        if update_ready_flag:
            new_ready_flag = self._is_ready(consumed_batch_empty=consumed_batch_empty)
            with self._ready_lock:
                self._ready = new_ready_flag

    def _update_schema_gauges(self) -> tuple[int, int, int, int]:
        """Update all schema-related gauge metrics with current database state.

        Returns:
            Tuple of (num_subjects, num_schemas, live_versions, soft_deleted_versions)
        """
        num_schemas = self.database.num_schemas()
        num_subjects = self.database.num_subjects()
        live_versions, soft_deleted_versions = self.database.num_schema_versions()

        self.stats.set_schemas_num_total(value=num_schemas)
        self.stats.set_subjects_num_total(value=num_subjects)
        self.stats.set_schema_versions_num_total(live_versions=live_versions, soft_deleted_versions=soft_deleted_versions)

        return num_subjects, num_schemas, live_versions, soft_deleted_versions

    def _initialize_metrics(self) -> None:
        """Initialize metrics with current database state."""
        num_subjects, num_schemas, live_versions, soft_deleted_versions = self._update_schema_gauges()
        LOG.debug(
            "Metrics initialized: subjects=%s, schemas=%s, live_versions=%s, soft_deleted_versions=%s",
            num_subjects,
            num_schemas,
            live_versions,
            soft_deleted_versions,
        )

    def _report_schema_metrics(
        self,
        schema_records_processed_keymode_canonical: int,
        schema_records_processed_keymode_deprecated_karapace: int,
    ) -> None:
        # Update processing counter always.
        self.stats.schema_records_processed(
            with_canonical_key=schema_records_processed_keymode_canonical,
            with_deprecated_key=schema_records_processed_keymode_deprecated_karapace,
        )

        # Always update gauges to reflect current database state
        # This ensures metrics stay accurate even if no new records are processed
        self._update_schema_gauges()

    def _handle_msg_config(self, key: dict, value: dict | None) -> None:
        subject = key.get("subject")
        if subject is not None:
            if self.database.find_subject(subject=subject) is None:
                LOG.debug("Adding first version of subject: %r with no schemas", subject)
                self.database.insert_subject(subject=subject)
            if not value:
                LOG.debug("Deleting compatibility config completely for subject: %r", subject)
                self.database.delete_subject_compatibility(subject=subject)
            else:
                LOG.debug("Setting subject: %r config to: %r, value: %r", subject, value["compatibilityLevel"], value)
                self.database.set_subject_compatibility(subject=subject, compatibility=value["compatibilityLevel"])
        elif value is not None:
            LOG.debug("Setting global config to: %r, value: %r", value["compatibilityLevel"], value)
            self.config.compatibility = value["compatibilityLevel"]

    def _handle_msg_delete_subject(self, key: dict, value: dict | None) -> None:
        if value is None:
            LOG.warning("DELETE_SUBJECT record does not have a value, should have")
            raise ValueError("DELETE_SUBJECT record does not have a value, should have")

        subject = value["subject"]
        version = Version(value["version"])
        if self.database.find_subject(subject=subject) is None:
            LOG.warning("Subject: %r did not exist, should have", subject)
        else:
            LOG.debug("Deleting subject: %r, value: %r", subject, value)
            self.database.delete_subject(subject=subject, version=version)

    def _handle_msg_mode(self, key: dict, value: dict | None) -> None:
        subject = key.get("subject")
        mode = None
        if value:
            try:
                mode = Mode(value["mode"])
            except ValueError:
                # A migrated topic may carry modes we do not implement. Ignoring beats
                # shutting the reader down in strict mode.
                LOG.warning("Ignoring unknown mode %r for subject: %r", value.get("mode"), subject)
                return

        if subject is not None:
            if self.database.find_subject(subject=subject) is None:
                LOG.debug("Adding subject: %r for mode setting", subject)
                self.database.insert_subject(subject=subject)
            if mode is None:
                LOG.debug("Deleting mode for subject: %r", subject)
                self.database.delete_subject_mode(subject=subject)
            else:
                LOG.debug("Setting mode for subject: %r to: %r", subject, mode)
                self.database.set_subject_mode(subject=subject, mode=mode)
        elif mode is not None:
            LOG.debug("Setting global mode to: %r", mode)
            self.database.set_global_mode(mode=mode)

    def _handle_msg_schema_hard_delete(self, key: dict) -> None:
        subject, version = key["subject"], Version(key["version"])

        if self.database.find_subject(subject=subject) is None:
            LOG.warning("Hard delete: Subject %s did not exist, should have", subject)
        elif version not in self.database.find_subject_schemas(subject=subject, include_deleted=True):
            LOG.warning("Hard delete: version: %r for subject: %r did not exist, should have", version, subject)
        else:
            LOG.debug("Hard delete: subject: %r version: %r", subject, version)
            self.database.delete_subject_schema(subject=subject, version=version)
            if not self.database.find_subject_schemas(subject=subject, include_deleted=True):
                LOG.debug("Hard delete last version, subject %r is gone", subject)
                self.database.delete_subject_hard(subject=subject)

    def _handle_msg_schema(self, key: dict, value: dict | None) -> None:
        if not value:
            self._handle_msg_schema_hard_delete(key)
            return

        schema_type = value.get("schemaType", "AVRO")
        schema_str = value["schema"]
        schema_subject = value["subject"]
        schema_id = value["id"]
        schema_version = Version(value["version"])
        schema_deleted = value.get("deleted", False)
        schema_references = value.get("references", None)
        resolved_references: list[Reference] | None = None

        try:
            schema_type_parsed = SchemaType(schema_type)
        except ValueError as exc:
            LOG.warning("Invalid schema type: %s", schema_type)
            raise InvalidSchema from exc

        # This does two jobs:
        # - Validates the schema's JSON
        # - Re-encode the schema to make sure small differences on formatting
        # won't interfere with the equality. Note: This means it is possible
        # for the REST API to return data that is formatted differently from
        # what is available in the topic.

        parsed_schema: JsonSchemaValidator | AvroSchema | ProtobufSchema | None = None
        resolved_dependencies: dict[str, Dependency] | None = None
        if schema_type_parsed == SchemaType.JSONSCHEMA:
            try:
                schema_str = json.dumps(json_decode(schema_str), sort_keys=True)
            except json.JSONDecodeError as exc:
                LOG.warning("Schema is not valid JSON")
                raise InvalidSchema from exc
        else:
            try:
                if schema_references:
                    candidate_references = [reference_from_mapping(reference_data) for reference_data in schema_references]
                    resolved_references, resolved_dependencies = self.resolve_references(candidate_references)
            except InvalidReferences as exc:
                LOG.warning("Invalid %s references", schema_type_parsed.value.capitalize())
                raise InvalidSchema from exc

            if schema_type_parsed == SchemaType.AVRO:
                try:
                    schema_str = json.dumps(json_decode(schema_str), sort_keys=True)
                except json.JSONDecodeError as exc:
                    LOG.warning("Schema is not valid JSON")
                    raise InvalidSchema from exc
            elif schema_type_parsed == SchemaType.PROTOBUF:
                try:
                    parsed_schema = parse_protobuf_schema_definition(
                        schema_str,
                        resolved_references,
                        resolved_dependencies,
                        validate_references=False,
                        normalize=False,
                    )
                    schema_str = str(parsed_schema)
                except (InvalidSchema, ProtobufException) as exc:
                    LOG.warning("Schema is not valid ProtoBuf definition")
                    raise InvalidSchema from exc

        try:
            typed_schema = TypedSchema(
                schema_type=schema_type_parsed,
                schema_str=schema_str,
                references=resolved_references,
                dependencies=resolved_dependencies,
                schema=parsed_schema,
            )
        except (InvalidSchema, JSONDecodeError) as exc:
            raise InvalidSchema from exc

        self.database.insert_schema_version(
            subject=schema_subject,
            schema_id=schema_id,
            version=schema_version,
            deleted=schema_deleted,
            schema=typed_schema,
            references=resolved_references,
        )

    def handle_msg(self, key: dict, value: dict | None) -> None:
        if "keytype" in key:
            try:
                message_type = MessageType(key["keytype"])

                if message_type == MessageType.config:
                    self._handle_msg_config(key, value)
                elif message_type == MessageType.schema:
                    self._handle_msg_schema(key, value)
                elif message_type == MessageType.delete_subject:
                    self._handle_msg_delete_subject(key, value)
                elif message_type == MessageType.mode:
                    self._handle_msg_mode(key, value)
                elif message_type == MessageType.no_operation:
                    pass
            except (KeyError, ValueError) as exc:
                LOG.warning("The message %r-%r has been discarded because the %s is not managed", key, value, key["keytype"])
                raise InvalidSchema("Unrecognized `keytype` within schema") from exc

        else:
            LOG.warning(
                "The message %s-%s has been discarded because doesn't contain the `keytype` key in the key", key, value
            )
            raise InvalidSchema("Message key doesn't contain the `keytype` attribute")

    def get_referenced_by(
        self,
        subject: Subject,
        version: Version,
    ) -> Referents | None:
        return self.database.get_referenced_by(subject, version)

    def _resolve_and_validate(self, schema: TypedSchema) -> ValidatedTypedSchema:
        references, dependencies = (
            self.resolve_references(schema.references) if schema.references else (schema.references, schema.dependencies)
        )
        return ValidatedTypedSchema.parse(
            schema_type=schema.schema_type,
            schema_str=schema.schema_str,
            references=references,
            dependencies=dependencies,
        )

    def _resolve_reference(
        self,
        reference: Reference | LatestVersionReference,
    ) -> tuple[Reference, Dependency]:
        subject_data = self.database.find_subject_schemas(
            subject=reference.subject,
            include_deleted=False,
        )

        if not subject_data:
            raise InvalidReferences(f"Subject not found {reference.subject}.")

        if isinstance(reference, LatestVersionReference):
            reference = reference.resolve(max(subject_data))

        schema_version = subject_data.get(reference.version, None)
        if schema_version is None:
            raise InvalidReferences(f"Subject {reference.subject} has no such schema version")

        if not schema_version.schema:
            raise InvalidReferences(f"No schema in {reference.subject} with version {reference.version}.")

        validated_schema = self._resolve_and_validate(schema_version.schema)

        return reference, Dependency.of(reference, validated_schema)

    def resolve_references(
        self,
        references: Sequence[Reference | LatestVersionReference] | Sequence[JsonObject],
    ) -> tuple[list[Reference], dict[str, Dependency]]:
        resolved_references = []
        dependencies = {}
        for reference in references:
            if isinstance(reference, Mapping):
                reference = reference_from_mapping(reference)
            resolved_reference, dependency = self._resolve_reference(reference)
            dependencies[resolved_reference.name] = dependency
            resolved_references.append(resolved_reference)
        return resolved_references, dependencies
