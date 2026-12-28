"""
Copyright (c) 2023 Aiven Ltd
See LICENSE for details
"""

import traceback

from aiokafka.errors import (
    GroupAuthorizationFailedError,
    IllegalStateError,
    KafkaConfigurationError,
    KafkaError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
    UnknownError,
)
from asyncio import Lock
from collections import defaultdict, namedtuple
from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, TopicPartition
from functools import partial
from http import HTTPStatus
from karapace.core.config import Config
from karapace.core.kafka.common import translate_from_kafkaerror
from karapace.core.kafka.consumer import AsyncKafkaConsumer
from karapace.core.kafka.types import DEFAULT_REQUEST_TIMEOUT_MS, Timestamp
from karapace.core.serialization import (
    DeserializationError,
    InvalidMessageHeader,
    InvalidPayload,
    SchemaRegistrySerializer,
    SchemaRetrievalError,
)
from karapace.core.utils import json_decode, JSONDecodeError
from karapace.kafka_rest_apis.convert_to_int import convert_to_int
from karapace.kafka_rest_apis.authentication import get_kafka_client_auth_parameters_from_config
from karapace.kafka_rest_apis.error_codes import RESTErrorCodes
from karapace.kafka_rest_apis.karapace import empty_response, KarapaceBase
from struct import error as UnpackError
from urllib.parse import urljoin

import asyncio
import base64
import logging
import time
import uuid

KNOWN_FORMATS = {"json", "avro", "binary", "jsonschema", "protobuf"}
OFFSET_RESET_STRATEGIES = {"latest", "earliest"}

TypedConsumer = namedtuple("TypedConsumer", ["consumer", "serialization_format", "config"])
LOG = logging.getLogger(__name__)


def new_name() -> str:
    return str(uuid.uuid4())


class ConsumerManager:
    def __init__(self, config: Config, deserializer: SchemaRegistrySerializer) -> None:
        self.config = config
        self.base_uri = self.config.rest_base_uri
        self.deserializer = deserializer
        self.consumers = {}
        self.consumer_locks = defaultdict(Lock)

    @staticmethod
    def _assert(cond: bool, code: HTTPStatus, sub_code: int, message: str, content_type: str) -> None:
        if not cond:
            KarapaceBase.r(content_type=content_type, status=code, body={"message": message, "error_code": sub_code})

    def _assert_consumer_exists(self, internal_name: tuple[str, str], content_type: str) -> None:
        if internal_name not in self.consumers:
            KarapaceBase.not_found(
                message=f"Consumer for {internal_name} not found among {list(self.consumers.keys())}",
                content_type=content_type,
                sub_code=RESTErrorCodes.CONSUMER_NOT_FOUND.value,
            )

    @staticmethod
    def _assert_positive_number(
        container: dict,
        key: str,
        content_type: str,
        code: HTTPStatus = HTTPStatus.INTERNAL_SERVER_ERROR,
        sub_code: int = RESTErrorCodes.INVALID_VALUE.value,
    ) -> None:
        ConsumerManager._assert_has_key(container, key, content_type)
        ConsumerManager._assert(
            isinstance(container[key], int) and container[key] >= 0,
            code=code,
            sub_code=sub_code,
            content_type=content_type,
            message=f"{key} must be a positive number",
        )

    @staticmethod
    def _assert_has_key(element: dict, key: str, content_type: str) -> None:
        ConsumerManager._assert(
            key in element,
            code=HTTPStatus.INTERNAL_SERVER_ERROR,
            sub_code=RESTErrorCodes.INVALID_VALUE.value,
            message=f"{key} missing from {element}",
            content_type=content_type,
        )

    @staticmethod
    def _has_topic_and_partition_keys(topic_data: dict, content_type: str):
        for k in ["topic", "partition"]:
            ConsumerManager._assert_has_key(topic_data, k, content_type)

    @staticmethod
    def _topic_and_partition_valid(cluster_metadata: dict, topic_data: dict, content_type: str):
        ConsumerManager._has_topic_and_partition_keys(topic_data, content_type)
        topic = topic_data["topic"]
        partition = topic_data["partition"]
        if topic not in cluster_metadata["topics"]:
            KarapaceBase.not_found(
                message=f"Topic {topic} not found", content_type=content_type, sub_code=RESTErrorCodes.TOPIC_NOT_FOUND.value
            )
        partitions = {pi["partition"] for pi in cluster_metadata["topics"][topic]["partitions"]}
        if partition not in partitions:
            KarapaceBase.not_found(
                message=f"Partition {partition} not found for topic {topic}",
                content_type=content_type,
                sub_code=RESTErrorCodes.PARTITION_NOT_FOUND.value,
            )

    @staticmethod
    def create_internal_name(group_name: str, consumer_name: str) -> tuple[str, str]:
        return group_name, consumer_name

    @staticmethod
    def _validate_create_consumer(request: dict, content_type: str) -> None:
        consumer_data_valid = partial(
            ConsumerManager._assert,
            content_type=content_type,
            code=HTTPStatus.UNPROCESSABLE_ENTITY,
            sub_code=RESTErrorCodes.INVALID_CONSUMER_PARAMETERS.value,
        )
        request["format"] = request.get("format", "binary")
        consumer_data_valid(request["format"] in KNOWN_FORMATS, message="Invalid format type")
        min_bytes_key = "fetch.min.bytes"
        consumer_data_valid(
            min_bytes_key not in request or isinstance(request[min_bytes_key], int) and request[min_bytes_key] >= -1,
            message=f"Expected {min_bytes_key} to be >= -1",
        )
        auto_reset_key = "auto.offset.reset"
        consumer_data_valid(
            cond=auto_reset_key not in request or request[auto_reset_key].lower() in OFFSET_RESET_STRATEGIES,
            message=f"Invalid value bar for configuration {auto_reset_key}: "
            f"String must be one of: {OFFSET_RESET_STRATEGIES}",
        )

    @staticmethod
    def _illegal_state_fail(message: str, content_type: str) -> None:
        ConsumerManager._assert(
            cond=False,
            code=HTTPStatus.CONFLICT,
            sub_code=RESTErrorCodes.ILLEGAL_STATE.value,
            content_type=content_type,
            message=message,
        )

    @staticmethod
    def _unprocessable_entity(*, message: str, content_type: str) -> None:
        ConsumerManager._assert(
            cond=False,
            code=HTTPStatus.UNPROCESSABLE_ENTITY,
            sub_code=RESTErrorCodes.HTTP_UNPROCESSABLE_ENTITY.value,
            content_type=content_type,
            message=message,
        )

    # external api below
    # CONSUMER
    async def create_consumer(self, group_name: str, request_data: dict, content_type: str):
        group_name = group_name.strip("/")
        consumer_name: str = request_data.get("name") or new_name()
        internal_name: tuple[str, str] = self.create_internal_name(group_name, consumer_name)
        async with self.consumer_locks[internal_name]:
            if internal_name in self.consumers:
                LOG.warning(
                    "Error creating duplicate consumer in group %s with id %s",
                    group_name,
                    consumer_name,
                )
                KarapaceBase.r(
                    status=HTTPStatus.CONFLICT,
                    content_type=content_type,
                    body={
                        "error_code": RESTErrorCodes.CONSUMER_ALREADY_EXISTS.value,
                        "message": f"Consumer {consumer_name} already exists",
                    },
                )
            self._validate_create_consumer(request_data, content_type)
            for k in ["consumer.request.timeout.ms", "fetch_min_bytes"]:
                convert_to_int(request_data, k, content_type)
            LOG.info(
                "Creating new consumer in group. group name: %s consumer name: %s request_data %r",
                group_name,
                consumer_name,
                request_data,
            )
            try:
                enable_commit = request_data.get("auto.commit.enable", self.config.consumer_enable_auto_commit)
                if isinstance(enable_commit, str):
                    enable_commit = enable_commit.lower() == "true"
                request_data["consumer.request.timeout.ms"] = request_data.get(
                    "consumer.request.timeout.ms", self.config.consumer_request_timeout_ms
                )
                request_data["auto.commit.enable"] = enable_commit
                request_data["auto.offset.reset"] = request_data.get("auto.offset.reset", "earliest")
                fetch_min_bytes = request_data.get("fetch.min.bytes", self.config.fetch_min_bytes)
                c = await self.create_kafka_consumer(fetch_min_bytes, group_name, consumer_name, request_data)
            except KafkaConfigurationError as e:
                KarapaceBase.internal_error(str(e), content_type)
            self.consumers[internal_name] = TypedConsumer(
                consumer=c, serialization_format=request_data["format"], config=request_data
            )
            consumer_base_uri = urljoin(self.base_uri, f"consumers/{group_name}/instances/{consumer_name}")
            KarapaceBase.r(content_type=content_type, body={"base_uri": consumer_base_uri, "instance_id": consumer_name})

    async def create_kafka_consumer(self, fetch_min_bytes, group_name, client_id: str, request_data):
        for retry in [True, True, False]:
            try:
                session_timeout_ms = self.config.session_timeout_ms
                request_timeout_ms = max(
                    session_timeout_ms,
                    DEFAULT_REQUEST_TIMEOUT_MS,
                    request_data["consumer.request.timeout.ms"],
                )
                c = AsyncKafkaConsumer(
                    bootstrap_servers=self.config.bootstrap_uri,
                    auto_offset_reset=request_data["auto.offset.reset"],
                    client_id=client_id,
                    enable_auto_commit=request_data["auto.commit.enable"],
                    enable_auto_offset_store=False,
                    # TODO: fix the fetch max wait not in the config class
                    # fetch_max_wait_ms=self.config.consumer_fetch_max_wait_ms,
                    fetch_message_max_bytes=self.config.consumer_request_max_bytes,
                    fetch_min_bytes=max(1, fetch_min_bytes),  # Discard earlier negative values
                    group_id=group_name,
                    security_protocol=self.config.security_protocol,
                    session_timeout_ms=session_timeout_ms,
                    socket_timeout_ms=request_timeout_ms,
                    ssl_cafile=self.config.ssl_cafile,
                    ssl_certfile=self.config.ssl_certfile,
                    ssl_crlfile=self.config.ssl_crlfile,
                    ssl_keyfile=self.config.ssl_keyfile,
                    topic_metadata_refresh_interval_ms=request_data.get("topic.metadata.refresh.interval.ms"),
                    debug=self.config.librdkafka_debug,
                    **get_kafka_client_auth_parameters_from_config(self.config),
                )
                await c.start()
                return c
            except Exception:
                if retry:
                    LOG.warning("Unable to create consumer, retrying")
                else:
                    LOG.warning("Giving up after failing to create consumer")
                    raise
                await asyncio.sleep(1)

    async def delete_consumer(self, internal_name: tuple[str, str], content_type: str):
        LOG.info("Deleting consumer for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        async with self.consumer_locks[internal_name]:
            try:
                c = self.consumers.pop(internal_name)
                await c.consumer.stop()
                self.consumer_locks.pop(internal_name)
            except Exception:
                LOG.exception("Unable to properly dispose of consumer")
            finally:
                empty_response()

    # OFFSETS
    async def commit_offsets(
        self, internal_name: tuple[str, str], content_type: str, request_data: dict, cluster_metadata: dict
    ):
        LOG.info("Committing offsets for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        if request_data:
            self._assert_has_key(request_data, "offsets", content_type)
        payload = []
        for el in request_data.get("offsets", []):
            for k in ["partition", "offset"]:
                convert_to_int(el, k, content_type)
            # If we commit for a partition that does not belong to this consumer, then the internal error raised
            # is marked as retriable, and thus the commit method will remain blocked in what looks like an infinite loop
            self._topic_and_partition_valid(cluster_metadata, el, content_type)
            payload.append(
                TopicPartition(
                    topic=el["topic"],
                    partition=el["partition"],
                    offset=el["offset"] + 1,
                ),
            )

        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            payload = payload or None
            try:
                await consumer.commit(offsets=payload)
            except UnknownError as ue:
                error_trace = traceback.format_exc()  # Capture the full stack trace
                offset_stored_err_message = "Commit failed: Local: No offset stored"
                if offset_stored_err_message in error_trace:
                    LOG.warning("Ignoring KafkaError: No offset stored. %s", internal_name)
                else:
                    KarapaceBase.internal_error(message=f"error sending commit request: {ue}", content_type=content_type)
            except KafkaError as e:
                KarapaceBase.internal_error(message=f"error sending commit request: {e}", content_type=content_type)
        empty_response()

    async def get_offsets(self, internal_name: tuple[str, str], content_type: str, request_data: dict):
        LOG.info("Retrieving offsets for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        self._assert_has_key(request_data, "partitions", content_type)
        response = {"offsets": []}
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            for el in request_data["partitions"]:
                convert_to_int(el, "partition", content_type)
                tp = TopicPartition(el["topic"], el["partition"])
                try:
                    [committed_partition] = await consumer.committed([tp])
                except GroupAuthorizationFailedError:
                    KarapaceBase.r(body={"message": "Forbidden"}, content_type=content_type, status=HTTPStatus.FORBIDDEN)
                except KafkaError as ex:
                    KarapaceBase.internal_error(
                        message=f"Failed to get offsets: {ex}",
                        content_type=content_type,
                    )
                if committed_partition is None:
                    continue
                response["offsets"].append(
                    {
                        "topic": tp.topic,
                        "partition": tp.partition,
                        "metadata": "",
                        "offset": committed_partition.offset,
                    }
                )
        KarapaceBase.r(body=response, content_type=content_type)

    # SUBSCRIPTION
    async def set_subscription(self, internal_name: tuple[str, str], content_type: str, request_data: dict):
        LOG.info("Updating subscription for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        topics = request_data.get("topics", [])
        if topics and not isinstance(topics, list):
            self._unprocessable_entity(message="Topics is expected to be list of strings", content_type=content_type)
        topics_pattern = request_data.get("topic_pattern")
        if topics_pattern and not isinstance(topics_pattern, str):
            self._unprocessable_entity(message="Topic patterns is expected to be a string", content_type=content_type)
        if not (topics or topics_pattern):
            self._illegal_state_fail(
                message="Neither topic_pattern nor topics are present in request", content_type=content_type
            )
        if topics and topics_pattern:
            self._illegal_state_fail(
                message="IllegalStateError: You must choose only one way to configure your consumer: "
                "(1) subscribe to specific topics by name, (2) subscribe to topics matching a regex pattern, "
                "(3) assign itself specific topic-partitions.",
                content_type=content_type,
            )
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            try:
                # the client does not verify access to topics subscribed during this call,
                # thus cannot get topic authorization error immediately
                await consumer.subscribe(topics=topics, patterns=[topics_pattern] if topics_pattern is not None else None)
                empty_response()
            except IllegalStateError as e:
                self._illegal_state_fail(str(e), content_type=content_type)
            finally:
                LOG.info("Done updating subscription")

    async def get_subscription(self, internal_name: tuple[str, str], content_type: str):
        LOG.info("Retrieving subscription for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            KarapaceBase.r(content_type=content_type, body={"topics": list(consumer.subscription())})

    async def delete_subscription(self, internal_name: tuple[str, str], content_type: str):
        LOG.info("Deleting subscription for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        async with self.consumer_locks[internal_name]:
            await self.consumers[internal_name].consumer.unsubscribe()
        empty_response()

    # ASSIGNMENTS
    async def set_assignments(self, internal_name: tuple[str, str], content_type: str, request_data: dict):
        LOG.info("Updating assignments for %s to %r", internal_name, request_data)
        self._assert_consumer_exists(internal_name, content_type)
        self._assert_has_key(request_data, "partitions", content_type)
        partitions = []
        for el in request_data["partitions"]:
            convert_to_int(el, "partition", content_type)
            self._has_topic_and_partition_keys(el, content_type)
            partitions.append(TopicPartition(el["topic"], el["partition"]))
        async with self.consumer_locks[internal_name]:
            try:
                consumer = self.consumers[internal_name].consumer
                await consumer.assign(partitions)
                empty_response()
            except IllegalStateError as e:
                self._illegal_state_fail(message=str(e), content_type=content_type)
            finally:
                LOG.info("Done updating assignment")

    async def get_assignments(self, internal_name: tuple[str, str], content_type: str):
        LOG.info("Retrieving assignment for %s", internal_name)
        self._assert_consumer_exists(internal_name, content_type)
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            KarapaceBase.r(
                content_type=content_type,
                body={"partitions": [{"topic": pd.topic, "partition": pd.partition} for pd in await consumer.assignment()]},
            )

    # POSITIONS
    async def seek_to(self, internal_name: tuple[str, str], content_type: str, request_data: dict):
        LOG.info("Resetting offsets for %s to %r", internal_name, request_data)
        self._assert_consumer_exists(internal_name, content_type)
        self._assert_has_key(request_data, "offsets", content_type)
        seeks = []
        for el in request_data["offsets"]:
            self._assert_has_key(el, "topic", content_type)
            for k in ["offset", "partition"]:
                self._assert_has_key(el, k, content_type)
                convert_to_int(el, k, content_type)
            self._assert_positive_number(el, "offset", content_type)
            seeks.append(TopicPartition(topic=el["topic"], partition=el["partition"], offset=el["offset"]))
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            for part in seeks:
                try:
                    await consumer.seek(part)
                except (UnknownTopicOrPartitionError, IllegalStateError):
                    self._illegal_state_fail(f"Partition {part} is unassigned", content_type)
            empty_response()

    async def seek_limit(
        self, internal_name: tuple[str, str], content_type: str, request_data: dict, beginning: bool = True
    ):
        direction = "beginning" if beginning else "end"
        LOG.info("Seeking %s offsets", direction)
        self._assert_consumer_exists(internal_name, content_type)
        self._assert_has_key(request_data, "partitions", content_type)
        resets = []
        for el in request_data["partitions"]:
            convert_to_int(el, "partition", content_type)
            for k in ["topic", "partition"]:
                self._assert_has_key(el, k, content_type)
            resets.append(
                TopicPartition(
                    topic=el["topic"],
                    partition=el["partition"],
                    offset=OFFSET_BEGINNING if beginning else OFFSET_END,
                )
            )

        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            try:
                await asyncio.gather(*(consumer.seek(topic_partition) for topic_partition in resets))
                empty_response()
            except IllegalStateError:
                self._illegal_state_fail(f"Trying to reset unassigned partitions to {direction}", content_type)
            except UnknownTopicOrPartitionError:
                KarapaceBase.not_found(
                    message="Unknown topic or partition",
                    content_type=content_type,
                    sub_code=RESTErrorCodes.UNKNOWN_TOPIC_OR_PARTITION.value,
                )

    async def fetch(self, internal_name: tuple[str, str], content_type: str, formats: dict, query_params: dict):
        LOG.info("Running fetch for name %s with parameters %r and formats %r", internal_name, query_params, formats)
        self._assert_consumer_exists(internal_name, content_type)
        async with self.consumer_locks[internal_name]:
            consumer = self.consumers[internal_name].consumer
            serialization_format = self.consumers[internal_name].serialization_format
            consumer_config = self.consumers[internal_name].config
            request_format = formats["embedded_format"]
            self._assert(
                cond=serialization_format == request_format,
                code=HTTPStatus.NOT_ACCEPTABLE,
                sub_code=RESTErrorCodes.UNSUPPORTED_FORMAT.value,
                content_type=content_type,
                message=f"Consumer format {serialization_format} does not match the embedded format {request_format}",
            )
            LOG.info("Fetch request for %s with params %r", internal_name, query_params)
            try:
                timeout = (
                    int(query_params["timeout"])
                    if "timeout" in query_params
                    else consumer_config["consumer.request.timeout.ms"]
                )
                # we get to be more in line with the confluent proxy by doing a bunch of fetches each time and
                # respecting the max fetch request size
                max_bytes = (
                    int(query_params["max_bytes"]) if "max_bytes" in query_params else self.config.consumer_request_max_bytes
                )
            except ValueError:
                KarapaceBase.internal_error(message=f"Invalid request parameters: {query_params}", content_type=content_type)
            for val in [timeout, max_bytes]:
                if not val:
                    continue
                if val <= 0:
                    KarapaceBase.internal_error(message=f"Invalid request parameter {val}", content_type=content_type)
            LOG.info(
                "Will consume messages with a total timeout of %dms, until at least %d bytes have been fetched",
                timeout,
                max_bytes,
            )
            read_bytes = 0
            start_time = time.monotonic()
            end_time = start_time + timeout / 1000
            consumed_messages = []
            is_first_fetch = True
            # Use consume() to fetch multiple messages at once, which is more efficient than multiple poll() calls
            # After a seek, we need to allow time for fetch.max.wait.ms (~500ms) to complete
            while read_bytes < max_bytes and time.monotonic() < end_time:
                time_left = end_time - time.monotonic()
                bytes_left = max_bytes - read_bytes
                LOG.debug(
                    "Fetching messages with %r time left and %d bytes left, gathered %d messages so far",
                    time_left,
                    bytes_left,
                    len(consumed_messages),
                )
                # Calculate how many messages we can still fetch based on max_bytes
                # Estimate average message size (use a conservative estimate if we have no messages yet)
                # Note: consume() has a limit of 1M messages, so we cap at that
                if len(consumed_messages) > 0:
                    avg_message_size = read_bytes / len(consumed_messages)
                    estimated_messages_needed = max(1, min(1000000, int(bytes_left / avg_message_size) + 1))
                else:
                    # For first fetch, estimate based on max_bytes and typical message size (1KB average)
                    # Cap at 1M (Kafka consumer limit) but respect max_bytes to avoid over-fetching
                    # Use max_bytes/1024 as estimate, with a minimum of 1 to ensure we fetch something
                    estimated_messages_needed = max(1, min(1000000, int(max_bytes / 1024)))

                # Use most of the remaining time for the consume call
                # For first fetch, use longer timeout to allow Kafka to gather messages
                # For subsequent fetches, use shorter timeout to quickly check for remaining messages
                if is_first_fetch:
                    # First fetch: use most of remaining time
                    consume_timeout = max(0.1, time_left * 0.95)
                else:
                    # Subsequent fetches: use short timeout (50-200ms) to quickly grab any remaining messages
                    # This avoids waiting the full timeout when there are no more messages
                    consume_timeout = min(0.2, max(0.05, time_left * 0.2))

                messages = []
                try:
                    # Use consume() to get multiple messages at once
                    messages = await consumer.consume(num_messages=estimated_messages_needed, timeout=consume_timeout)
                    if not messages:
                        # No messages available
                        # If we already have some messages, return them immediately instead of waiting
                        if len(consumed_messages) > 0:
                            break
                        # Otherwise continue trying if we have time
                        continue

                    # Mark that we've completed at least one successful fetch
                    is_first_fetch = False

                    # Process all messages from this consume call
                    for index, message in enumerate(messages):
                        if message.error() is not None:
                            # Client gets an error and none of the records; rewind everything already
                            # taken off librdkafka's queue so the next fetch can redeliver them
                            await self._rewind_messages(
                                consumer, list(consumed_messages) + list(messages[index:]), content_type
                            )
                            translated = translate_from_kafkaerror(message.error())
                            # for_code returns a class; other branches return an instance
                            error = translated() if isinstance(translated, type) else translated
                            KarapaceBase.internal_error(
                                message=f"Failed to fetch: {error}",
                                content_type=content_type,
                                **self._record_location_fields(message),
                            )
                        key_bytes = len(message.key()) if message.key() else 0
                        value_bytes = len(message.value()) if message.value() else 0
                        read_bytes += key_bytes + value_bytes + self._header_bytes(message)
                        consumed_messages.append(message)
                        # Stop if we've reached max_bytes
                        if read_bytes >= max_bytes:
                            # The rest of the batch is already out of librdkafka's queue, rewind so the
                            # next fetch returns it
                            await self._rewind_messages(consumer, messages[index + 1 :], content_type)
                            break

                except (GroupAuthorizationFailedError, TopicAuthorizationFailedError):
                    KarapaceBase.r(body={"message": "Forbidden"}, content_type=content_type, status=HTTPStatus.FORBIDDEN)
                except UnknownTopicOrPartitionError:
                    KarapaceBase.not_found(
                        message="Unknown topic or partition",
                        content_type=content_type,
                        sub_code=RESTErrorCodes.UNKNOWN_TOPIC_OR_PARTITION.value,
                    )
                except KafkaError as ex:
                    KarapaceBase.internal_error(
                        message=f"Failed to fetch: {ex}",
                        content_type=content_type,
                    )
                LOG.debug("Successfully consumed %d messages", len(messages))
            LOG.info(
                "Gathered %d total messages (%d bytes read) in %r",
                len(consumed_messages),
                read_bytes,
                time.monotonic() - start_time,
            )

            # Get appropriate deserialization functions for this format
            deserialize_key_func, deserialize_value_func, use_parallel = self._get_deserialize_functions(request_format)

            # Deserialize messages using sync or parallel path based on format
            try:
                if use_parallel:
                    response = await self._deserialize_messages_parallel(
                        consumed_messages, content_type, request_format, deserialize_key_func, deserialize_value_func
                    )
                else:
                    response = self._deserialize_messages_sync(
                        consumed_messages, content_type, request_format, deserialize_key_func, deserialize_value_func
                    )
            except Exception:
                # None of the records reach the client and their offsets are not stored, but the consumer
                # position is already past them. Seek back so the next fetch returns them again instead of
                # skipping them. Like a plain Kafka consumer, a record that can never be deserialized keeps
                # failing until the client moves past it with the positions API.
                await self._rewind_messages(consumer, consumed_messages, content_type)
                raise

            if consumed_messages:
                # Store only after a successful deserialize so commits cover records returned to the client
                next_offsets = {(m.topic(), m.partition()): m.offset() + 1 for m in consumed_messages}
                try:
                    await consumer.store_offsets(
                        [TopicPartition(topic, partition, offset) for (topic, partition), offset in next_offsets.items()]
                    )
                except KafkaError as ex:
                    # e.g. the partition was revoked by a rebalance after consume(), the new owner reads it again
                    LOG.warning("Failed to store offsets for %s: %s", internal_name, ex)

            KarapaceBase.r(content_type=content_type, body=response)

    def _get_deserialize_functions(self, request_format: str):
        """
        Returns appropriate deserialization functions based on format.

        Returns:
            tuple: (deserialize_key_func, deserialize_value_func, use_parallel: bool)
        """
        match request_format:
            case "json":
                # JSON: same function for key and value, synchronous path
                return self._json_decode_func, self._json_decode_func, False

            case "binary":
                # Binary: same function for key and value, synchronous path
                return self._binary_decode_func, self._binary_decode_func, False

            case "avro" | "protobuf":
                # Schema registry formats: key uses fallback to binary, value is strict, parallel path
                key_func = self._create_format_binary_fallback_func(request_format)
                value_func = self._create_format_strict_func(request_format)
                return key_func, value_func, True

            case "jsonschema":
                # JSONSchema: both key and value are strict, parallel path
                value_func = self._create_format_strict_func(request_format)
                return value_func, value_func, True

            case _:
                # Default to binary for unknown formats
                return self._binary_decode_func, self._binary_decode_func, False

    def _json_decode_func(self, bytes_: bytes | None) -> dict | None:
        """Decode JSON bytes synchronously."""
        if not bytes_:
            return None
        try:
            return json_decode(bytes_)
        except (JSONDecodeError, UnicodeDecodeError) as e:
            raise DeserializationError(e) from e

    def _binary_decode_func(self, bytes_: bytes | None) -> str | None:
        """Encode bytes to base64 string."""
        if not bytes_:
            return None
        try:
            return base64.b64encode(bytes_).decode("utf-8")
        except Exception as e:
            raise DeserializationError(e) from e

    def _create_format_binary_fallback_func(self, fmt: str):
        """Create an async deserialize function that falls back to binary on error."""

        async def deserialize_with_fallback(bytes_: bytes | None) -> dict | str | None:
            if not bytes_:
                return None
            try:
                return await self.deserializer.deserialize(bytes_)
            except Exception:
                # Catch all exceptions and fall back to binary (for keys in avro/protobuf)
                LOG.warning(f"Cannot deserialize using {fmt} deserializer, falling back to binary.")
                return self._binary_decode_func(bytes_)

        return deserialize_with_fallback

    def _create_format_strict_func(self, fmt: str):
        """Create an async deserialize function that doesn't fall back (strict)."""

        async def deserialize_strict(bytes_: bytes | None) -> dict | None:
            if not bytes_:
                return None
            try:
                return await self.deserializer.deserialize(bytes_)
            except (
                UnpackError,
                InvalidMessageHeader,
                InvalidPayload,
                SchemaRetrievalError,
                JSONDecodeError,
                UnicodeDecodeError,
            ) as e:
                raise DeserializationError(e) from e

        return deserialize_strict

    @staticmethod
    def _record_location_fields(msg) -> dict:
        """Topic/partition/offset for error responses so clients can seek past a bad record."""
        fields: dict = {}
        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()
        if topic is not None:
            fields["topic"] = topic
        if partition is not None:
            fields["partition"] = partition
        if offset is not None and offset >= 0:
            fields["offset"] = offset
        return fields

    @staticmethod
    def _first_offsets_by_partition(messages) -> dict[tuple[str, int], int]:
        seeks: dict[tuple[str, int], int] = {}
        for message in messages:
            topic = message.topic()
            partition = message.partition()
            offset = message.offset()
            if topic is None or partition is None or offset is None or offset < 0:
                continue
            seeks.setdefault((topic, partition), offset)
        return seeks

    async def _rewind_messages(self, consumer, messages, content_type: str) -> None:
        """Seek each partition back to its first unreturned offset so records can be redelivered.

        A rebalance that revoked the partition is logged and ignored; any other seek failure
        fails the request because the rest of the batch would otherwise be skipped.
        """
        for (topic, partition), offset in self._first_offsets_by_partition(messages).items():
            try:
                await consumer.seek(TopicPartition(topic, partition, offset))
            except IllegalStateError as ex:
                # Partition likely revoked; the new owner will read these again
                LOG.warning("Failed to rewind %s[%d] to %d after rebalance: %s", topic, partition, offset, ex)
            except KafkaError as ex:
                KarapaceBase.internal_error(
                    message=f"Failed to rewind {topic}[{partition}] to {offset}: {ex}",
                    content_type=content_type,
                )

    @staticmethod
    def _header_bytes(msg) -> int:
        # Raw header size for the max_bytes budget; never raises so it can't break a fetch.
        try:
            return sum((len(k) if k else 0) + (len(v) if v else 0) for k, v in msg.headers() or [])
        except Exception:
            return 0

    @staticmethod
    def _encode_headers(msg) -> list[dict]:
        # Symmetric with produce API; unencodable headers are skipped, never breaking record delivery.
        try:
            raw_headers = msg.headers() or []
        except Exception:
            LOG.debug("Failed to read record headers; omitting them", exc_info=True)
            return []
        encoded = []
        for header in raw_headers:
            try:
                name, value = header
                encoded.append(
                    {
                        "name": name.decode("utf-8", errors="replace") if isinstance(name, bytes) else name,
                        "value": base64.b64encode(value).decode("utf-8") if value is not None else None,
                    }
                )
            except Exception:
                LOG.warning("Skipping unencodable record header %r", header)
        return encoded

    def _deserialize_messages_sync(
        self, consumed_messages, content_type: str, request_format: str, deserialize_key_func, deserialize_value_func
    ):
        """Synchronous batch deserialization for simple formats (JSON, binary)."""
        response = []
        for msg in consumed_messages:
            try:
                key = deserialize_key_func(msg.key())
            except DeserializationError as e:
                KarapaceBase.unprocessable_entity(
                    message=f"key deserialization error for format {request_format}: {e}",
                    sub_code=RESTErrorCodes.HTTP_UNPROCESSABLE_ENTITY.value,
                    content_type=content_type,
                    **self._record_location_fields(msg),
                )
            try:
                value = deserialize_value_func(msg.value())
            except DeserializationError as e:
                KarapaceBase.unprocessable_entity(
                    message=f"value deserialization error for format {request_format}: {e}",
                    sub_code=RESTErrorCodes.HTTP_UNPROCESSABLE_ENTITY.value,
                    content_type=content_type,
                    **self._record_location_fields(msg),
                )
            # headers key only present when the record actually has them (unchanged shape otherwise)
            headers = self._encode_headers(msg)
            response.append(
                {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "timestamp": msg.timestamp()[1] if msg.timestamp()[0] != Timestamp.NOT_AVAILABLE else None,
                    "key": key,
                    "value": value,
                    **({"headers": headers} if headers else {}),
                }
            )
        return response

    async def _deserialize_messages_parallel(
        self, consumed_messages, content_type: str, request_format: str, deserialize_key_func, deserialize_value_func
    ):
        """Parallel async batch deserialization for schema registry formats."""

        async def deserialize_message(msg):
            try:
                key = await deserialize_key_func(msg.key())
            except DeserializationError as e:
                KarapaceBase.unprocessable_entity(
                    message=f"key deserialization error for format {request_format}: {e}",
                    sub_code=RESTErrorCodes.HTTP_UNPROCESSABLE_ENTITY.value,
                    content_type=content_type,
                    **self._record_location_fields(msg),
                )
            try:
                value = await deserialize_value_func(msg.value())
            except DeserializationError as e:
                KarapaceBase.unprocessable_entity(
                    message=f"value deserialization error for format {request_format}: {e}",
                    sub_code=RESTErrorCodes.HTTP_UNPROCESSABLE_ENTITY.value,
                    content_type=content_type,
                    **self._record_location_fields(msg),
                )
            # headers key only present when the record actually has them (unchanged shape otherwise)
            headers = self._encode_headers(msg)
            return {
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "timestamp": msg.timestamp()[1] if msg.timestamp()[0] != Timestamp.NOT_AVAILABLE else None,
                "key": key,
                "value": value,
                **({"headers": headers} if headers else {}),
            }

        response = await asyncio.gather(*[deserialize_message(msg) for msg in consumed_messages])
        return list(response)

    async def aclose(self):
        for k in list(self.consumers.keys()):
            c = self.consumers.pop(k)
            try:
                await c.consumer.stop()
            except Exception:
                pass
