"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details

Unit tests for REST consumer fetch offset/rewind behaviour (#1393 review follow-ups).
"""

from __future__ import annotations

from http import HTTPStatus
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka.errors import IllegalStateError, KafkaTimeoutError
from confluent_kafka import TopicPartition
from confluent_kafka.error import KafkaError as ConfluentKafkaError

from karapace.core.config import Config
from karapace.core.kafka.types import Timestamp
from karapace.core.serialization import InvalidPayload, SchemaRegistrySerializer
from karapace.kafka_rest_apis.consumer_manager import ConsumerManager, TypedConsumer
from karapace.rapu import HTTPResponse

CONTENT_TYPE = "application/vnd.kafka.binary.v2+json"
INTERNAL_NAME = ("group", "instance")


def _message(
    *,
    topic: str = "t",
    partition: int = 0,
    offset: int,
    key: bytes | None = b"k",
    value: bytes | None = b"v",
    error: ConfluentKafkaError | None = None,
) -> MagicMock:
    msg = MagicMock()
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.key.return_value = key
    msg.value.return_value = value
    msg.error.return_value = error
    msg.headers.return_value = None
    msg.timestamp.return_value = (Timestamp.CREATE_TIME, 1)
    return msg


def _manager_with_consumer(
    consumer: AsyncMock,
    *,
    serialization_format: str = "binary",
) -> ConsumerManager:
    manager = ConsumerManager(Config(), MagicMock(spec=SchemaRegistrySerializer))
    manager.consumers[INTERNAL_NAME] = TypedConsumer(
        consumer=consumer,
        serialization_format=serialization_format,
        config={"consumer.request.timeout.ms": 1000},
    )
    return manager


async def _fetch(manager: ConsumerManager, *, fmt: str = "binary", max_bytes: int = 1_000_000) -> HTTPResponse:
    with pytest.raises(HTTPResponse) as exc_info:
        await manager.fetch(
            INTERNAL_NAME,
            CONTENT_TYPE,
            formats={"embedded_format": fmt},
            query_params={"timeout": "1000", "max_bytes": str(max_bytes)},
        )
    return exc_info.value


async def test_fetch_message_error_rewinds_unreturned_records() -> None:
    """A mid-batch message.error() must seek back so unreturned records are redelivered."""
    consumer = AsyncMock()
    ok0 = _message(offset=0, value=b"a")
    ok1 = _message(offset=1, value=b"b")
    err = _message(offset=2, value=b"c", error=ConfluentKafkaError(ConfluentKafkaError._FAIL, "boom"))
    leftover = _message(offset=3, value=b"d")
    consumer.consume.return_value = [ok0, ok1, err, leftover]

    manager = _manager_with_consumer(consumer)
    response = await _fetch(manager)

    assert response.status == HTTPStatus.INTERNAL_SERVER_ERROR
    assert response.json["error_code"] == HTTPStatus.INTERNAL_SERVER_ERROR.value
    assert response.json["topic"] == "t"
    assert response.json["partition"] == 0
    assert response.json["offset"] == 2
    consumer.seek.assert_awaited_once_with(TopicPartition("t", 0, 0))
    consumer.store_offsets.assert_not_awaited()


async def test_fetch_does_not_store_offsets_when_deserialization_fails() -> None:
    """Offsets must only be stored for records actually returned to the client."""
    consumer = AsyncMock()
    consumer.consume.side_effect = [[_message(offset=0, value=b"bad-avro-payload")], []]

    deserializer = MagicMock(spec=SchemaRegistrySerializer)
    deserializer.deserialize = AsyncMock(side_effect=InvalidPayload("bad payload"))
    manager = ConsumerManager(Config(), deserializer)
    manager.consumers[INTERNAL_NAME] = TypedConsumer(
        consumer=consumer,
        serialization_format="avro",
        config={"consumer.request.timeout.ms": 1000},
    )

    response = await _fetch(manager, fmt="avro")

    assert response.status == HTTPStatus.UNPROCESSABLE_ENTITY
    assert response.json["error_code"] == 422
    assert response.json["topic"] == "t"
    assert response.json["partition"] == 0
    assert response.json["offset"] == 0
    consumer.store_offsets.assert_not_awaited()


async def test_fetch_deserialization_failure_rewinds_records() -> None:
    """A failed deserialize must seek back so the next fetch returns the same records instead of skipping them."""
    consumer = AsyncMock()
    consumer.consume.side_effect = [
        [
            _message(partition=0, offset=5, key=None, value=b'{"n": 5}'),
            _message(partition=1, offset=7, key=None, value=b'{"n": 7}'),
            _message(partition=0, offset=6, key=None, value=b"not json"),
        ],
        [],
    ]

    manager = _manager_with_consumer(consumer, serialization_format="json")
    response = await _fetch(manager, fmt="json")

    assert response.status == HTTPStatus.UNPROCESSABLE_ENTITY
    # Client can seek past exactly the failing record using these fields
    assert response.json["error_code"] == 422
    assert response.json["topic"] == "t"
    assert response.json["partition"] == 0
    assert response.json["offset"] == 6
    assert consumer.seek.await_count == 2
    consumer.seek.assert_any_await(TopicPartition("t", 0, 5))
    consumer.seek.assert_any_await(TopicPartition("t", 1, 7))
    consumer.store_offsets.assert_not_awaited()


async def test_fetch_failed_seek_fails_request_unless_rebalance() -> None:
    """Non-rebalance seek failures must fail the request; IllegalStateError after revoke only warns."""

    # Each record is key(1)+value(10)=11 bytes; max_bytes=10 keeps the crossing first record and rewinds 1..
    def _batch() -> list:
        return [
            _message(offset=0, value=b"x" * 10),
            _message(offset=1, value=b"y" * 10),
            _message(offset=2, value=b"z" * 10),
        ]

    # Non-rebalance failure: KafkaTimeoutError during max_bytes rewind
    consumer = AsyncMock()
    consumer.consume.return_value = _batch()
    consumer.seek.side_effect = KafkaTimeoutError("seek timed out")

    manager = _manager_with_consumer(consumer)
    response = await _fetch(manager, max_bytes=10)

    assert response.status == HTTPStatus.INTERNAL_SERVER_ERROR
    assert "Failed to rewind" in response.json["message"]
    consumer.seek.assert_awaited_once_with(TopicPartition("t", 0, 1))
    consumer.store_offsets.assert_not_awaited()

    # Rebalance / revoked partition: IllegalStateError is warned and the request still succeeds
    consumer = AsyncMock()
    consumer.consume.side_effect = [_batch(), []]
    consumer.seek.side_effect = IllegalStateError("partition revoked")

    manager = _manager_with_consumer(consumer)
    response = await _fetch(manager, max_bytes=10)

    assert response.status == HTTPStatus.OK
    assert len(response.json) == 1
    assert response.json[0]["offset"] == 0
    consumer.seek.assert_awaited_once_with(TopicPartition("t", 0, 1))
    consumer.store_offsets.assert_awaited()


async def test_fetch_stores_offsets_only_after_successful_deserialize() -> None:
    """Happy path still stores last-returned+1 after deserialization succeeds."""
    consumer = AsyncMock()
    consumer.consume.side_effect = [[_message(offset=0, value=b"ok")], []]

    manager = _manager_with_consumer(consumer)
    response = await _fetch(manager)

    assert response.status == HTTPStatus.OK
    assert response.json[0]["offset"] == 0
    consumer.store_offsets.assert_awaited_once()
    stored = consumer.store_offsets.await_args.args[0]
    assert stored == [TopicPartition("t", 0, 1)]
