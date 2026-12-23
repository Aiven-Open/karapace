"""
A starting Karapace Schema Registry must not answer schema requests from an empty
or partial in-memory database while it replays the ``_schemas`` topic. Before the
initial load gate, it returned 404 for existing subjects and stale ``latest``
versions. These tests drive the real application, registry, schema reader and
in-memory database without a Kafka cluster.

Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from threading import Event
from unittest.mock import AsyncMock, Mock, patch

from confluent_kafka import Message, TopicPartition
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
import pytest

import karapace.api.controller
import karapace.api.factory
import karapace.api.routers.compatibility
import karapace.api.routers.config
import karapace.api.routers.health
import karapace.api.routers.master_availability
import karapace.api.routers.mode
import karapace.api.routers.schemas
import karapace.api.routers.subjects
import karapace.api.user
from karapace.api.container import SchemaRegistryContainer
from karapace.api.factory import create_karapace_application, karapace_schema_registry_lifespan
from karapace.api.telemetry.container import TelemetryContainer
from karapace.core.auth import NoAuthAndAuthz
from karapace.core.auth_container import AuthContainer
from karapace.core.config import Config
from karapace.core.container import KarapaceContainer
from karapace.core.coordinator.schema_coordinator import SchemaCoordinatorStatus
from karapace.core.kafka.consumer import KafkaConsumer
from karapace.core.metrics_container import MetricsContainer
from karapace.core.schema_registry import KarapaceSchemaRegistry
from karapace.core.stats import StatsClient

import karapace.api.telemetry.middleware
import karapace.api.telemetry.setup
import karapace.core.instrumentation.meter
import karapace.core.instrumentation.tracer


@pytest.fixture(autouse=True)
def _clean_prometheus_registry() -> Iterator[None]:
    # Each application registers the same Prometheus collectors on the global registry. Unregister only
    # the collectors this test added, so collectors registered at import time stay for later tests.
    collectors_before = set(REGISTRY._collector_to_names)
    yield
    for collector in set(REGISTRY._collector_to_names) - collectors_before:
        REGISTRY.unregister(collector)


@pytest.fixture(autouse=True)
def _restore_session_wiring(
    karapace_container: KarapaceContainer,
    telemetry_container: TelemetryContainer,
    auth_container: AuthContainer,
) -> Iterator[None]:
    # The tests wire their own containers into modules that the session fixtures in
    # tests/conftest.py also wire, and unwiring leaves bare `Provide` markers behind.
    # Restore the session wiring so later tests in the same worker are not affected.
    yield
    karapace_container.wire(modules=[karapace.core.instrumentation.tracer, karapace.core.instrumentation.meter])
    telemetry_container.wire(modules=[karapace.api.telemetry.setup, karapace.api.telemetry.middleware])
    auth_container.wire(modules=[karapace.api.controller])


def _assert_schemas_loading(response) -> None:
    assert response.status_code == 503
    assert response.json()["error_code"] == 50301


def _make_schema_message(
    *,
    offset: int,
    subject: str,
    version: int,
    schema_id: int,
    field_name: str,
) -> Mock:
    key = json.dumps({"keytype": "SCHEMA", "subject": subject, "version": version, "magic": 1}).encode()
    schema_str = json.dumps(
        {
            "type": "record",
            "name": f"Rec{schema_id}",
            "fields": [{"name": field_name, "type": "string"}],
        }
    )
    value = json.dumps(
        {
            "subject": subject,
            "version": version,
            "id": schema_id,
            "schemaType": "AVRO",
            "schema": schema_str,
            "deleted": False,
        }
    ).encode()
    msg = Mock(spec=Message)
    msg.key.return_value = key
    msg.value.return_value = value
    msg.error.return_value = None
    msg.offset.return_value = offset
    return msg


def _make_healthy_admin_client(topic_name: str) -> Mock:
    admin_client = Mock()
    topics_metadata = Mock()
    topics_metadata.topics = {topic_name: Mock()}
    admin_client.list_topics.return_value = topics_metadata

    def _describe_topics(topic_collection) -> dict[str, Future]:
        fut: Future = Future()
        fut.set_result(Mock())
        return {topic_name: fut}

    admin_client.describe_topics.side_effect = _describe_topics
    return admin_client


def _make_coordinator_status() -> SchemaCoordinatorStatus:
    return SchemaCoordinatorStatus(
        is_primary=False,
        is_primary_eligible=True,
        primary_url="http://old-node:8081",
        is_running=True,
        group_generation_id=1,
    )


def _build_wired_app(
    *,
    config: Config,
    lifespan,
) -> tuple[FastAPI, KarapaceSchemaRegistry, list]:
    karapace_container = KarapaceContainer()
    karapace_container.config.override(config)

    metrics_container = MetricsContainer(karapace_container=karapace_container)
    metrics_container.stats.override(Mock(spec=StatsClient))

    telemetry_container = TelemetryContainer(
        karapace_container=karapace_container,
        metrics_container=metrics_container,
    )

    auth_container = AuthContainer(karapace_container=karapace_container)
    auth_container.authorizer.override(NoAuthAndAuthz())

    schema_registry_container = SchemaRegistryContainer(
        karapace_container=karapace_container,
        metrics_container=metrics_container,
        telemetry_container=telemetry_container,
    )

    karapace_container.wire(
        modules=[
            karapace.core.instrumentation.tracer,
            karapace.core.instrumentation.meter,
        ]
    )
    telemetry_container.wire(
        modules=[
            karapace.api.telemetry.setup,
            karapace.api.telemetry.middleware,
        ]
    )
    auth_modules = [
        karapace.api.controller,
        karapace.api.factory,
        karapace.api.routers.compatibility,
        karapace.api.routers.config,
        karapace.api.routers.mode,
        karapace.api.routers.schemas,
        karapace.api.routers.subjects,
        karapace.api.user,
    ]
    sr_modules = [
        karapace.api.factory,
        karapace.api.routers.compatibility,
        karapace.api.routers.config,
        karapace.api.routers.health,
        karapace.api.routers.master_availability,
        karapace.api.routers.mode,
        karapace.api.routers.schemas,
        karapace.api.routers.subjects,
    ]
    metrics_modules = [karapace.api.factory, karapace.api.telemetry.setup]

    auth_container.wire(modules=auth_modules)
    metrics_container.wire(modules=metrics_modules)
    schema_registry_container.wire(modules=sr_modules)

    registry = schema_registry_container.schema_registry()
    app = create_karapace_application(config=config, lifespan=lifespan)
    return (
        app,
        registry,
        [
            schema_registry_container,
            metrics_container,
            auth_container,
            telemetry_container,
            karapace_container,
        ],
    )


def test_schema_requests_rejected_until_initial_replay_completes() -> None:
    """Step the reader through empty store, partial replay, completed replay and a later rebalance."""
    config = Config()
    registry_holder: list[KarapaceSchemaRegistry] = []

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        app.state.schema_reader = registry_holder[0].schema_reader
        yield

    app, registry, containers = _build_wired_app(config=config, lifespan=_lifespan)
    registry_holder.append(registry)
    try:
        batch_1 = [
            _make_schema_message(offset=0, subject="baas.backbox-score-value", version=1, schema_id=1, field_name="f1"),
            _make_schema_message(offset=1, subject="baas.backbox-score-value", version=2, schema_id=2, field_name="f2"),
            _make_schema_message(offset=2, subject="pim.ingestion-row-value", version=1, schema_id=3, field_name="p1"),
        ]
        batch_2 = [
            _make_schema_message(offset=3, subject="baas.backbox-score-value", version=3, schema_id=4, field_name="f3"),
            _make_schema_message(offset=4, subject="pim.ingestion-row-value", version=2, schema_id=5, field_name="p2"),
            _make_schema_message(offset=5, subject="baas.backbox-value", version=1, schema_id=6, field_name="b1"),
        ]
        end_offset = 6

        consumer = Mock(spec=KafkaConsumer)
        consumer.get_watermark_offsets.return_value = (0, end_offset)
        consumer.position.return_value = [TopicPartition(config.topic_name, 0, 0)]
        consumer.consume.side_effect = [batch_1, batch_2, []]

        registry.mc.get_coordinator_status = Mock(return_value=_make_coordinator_status())
        registry.schema_reader.consumer = consumer
        registry.schema_reader.admin_client = _make_healthy_admin_client(config.topic_name)

        with TestClient(app, raise_server_exceptions=False) as client:
            # Stage 1: listening, store empty. Schema requests are rejected, health is served.
            assert client.get("/").status_code == 200
            health = client.get("/_health")
            assert health.status_code == 200
            assert health.json()["status"]["schema_registry_initial_load_completed"] is False
            _assert_schemas_loading(client.get("/subjects/baas.backbox-score-value/versions/latest"))
            _assert_schemas_loading(client.get("/subjects/pim.ingestion-row-value/versions/latest"))

            # Stage 2: partial replay. Answering now would return stale versions and 404s.
            registry.schema_reader.handle_messages()
            assert registry.schema_reader.offset == 2
            assert registry.schema_reader.initial_load_completed is False
            assert client.get("/_health").json()["status"]["schema_registry_initial_load_completed"] is False
            _assert_schemas_loading(client.get("/subjects/baas.backbox-score-value/versions/latest"))
            _assert_schemas_loading(client.get("/subjects/pim.ingestion-row-value/versions/latest"))
            _assert_schemas_loading(client.get("/subjects/baas.backbox-value/versions/latest"))

            # Stage 3: replay complete. Every subject returns its real latest version.
            registry.schema_reader.handle_messages()
            registry.schema_reader.handle_messages()
            assert registry.schema_reader.ready() is True
            assert registry.schema_reader.initial_load_completed is True
            assert client.get("/_health").json()["status"]["schema_registry_initial_load_completed"] is True
            assert client.get("/subjects/baas.backbox-score-value/versions/latest").json()["version"] == 3
            assert client.get("/subjects/pim.ingestion-row-value/versions/latest").json()["version"] == 2
            assert client.get("/subjects/baas.backbox-value/versions/latest").json()["version"] == 1

            # Stage 4: a rebalance resets ready(), but the node keeps serving.
            registry.schema_reader.set_not_ready()
            assert registry.schema_reader.ready() is False
            health = client.get("/_health").json()["status"]
            assert health["schema_registry_ready"] is False
            assert health["schema_registry_initial_load_completed"] is True
            assert client.get("/subjects/baas.backbox-score-value/versions/latest").json()["version"] == 3
    finally:
        for container in containers:
            container.unwire()


def test_lifespan_rejects_schema_requests_while_background_replay_is_running() -> None:
    """Use the real karapace_schema_registry_lifespan.

    Startup finishes right after the background KafkaSchemaReader thread starts, so HTTP
    requests arrive while the replay is still running. They must get 503 until it completes.
    """
    config = Config()
    app, registry, containers = _build_wired_app(config=config, lifespan=karapace_schema_registry_lifespan)

    batch_1 = [
        _make_schema_message(offset=0, subject="baas.backbox-score-value", version=1, schema_id=1, field_name="f1"),
    ]
    batch_2 = [
        _make_schema_message(offset=1, subject="baas.backbox-score-value", version=2, schema_id=2, field_name="f2"),
        _make_schema_message(offset=2, subject="baas.backbox-value", version=1, schema_id=3, field_name="b1"),
    ]
    end_offset = 3

    entered_first_consume = Event()
    allow_batch_1 = Event()
    entered_second_consume = Event()
    allow_batch_2 = Event()
    replay_finished = Event()

    call_count = 0

    def _gated_consume(*_args, **_kwargs) -> list[Mock]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            entered_first_consume.set()
            allow_batch_1.wait(timeout=5.0)
            return batch_1
        if call_count == 2:
            entered_second_consume.set()
            allow_batch_2.wait(timeout=5.0)
            return batch_2
        replay_finished.set()
        registry.schema_reader._stop_schema_reader.wait(timeout=0.05)
        return []

    consumer = Mock(spec=KafkaConsumer)
    consumer.assignment.return_value = [TopicPartition(config.topic_name, 0)]
    consumer.get_watermark_offsets.return_value = (0, end_offset)
    consumer.position.return_value = [TopicPartition(config.topic_name, 0, 0)]
    consumer.consume.side_effect = _gated_consume

    admin_client = _make_healthy_admin_client(config.topic_name)

    try:
        with (
            patch("karapace.core.schema_reader._create_admin_client_from_config", return_value=admin_client),
            patch("karapace.core.schema_reader._create_consumer_from_config", return_value=consumer),
            patch.object(registry.mc, "start"),
            patch.object(registry.mc, "close", new=AsyncMock()),
            patch.object(registry.mc, "get_coordinator_status", return_value=_make_coordinator_status()),
            patch.object(registry.producer, "initialize_karapace_producer"),
            patch.object(registry.producer, "close"),
            TestClient(app, raise_server_exceptions=False) as client,
        ):
            # Lifespan has already yielded and HTTP is live, while reader is blocked before batch 1.
            assert entered_first_consume.wait(timeout=5.0)
            assert client.get("/_health").status_code == 200
            _assert_schemas_loading(client.get("/subjects/baas.backbox-score-value/versions/latest"))

            # Release batch 1 -> reader consumes v1, then blocks before batch 2.
            allow_batch_1.set()
            assert entered_second_consume.wait(timeout=5.0)
            # Partial replay: v1 is loaded but the topic already has v2.
            _assert_schemas_loading(client.get("/subjects/baas.backbox-score-value/versions/latest"))
            _assert_schemas_loading(client.get("/subjects/baas.backbox-value/versions/latest"))

            # Release batch 2 -> replay completes.
            allow_batch_2.set()
            assert replay_finished.wait(timeout=5.0)

            # Wait briefly for the reader loop to flip ready() after empty batch.
            for _ in range(50):
                if registry.schema_reader.initial_load_completed:
                    break
                Event().wait(0.02)

            assert registry.schema_reader.ready() is True
            assert registry.schema_reader.initial_load_completed is True
            assert client.get("/subjects/baas.backbox-score-value/versions/latest").json()["version"] == 2
            assert client.get("/subjects/baas.backbox-value/versions/latest").json()["version"] == 1
    finally:
        # Ensure blocked thread cannot hang teardown if an assertion failed early.
        allow_batch_1.set()
        allow_batch_2.set()
        for container in containers:
            container.unwire()
