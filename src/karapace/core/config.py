"""
karapace - configuration validation

Copyright (c) 2023 Aiven Ltd
See LICENSE for details
"""

from __future__ import annotations

from collections.abc import Mapping
from confluent_kafka import KafkaException, Producer
from copy import deepcopy
from typing import Any, Literal

from karapace.core.constants import (
    DEFAULT_AIOHTTP_CLIENT_MAX_SIZE,
    DEFAULT_OIDC_METHOD_ROLES,
    DEFAULT_PRODUCER_MAX_REQUEST,
    DEFAULT_SCHEMA_TOPIC,
)
from karapace.core.typing import ElectionStrategy, NameStrategy
from karapace.core.utils import json_encode
from pathlib import Path
from pydantic import BaseModel, Field, ImportString, PrivateAttr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

import enum
import logging
import os
import socket
import ssl

HOSTNAME = socket.gethostname()

log = logging.getLogger(__name__)


try:
    from opentelemetry import version as otel_version

    OTEL_VERSION = otel_version.__version__
except Exception:
    OTEL_VERSION = ""


class KarapaceTags(BaseModel):
    app: str = "Karapace"


class KarapaceTelemetryOTelExporter(str, enum.Enum):
    OTLP = "OTLP"
    CONSOLE = "CONSOLE"
    NOOP = "NOOP"


class ServerTLSClientAuth(str, enum.Enum):
    NONE = "none"
    OPTIONAL = "optional"
    REQUIRED = "required"


class OIDCAuthorizationSource(str, enum.Enum):
    TOKEN_ROLES = "token_roles"
    ACL = "acl"


def get_client_auth_verify_mode(
    client_auth_mode: ServerTLSClientAuth,
    *,
    has_cafile: bool,
) -> ssl.VerifyMode:
    match client_auth_mode:
        case ServerTLSClientAuth.REQUIRED:
            if not has_cafile:
                raise InvalidConfiguration("`server_tls_client_auth` set to required but `server_tls_cafile` not provided")
            return ssl.CERT_REQUIRED
        case ServerTLSClientAuth.OPTIONAL:
            return ssl.CERT_OPTIONAL
        case ServerTLSClientAuth.NONE:
            return ssl.CERT_NONE
    raise InvalidConfiguration("`server_tls_client_auth` must be one of: none, optional, required")


class KarapaceTelemetry(BaseModel):
    otel_endpoint_url: str | None = None
    otel_traces_exporter: KarapaceTelemetryOTelExporter = KarapaceTelemetryOTelExporter.NOOP
    otel_metrics_exporter: KarapaceTelemetryOTelExporter = KarapaceTelemetryOTelExporter.NOOP
    metrics_export_interval_milliseconds: int = 10000
    resource_service_name: str = "karapace"
    resource_service_instance_id: str = "karapace"
    resource_telemetry_sdk_name: str = "opentelemetry"
    resource_telemetry_sdk_language: str = "python"
    resource_telemetry_sdk_version: str = OTEL_VERSION


class Config(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="karapace_", env_ignore_empty=True, env_nested_delimiter="__")

    access_logs_debug: bool = False
    access_log_class: ImportString = "aiohttp.web_log.AccessLogger"
    advertised_hostname: str | None = None
    advertised_port: int | None = None
    advertised_protocol: str = "http"
    bootstrap_uri: str = "kafka:29092"
    sasl_bootstrap_uri: str | None = None
    client_id: str = "sr-1"
    compatibility: str = "BACKWARD"
    connections_max_idle_ms: int = 15000
    consumer_enable_auto_commit: bool = True
    consumer_request_timeout_ms: int = 11000
    consumer_request_max_bytes: int = 67108864
    consumer_idle_disconnect_timeout: int = 0
    fetch_min_bytes: int = 1
    force_key_correction: bool = False
    group_id: str = "schema-registry"
    http_request_max_size: int | None = None
    host: str = "127.0.0.1"
    port: int = 8081
    server_tls_certfile: str | None = None
    server_tls_keyfile: str | None = None
    server_tls_cafile: str | None = None
    server_tls_client_auth: ServerTLSClientAuth = ServerTLSClientAuth.NONE
    registry_scheme: str = "http"
    registry_host: str = "karapace-schema-registry"
    registry_port: int = 8081
    registry_user: str | None = None
    registry_password: str | None = None
    registry_ca: str | None = None
    registry_authfile: str | None = None
    # When False (default), the REST proxy bypasses Kafka ACLs.
    rest_authorization: bool = False
    rest_base_uri: str | None = None
    log_handler: str | None = "stdout"
    log_level: str = "DEBUG"
    log_format: str = "%(name)-20s\t%(threadName)s\t%(levelname)-8s\t%(message)s"
    master_eligibility: bool = True
    replication_factor: int = 1
    security_protocol: str = "PLAINTEXT"
    ssl_ciphers: str | None = None
    ssl_cafile: str | None = None
    ssl_certfile: str | None = None
    ssl_keyfile: str | None = None
    ssl_check_hostname: bool = True
    ssl_crlfile: str | None = None
    ssl_password: str | None = None
    sasl_mechanism: str | None = None
    # OIDC for Schema Registry (OIDCTokenValidator). authZ requires authN.
    sasl_oauthbearer_authentication_enabled: bool = False
    sasl_oauthbearer_authorization_enabled: bool = False
    # token_roles: roles in the JWT; acl: authfile permissions keyed by the sub claim.
    sasl_oauthbearer_authorization_source: OIDCAuthorizationSource = OIDCAuthorizationSource.TOKEN_ROLES
    sasl_oauthbearer_jwks_endpoint_url: str | None = None
    # Dev/test only — allows http:// JWKS URLs. Plain HTTP lets an in-path attacker swap
    # the signing keys and forge tokens. Production deployments must leave this false.
    sasl_oauthbearer_allow_insecure_jwks: bool = False
    # Optional, as in Kafka; unset skips that claim check.
    sasl_oauthbearer_expected_issuer: str | None = None
    sasl_oauthbearer_expected_audience: str | None = None
    sasl_oauthbearer_sub_claim_name: str | None = "sub"
    sasl_oauthbearer_roles_claim_path: str | None = None
    sasl_oauthbearer_method_roles: dict[str, list[str]] = Field(
        default_factory=lambda: {method: list(roles) for method, roles in DEFAULT_OIDC_METHOD_ROLES.items()}
    )
    sasl_oauthbearer_skip_auth_paths: list[str] = ["/_health", "/metrics", "/master_available"]
    # Clock-skew tolerance for exp/nbf/iat (seconds). 0 preserves prior strict behavior.
    sasl_oauthbearer_leeway_seconds: int = Field(default=0, ge=0)
    # Require header `typ: at+jwt` on access tokens.
    sasl_oauthbearer_require_access_token_typ: bool = False
    # LRU cap on (subject, version, token_fingerprint) in the SR client. Raise for multi-tenant.
    schema_registry_client_cache_maxsize: int = 100
    # Kafka SASL client credentials (used by both services; selected by sasl_mechanism).
    sasl_plain_username: str | None = None
    sasl_plain_password: str | None = None
    sasl_oauth_token: str | None = None
    sasl_oauth_token_provider_class: ImportString | None = None
    _sasl_oauth_token_provider: object = PrivateAttr(default=None)
    topic_name: str = DEFAULT_SCHEMA_TOPIC
    metadata_max_age_ms: int = 60000
    admin_metadata_max_age: int = 5
    producer_acks: int | Literal["all"] = 1
    producer_compression_type: str | None = None
    producer_count: int = 5
    producer_linger_ms: int = 100
    producer_max_request_size: int = DEFAULT_PRODUCER_MAX_REQUEST
    session_timeout_ms: int = 10000
    karapace_rest: bool = False
    karapace_registry: bool = False
    name_strategy: str = "topic_name"
    name_strategy_validation: bool = True
    master_election_strategy: str = "lowest"
    protobuf_runtime_directory: str = "runtime"
    statsd_host: str | None = None
    statsd_port: int = 8125
    kafka_schema_reader_strict_mode: bool = False
    kafka_retriable_errors_silenced: bool = True
    # librdkafka debug contexts for every confluent-kafka client (consumers, producers, admin clients), e.g.
    # "broker,metadata,topic" (see `debug` in librdkafka's CONFIGURATION.md). librdkafka writes the debug messages to
    # stderr from its own threads, so they are logged even while the calling thread is blocked in a Kafka call.
    librdkafka_debug: str | None = None
    use_protobuf_formatter: bool = False
    waiting_time_before_acting_as_master_ms: int = 5000
    # Set false to reject every mode change.
    mode_mutability: bool = True
    # Set false to keep schema ids one to one with content during an import.
    allow_duplicate_schema_ids: bool = True

    sentry: Mapping[str, object] | None = None
    tags: KarapaceTags = KarapaceTags()
    telemetry: KarapaceTelemetry = KarapaceTelemetry()

    # add rest uri if not set
    # f"{new_config['advertised_protocol']}://{new_config['advertised_hostname']}:{new_config['advertised_port']}"

    # set tags if not set
    #  new_config["tags"]["app"] = "Karapace"

    def model_post_init(self, __context: object) -> None:
        if self.sasl_oauth_token_provider_class is not None:
            instance = self.sasl_oauth_token_provider_class()
            if not callable(getattr(instance, "token_with_expiry", None)):
                raise ValueError(
                    f"OAuth token provider {self.sasl_oauth_token_provider_class.__name__} must implement a "
                    f"token_with_expiry() method returning (token: str, expiry: float)"
                )
            self._sasl_oauth_token_provider = instance

    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> Config:
        """Deep-copy the config but share the OAuth token provider instance.

        The provider is a live object: it may hold locks, HTTP sessions or SDK
        clients, which are not picklable, and every copy of the config (made by
        ``set_config_defaults`` and by ``dependency_injector`` while wiring
        containers) must keep talking to the one instance anyway.
        """
        if memo is None:
            memo = {}
        provider = self._sasl_oauth_token_provider
        if provider is not None:
            memo[id(provider)] = provider
        return super().__deepcopy__(memo)

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Config:
        """Copy the config, sharing the OAuth token provider instance also when deep-copying.

        With both ``deep`` and ``update`` pydantic deep-copies the private attributes itself
        and bypasses ``__deepcopy__``, so make the deep copy first and then update it.
        """
        if deep and update:
            return deepcopy(self).model_copy(update=update)
        return super().model_copy(update=update, deep=deep)

    def get_advertised_port(self) -> int:
        return self.advertised_port or self.port

    def get_advertised_hostname(self) -> str:
        return self.advertised_hostname or self.host

    def get_address(self) -> str:
        return f"{self.host}:{self.port}"

    @field_validator("librdkafka_debug", mode="before")
    def normalize_librdkafka_debug(cls, v):
        # librdkafka rejects an empty `debug` value, treat it as unset
        if isinstance(v, str) and not v.strip():
            return None
        return v

    @field_validator("librdkafka_debug")
    def validate_librdkafka_debug(cls, v: str | None) -> str | None:
        # Kafka clients are retried when their creation fails, a typo in the debug contexts would then retry forever.
        # librdkafka offers no way to only validate a property, so a client is configured with an extra unknown
        # property: the configuration is always rejected, and no client is ever created (nor debug messages logged).
        if v is None:
            return v
        try:
            Producer({"debug": v, "karapace.validate.librdkafka.debug": ""})
        except KafkaException as exc:
            message = exc.args[0].str()
            if '"debug"' in message:
                raise ValueError(message) from exc
        return v

    @field_validator("producer_acks", mode="before")
    def normalize_producer_acks(cls, v):
        if isinstance(v, str) and v.lower() == "all":
            return -1
        return v

    @field_validator("sasl_oauthbearer_authorization_source", mode="before")
    def normalize_oidc_authorization_source(cls, v):
        if isinstance(v, str):
            return v.strip().lower()
        return v

    @model_validator(mode="after")
    def _enforce_authn_when_authz_enabled(self) -> Config:
        # Backwards-compat: prior to splitting authN/authZ, sasl_oauthbearer_authorization_enabled was the
        # single OIDC switch and implied authentication. Auto-enable authN if only authZ was set, with a
        # deprecation warning so operators migrate to setting both flags explicitly.
        if self.sasl_oauthbearer_authorization_enabled and not self.sasl_oauthbearer_authentication_enabled:
            log.warning(
                "sasl_oauthbearer_authorization_enabled=true without sasl_oauthbearer_authentication_enabled=true "
                "is deprecated. Set sasl_oauthbearer_authentication_enabled=true explicitly. "
                "Auto-enabling authentication for backwards compatibility."
            )
            self.sasl_oauthbearer_authentication_enabled = True
        return self

    @model_validator(mode="after")
    def _validate_oidc_acl_authorization(self) -> Config:
        # Only ACL mode needs these; a misconfigured ACL mode would otherwise allow every token.
        if self.sasl_oauthbearer_authorization_source != OIDCAuthorizationSource.ACL:
            return self
        if not self.sasl_oauthbearer_authorization_enabled:
            raise ValueError(
                "sasl_oauthbearer_authorization_source=acl requires sasl_oauthbearer_authorization_enabled=true"
            )
        if not self.registry_authfile:
            raise ValueError("sasl_oauthbearer_authorization_source=acl requires registry_authfile")
        if not self.sasl_oauthbearer_sub_claim_name:
            raise ValueError("sasl_oauthbearer_authorization_source=acl requires sasl_oauthbearer_sub_claim_name")
        return self

    def get_rest_base_uri(self) -> str:
        return (
            self.rest_base_uri
            or f"{self.advertised_protocol}://{self.get_advertised_hostname()}:{self.get_advertised_port()}"
        )

    def get_max_request_size(self) -> int:
        """The AIO web application requires max request size set.

        Set the aiohttp client max size if REST Proxy is enabled and producer max request configuration is altered
        from default and aiohttp client max size is not set
        Use the http request max size from the configuration without altering if set.
        """
        if (
            self.karapace_rest
            and self.producer_max_request_size > DEFAULT_PRODUCER_MAX_REQUEST
            and self.http_request_max_size is None
        ):
            # REST Proxy API configuration for producer max request size must be taken into account
            # also for the aiohttp.web.Application client max size.
            # Always add the aiohttp default client max size as the headroom above the producer max request size.
            # The input JSON size for REST Proxy is not easy to estimate, lot of small records in single request has
            # a lot of overhead due to JSON structure.
            return self.producer_max_request_size + DEFAULT_AIOHTTP_CLIENT_MAX_SIZE
        elif self.http_request_max_size is None:
            # Set the default aiohttp client max size
            return DEFAULT_AIOHTTP_CLIENT_MAX_SIZE
        return self.http_request_max_size

    def to_env_str(self) -> str:
        env_lines: list[str] = []
        for key, value in self.model_dump(mode="json").items():
            if value is not None:
                env_lines.append(f"{key.upper()}={value}")
        return "\n".join(env_lines)

    def set_config_defaults(self, new_config: Mapping[str, str] | None = None) -> Config:
        """TODO: Used from tests, this requires removal."""
        config = deepcopy(self)
        if new_config:
            for key, value in new_config.items():
                setattr(config, key, value)

        # Fallback to default port if `advertised_port` is not set
        if config.advertised_port is None:
            config.advertised_port = config.port

        # Fallback to `advertised_*` constructed URI if not set
        if config.rest_base_uri is None:
            config.rest_base_uri = f"{config.advertised_protocol}://{config.advertised_hostname}:{config.advertised_port}"

        # Set the aiohttp client max size if REST Proxy is enabled and producer max request configuration is altered
        # from default and aiohttp client max size is not set
        # Use the http request max size from the configuration without altering if set.
        if (
            config.karapace_rest
            and config.producer_max_request_size > DEFAULT_PRODUCER_MAX_REQUEST
            and config.http_request_max_size is None
        ):
            # REST Proxy API configuration for producer max request size must be taken into account
            # also for the aiohttp.web.Application client max size.
            # Always add the aiohttp default client max size as the headroom above the producer max request size.
            # The input JSON size for REST Proxy is not easy to estimate, lot of small records in single request has
            # a lot of overhead due to JSON structure.
            config.http_request_max_size = config.producer_max_request_size + DEFAULT_AIOHTTP_CLIENT_MAX_SIZE
        elif config.http_request_max_size is None:
            # Set the default aiohttp client max size
            config.http_request_max_size = DEFAULT_AIOHTTP_CLIENT_MAX_SIZE

        validate_config(config)
        return config


# class ConfigDefaults(Config, total=False):
#    ...


LOG = logging.getLogger(__name__)
HOSTNAME = socket.gethostname()
SASL_PLAIN_PASSWORD = "sasl_plain_password"
SECRET_CONFIG_OPTIONS = [SASL_PLAIN_PASSWORD]


class InvalidConfiguration(Exception):
    pass


def parse_env_value(value: str) -> str | int | bool:
    # we only have ints, strings and bools in the config
    try:
        return int(value)
    except ValueError:
        pass
    if value.lower() == "false":
        return False
    if value.lower() == "true":
        return True
    return value


# def set_settings_from_environment(config: Config) -> None:
#    """The environment variables have precedence and overwrite the configuration settings."""
#    for config_name in DEFAULTS:
#        config_name_with_prefix = config_name if config_name.startswith("karapace") else f"karapace_{config_name}"
#        env_name = config_name_with_prefix.upper()
#        env_val = os.environ.get(env_name)
#        if env_val is not None:
#            if config_name not in SECRET_CONFIG_OPTIONS:
#                LOG.info(
#                    "Populating config value %r from env var %r with %r instead of config file",
#                    config_name,
#                    env_name,
#                    env_val,
#                )
#            else:
#                LOG.info(
#                    "Populating config value %r from env var %r instead of config file",
#                    config_name,
#                    env_name,
#                )
#
#            config[config_name] = parse_env_value(env_val)


def set_sentry_dsn_from_environment(config: Config) -> None:
    sentry_config = config.setdefault("sentry", {"dsn": None})

    # environment variable has precedence
    sentry_dsn = os.environ.get("SENTRY_DSN")
    if sentry_dsn is not None:
        sentry_config["dsn"] = sentry_dsn


def validate_config(config: Config) -> None:
    master_election_strategy = config.master_election_strategy
    try:
        ElectionStrategy(master_election_strategy.lower())
    except ValueError:
        valid_strategies = [strategy.value for strategy in ElectionStrategy]
        raise InvalidConfiguration(
            f"Invalid master election strategy: {master_election_strategy}, valid values are {valid_strategies}"
        ) from None

    name_strategy = config.name_strategy
    try:
        NameStrategy(name_strategy)
    except ValueError:
        valid_strategies = list(NameStrategy)
        raise InvalidConfiguration(
            f"Invalid default name strategy: {name_strategy}, valid values are {valid_strategies}"
        ) from None

    if config.rest_authorization and config.sasl_bootstrap_uri is None:
        raise InvalidConfiguration(
            "Using 'rest_authorization' requires configuration value for 'sasl_bootstrap_uri' to be set"
        )


def write_config(config_path: Path, custom_values: Config) -> None:
    config_path.write_text(json_encode(custom_values))


def write_env_file(dot_env_path: Path, config: Config) -> None:
    dot_env_path.write_text(config.to_env_str())


def read_env_file(env_file_path: str) -> Config:
    return Config(_env_file=env_file_path, _env_file_encoding="utf-8")


def create_client_ssl_context(config: Config) -> ssl.SSLContext | None:
    # taken from conn.py, as it adds a lot more logic to the context configuration than the initial version
    if config.security_protocol in ("PLAINTEXT", "SASL_PLAINTEXT"):
        return None
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS)
    ssl_context.options |= ssl.OP_NO_SSLv2
    ssl_context.options |= ssl.OP_NO_SSLv3
    ssl_context.options |= ssl.OP_NO_TLSv1
    ssl_context.options |= ssl.OP_NO_TLSv1_1
    ssl_context.verify_mode = ssl.CERT_OPTIONAL
    if config.ssl_check_hostname:
        ssl_context.check_hostname = True
    if config.ssl_cafile:
        ssl_context.load_verify_locations(config.ssl_cafile)
        ssl_context.verify_mode = ssl.CERT_REQUIRED
    if config.ssl_certfile and config.ssl_keyfile:
        ssl_context.load_cert_chain(
            certfile=config.ssl_certfile,
            keyfile=config.ssl_keyfile,
            password=config.ssl_password,
        )
    if config.ssl_crlfile:
        if not hasattr(ssl, "VERIFY_CRL_CHECK_LEAF"):
            raise RuntimeError("This version of Python does not support ssl_crlfile!")
        ssl_context.load_verify_locations(config.ssl_crlfile)
        ssl_context.verify_flags |= ssl.VERIFY_CRL_CHECK_LEAF
    if config.ssl_ciphers:
        ssl_context.set_ciphers(config.ssl_ciphers)
    return ssl_context


def create_server_ssl_context(config: Config) -> ssl.SSLContext | None:
    tls_certfile = config.server_tls_certfile
    tls_keyfile = config.server_tls_keyfile
    if tls_certfile is None:
        if tls_keyfile is None:
            # Neither config value set, do not use TLS
            return None
        raise InvalidConfiguration("`server_tls_keyfile` defined but `server_tls_certfile` not defined")
    if tls_keyfile is None:
        raise InvalidConfiguration("`server_tls_certfile` defined but `server_tls_keyfile` not defined")
    if not isinstance(tls_certfile, str):
        raise InvalidConfiguration("`server_tls_certfile` is not a string")
    if not isinstance(tls_keyfile, str):
        raise InvalidConfiguration("`server_tls_keyfile` is not a string")
    if not os.path.exists(tls_certfile):
        raise InvalidConfiguration("`server_tls_certfile` file does not exist")
    if not os.path.exists(tls_keyfile):
        raise InvalidConfiguration("`server_tls_keyfile` file does not exist")

    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_context.options |= ssl.OP_NO_SSLv2
    ssl_context.options |= ssl.OP_NO_SSLv3
    ssl_context.options |= ssl.OP_NO_TLSv1
    ssl_context.options |= ssl.OP_NO_TLSv1_1

    ssl_context.load_cert_chain(certfile=tls_certfile, keyfile=tls_keyfile)

    try:
        client_auth_mode = ServerTLSClientAuth(config.server_tls_client_auth)
    except ValueError as exc:
        raise InvalidConfiguration("`server_tls_client_auth` must be one of: none, optional, required") from exc

    if config.server_tls_cafile:
        ssl_context.load_verify_locations(config.server_tls_cafile)

    ssl_context.verify_mode = get_client_auth_verify_mode(
        client_auth_mode,
        has_cafile=bool(config.server_tls_cafile),
    )

    return ssl_context
