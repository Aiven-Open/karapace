"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from karapace.core.kafka.common import _KafkaConfigMixin, KafkaClientParams

import pytest


@pytest.mark.parametrize(
    ("check_hostname", "expected_algorithm"),
    [(None, "https"), (True, "https"), (False, "none")],
    ids=["default", "enabled", "disabled"],
)
def test_kafka_tls_hostname_verification(check_hostname: bool | None, expected_algorithm: str) -> None:
    params: KafkaClientParams = {"security_protocol": "SASL_SSL", "ssl_cafile": "/tmp/ca.pem"}
    if check_hostname is not None:
        params["ssl_check_hostname"] = check_hostname
    config = _KafkaConfigMixin.__new__(_KafkaConfigMixin)._get_config_from_params("kafka-host:9092", **params)

    assert config["ssl.endpoint.identification.algorithm"] == expected_algorithm
    assert config["ssl.ca.location"] == "/tmp/ca.pem"
    assert config.get("enable.ssl.certificate.verification", True) is True
