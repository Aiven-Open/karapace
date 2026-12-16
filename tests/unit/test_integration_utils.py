"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from json import JSONDecodeError
from unittest.mock import AsyncMock, MagicMock

from karapace.core.client import Result
from tests.utils import repeat_until_initial_load_completed


async def test_repeat_until_initial_load_completed_retries_non_json_responses() -> None:
    client = MagicMock()
    client.get = AsyncMock(
        side_effect=[
            JSONDecodeError("Expecting value", "", 0),
            Result(200, {"status": {"schema_registry_initial_load_completed": True}}),
        ]
    )

    await repeat_until_initial_load_completed(client, sleep=0)

    assert client.get.await_count == 2
