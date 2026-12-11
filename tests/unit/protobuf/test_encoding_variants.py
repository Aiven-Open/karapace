"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from io import BytesIO
from karapace.core.protobuf.encoding_variants import read_indexes
from karapace.core.protobuf.exception import IllegalArgumentException

import pytest


@pytest.mark.parametrize(
    ("encoded", "indexes"),
    [
        # The first message, optimized to a single zero byte
        (b"\x00", [0]),
        # The first message in full: length 1 and index 0
        (b"\x02\x00", [0]),
        # Length and indexes are zigzag varints
        (b"\x02\x02", [1]),
        (b"\x04\x02\x00", [1, 0]),
        (b"\x06\x00\x04\x02", [0, 2, 1]),
        (b"\x02\xc8\x01", [100]),
    ],
)
def test_read_indexes(encoded: bytes, indexes: list[int]) -> None:
    bio = BytesIO(encoded + b"payload")
    assert read_indexes(bio) == indexes
    assert bio.read() == b"payload"


def test_read_indexes_first_message_in_full_does_not_consume_payload() -> None:
    # The length is zigzag encoded, so 0x02 is 1. Read as a plain varint it was 2, which gave the indexes [0, 8]
    # for a payload starting with 0x08, the tag of the field 1.
    bio = BytesIO(b"\x02\x00\x08\x01")
    assert read_indexes(bio) == [0]
    assert bio.read() == b"\x08\x01"


@pytest.mark.parametrize("encoded", [b"\x01\x00", b"\x01\x01"])
def test_read_indexes_negative_length(encoded: bytes) -> None:
    # 0x01 is the zigzag encoding of -1, as when indexes were written as plain varints
    with pytest.raises(IllegalArgumentException):
        read_indexes(BytesIO(encoded))
