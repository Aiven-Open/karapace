"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from io import BytesIO
from karapace.core.protobuf.encoding_variants import read_indexes, write_indexes
from karapace.core.protobuf.exception import IllegalArgumentException

import pytest


@pytest.mark.parametrize(
    ("encoded", "indexes"),
    [
        # The first message, optimized to a single zero byte
        (b"\x00", [0]),
        # The first message in full: length 1 (zigzag 0x02), index 0
        (b"\x02\x00", [0]),
        # Length 1, index 1 (zigzag 0x02)
        (b"\x02\x02", [1]),
        # Length 2 (zigzag 0x04), indexes 1 and 0
        (b"\x04\x02\x00", [1, 0]),
        # Length 3 (zigzag 0x06), indexes 0, 2 (zigzag 0x04) and 1 (zigzag 0x02)
        (b"\x06\x00\x04\x02", [0, 2, 1]),
        # Length 1, index 100: zigzag 200 does not fit 7 bits, so it takes two bytes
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


@pytest.mark.parametrize(
    "encoded",
    [
        # 0x01 is the zigzag encoding of -1, as when indexes were written as plain varints
        b"\x01\x00",
        b"\x01\x01",
        # Negative index
        b"\x02\x01",
        b"\x04\x00\x01",
        # Length larger than the remaining data, huge for a corrupted prefix: it must not loop over missing bytes
        b"\x04\x00",
        b"\xfe\xff\xff\xff\x0f",
        # Missing index
        b"\x02",
        # Truncated varint: length 1, then a continuation byte and the end of the data
        b"\x02\x80",
        # Length 2, then one two-byte index and nothing for the second: the end of the data is not an index 0
        b"\x04\x80\x01",
        # Empty prefix
        b"",
    ],
)
def test_read_indexes_invalid(encoded: bytes) -> None:
    with pytest.raises(IllegalArgumentException):
        read_indexes(BytesIO(encoded))


@pytest.mark.parametrize(
    ("indexes", "encoded"),
    [
        ([0], b"\x00"),
        # Length 1 (zigzag 0x02), index 1 (zigzag 0x02)
        ([1], b"\x02\x02"),
        # Length 2 (zigzag 0x04), indexes 1 and 0
        ([1, 0], b"\x04\x02\x00"),
        # Length 3 (zigzag 0x06), indexes 0, 2 (zigzag 0x04) and 1 (zigzag 0x02)
        ([0, 2, 1], b"\x06\x00\x04\x02"),
        # Length 1, index 100: zigzag 200 takes two bytes
        ([100], b"\x02\xc8\x01"),
    ],
)
def test_write_indexes(indexes: list[int], encoded: bytes) -> None:
    bio = BytesIO()
    write_indexes(bio, indexes)
    assert bio.getvalue() == encoded


@pytest.mark.parametrize("indexes", [[0], [1], [2], [0, 0], [1, 0], [0, 2, 1], [63, 64], [100], [300, 0, 70000]])
def test_indexes_round_trip(indexes: list[int]) -> None:
    bio = BytesIO()
    write_indexes(bio, indexes)
    bio.write(b"payload")
    bio.seek(0)
    assert read_indexes(bio) == indexes
    assert bio.read() == b"payload"
