"""
Copyright (c) 2023 Aiven Ltd
See LICENSE for details
"""
# Workaround to encode/decode indexes in protobuf messages
# Based on https://developers.google.com/protocol-buffers/docs/encoding#varints

from io import BytesIO
from karapace.core.protobuf.exception import IllegalArgumentException

ZERO_BYTE = b"\x00"


def read_varint(bio: BytesIO) -> int:
    """Read a variable-length integer."""
    varint = 0
    read_bytes = 0

    while True:
        char = bio.read(1)
        if len(char) == 0:
            raise EOFError(f"EOF while reading varint, value is {varint} so far")

        byte = ord(char)
        varint += (byte & 0x7F) << (7 * read_bytes)

        read_bytes += 1

        if not byte & 0x80:
            return varint


def read_zigzag_varint(bio: BytesIO) -> int:
    """Read a zigzag encoded variable-length integer."""
    value = read_varint(bio)
    return (value >> 1) ^ -(value & 1)


def read_indexes(bio: BytesIO) -> list[int]:
    # The Confluent wire format encodes the length and the indexes as zigzag varints
    try:
        size: int = read_zigzag_varint(bio)
        if size == 0:
            return [0]
        if size < 0:
            raise IllegalArgumentException(f"Invalid message indexes length: {size}")
        # Every index consumes at least one byte or raises EOFError, so a corrupted length cannot loop past the data
        indexes = [read_zigzag_varint(bio) for _ in range(size)]
    except EOFError:
        # TODO: change exception

        raise IllegalArgumentException("problem with reading binary data")
    if any(index < 0 for index in indexes):
        raise IllegalArgumentException(f"Invalid message indexes: {indexes}")
    return indexes


def write_varint(bio: BytesIO, value: int) -> int:
    if value < 0:
        raise ValueError(f"value must not be negative, got {value}")

    if value == 0:
        bio.write(ZERO_BYTE)
        return 1

    written_bytes = 0
    while value > 0:
        to_write = value & 0x7F
        value = value >> 7

        if value > 0:
            to_write |= 0x80

        bio.write(bytes([to_write]))
        written_bytes += 1

    return written_bytes


def write_zigzag_varint(bio: BytesIO, value: int) -> int:
    return write_varint(bio, (value << 1) ^ (value >> 63))


def write_indexes(bio: BytesIO, indexes: list[int]) -> None:
    # The inverse of `read_indexes`: the first message is optimized to a single zero byte
    if indexes == [0]:
        bio.write(ZERO_BYTE)
        return
    write_zigzag_varint(bio, len(indexes))
    for index in indexes:
        write_zigzag_varint(bio, index)
