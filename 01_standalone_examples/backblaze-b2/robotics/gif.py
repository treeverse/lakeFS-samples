"""A small, deterministic animated-GIF writer (standard library only).

The demo renders its own synthetic warehouse clips, so it needs to write GIFs
without adding an imaging dependency to the Jupyter image. The output is
byte-for-byte reproducible: the same frames always give the same file, which is
what lets the fixture record a stable SHA-256 for every clip.
"""

from __future__ import annotations

import struct

MAX_CODE = 4095


def _lzw(indices: bytes, min_code_size: int) -> bytes:
    clear = 1 << min_code_size
    eoi = clear + 1
    out = bytearray()
    bit_buf = 0
    bit_len = 0

    def emit(code: int, size: int) -> None:
        nonlocal bit_buf, bit_len
        bit_buf |= code << bit_len
        bit_len += size
        while bit_len >= 8:
            out.append(bit_buf & 0xFF)
            bit_buf >>= 8
            bit_len -= 8

    def reset():
        return {}, eoi + 1, min_code_size + 1

    table, next_code, code_size = reset()
    emit(clear, code_size)
    if not indices:
        emit(eoi, code_size)
    else:
        prefix = indices[0]
        for k in indices[1:]:
            key = (prefix, k)
            hit = table.get(key)
            if hit is not None:
                prefix = hit
                continue
            # The decoder adds its table entries one code behind the encoder,
            # so the width of this code follows the decoder's table size.
            while next_code - 1 >= (1 << code_size) and code_size < 12:
                code_size += 1
            emit(prefix, code_size)
            if next_code < MAX_CODE - 1:
                table[key] = next_code
                next_code += 1
            else:
                while next_code >= (1 << code_size) and code_size < 12:
                    code_size += 1
                emit(clear, code_size)
                table, next_code, code_size = reset()
            prefix = k
        while next_code - 1 >= (1 << code_size) and code_size < 12:
            code_size += 1
        emit(prefix, code_size)
        while next_code >= (1 << code_size) and code_size < 12:
            code_size += 1
        emit(eoi, code_size)
    if bit_len:
        out.append(bit_buf & 0xFF)
    return bytes(out)


def _sub_blocks(data: bytes) -> bytes:
    out = bytearray()
    for i in range(0, len(data), 255):
        chunk = data[i:i + 255]
        out.append(len(chunk))
        out += chunk
    out.append(0)
    return bytes(out)


def write_gif(width: int, height: int, palette: list[tuple[int, int, int]],
              frames: list[bytes], delay_cs: int, loop: bool = True) -> bytes:
    """Encode frames (each `width*height` palette indices) as an animated GIF."""
    if not frames:
        raise ValueError("at least one frame is required")
    bits = max(2, (len(palette) - 1).bit_length())
    table_size = 1 << bits
    pal = list(palette) + [(0, 0, 0)] * (table_size - len(palette))

    out = bytearray(b"GIF89a")
    out += struct.pack("<HHBBB", width, height, 0x80 | ((bits - 1) << 4) | (bits - 1), 0, 0)
    for r, g, b in pal:
        out += bytes((r, g, b))
    if loop:
        out += b"\x21\xFF\x0BNETSCAPE2.0\x03\x01\x00\x00\x00"
    for frame in frames:
        if len(frame) != width * height:
            raise ValueError("frame size does not match the image size")
        if max(frame) >= len(palette):
            raise ValueError("frame uses a colour outside the palette")
        out += b"\x21\xF9\x04\x04" + struct.pack("<H", delay_cs) + b"\x00\x00"
        out += b"\x2C" + struct.pack("<HHHHB", 0, 0, width, height, 0)
        out.append(bits)
        out += _sub_blocks(_lzw(frame, bits))
    out += b"\x3B"
    return bytes(out)


def decode_gif_frames(data: bytes) -> tuple[int, int, list[bytes]]:
    """Minimal decoder for the files `write_gif` produces. Used by the tests."""
    if data[:6] != b"GIF89a":
        raise ValueError("not a GIF89a file")
    width, height, flags = struct.unpack("<HHB", data[6:11])
    pos = 13 + (3 << ((flags & 7) + 1) if flags & 0x80 else 0)
    frames = []
    while True:
        block = data[pos]
        if block == 0x3B:
            return width, height, frames
        if block == 0x21:
            pos += 2
            while data[pos]:
                pos += data[pos] + 1
            pos += 1
            continue
        if block != 0x2C:
            raise ValueError(f"unexpected block 0x{block:02x}")
        pos += 10
        min_code_size = data[pos]
        pos += 1
        raw = bytearray()
        while data[pos]:
            raw += data[pos + 1:pos + 1 + data[pos]]
            pos += data[pos] + 1
        pos += 1
        frames.append(_lzw_decode(bytes(raw), min_code_size))


def _lzw_decode(raw: bytes, min_code_size: int) -> bytes:
    clear = 1 << min_code_size
    eoi = clear + 1
    out = bytearray()
    bit_pos = 0
    total_bits = len(raw) * 8

    def read(size):
        nonlocal bit_pos
        value = 0
        for i in range(size):
            if bit_pos >= total_bits:
                raise ValueError("truncated LZW stream")
            byte = raw[bit_pos >> 3]
            value |= ((byte >> (bit_pos & 7)) & 1) << i
            bit_pos += 1
        return value

    code_size = min_code_size + 1
    table = [bytes([i]) for i in range(clear)] + [b"", b""]
    prev = None
    while True:
        code = read(code_size)
        if code == clear:
            code_size = min_code_size + 1
            table = [bytes([i]) for i in range(clear)] + [b"", b""]
            prev = None
            continue
        if code == eoi:
            return bytes(out)
        if prev is None:
            entry = table[code]
        elif code < len(table):
            entry = table[code]
            table.append(prev + entry[:1])
        else:
            entry = prev + prev[:1]
            table.append(entry)
        out += entry
        prev = entry
        if len(table) >= (1 << code_size) and code_size < 12:
            code_size += 1
