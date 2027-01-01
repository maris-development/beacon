#!/usr/bin/env python3
"""Compress each wheel again with Zopfli.

    python3 scripts/recompress-wheel.py dist/*.whl
    python3 scripts/recompress-wheel.py --iterations 15 dist/*.whl

PyPI accepts deflate only. Zopfli writes deflate that is smaller than zlib level 9, and each
installer reads it as usual. The file names, their sequence and the content stay the same, so
the RECORD file stays valid. The script verifies the new wheel before it replaces the old one.

The script needs the `zopfli` package.
"""

import argparse
import os
import struct
import sys
import zipfile
import zlib
from pathlib import Path

import zopfli.zlib

# The writer below holds no ZIP64 support.
ZIP32_LIMIT = 0xFFFFFFFF
UTF8_FLAG = 0x800


def _deflate(data: bytes, iterations: int) -> bytes:
    # A zlib stream is raw deflate between a 2-byte header and a 4-byte checksum.
    best = zopfli.zlib.compress(data, numiterations=iterations)[2:-4]
    plain = zlib.compressobj(9, zlib.DEFLATED, -15)
    fallback = plain.compress(data) + plain.flush()
    return best if len(best) < len(fallback) else fallback


def _dos_time(info: zipfile.ZipInfo) -> tuple[int, int]:
    year, month, day, hour, minute, second = info.date_time
    return (hour << 11 | minute << 5 | second // 2, (year - 1980) << 9 | month << 5 | day)


def recompress(wheel: Path, iterations: int) -> tuple[int, int]:
    """Write `wheel` again with Zopfli. Return the old size and the new size."""
    temporary = wheel.with_name(wheel.name + ".zopfli")
    central = []
    with zipfile.ZipFile(wheel) as source, open(temporary, "wb") as out:
        entries = source.infolist()
        if len(entries) >= 0xFFFF:
            raise SystemExit(f"{wheel.name}: too many entries for a ZIP32 file")
        for info in entries:
            data = source.read(info)
            packed = _deflate(data, iterations)
            # An entry that deflate cannot make smaller stays stored.
            method, body = (8, packed) if len(packed) < len(data) else (0, data)
            name = info.filename.encode("utf-8")
            offset = out.tell()
            if max(len(data), len(body), offset) >= ZIP32_LIMIT:
                raise SystemExit(f"{wheel.name}: too large for a ZIP32 file")
            time, date = _dos_time(info)
            crc = zlib.crc32(data)
            fields = (UTF8_FLAG, method, time, date, crc, len(body), len(data), len(name), 0)
            out.write(struct.pack("<IH", 0x04034B50, 20) + struct.pack("<4H3I2H", *fields))
            out.write(name)
            out.write(body)
            central.append((info, name, fields, offset))
        start = out.tell()
        for info, name, fields, offset in central:
            made_by = info.create_system << 8 | 20
            out.write(struct.pack("<I2H", 0x02014B50, made_by, 20))
            out.write(struct.pack("<4H3I2H", *fields))
            out.write(struct.pack("<3H2I", 0, 0, info.internal_attr, info.external_attr, offset))
            out.write(name)
        size = out.tell() - start
        out.write(struct.pack("<I4H2IH", 0x06054B50, 0, 0, len(central), len(central), size, start, 0))

    _verify(wheel, temporary)
    old_size = wheel.stat().st_size
    os.replace(temporary, wheel)
    return old_size, wheel.stat().st_size


def _verify(original: Path, candidate: Path) -> None:
    with zipfile.ZipFile(original) as old, zipfile.ZipFile(candidate) as new:
        broken = new.testzip()
        if broken is not None:
            raise SystemExit(f"{candidate.name}: entry {broken} fails its CRC check")
        before = [(i.filename, i.CRC, i.file_size, i.external_attr) for i in old.infolist()]
        after = [(i.filename, i.CRC, i.file_size, i.external_attr) for i in new.infolist()]
        if before != after:
            raise SystemExit(f"{candidate.name}: the entries differ from {original.name}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheels", nargs="+", type=Path)
    # Zopfli recommends 5 for a file of many megabytes. A higher value is much slower.
    parser.add_argument("--iterations", type=int, default=5)
    args = parser.parse_args()
    for wheel in args.wheels:
        old, new = recompress(wheel, args.iterations)
        saved = 100 * (old - new) / old
        print(f"{wheel.name}: {old / 2**20:.1f} MiB -> {new / 2**20:.1f} MiB ({saved:.1f}% smaller)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
