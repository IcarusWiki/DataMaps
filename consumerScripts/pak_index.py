"""List the files in an Unreal pak (format version 11) without extracting them. Uses only the standard library."""

from __future__ import annotations

import io
import struct
from pathlib import Path

MAGIC = 0x5A6F12E1
SUPPORTED_VERSION = 11
FOOTER_SIZE = 221
HASH_SIZE = 20


def _unpack(stream: io.BufferedIOBase, layout: str) -> tuple:
    return struct.unpack(f"<{layout}", stream.read(struct.calcsize(f"<{layout}")))


def _string(stream: io.BufferedIOBase) -> str:
    length = _unpack(stream, "i")[0]  # includes the closing zero; negative means UTF-16
    if length >= 0:
        return stream.read(length)[:-1].decode("latin-1")
    return stream.read(-2 * length)[:-2].decode("utf-16-le")


def read_pak_index(pak_file: str | Path) -> tuple[str, list[str]]:
    """Return the mount point and the path of every file below it."""
    with Path(pak_file).open("rb") as pak:
        pak.seek(-FOOTER_SIZE, io.SEEK_END)
        pak.seek(16, io.SEEK_CUR)  # encryption key ID
        encrypted, magic, version, offset, size = _unpack(pak, "BIIQQ")
        if magic != MAGIC or version != SUPPORTED_VERSION or encrypted:
            raise ValueError(f"unsupported pak (magic {magic:#x}, version {version}, encrypted {encrypted})")
        pak.seek(offset)
        index = io.BytesIO(pak.read(size))
        mount_point = _string(index)
        _unpack(index, "iQ")  # number of files, seed
        if _unpack(index, "I")[0]:
            index.read(16 + HASH_SIZE)  # hashes of the paths
        if not _unpack(index, "I")[0]:
            raise ValueError("the pak has no list of file names")
        directory_offset, directory_size = _unpack(index, "QQ")
        pak.seek(directory_offset)
        directory = io.BytesIO(pak.read(directory_size))

    paths = []
    for _ in range(_unpack(directory, "i")[0]):
        folder = _string(directory)
        for _ in range(_unpack(directory, "i")[0]):
            paths.append((folder + _string(directory)).lstrip("/"))
            directory.read(4)
    return mount_point, paths
