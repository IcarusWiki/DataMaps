"""Read the class of every object in a map from the .umap file's own header.

Ue4Export names a class only if the pak that defines it is present too. The header names it always, so one pak is enough.
Written for the package format of Unreal Engine 4.27.
"""

from __future__ import annotations

import struct
from pathlib import Path

MAGIC = 0x9E2A83C1
LEGACY_VERSION = -7
CUSTOM_VERSION_SIZE = 20
NAME_HASH_SIZE = 4
IMPORT_SIZE = 28
IMPORT_NAME_OFFSET = 20
EXPORT_SIZE = 104


class _Reader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.position = 0

    def skip(self, size: int) -> None:
        self.position += size

    def int32(self) -> int:
        value = struct.unpack_from("<i", self.data, self.position)[0]
        self.position += 4
        return value

    def string(self) -> str:
        length = self.int32()  # includes the closing zero; negative means UTF-16
        size, encoding, zero = (length, "latin-1", 1) if length >= 0 else (-2 * length, "utf-16-le", 2)
        raw = self.data[self.position:self.position + size]
        if len(raw) != size:
            raise struct.error("text runs past the end of the file")
        self.position += size
        return raw[:-zero].decode(encoding) if size else ""


def _read(data: bytes) -> list[tuple[str, str | None]]:
    reader = _Reader(data)
    if reader.int32() & 0xFFFFFFFF != MAGIC:
        raise ValueError("not an Unreal package")
    legacy = reader.int32()
    if legacy != LEGACY_VERSION:
        raise ValueError(f"package version {legacy} is not supported, expected {LEGACY_VERSION}")
    reader.skip(12)
    reader.skip(CUSTOM_VERSION_SIZE * reader.int32())
    reader.skip(4)  # header size
    reader.string()  # folder
    reader.skip(4)  # flags
    name_count, name_offset = reader.int32(), reader.int32()
    reader.skip(8)  # gatherable text
    export_count, export_offset = reader.int32(), reader.int32()
    import_count, import_offset = reader.int32(), reader.int32()

    reader.position = name_offset
    names = []
    for _ in range(name_count):
        names.append(reader.string())
        reader.skip(NAME_HASH_SIZE)

    imports = [
        names[struct.unpack_from("<i", data, import_offset + IMPORT_SIZE * index + IMPORT_NAME_OFFSET)[0]]
        for index in range(import_count)
    ]
    exports = []
    for index in range(export_count):
        class_index, _, _, _, name, number = struct.unpack_from("<6i", data, export_offset + EXPORT_SIZE * index)
        exports.append((
            f"{names[name]}_{number - 1}" if number else names[name],
            imports[-class_index - 1] if class_index < 0 else None,
        ))
    return exports


def read_export_classes(umap: Path) -> list[tuple[str, str | None]]:
    """Return (object name, class name) for every object, in the order Ue4Export writes them.

    The class is None if the map file defines it itself.
    """
    try:
        return _read(Path(umap).read_bytes())
    except (ValueError, IndexError, struct.error) as exc:
        raise ValueError(f"Cannot read the header of {umap}: {exc}") from exc
