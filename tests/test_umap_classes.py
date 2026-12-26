import struct

import pytest

from umap_classes import read_export_classes


def ints(*values):
    return struct.pack(f"<{len(values)}i", *values)


def text(value):
    data = value.encode("latin-1") + b"\0"
    return ints(len(data)) + data


def utf16_text(value):
    data = value.encode("utf-16-le") + b"\0\0"
    return ints(-(len(data) // 2)) + data


def make_umap(folder, *, legacy=-7, names=None, custom_versions=2):
    """Three objects: an imported class, the same class with a number, and a class defined in the file itself."""
    names = names or [text("BP_OilGeyser_C"), text("BP_OilGeyser"), text("Other")]
    name_table = b"".join(name + b"HASH" for name in names)
    import_table = ints(0, 0, 0, 0, 0, 0, 0)  # object name index 0 at +20
    exports = [(-1, 1, 0), (-1, 1, 5), (1, 2, 0)]  # class, name index, name number
    export_table = b"".join(ints(cls, 0, 0, 0, name, number).ljust(104, b"\xff") for cls, name, number in exports)

    def header(name_offset, import_offset, export_offset):
        return (
            struct.pack("<I", 0x9E2A83C1)
            + ints(legacy, 864, 522, 0)
            + ints(custom_versions) + b"\1" * 20 * custom_versions
            + ints(9999) + text("None") + ints(0)
            + ints(len(names), name_offset)
            + ints(0, 0)
            + ints(len(exports), export_offset, 1, import_offset)
        )

    start = len(header(0, 0, 0))
    imports_at = start + len(name_table)
    exports_at = imports_at + len(import_table)
    path = folder / "World.umap"
    path.write_bytes(header(start, imports_at, exports_at) + name_table + import_table + export_table)
    return path


EXPECTED = [("BP_OilGeyser", "BP_OilGeyser_C"), ("BP_OilGeyser_4", "BP_OilGeyser_C"), ("Other", None)]


def test_classes_in_export_order(tmp_path):
    assert read_export_classes(make_umap(tmp_path)) == EXPECTED


def test_utf16_names(tmp_path):
    names = [text("BP_OilGeyser_C"), utf16_text("BP_OilGeyser"), text("Other")]
    assert read_export_classes(make_umap(tmp_path, names=names)) == EXPECTED


def test_other_file_stops(tmp_path):
    path = tmp_path / "bad.umap"
    path.write_bytes(b"\0" * 64)
    with pytest.raises(ValueError, match="bad.umap"):
        read_export_classes(path)


def test_new_engine_version_stops(tmp_path):
    with pytest.raises(ValueError, match="World.umap.*-8"):
        read_export_classes(make_umap(tmp_path, legacy=-8))


def test_cut_off_file_stops(tmp_path):
    path = make_umap(tmp_path)
    path.write_bytes(path.read_bytes()[:-150])
    with pytest.raises(ValueError, match="World.umap"):
        read_export_classes(path)
