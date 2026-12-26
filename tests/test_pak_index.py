import struct

import pytest

from map_plants_common import load_pak_asset_paths


def text(value):
    return struct.pack("<i", len(value) + 1) + value.encode() + b"\0"


def make_pak(folder, *, version=11, encrypted=0):
    files = {"/": ["Readme.txt"], "Maps/Terrain_016_OLY/": ["Terrain_016.umap", "Terrain_016.uexp"]}
    directory = struct.pack("<i", len(files))
    for name, entries in files.items():
        directory += text(name) + struct.pack("<i", len(entries))
        directory += b"".join(text(entry) + struct.pack("<i", 0) for entry in entries)
    body = b"CONTENT!"
    index = (
        text("../../../Icarus/Content/") + struct.pack("<iQ", 3, 1)
        + struct.pack("<I", 1) + b"\0" * 36
        + struct.pack("<IQQ", 1, len(body), len(directory)) + b"\0" * 20
    )
    footer = (
        b"\0" * 16 + bytes([encrypted]) + struct.pack("<IIQQ", 0x5A6F12E1, version, len(body + directory), len(index))
        + b"\0" * 20 + b"\0" * 160
    )
    path = folder / "test.pak"
    path.write_bytes(body + directory + index + footer)
    return path


def test_paths_include_the_mount_point(tmp_path):
    assert load_pak_asset_paths(make_pak(tmp_path)) == {
        "Icarus/Content/Readme.txt",
        "Icarus/Content/Maps/Terrain_016_OLY/Terrain_016.umap",
        "Icarus/Content/Maps/Terrain_016_OLY/Terrain_016.uexp",
    }


@pytest.mark.parametrize("change", [{"version": 12}, {"encrypted": 1}])
def test_unknown_pak_format_stops(tmp_path, change):
    with pytest.raises(RuntimeError, match="test.pak"):
        load_pak_asset_paths(make_pak(tmp_path, **change))


def test_other_file_stops(tmp_path):
    path = tmp_path / "test.pak"
    path.write_bytes(b"\0" * 500)
    with pytest.raises(RuntimeError, match="test.pak"):
        load_pak_asset_paths(path)
