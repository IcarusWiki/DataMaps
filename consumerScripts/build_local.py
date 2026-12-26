#!/usr/bin/env python3
"""Build the map data from a local game install, with the same scripts and settings as the pipeline.

Only reads the game folder. Each pak is copied to the work folder while it is processed, then the copy is deleted.
Example: python consumerScripts/build_local.py --paks-dir ".../Icarus/Content/Paks" --work-dir C:/temp/maps
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from map_plants_common import find_data_root

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
PAK_NAMES = [f"pakchunk0_s{number}-WindowsNoEditor" for number in (*range(21, 32), 33)]  # as in icarus-pak-processors.yml
EXTRACTORS = {
    "resource-map-partials": "extract_resource_partials.py",
    "plant-map-partials": "extract_plant_map_partials.py",
}


def process_pak(pak: Path, work_dir: Path, artifact_dir: Path, exe: Path, data_root: Path) -> None:
    folder = work_dir / pak.stem
    (folder / "pak").mkdir(parents=True)
    try:
        copy = shutil.copy2(pak, folder / "pak")
        for artifact, script in EXTRACTORS.items():
            target = artifact_dir / artifact / pak.stem
            target.mkdir(parents=True)
            result = subprocess.run(
                [sys.executable, str(SCRIPTS / script), "--data-root", str(data_root)],
                cwd=SCRIPTS, capture_output=True, text=True, encoding="utf-8", errors="replace",
                env={**os.environ, "PYTHONIOENCODING": "utf-8", "ICARUS_PAK_FILE": str(copy), "ICARUS_PAK_NAME": pak.stem,
                     "ICARUS_PAK_WORK_ROOT": str(folder), "ICARUS_PAK_ARTIFACT_ROOT": str(target), "UE4EXPORT_EXE": str(exe)},
            )
            print(f"--- {pak.stem}: {script}\n{result.stdout}{result.stderr}", flush=True)
            if result.returncode:
                raise SystemExit(f"{script} failed for {pak.name}")
    finally:
        shutil.rmtree(folder)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--paks-dir", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True, help="New or empty folder, outside the repo and the game")
    parser.add_argument("--data-root", help="Path to the Data repo root (defaults to autodetect)")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "generated")
    parser.add_argument("--ue4export", type=Path, default=ROOT / "tools" / "Ue4Export" / "Ue4Export.exe")
    args = parser.parse_args()

    work_dir, paks_dir, data_root = args.work_dir.resolve(), args.paks_dir.resolve(), find_data_root(args.data_root)
    for folder in (ROOT, data_root, paks_dir.parents[2]):
        if work_dir.is_relative_to(folder):
            raise SystemExit(f"Choose a work folder outside {folder}")
    if work_dir.exists() and any(work_dir.iterdir()):
        raise SystemExit(f"{work_dir} is not empty")
    paks = [paks_dir / f"{name}.pak" for name in PAK_NAMES]
    missing = [pak.name for pak in paks if not pak.is_file()]
    if missing:
        raise SystemExit(f"Not in {paks_dir}: {', '.join(missing)}")

    artifact_dir = work_dir / "artifacts"
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda pak: process_pak(pak, work_dir, artifact_dir, args.ue4export.resolve(), data_root), paks))
    subprocess.run(
        [sys.executable, str(SCRIPTS / "build_map_data.py"), "--artifact-dir", str(artifact_dir),
         "--data-root", str(data_root), "--out-dir", str(args.out_dir.resolve())],
        check=True,
    )


if __name__ == "__main__":
    main()
