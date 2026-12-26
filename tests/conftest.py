import sys
from pathlib import Path

# A fixed copy of the settings, so changing mapData/config.json never breaks a test (publishing runs the tests first).
EXAMPLE_CONFIG = Path(__file__).with_name("example_config.json")

ROOT = Path(__file__).resolve().parents[1]
for folder in ("consumerScripts", "wikiScripts"):
    sys.path.insert(0, str(ROOT / folder))
