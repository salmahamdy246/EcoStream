import os
from pathlib import Path

import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
DB_PATH = Path(os.getenv("ECOSTREAM_DB", ROOT / "storage" / "ecostream.db"))


def load_yaml(name):
    with open(ROOT / "config" / name) as f:
        return yaml.safe_load(f)
