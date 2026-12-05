"""Enregistre le connecteur Debezium sur Kafka Connect."""

import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import CONNECT_CONFIG, connect_url


def register() -> None:
    payload = json.loads(CONNECT_CONFIG.read_text(encoding="utf-8"))
    name = payload["name"]
    base = connect_url()
    existing = requests.get(f"{base}/connectors/{name}", timeout=10)
    if existing.status_code == 200:
        response = requests.put(
            f"{base}/connectors/{name}/config",
            json=payload["config"],
            timeout=30,
        )
    else:
        response = requests.post(f"{base}/connectors", json=payload, timeout=30)
    response.raise_for_status()
    print(f"Connecteur {name} enregistré sur {base}")


if __name__ == "__main__":
    register()
