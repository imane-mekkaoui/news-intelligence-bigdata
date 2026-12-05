"""Écrit Silver en Delta après le contrôle Great Expectations."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.spark_session import run_cli
from jobs.transforms import publish_silver


def main() -> None:
    run_cli(publish_silver)


if __name__ == "__main__":
    main()
