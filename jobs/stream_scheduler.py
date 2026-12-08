"""Ordonnanceur periodique du collecteur NewsData.io (quasi temps reel)."""

import logging
import os
import signal
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.common import LAKE, load_env_file
from jobs.fetch_news_api import run_collection

LOGGER = logging.getLogger("stream_scheduler")
LOCK_FILE = LAKE / ".collector.lock"


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _acquire_lock(lock_path: Path = LOCK_FILE) -> bool:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if lock_path.exists():
        try:
            old_pid = int(lock_path.read_text(encoding="utf-8").strip())
        except ValueError:
            old_pid = -1
        if _pid_alive(old_pid):
            return False
        lock_path.unlink(missing_ok=True)
    lock_path.write_text(str(os.getpid()), encoding="utf-8")
    return True


def _release_lock(lock_path: Path = LOCK_FILE) -> None:
    if not lock_path.exists():
        return
    try:
        owner = int(lock_path.read_text(encoding="utf-8").strip())
    except ValueError:
        owner = None
    if owner in (None, os.getpid()):
        lock_path.unlink(missing_ok=True)


def run_scheduler(interval_s: int | None = None, max_cycles: int = 0) -> None:
    load_env_file()
    period = interval_s if interval_s is not None else int(os.environ.get("API_POLL_INTERVAL_SECONDS", "600"))
    period = max(30, period)

    if not _acquire_lock():
        LOGGER.error("Un autre collecteur est deja en cours d'execution (%s).", LOCK_FILE)
        raise SystemExit(1)

    stop_event = threading.Event()

    def _handle_stop(signum, _frame):
        LOGGER.info("Signal %s recu, arret propre en cours...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_stop)

    LOGGER.info("Demarrage du collecteur periodique (intervalle=%ds)", period)
    cycles = 0
    try:
        while not stop_event.is_set():
            cycles += 1
            LOGGER.info("--- Cycle #%d ---", cycles)
            try:
                run_collection()
            except Exception as exc:
                LOGGER.error("Erreur inattendue pendant le cycle #%d : %s", cycles, exc)
            if max_cycles and cycles >= max_cycles:
                break
            stop_event.wait(period)
    finally:
        _release_lock()
        LOGGER.info("Collecteur periodique arrete proprement.")


if __name__ == "__main__":
    run_scheduler()