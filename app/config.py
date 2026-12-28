"""Базовая конфигурация из переменных окружения. Торговые параметры — в settings.py."""
import os
import math
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:  # dotenv не обязателен (например, в тестах)
    pass

WINDOW_SECONDS = 300  # рынки «Up or Down 5m»
ETH_TRAIN_DAYS = 30
ETH_TRAIN_SECONDS = ETH_TRAIN_DAYS * 86400


def _int(name, default):
    v = os.getenv(name, "").strip()
    return int(v) if v else default


def _float(name, default):
    v = os.getenv(name, "").strip()
    return float(v) if v else default


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_ID = _int("TELEGRAM_ADMIN_ID", 0)
ADMIN_SETUP_CODE = os.getenv("ADMIN_SETUP_CODE", "").strip()
# Explicitly configured, single-purpose private bot peer. Never an administrator.
PAPER_REPORT_BRIDGE_ID = _int("PAPER_REPORT_BRIDGE_ID", 0)
GALLYAM_CONNECT_BOT_ID = 9031730371
MODE = os.getenv("TRADING_MODE", "paper").strip().lower()
START_BALANCE = _float("PAPER_START_BALANCE", 300.0)
POLL_SECONDS = max(2, _int("POLL_SECONDS", 2))
# PAPER-only, cache-ready 50ms coalescing inside the observed entry window.
PAPER_ISOLATED_LANES = os.getenv("PAPER_ISOLATED_LANES", "1").strip() == "1"
PAPER_FAST_ENTRY_CADENCE = os.getenv("PAPER_FAST_ENTRY_CADENCE", "1").strip() == "1"
# DATA_DIR is injected by Bothost and set in our Docker image. An explicit
# DB_PATH stays authoritative, except the old template value meant as a default.
data_dir = os.getenv("DATA_DIR", "").strip()
db_override = os.getenv("DB_PATH", "").strip()
if data_dir and db_override == "data/gallyam.sqlite3":
    db_override = ""
DB_PATH = db_override or str(Path(data_dir or "data") / "gallyam.sqlite3")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
DAY_UTC_OFFSET = _int("DAY_UTC_OFFSET_HOURS", 5)  # Челябинск = UTC+5


def validate():
    """Fail-closed: без явной авторизации бот не стартует."""
    if not TOKEN:
        raise RuntimeError("Заполните TELEGRAM_BOT_TOKEN")
    if MODE != "paper":
        raise RuntimeError("Эта версия поддерживает только TRADING_MODE=paper")
    if not math.isfinite(START_BALANCE) or START_BALANCE <= 0:
        raise RuntimeError("PAPER_START_BALANCE должен быть > 0")
    if PAPER_REPORT_BRIDGE_ID not in (0, GALLYAM_CONNECT_BOT_ID) or (PAPER_REPORT_BRIDGE_ID and PAPER_REPORT_BRIDGE_ID == ADMIN_ID):
        raise RuntimeError("Invalid reports-only bridge peer")
    if ADMIN_ID < 0:
        raise RuntimeError("TELEGRAM_ADMIN_ID должен быть положительным ID пользователя")
    if not ADMIN_ID and len(ADMIN_SETUP_CODE) < 12:
        raise RuntimeError(
            "Задайте TELEGRAM_ADMIN_ID (числовой ID) либо ADMIN_SETUP_CODE (минимум 12 символов) — "
            "бот не запускается без защиты доступа"
        )
