"""Базовая конфигурация из переменных окружения. Торговые параметры — в settings.py."""
import os

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:  # dotenv не обязателен (например, в тестах)
    pass

WINDOW_SECONDS = 300  # рынки «Up or Down 5m»


def _int(name, default):
    v = os.getenv(name, "").strip()
    return int(v) if v else default


def _float(name, default):
    v = os.getenv(name, "").strip()
    return float(v) if v else default


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_ID = _int("TELEGRAM_ADMIN_ID", 0)
ADMIN_SETUP_CODE = os.getenv("ADMIN_SETUP_CODE", "").strip()
MODE = os.getenv("TRADING_MODE", "paper").strip().lower()
START_BALANCE = _float("PAPER_START_BALANCE", 300.0)
POLL_SECONDS = max(2, _int("POLL_SECONDS", 2))
DB_PATH = os.getenv("DB_PATH", "data/gallyam.sqlite3")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
DAY_UTC_OFFSET = _int("DAY_UTC_OFFSET_HOURS", 5)  # Челябинск = UTC+5


def validate():
    """Fail-closed: без явной авторизации бот не стартует."""
    if not TOKEN:
        raise RuntimeError("Заполните TELEGRAM_BOT_TOKEN")
    if MODE != "paper":
        raise RuntimeError("Эта версия поддерживает только TRADING_MODE=paper")
    if START_BALANCE <= 0:
        raise RuntimeError("PAPER_START_BALANCE должен быть > 0")
    if not ADMIN_ID and len(ADMIN_SETUP_CODE) < 12:
        raise RuntimeError(
            "Задайте TELEGRAM_ADMIN_ID (числовой ID) либо ADMIN_SETUP_CODE (минимум 12 символов) — "
            "бот не запускается без защиты доступа"
        )
