# utils.py

import os
import logging
from datetime import datetime, timezone


def ensure_dir(path: str) -> None:
    """
    Создаёт директорию, если её ещё нет.
    Безопасная обёртка над os.makedirs.
    """
    if not path:
        return
    os.makedirs(path, exist_ok=True)


def ms_to_datetime(ms: int, tz=timezone.utc) -> datetime:
    """
    Переводит миллисекунды UNIX в datetime.
    """
    return datetime.fromtimestamp(ms / 1000.0, tz=tz)


def datetime_to_ms(dt: datetime) -> int:
    """
    Переводит datetime в миллисекунды UNIX.
    """
    return int(dt.timestamp() * 1000)


def ts_ms_to_datestr(ms: int) -> str:
    """
    Конвертирует timestamp (ms) → строка в формате 'YYYY-MM-DD HH:MM:SS'
    """
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def setup_logging(level: int = logging.INFO) -> None:
    """
    Базовая настройка логирования для всего приложения.
    GUI может дополнительно писать в свои QTextEdit.
    """
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )


def safe_log(logger, message: str) -> None:
    """
    Вспомогательная функция: логгер может быть None.
    """
    if logger:
        logger(message)
