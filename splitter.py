# splitter.py

import os
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import timezone
from typing import Callable, Optional, Tuple

import pandas as pd


# ============================================================
# ДЕТЕКТОР ФОРМАТА ДАТ
# ============================================================


def _is_iso_datetime_string(value: str) -> bool:
    """
    Проверяет формат `YYYY-MM-DD HH:MM:SS`.
    """
    if not isinstance(value, str):
        return False
    try:
        pd.to_datetime(value, format="%Y-%m-%d %H:%M:%S", errors="raise")
        return True
    except Exception:
        return False


def _looks_like_timestamp_value(v) -> bool:
    """
    Проверяет: похоже ли значение на unix timestamp (sec / ms).
    """
    if pd.isna(v):
        return False

    try:
        v = float(v)
    except Exception:
        return False

    # секунды
    if 1_000_000_000 <= v <= 2_000_000_000:
        return True

    # миллисекунды
    if 1_000_000_000_000 <= v <= 2_000_000_000_000:
        return True

    return False


# ============================================================
# ОПРЕДЕЛЕНИЕ НАЛИЧИЯ HEADER
# ============================================================


def _detect_header(filepath: str) -> bool:
    """
    Если первая ячейка НЕ timestamp и НЕ ISO date — считаем заголовком.
    """
    try:
        df_head = pd.read_csv(filepath, nrows=1)
    except Exception:
        return False

    if df_head.empty:
        return False

    first_val = df_head.iloc[0, 0]

    # Если ISO-строка → это ДАННЫЕ, а НЕ заголовок
    if isinstance(first_val, str) and _is_iso_datetime_string(first_val):
        return False

    # timestamp → тоже данные
    if _looks_like_timestamp_value(first_val):
        return False

    # иначе → заголовок
    return True


# ============================================================
# ПРИВЕДЕНИЕ К datetime64[ns, UTC]
# ============================================================


def _normalize_timestamp_column(df: pd.DataFrame) -> pd.Series:
    """
    Поддерживает:
    - ISO строку "YYYY-MM-DD HH:MM:SS"
    - unix-ts секундный
    - unix-ts миллисекундный
    - обычные строки дат
    """

    col = df.iloc[:, 0]

    # Уже datetime?
    if pd.api.types.is_datetime64_any_dtype(col):
        return (
            col.dt.tz_localize(timezone.utc)
            if col.dt.tz is None
            else col.dt.tz_convert(timezone.utc)
        )

    # ISO формат?
    if col.apply(lambda x: _is_iso_datetime_string(str(x))).all():
        return pd.to_datetime(col, format="%Y-%m-%d %H:%M:%S", utc=True)

    # Числа?
    numeric = pd.to_numeric(col, errors="coerce")

    # секунды
    if numeric.between(1_000_000_000, 2_000_000_000).all():
        return pd.to_datetime(numeric, unit="s", utc=True)

    # миллисекунды
    if numeric.between(1_000_000_000_000, 2_000_000_000_000).all():
        return pd.to_datetime(numeric, unit="ms", utc=True)

    # fallback: парсим всё подряд
    return pd.to_datetime(col, errors="coerce", utc=True)


# ============================================================
# ОБРАБОТКА ОДНОГО ФАЙЛА
# ============================================================


def _process_single_file(
    filepath: str,
    dest_path: str,
    start_date,
    end_date,
) -> Tuple[str, str, str]:
    """
    Возвращает (status, filename, message).
    status ∈ {"saved", "skipped", "error"}.
    """
    filename = os.path.basename(filepath)

    try:
        has_header = _detect_header(filepath)
        df = pd.read_csv(filepath, header=0 if has_header else None)

        if df.empty:
            return "skipped", filename, f"ℹ️ {filename}: пустой файл"

        ts_dt = _normalize_timestamp_column(df)

        # фильтруем валидные даты
        mask_valid = ts_dt.notna()
        df = df.loc[mask_valid].copy()
        ts_dt = ts_dt.loc[mask_valid]

        # фильтруем диапазон
        mask_range = (ts_dt >= start_date) & (ts_dt < end_date)
        df_filtered = df.loc[mask_range]

        if df_filtered.empty:
            return "skipped", filename, f"ℹ️ {filename}: нет строк в диапазоне"

        os.makedirs(dest_path, exist_ok=True)
        out_file = os.path.join(dest_path, filename)
        df_filtered.to_csv(out_file, index=False)

        return "saved", filename, f"✅ {filename}: сохранено: {len(df_filtered)}"

    except Exception as e:
        return "error", filename, f"❌ Ошибка в {filename}: {e}"


# ============================================================
# ПРИВЕДЕНИЕ ГРАНИЦ ДАТ
# ============================================================


def _normalize_bounds(start_date, end_date) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """
    Приводит границы к UTC-aware Timestamp.
    """
    if start_date is None or end_date is None:
        raise ValueError("start_date/end_date is None")

    if start_date.tzinfo is None:
        start_date = start_date.replace(tzinfo=timezone.utc)
    else:
        start_date = start_date.astimezone(timezone.utc)

    if end_date.tzinfo is None:
        end_date = end_date.replace(tzinfo=timezone.utc)
    else:
        end_date = end_date.astimezone(timezone.utc)

    return pd.Timestamp(start_date), pd.Timestamp(end_date)


# ============================================================
# SPLIT ENGINE
# ============================================================


def _default_stop_flag() -> bool:
    """Функция по умолчанию вместо lambda: False"""
    return False


def split_base_logic(
    source_path: str,
    dest_path: str,
    start_date,
    end_date,
    stop_flag_callback: Optional[Callable[[], bool]] = None,
    log_callback: Optional[Callable[[str], None]] = None,
    progress_callback: Optional[Callable[[int, int, str], None]] = None,
):
    """
    Разделяет файлы базы по диапазону дат с максимальным использованием CPU.
    """

    # ❗ Заменили lambda: False → нормальную def
    if stop_flag_callback is None:
        stop_flag_callback = _default_stop_flag

    start_date, end_date = _normalize_bounds(start_date, end_date)

    files = [f for f in os.listdir(source_path) if f.endswith(".csv")]
    total = len(files)
    saved = 0
    errors = 0

    if log_callback:
        log_callback(f"➡ Старт: файлов={total}, диапазон={start_date} .. {end_date}")

    if total == 0:
        if log_callback:
            log_callback("ℹ️ Нет файлов для обработки")
        return 0, 0

    with ProcessPoolExecutor() as executor:
        futures = []
        for filename in files:
            if stop_flag_callback():
                break

            filepath = os.path.join(source_path, filename)
            futures.append(
                executor.submit(
                    _process_single_file,
                    filepath,
                    dest_path,
                    start_date,
                    end_date,
                )
            )

        for idx, fut in enumerate(as_completed(futures), start=1):
            if stop_flag_callback():
                break

            try:
                status, filename, msg = fut.result()
                if log_callback:
                    log_callback(msg)

                if status == "saved":
                    saved += 1
                elif status == "error":
                    errors += 1

            except Exception as e:
                errors += 1
                if log_callback:
                    log_callback(f"CRITICAL ERROR в файле {filename}: {e}")

            if progress_callback:
                progress_callback(idx, total, filename)

    return saved, errors
