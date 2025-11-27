# downloader.py

import os
import asyncio
import pandas as pd
from typing import Callable, Optional
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta, datetime, timezone


def ts_ms_to_datestr(ms: int) -> str:
    """
    Превращает timestamp в миллисекундах в строку `YYYY-MM-DD HH:MM:SS`
    """
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


class Downloader:
    """
    Downloader:
      ✔ корректное логирование
      ✔ корректный stop (не считает ошибки)
      ✔ возвращает количество добавленных строк
      ✔ инкрементальное сохранение
      ✔ TZ-сдвиг только здесь
      ✔ сохранение timestamps → красивый ISO формат
    """

    def __init__(
        self,
        api,
        log_callback: Optional[Callable[[str], None]] = None,
        stop_flag_callback: Optional[Callable[[], bool]] = None,
        progress_callback: Optional[Callable[[int, int, str], None]] = None,
        limit_exceeded_callback: Optional[Callable[[str], None]] = None,
        max_concurrent: int = 4,
        tz_offset_hours: int = 0,
    ):
        self.api = api
        self.log = log_callback or (lambda msg: print(msg))
        self.stop_flag = stop_flag_callback or (lambda: False)
        self.progress_callback = progress_callback
        self.limit_exceeded_callback = limit_exceeded_callback
        self.max_concurrent = max_concurrent
        self.tz_offset_hours = tz_offset_hours

        self._global_min_ts_cache = {}

    # ====================================================================
    # PUBLIC
    # ====================================================================
    def download_all(self, pairs, since_ms, until_ms, save_dir, timeframe):
        os.makedirs(save_dir, exist_ok=True)
        pairs = list(pairs)

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        try:
            result = loop.run_until_complete(
                self._download_async(pairs, since_ms, until_ms, save_dir, timeframe)
            )
        finally:
            loop.close()

        return result

    # ====================================================================
    # ASYNC ENGINE
    # ====================================================================
    async def _download_async(self, pairs, since_ms, until_ms, save_dir, timeframe):
        sem = asyncio.Semaphore(self.max_concurrent)
        executor = ThreadPoolExecutor(max_workers=self.max_concurrent)
        loop = asyncio.get_running_loop()

        total = len(pairs)
        completed = 0

        success = 0
        stopped = 0
        errors = 0

        async def process(symbol):
            nonlocal success, stopped, errors, completed

            async with sem:
                if self.stop_flag():
                    stopped += 1
                    return

                try:
                    res = await loop.run_in_executor(
                        executor,
                        self._download_one,
                        symbol,
                        since_ms,
                        until_ms,
                        save_dir,
                        timeframe,
                    )
                    status, added = res
                    if status == "ok":
                        success += 1
                    elif status == "stopped":
                        stopped += 1
                    else:
                        errors += 1
                except Exception as e:
                    errors += 1
                    self.log(f"❌ Ошибка при обработке {symbol}: {e}")

                completed += 1
                if self.progress_callback:
                    self.progress_callback(completed, total, symbol)

        tasks = [asyncio.create_task(process(sym)) for sym in pairs]
        await asyncio.gather(*tasks, return_exceptions=True)

        return success, errors, stopped

    # ====================================================================
    # ONE PAIR
    # ====================================================================
    def _download_one(self, symbol, since_ms, until_ms, save_dir, timeframe):
        if self.stop_flag():
            return "stopped", 0

        self.log(f"⬇ Загрузка {symbol}...")

        try:
            df = self.api.fetch_ohlcv(
                symbol,
                timeframe,
                since_ms,
                until_ms,
                stop_flag=self.stop_flag,
                log=self.log,
                limit_exceeded_callback=self.limit_exceeded_callback,
            )
        except Exception as e:
            self.log(f"❌ Ошибка fetch_ohlcv для {symbol}: {e}")
            return "error", 0

        if df is None or df.empty:
            self.log(f"ℹ️ Нет данных для {symbol}")
            return "error", 0

        # TZ shift
        if self.tz_offset_hours:
            df["timestamp"] = df["timestamp"] + int(
                timedelta(hours=self.tz_offset_hours).total_seconds() * 1000
            )

        filename = f"{symbol.replace('/', '_')}_{timeframe}.csv"
        path = os.path.join(save_dir, filename)

        added_rows = self._save_incremental(path, df)
        self.log(f"✅ {symbol}: добавлено строк: {added_rows}")

        return "ok", added_rows

    # ====================================================================
    # INCREMENTAL SAVE — NOW WITH DATE FORMAT
    # ====================================================================
    def _save_incremental(self, path: str, df: pd.DataFrame) -> int:
        """
        Инкрементальное сохранение:
        - timestamp → "YYYY-MM-DD HH:MM:SS"
        - если файла нет — создаём
        - если есть — дописываем только новые строки
        """

        df = df.copy()

        # ✔ TIMESTAMP → ISO-формат (красивый и сортируемый)
        df["timestamp"] = pd.to_datetime(
            df["timestamp"], unit="ms", utc=True
        ).dt.strftime("%Y-%m-%d %H:%M:%S")

        # Если файла нет — создаём новый CSV
        if not os.path.isfile(path):
            df.to_csv(path, index=False)
            return len(df)

        # Читаем существующий CSV
        try:
            old = pd.read_csv(path)
        except Exception:
            df.to_csv(path, index=False, header=False)
            return len(df)

        last_ts = old["timestamp"].max()

        # ✔ Новые строки (ISO строки сравниваются корректно!)
        new_rows = df[df["timestamp"] > last_ts]

        if new_rows.empty:
            return 0

        # Дописываем новые строки
        with open(path, "a") as f:
            new_rows.to_csv(f, index=False, header=False)

        return len(new_rows)
