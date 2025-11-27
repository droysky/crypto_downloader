# app_controller.py

import time
from datetime import datetime, timezone, timedelta
from typing import Callable, Optional, Tuple, Iterable

from exchange_api import ExchangeAPI
from downloader import Downloader
from splitter import split_base_logic
from config import DEFAULT_MAX_CONCURRENT_DOWNLOADS


LogCb = Optional[Callable[[str], None]]
StopCb = Optional[Callable[[], bool]]
ProgressCb = Optional[Callable[[int, int, str], None]]
LimitCb = Optional[Callable[[str], None]]


class AppController:
    """
    Связующее звено между GUI и бизнес-логикой.

    GUI:
      - собирает параметры из виджетов
      - подписывается на сигналы QThread

    Контроллер:
      - создаёт ExchangeAPI / Downloader
      - считает диапазоны дат
      - вызывает split_base_logic
    """

    # ======================================================
    # ПАРЫ
    # ======================================================
    def get_pairs(
        self,
        exchange_id: str,
        market_type: str,
        log_callback: LogCb = None,
    ) -> Iterable[str]:
        api = ExchangeAPI(
            market_type=market_type,
            exchange_id=exchange_id,
            log=log_callback,
        )
        pairs = api.get_pairs()
        if log_callback:
            log_callback(f"Найдено пар: {len(pairs)}")
        return pairs

    # ======================================================
    # ЗАГРУЗКА ОДНОЙ СЕССИИ
    # ======================================================
    def download_session(
        self,
        exchange_id: str,
        market_type: str,
        timeframe: str,
        period_days: Optional[int],
        custom_range: Optional[Tuple[datetime, datetime]],
        save_dir: str,
        tz_offset_hours: int,
        log_callback: LogCb,
        stop_flag_callback: StopCb,
        progress_callback: ProgressCb,
        limit_exceeded_callback: LimitCb,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT_DOWNLOADS,
    ) -> Tuple[int, int, int, float]:
        """
        Полный сценарий:
        - создаём API
        - получаем пары
        - считаем since/until
        - запускаем Downloader
        """
        start_time = time.time()

        try:
            api = ExchangeAPI(
                market_type=market_type,
                exchange_id=exchange_id,
                log=log_callback,
            )
            if log_callback:
                log_callback(f"✅ Подключение к бирже {exchange_id} успешно")
        except Exception as e:
            if log_callback:
                log_callback(f"❌ Ошибка подключения: {e}")
            return 0, 0, 0, 0.0

        downloader = Downloader(
            api,
            log_callback=log_callback,
            stop_flag_callback=stop_flag_callback,
            progress_callback=progress_callback,
            limit_exceeded_callback=limit_exceeded_callback,
            max_concurrent=max_concurrent,
            tz_offset_hours=tz_offset_hours,
        )

        pairs = api.get_pairs()
        if not pairs:
            if log_callback:
                log_callback("❗️ Список пар пуст.")
            return 0, 0, 0, 0.0

        # ---- Date Range ----
        if custom_range is not None:
            dt_from, dt_to = custom_range
            since_ms = int(dt_from.timestamp() * 1000)
            until_ms = int(dt_to.timestamp() * 1000)
        else:
            now_utc = datetime.now(timezone.utc)
            dt_from = now_utc - timedelta(days=period_days or 0)
            since_ms = int(dt_from.timestamp() * 1000)
            until_ms = int(now_utc.timestamp() * 1000)

        success, errors, stopped = downloader.download_all(
            pairs,
            since_ms,
            until_ms,
            save_dir,
            timeframe,
        )

        duration = time.time() - start_time
        return success, errors, stopped, duration

    # ======================================================
    # СПЛИТ БАЗЫ
    # ======================================================
    def split_database(
        self,
        source_path: str,
        dest_path: str,
        start_dt_utc,
        end_dt_utc,
        log_callback: LogCb,
        stop_flag_callback: StopCb,
        progress_callback: ProgressCb,
    ) -> Tuple[int, int, float]:
        """
        Сценарий разделения:
        - вызывает split_base_logic
        - считает длительность
        """
        start_time = time.time()

        saved, errors = split_base_logic(
            source_path,
            dest_path,
            start_dt_utc,
            end_dt_utc,
            stop_flag_callback=stop_flag_callback,
            log_callback=log_callback,
            progress_callback=progress_callback,
        )

        duration = time.time() - start_time
        return saved, errors, duration
