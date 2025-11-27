# gui.py

import os
import sys
import time
from datetime import datetime, timedelta, timezone

from PySide6.QtCore import QTimer, QThread, Signal
from PySide6.QtWidgets import (
    QApplication,
    QMainWindow,
    QWidget,
    QVBoxLayout,
    QHBoxLayout,
    QGridLayout,
    QLabel,
    QLineEdit,
    QPushButton,
    QTextEdit,
    QComboBox,
    QFileDialog,
    QTabWidget,
    QProgressBar,
    QMessageBox,
)

from app_controller import AppController
from config import (
    DEFAULT_TIMEFRAME,
    TIMEFRAMES,
    PERIODS,
    AUTO_UPDATE_PERIODS,
    EXCHANGES,
    TIMEZONE_OFFSETS,
)
from utils import setup_logging


# =======================================================
# Download Worker (QThread обёртка над AppController.download_session)
# =======================================================


class DownloadWorker(QThread):
    log_signal = Signal(str)
    progress_signal = Signal(int, int, str)
    finished_signal = Signal(int, int, int, float)
    limit_exceeded_signal = Signal(str)

    def __init__(
        self,
        controller: AppController,
        exchange_id: str,
        market_type: str,
        timeframe: str,
        period_days,
        custom_range,
        save_dir: str,
        tz_offset_hours: int,
        parent=None,
    ):
        super().__init__(parent)
        self.controller = controller

        self.exchange_id = exchange_id
        self.market_type = market_type
        self.timeframe = timeframe
        self.period_days = period_days
        self.custom_range = custom_range
        self.save_dir = save_dir
        self.tz_offset_hours = tz_offset_hours

        self._stop_flag = False
        self._limit_exceeded = False

    # --- callbacks для Downloader ---
    def stop(self):
        self._stop_flag = True

    def _stop_flag_callback(self):
        return self._stop_flag or self._limit_exceeded

    def _log_callback(self, msg: str):
        self.log_signal.emit(msg)

    def _progress_callback(self, cur, total, symbol):
        self.progress_signal.emit(cur, total, symbol)

    def _limit_exceeded_callback(self, msg: str):
        self._limit_exceeded = True
        self.log_signal.emit(msg)
        self.limit_exceeded_signal.emit(msg)

    def run(self):
        success, errors, stopped, duration = self.controller.download_session(
            exchange_id=self.exchange_id,
            market_type=self.market_type,
            timeframe=self.timeframe,
            period_days=self.period_days,
            custom_range=self.custom_range,
            save_dir=self.save_dir,
            tz_offset_hours=self.tz_offset_hours,
            log_callback=self._log_callback,
            stop_flag_callback=self._stop_flag_callback,
            progress_callback=self._progress_callback,
            limit_exceeded_callback=self._limit_exceeded_callback,
        )
        self.finished_signal.emit(success, errors, stopped, duration)


# =======================================================
# Split Worker (QThread обёртка над AppController.split_database)
# =======================================================


class SplitWorker(QThread):
    log_signal = Signal(str)
    progress_signal = Signal(int, int, str)
    finished_signal = Signal(int, int, float)

    def __init__(
        self,
        controller: AppController,
        src: str,
        dst: str,
        start_dt_utc,
        end_dt_utc,
        parent=None,
    ):
        super().__init__(parent)
        self.controller = controller
        self.src = src
        self.dst = dst
        self.start_dt_utc = start_dt_utc
        self.end_dt_utc = end_dt_utc

        self._stop_flag = False

    def stop(self):
        self._stop_flag = True

    def _stop_flag_callback(self):
        return self._stop_flag

    def _log_callback(self, msg: str):
        self.log_signal.emit(msg)

    def _progress_callback(self, cur, total, fname):
        self.progress_signal.emit(cur, total, fname)

    def run(self):
        saved, errors, duration = self.controller.split_database(
            source_path=self.src,
            dest_path=self.dst,
            start_dt_utc=self.start_dt_utc,
            end_dt_utc=self.end_dt_utc,
            log_callback=self._log_callback,
            stop_flag_callback=self._stop_flag_callback,
            progress_callback=self._progress_callback,
        )
        self.finished_signal.emit(saved, errors, duration)


# =======================================================
# Main Window
# =======================================================


class MainWindow(QMainWindow):
    def __init__(self, controller: AppController):
        super().__init__()

        self.controller = controller

        self.setWindowTitle("Загрузчик и Обработчик данных (Binance/Bybit)")
        self.resize(980, 880)

        self.download_worker: DownloadWorker | None = None
        self.split_worker: SplitWorker | None = None

        self.download_running = False
        self.download_start_time = None

        self.split_running = False
        self.split_start_time = None

        # Auto-update
        self.auto_update_running = False
        self.auto_update_timer = QTimer(self)
        self.auto_update_timer.timeout.connect(self.start_download_auto)

        self.countdown_timer = QTimer(self)
        self.countdown_timer.timeout.connect(self.update_countdown_tick)
        self.countdown_seconds_left = 0

        # Timers
        self.timers_timer = QTimer(self)
        self.timers_timer.timeout.connect(self.update_timers_label)
        self.timers_timer.start(1000)

        self.utc_timer = QTimer(self)
        self.utc_timer.timeout.connect(self.update_utc_time)
        self.utc_timer.start(1000)

        self.init_ui()

    # =======================================================
    # UI
    # =======================================================
    def init_ui(self):
        central = QWidget()
        self.setCentralWidget(central)

        main = QVBoxLayout(central)

        # ---------------- TOP BAR ----------------
        top = QHBoxLayout()
        main.addLayout(top)

        # TZ selector
        top.addWidget(QLabel("Часовой пояс:"))
        self.tz_combo = QComboBox()
        for off, text in TIMEZONE_OFFSETS:
            self.tz_combo.addItem(text, off)
        # default UTC+3 (пример, у тебя было 7, оставляю как есть)
        idx = next(i for i, (o, _) in enumerate(TIMEZONE_OFFSETS) if o == 7)
        self.tz_combo.setCurrentIndex(idx)

        top.addWidget(self.tz_combo)

        self.timers_label = QLabel("Загрузка: —   |   Разделение: —")
        top.addWidget(self.timers_label)

        self.utc_label = QLabel("")
        top.addWidget(self.utc_label)

        top.addStretch()

        # ---------------- TABS ----------------
        tabs = QTabWidget()
        main.addWidget(tabs)

        # === TAB 1: Download ===
        download_tab = QWidget()
        tabs.addTab(download_tab, "Загрузка")
        self.init_download_tab(download_tab)

        # === TAB 2: Split ===
        split_tab = QWidget()
        tabs.addTab(split_tab, "Разделение")
        self.init_split_tab(split_tab)

    # =======================================================
    # DOWNLOAD TAB
    # =======================================================
    def init_download_tab(self, parent: QWidget):
        layout = QGridLayout(parent)

        # row 0: path
        layout.addWidget(QLabel("Папка для сохранения:"), 0, 0)
        self.path_edit = QLineEdit()
        layout.addWidget(self.path_edit, 0, 1, 1, 2)
        btn_browse = QPushButton("...")
        btn_browse.clicked.connect(self.choose_save_dir)
        layout.addWidget(btn_browse, 0, 3)

        # row 1: exchange + market
        layout.addWidget(QLabel("Биржа:"), 1, 0)
        self.exchange_combo = QComboBox()
        self.exchange_combo.addItems(EXCHANGES)
        layout.addWidget(self.exchange_combo, 1, 1)

        layout.addWidget(QLabel("Тип рынка:"), 1, 2)
        self.market_combo = QComboBox()
        self.market_combo.addItems(["spot", "futures"])
        self.market_combo.setCurrentText("futures")
        layout.addWidget(self.market_combo, 1, 3)

        # row 2: timeframe
        layout.addWidget(QLabel("Таймфрейм:"), 2, 0)
        self.tf_combo = QComboBox()
        self.tf_combo.addItems(TIMEFRAMES)
        self.tf_combo.setCurrentText(DEFAULT_TIMEFRAME)
        layout.addWidget(self.tf_combo, 2, 1)

        # row 3: period
        layout.addWidget(QLabel("Период:"), 3, 0)
        self.period_combo = QComboBox()
        self.period_combo.addItems(list(PERIODS.keys()))
        self.period_combo.currentTextChanged.connect(
            self.update_manual_download_widgets
        )
        layout.addWidget(self.period_combo, 3, 1)

        self.manual_from_label = QLabel("Дата начала:")
        self.manual_from_edit = QLineEdit()
        self.manual_from_time_edit = QLineEdit("00:00")

        self.manual_to_label = QLabel("Дата конца:")
        self.manual_to_edit = QLineEdit()
        self.manual_to_time_edit = QLineEdit("00:00")

        self.manual_widgets_download = [
            self.manual_from_label,
            self.manual_from_edit,
            self.manual_from_time_edit,
            self.manual_to_label,
            self.manual_to_edit,
            self.manual_to_time_edit,
        ]

        layout.addWidget(self.manual_from_label, 4, 0)
        layout.addWidget(self.manual_from_edit, 4, 1)
        layout.addWidget(self.manual_from_time_edit, 4, 2)

        layout.addWidget(self.manual_to_label, 5, 0)
        layout.addWidget(self.manual_to_edit, 5, 1)
        layout.addWidget(self.manual_to_time_edit, 5, 2)

        # row 6: buttons
        self.start_btn = QPushButton("Старт загрузки")
        self.start_btn.clicked.connect(self.start_download)
        layout.addWidget(self.start_btn, 6, 0)

        self.stop_btn = QPushButton("Стоп")
        self.stop_btn.clicked.connect(self.stop_download)
        layout.addWidget(self.stop_btn, 6, 1)

        # Auto-update
        self.auto_update_combo = QComboBox()
        self.auto_update_combo.addItems(list(AUTO_UPDATE_PERIODS.keys()))
        layout.addWidget(self.auto_update_combo, 6, 2)

        self.auto_update_btn = QPushButton("Автообновление")
        self.auto_update_btn.clicked.connect(self.toggle_auto_update)
        layout.addWidget(self.auto_update_btn, 6, 3)

        # row 7: progress
        self.progress_bar = QProgressBar()
        layout.addWidget(self.progress_bar, 7, 0, 1, 4)

        self.progress_label = QLabel("Ожидание")
        layout.addWidget(self.progress_label, 8, 0, 1, 2)

        self.current_symbol_label = QLabel("")
        layout.addWidget(self.current_symbol_label, 8, 2, 1, 2)

        # row 9: logs
        self.log_edit = QTextEdit()
        self.log_edit.setReadOnly(True)
        self.log_edit.setStyleSheet("background:#111;color:#eee")
        layout.addWidget(self.log_edit, 9, 0, 1, 4)

        layout.setRowStretch(9, 1)

        self.update_manual_download_widgets()

    # =======================================================
    # SPLIT TAB
    # =======================================================
    def init_split_tab(self, parent: QWidget):
        lr = QGridLayout(parent)

        lr.addWidget(QLabel("Исходная папка:"), 0, 0)
        self.split_source_edit = QLineEdit()
        lr.addWidget(self.split_source_edit, 0, 1, 1, 2)
        btn_src = QPushButton("...")
        btn_src.clicked.connect(self.choose_split_source)
        lr.addWidget(btn_src, 0, 3)

        lr.addWidget(QLabel("Папка для сохранения:"), 1, 0)
        self.split_dest_edit = QLineEdit()
        lr.addWidget(self.split_dest_edit, 1, 1, 1, 2)
        btn_dst = QPushButton("...")
        btn_dst.clicked.connect(self.choose_split_dest)
        lr.addWidget(btn_dst, 1, 3)

        lr.addWidget(QLabel("Период:"), 2, 0)
        self.split_period_combo = QComboBox()
        self.split_period_combo.addItems(list(PERIODS.keys()))
        self.split_period_combo.currentTextChanged.connect(
            self.update_manual_split_widgets
        )
        lr.addWidget(self.split_period_combo, 2, 1)

        self.split_manual_from_label = QLabel("Дата начала:")
        self.split_manual_from_edit = QLineEdit()
        self.split_manual_from_time_edit = QLineEdit("00:00")

        self.split_manual_to_label = QLabel("Дата конца:")
        self.split_manual_to_edit = QLineEdit()
        self.split_manual_to_time_edit = QLineEdit("00:00")

        self.manual_widgets_split = [
            self.split_manual_from_label,
            self.split_manual_from_edit,
            self.split_manual_from_time_edit,
            self.split_manual_to_label,
            self.split_manual_to_edit,
            self.split_manual_to_time_edit,
        ]

        lr.addWidget(self.split_manual_from_label, 3, 0)
        lr.addWidget(self.split_manual_from_edit, 3, 1)
        lr.addWidget(self.split_manual_from_time_edit, 3, 2)

        lr.addWidget(self.split_manual_to_label, 4, 0)
        lr.addWidget(self.split_manual_to_edit, 4, 1)
        lr.addWidget(self.split_manual_to_time_edit, 4, 2)

        # row 5: buttons
        self.split_start_btn = QPushButton("Старт разделения")
        self.split_start_btn.clicked.connect(self.start_splitting)
        lr.addWidget(self.split_start_btn, 5, 0)

        self.split_stop_btn = QPushButton("Стоп")
        self.split_stop_btn.clicked.connect(self.stop_splitting)
        lr.addWidget(self.split_stop_btn, 5, 1)

        # row 6: progress
        self.split_progress_bar = QProgressBar()
        lr.addWidget(self.split_progress_bar, 6, 0, 1, 4)

        self.split_progress_label = QLabel("Ожидание")
        lr.addWidget(self.split_progress_label, 7, 0, 1, 2)

        self.split_current_file_label = QLabel("")
        lr.addWidget(self.split_current_file_label, 7, 2, 1, 2)

        # logs
        self.split_log_edit = QTextEdit()
        self.split_log_edit.setReadOnly(True)
        self.split_log_edit.setStyleSheet("background:#111;color:#eee")
        lr.addWidget(self.split_log_edit, 8, 0, 1, 4)

        lr.setRowStretch(8, 1)

        self.update_manual_split_widgets()

    # =======================================================
    # LOGGING / HELPERS
    # =======================================================
    def log(self, msg: str):
        self.log_edit.append(f"[{datetime.now():%H:%M:%S}] {msg}")
        self.log_edit.append("")

    def log_split(self, msg: str):
        self.split_log_edit.append(f"[{datetime.now():%H:%M:%S}] {msg}")
        self.split_log_edit.append("")

    def get_tz_offset(self) -> int:
        return int(self.tz_combo.currentData())

    # =======================================================
    # RANGE PARSING
    # =======================================================
    def update_manual_download_widgets(self):
        vis = self.period_combo.currentText() == "Выбрать дату вручную"
        for w in self.manual_widgets_download:
            w.setVisible(vis)

    def update_manual_split_widgets(self):
        vis = self.split_period_combo.currentText() == "Выбрать дату вручную"
        for w in self.manual_widgets_split:
            w.setVisible(vis)

    def parse_download_range(self):
        name = self.period_combo.currentText()
        days = PERIODS[name]

        if days is not None:
            return days, None

        # ручной диапазон
        try:
            tz = timezone.utc
            dt_from = datetime.strptime(
                f"{self.manual_from_edit.text()} {self.manual_from_time_edit.text()}",
                "%Y-%m-%d %H:%M",
            ).replace(tzinfo=tz)

            dt_to = datetime.strptime(
                f"{self.manual_to_edit.text()} {self.manual_to_time_edit.text()}",
                "%Y-%m-%d %H:%M",
            ).replace(tzinfo=tz)

            if dt_from >= dt_to:
                QMessageBox.critical(self, "Ошибка", "Дата начала >= дата конца")
                return None, None

            return None, (dt_from, dt_to)

        except Exception:
            QMessageBox.critical(self, "Ошибка", "Неверный формат даты")
            return None, None

    def parse_split_range(self):
        name = self.split_period_combo.currentText()
        days = PERIODS[name]
        tz = timezone(timedelta(hours=self.get_tz_offset()))

        if days is not None:
            end = datetime.now(tz)
            start = end - timedelta(days=days)
            return start.astimezone(timezone.utc), end.astimezone(timezone.utc)

        try:
            dt_from = datetime.strptime(
                f"{self.split_manual_from_edit.text()} {self.split_manual_from_time_edit.text()}",
                "%Y-%m-%d %H:%M",
            ).replace(tzinfo=tz)

            dt_to = datetime.strptime(
                f"{self.split_manual_to_edit.text()} {self.split_manual_to_time_edit.text()}",
                "%Y-%m-%d %H:%M",
            ).replace(tzinfo=tz)

            if dt_from >= dt_to:
                QMessageBox.critical(self, "Ошибка", "Дата начала >= дата конца")
                return None, None

            return dt_from.astimezone(timezone.utc), dt_to.astimezone(timezone.utc)
        except Exception:
            QMessageBox.critical(self, "Ошибка", "Неверный формат даты")
            return None, None

    # =======================================================
    # DOWNLOAD CONTROL
    # =======================================================
    def choose_save_dir(self):
        d = QFileDialog.getExistingDirectory(self, "Выбор папки")
        if d:
            self.path_edit.setText(d)

    def start_download(self):
        self.start_download_impl(is_auto=False)

    def start_download_auto(self):
        # вызывается таймером автообновления
        self.start_download_impl(is_auto=True)

    def start_download_impl(self, is_auto: bool):
        if self.download_running:
            return

        save_dir = self.path_edit.text().strip()
        if not os.path.isdir(save_dir):
            QMessageBox.critical(self, "Ошибка", "Укажите корректную папку")
            return

        period_days, custom_range = self.parse_download_range()
        if period_days is None and custom_range is None:
            return

        exchange_id = self.exchange_combo.currentText().strip().lower()
        market_type = self.market_combo.currentText().strip().lower()
        timeframe = self.tf_combo.currentText()
        tz_offset = self.get_tz_offset()

        self.log(f"Старт: {exchange_id}, {market_type}, TF={timeframe}, TZ={tz_offset}")

        self.progress_bar.setValue(0)
        self.progress_label.setText("Загрузка...")
        self.current_symbol_label.setText("")

        self.download_worker = DownloadWorker(
            controller=self.controller,
            exchange_id=exchange_id,
            market_type=market_type,
            timeframe=timeframe,
            period_days=period_days,
            custom_range=custom_range,
            save_dir=save_dir,
            tz_offset_hours=tz_offset,
        )

        self.download_worker.log_signal.connect(self.log)
        self.download_worker.progress_signal.connect(self.update_progress)
        self.download_worker.finished_signal.connect(self.download_finished)
        self.download_worker.limit_exceeded_signal.connect(self.on_limit_exceeded)

        self.download_running = True
        self.download_start_time = time.time()

        self.download_worker.start()

        if is_auto:
            self.log("Автообновление: старт одиночной сессии")

    def stop_download(self):
        if self.download_worker and self.download_worker.isRunning():
            self.download_worker.stop()
            self.log("🛑 Остановка загрузки...")

    def update_progress(self, cur, total, symbol):
        pct = (cur / total * 100) if total else 0
        self.progress_bar.setMaximum(total)
        self.progress_bar.setValue(cur)
        self.progress_label.setText(f"{cur}/{total} ({pct:.1f}%)")
        self.current_symbol_label.setText(symbol)

    def download_finished(self, success, errors, stopped, duration):
        self.download_running = False

        msg = f"Готово: Успех:{success}, Ошибки:{errors}, Остановлено:{stopped}, Время:{duration:.1f} c"
        self.log(msg)
        self.progress_label.setText(msg)

    def on_limit_exceeded(self, msg: str):
        QMessageBox.warning(self, "Лимит биржи", msg)

    # =======================================================
    # AUTO UPDATE
    # =======================================================
    def toggle_auto_update(self):
        if self.auto_update_running:
            self.stop_auto_update()
        else:
            self.start_auto_update()

    def start_auto_update(self):
        if self.auto_update_running:
            return
        self.auto_update_running = True
        self.auto_update_btn.setText("Остановить автообновление")

        interval = AUTO_UPDATE_PERIODS.get(self.auto_update_combo.currentText(), 300)
        self.schedule_next_auto_update(interval)

    def stop_auto_update(self):
        self.auto_update_running = False
        self.auto_update_btn.setText("Запустить автообновление")
        self.auto_update_timer.stop()
        self.countdown_timer.stop()
        self.countdown_label.setText("Автообновление выключено")

    def schedule_next_auto_update(self, interval: int):
        self.auto_update_timer.start(interval * 1000)
        self.countdown_seconds_left = interval
        self.countdown_label = getattr(self, "countdown_label", QLabel())
        self.countdown_label.setText(f"Следующее автообновление через {interval} c")
        self.countdown_timer.start(1000)

    def update_countdown_tick(self):
        if self.countdown_seconds_left > 0:
            self.countdown_seconds_left -= 1
            self.countdown_label.setText(
                f"Следующее автообновление через {self.countdown_seconds_left} c"
            )

    # =======================================================
    # SPLIT CONTROL
    # =======================================================
    def choose_split_source(self):
        d = QFileDialog.getExistingDirectory(self, "Выбор исходной папки")
        if d:
            self.split_source_edit.setText(d)

    def choose_split_dest(self):
        d = QFileDialog.getExistingDirectory(self, "Выбор папки назначения")
        if d:
            self.split_dest_edit.setText(d)

    def start_splitting(self):
        if self.split_running:
            return

        src = self.split_source_edit.text().strip()
        dst = self.split_dest_edit.text().strip()

        if not src or not dst or not os.path.isdir(src) or src == dst:
            QMessageBox.critical(self, "Ошибка", "Укажите корректные разные папки")
            return

        start_utc, end_utc = self.parse_split_range()
        if start_utc is None:
            return

        files = [f for f in os.listdir(src) if f.endswith(".csv")]
        total = len(files)

        self.split_progress_bar.setMaximum(total)
        self.split_progress_bar.setValue(0)
        self.split_progress_label.setText("Разделение...")

        self.split_worker = SplitWorker(
            controller=self.controller,
            src=src,
            dst=dst,
            start_dt_utc=start_utc,
            end_dt_utc=end_utc,
        )

        self.split_worker.log_signal.connect(self.log_split)
        self.split_worker.progress_signal.connect(self.update_split_progress)
        self.split_worker.finished_signal.connect(self.split_finished)

        self.split_running = True
        self.split_start_time = time.time()

        self.split_worker.start()

    def update_split_progress(self, cur, total, fname):
        pct = (cur / total * 100) if total else 0
        self.split_progress_bar.setValue(cur)
        self.split_progress_label.setText(f"{cur}/{total} ({pct:.1f}%)")
        self.split_current_file_label.setText(f"Файл: {fname}")

    def split_finished(self, saved, errors, dur):
        self.split_running = False

        self.split_progress_label.setText(
            f"Готово — Сохранено:{saved}, Ошибки:{errors}"
        )
        self.log_split(f"Разделение завершено. Сохранено:{saved}, Ошибки:{errors}")

    def stop_splitting(self):
        if self.split_worker and self.split_worker.isRunning():
            self.split_worker.stop()
            self.log_split("🛑 Остановка...")

    # =======================================================
    # TIMERS / STATUS
    # =======================================================
    def update_timers_label(self):
        parts = []
        if self.download_running and self.download_start_time:
            dt = time.time() - self.download_start_time
            parts.append(f"Загрузка: {int(dt)} c")
        else:
            parts.append("Загрузка: —")

        if self.split_running and self.split_start_time:
            dt = time.time() - self.split_start_time
            parts.append(f"Разделение: {int(dt)} c")
        else:
            parts.append("Разделение: —")

        self.timers_label.setText("   |   ".join(parts))

    def update_utc_time(self):
        now = datetime.now(timezone.utc)
        self.utc_label.setText(f"UTC: {now:%Y-%m-%d %H:%M:%S}")


# =======================================================
# ENTRY POINT
# =======================================================
def run_gui():
    setup_logging()
    app = QApplication(sys.argv)
    controller = AppController()
    w = MainWindow(controller)
    w.show()
    return app.exec()
