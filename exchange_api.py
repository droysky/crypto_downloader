# exchange_api.py

import time
import requests
import pandas as pd
from typing import Optional, Callable

# Try import PyBit
try:
    from pybit.unified_trading import HTTP as BybitHTTP
except Exception:
    BybitHTTP = None


TF_MS = {
    "1m": 60000,
    "5m": 300000,
    "15m": 900000,
    "30m": 1800000,
    "1h": 3600000,
    "4h": 14400000,
    "1d": 86400000,
}


class ExchangeAPI:
    """
    ✔ Пары НЕ кешируются
    ✔ Binance и Bybit никогда не смешиваются
    ✔ OHLCV всегда в UTC (timestamp в ms)
    """

    def __init__(
        self,
        market_type: str,
        exchange_id: str,
        api_key: str = "",
        api_secret: str = "",
        testnet: bool = False,
        log: Optional[Callable[[str], None]] = None,
    ):
        self.exchange_id = exchange_id.lower().strip()
        self.market_type = market_type.lower().strip()
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.log = log or (lambda m: None)

        self._bybit = None

    # ----------------------------------------------------------
    # Helpers
    # ----------------------------------------------------------
    def _log(self, msg: str):
        self.log(msg)

    def _bybit_client(self):
        if self._bybit is not None:
            return self._bybit

        if BybitHTTP is None:
            raise RuntimeError("pybit.unified_trading.HTTP не установлен")

        if self.testnet:
            endpoint = "https://api-testnet.bybit.com"
        else:
            endpoint = "https://api.bybit.com"

        self._bybit = BybitHTTP(
            testnet=self.testnet,
            api_key=self.api_key or "",
            api_secret=self.api_secret or "",
            endpoint=endpoint,
        )
        return self._bybit

    # ----------------------------------------------------------
    # Public API
    # ----------------------------------------------------------
    def get_pairs(self):
        if self.exchange_id == "binance":
            if self.market_type == "spot":
                return self._binance_spot_pairs()
            else:
                return self._binance_futures_pairs()

        elif self.exchange_id == "bybit":
            if self.market_type == "spot":
                return self._bybit_spot_pairs()
            else:
                return self._bybit_futures_pairs()

        return []

    # ----------------------------------------------------------
    # Binance PAIRS (REAL)
    # ----------------------------------------------------------
    def _binance_spot_pairs(self):
        data = requests.get("https://api.binance.com/api/v3/exchangeInfo").json()
        out = []
        for s in data["symbols"]:
            if s["status"] == "TRADING" and s["quoteAsset"] == "USDT":
                out.append(f"{s['baseAsset']}/USDT")
        return out

    def _binance_futures_pairs(self):
        """USDT-M Futures only"""
        data = requests.get("https://fapi.binance.com/fapi/v1/exchangeInfo").json()

        out = []
        for s in data["symbols"]:
            if s["status"] == "TRADING" and s["marginAsset"] == "USDT":
                out.append(s["symbol"])
        return out

    # ----------------------------------------------------------
    # Bybit PAIRS
    # ----------------------------------------------------------
    def _bybit_spot_pairs(self):
        client = self._bybit_client()
        res = client.get_instruments_info(category="spot")
        out = []
        for item in res["result"]["list"]:
            if item.get("quoteCoin") == "USDT":
                out.append(item["symbol"])
        return out

    def _bybit_futures_pairs(self):
        client = self._bybit_client()
        res = client.get_instruments_info(category="linear")
        out = []
        for item in res["result"]["list"]:
            if item.get("quoteCoin") == "USDT":
                out.append(item["symbol"])
        return out

    # ----------------------------------------------------------
    # OHLCV
    # ----------------------------------------------------------
    def _fetch_binance_rest(
        self,
        symbol,
        timeframe,
        since_ms,
        until_ms,
        stop_flag=None,
        log=None,
        futures: bool = False,
        limit_exceeded_callback: Optional[Callable[[str], None]] = None,
    ):
        """
        Скачивание с Binance REST (спот или фьючи).
        """
        base = (
            "https://fapi.binance.com/fapi/v1/klines"
            if futures
            else "https://api.binance.com/api/v3/klines"
        )

        tf_ms = TF_MS[timeframe]
        symbol_id = symbol.replace("/", "")

        out = []
        cur = since_ms

        while cur < until_ms:
            if callable(stop_flag) and stop_flag():
                break

            end = min(until_ms, cur + tf_ms * 999)

            params = {
                "symbol": symbol_id,
                "interval": timeframe,
                "startTime": cur,
                "endTime": end,
                "limit": 1000,
            }

            try:
                r = requests.get(base, params=params, timeout=10)
                if r.status_code == 429 and limit_exceeded_callback:
                    limit_exceeded_callback("⚠ Binance вернул 429 (rate limit).")
                r.raise_for_status()
                data = r.json()
            except Exception as e:
                if log:
                    log(f"❌ Ошибка запроса Binance для {symbol}: {e}")
                break

            if not data:
                break

            for row in data:
                ts = int(row[0])
                o, h, lr, c, v = map(float, row[1:6])
                out.append((ts, o, h, lr, c, v))

            cur = data[-1][0] + tf_ms
            time.sleep(0.1)

        if not out:
            return pd.DataFrame(
                columns=["timestamp", "open", "high", "low", "close", "volume"]
            )

        df = pd.DataFrame(
            out, columns=["timestamp", "open", "high", "low", "close", "volume"]
        )
        return df

    def _fetch_bybit(
        self,
        symbol,
        timeframe,
        since_ms,
        until_ms,
        stop_flag=None,
        log=None,
        category: str = "linear",
        limit_exceeded_callback: Optional[Callable[[str], None]] = None,
    ):
        """
        Скачивание OHLCV с Bybit REST.
        """
        client = self._bybit_client()
        tf_ms = TF_MS[timeframe]

        out = []
        cur = since_ms

        while cur < until_ms:
            if callable(stop_flag) and stop_flag():
                break

            end = min(until_ms, cur + tf_ms * 999)

            params = {
                "category": category,
                "symbol": symbol,
                "interval": timeframe,
                "start": cur,
                "end": end,
                "limit": 1000,
            }

            try:
                res = client.get_kline(**params)
                data = res["result"]["list"]
            except Exception as e:
                if log:
                    log(f"❌ Ошибка запроса Bybit для {symbol}: {e}")
                break

            if not data:
                break

            # Bybit отдаёт в обратном порядке
            data = list(reversed(data))

            for row in data:
                ts = int(row[0])
                o, h, lr, c, v = map(float, row[1:6])
                out.append((ts, o, h, lr, c, v))

            cur = int(data[-1][0]) + tf_ms
            time.sleep(0.1)

        if not out:
            return pd.DataFrame(
                columns=["timestamp", "open", "high", "low", "close", "volume"]
            )

        df = pd.DataFrame(
            out, columns=["timestamp", "open", "high", "low", "close", "volume"]
        )
        return df

    # ----------------------------------------------------------
    # Unified fetch
    # ----------------------------------------------------------
    def fetch_ohlcv(
        self,
        symbol,
        timeframe,
        since_ms,
        until_ms,
        stop_flag=None,
        log=None,
        limit_exceeded_callback=None,
    ):
        if self.exchange_id == "binance":
            return self._fetch_binance_rest(
                symbol,
                timeframe,
                since_ms,
                until_ms,
                stop_flag,
                log,
                futures=(self.market_type == "futures"),
                limit_exceeded_callback=limit_exceeded_callback,
            )

        if self.exchange_id == "bybit":
            cat = "spot" if self.market_type == "spot" else "linear"
            return self._fetch_bybit(
                symbol,
                timeframe,
                since_ms,
                until_ms,
                stop_flag,
                log,
                category=cat,
                limit_exceeded_callback=limit_exceeded_callback,
            )

        raise ValueError("Unknown exchange")
