"""
Modular ETL Pipeline Framework (MVP)
- Replaceable modules: Extractor, Cleaner, Transformer, Loader
- Demo asset classes: Equities (yfinance) + Crypto (Coinbase public API)
- Storage: SQLite (single table with standardized schema)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, Iterable, Dict, Any, Optional, List
import datetime as dt
import pandas as pd
import numpy as np
import sqlite3
import requests

# -------------------------
# Interfaces (replaceable)
# -------------------------

class Extractor(Protocol):
    def extract(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        ...

class Cleaner(Protocol):
    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        ...

class Transformer(Protocol):
    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        ...

class Loader(Protocol):
    def load(self, df: pd.DataFrame, table: str = "prices") -> None:
        ...


# -------------------------
# Data contract (standard)
# -------------------------

STANDARD_COLS = [
    "ts",            # ISO timestamp (UTC date for daily bars)
    "asset_class",   # equity / crypto / ...
    "symbol",        # AAPL / BTC-USD / ...
    "open",
    "high",
    "low",
    "close",
    "volume",
]

def _ensure_standard_schema(df: pd.DataFrame) -> pd.DataFrame:
    missing = [c for c in STANDARD_COLS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df[STANDARD_COLS].copy()


# -------------------------
# Extractors
# -------------------------

class YFinanceEquityExtractor:
    """Equity extractor using yfinance."""
    def __init__(self):
        try:
            import yfinance as yf  # type: ignore
        except ImportError as e:
            raise ImportError(
                "Missing dependency: yfinance. Install via `pip install yfinance`."
            ) from e
        self.yf = yf

    def extract(self, symbol: str, start: str, end: str) -> pd.DataFrame:


    # Download historical market data
        data = self.yf.download(
        symbol,
        start=start,
        end=end,
        auto_adjust=False,
        progress=False,
        group_by="column")

        if data is None or data.empty:
            raise ValueError(f"No equity data returned for {symbol}")

        # ---------------------------------------------------
        # Flatten MultiIndex columns if returned by yfinance
        # Example: ('Open', 'AAPL') -> 'Open'
        # ---------------------------------------------------
        if isinstance(data.columns, pd.MultiIndex):
            data.columns = [
                col[0] if isinstance(col, tuple) else col
                for col in data.columns
            ]

        # Reset index so date becomes a column
        data = data.reset_index()

        # ---------------------------------------------------
        # Detect date column name automatically
        # yfinance may return "Date" or "Datetime"
        # ---------------------------------------------------
        if "Date" in data.columns:
            date_col = "Date"
        elif "Datetime" in data.columns:
            date_col = "Datetime"
        else:
            raise ValueError(
                f"Date column not found. Columns returned: {list(data.columns)}"
        )

        # ---------------------------------------------------
        # Ensure Volume is a 1D Series
        # Sometimes returned as a DataFrame
        # ---------------------------------------------------
        volume_col = data["Volume"]
        if isinstance(volume_col, pd.DataFrame):
            volume_col = volume_col.iloc[:, 0]

        # ---------------------------------------------------
        # Build standardized schema
        # ---------------------------------------------------
        df = pd.DataFrame({
            "ts": pd.to_datetime(data[date_col], utc=True)
                    .dt.strftime("%Y-%m-%d"),

            "asset_class": "equity",
            "symbol": symbol,

            "open": pd.to_numeric(data["Open"], errors="coerce"),
            "high": pd.to_numeric(data["High"], errors="coerce"),
            "low": pd.to_numeric(data["Low"], errors="coerce"),
            "close": pd.to_numeric(data["Close"], errors="coerce"),

            "volume": pd.to_numeric(volume_col, errors="coerce")
                        .fillna(0.0)
        })

        return _ensure_standard_schema(df)


class CoinbaseCryptoExtractor:
    """
    Crypto extractor using Coinbase public candles API.
    - product_id examples: "BTC-USD", "ETH-USD"
    - granularity: 86400 (daily)
    """
    def __init__(self, product_id: str, granularity: int = 86400, timeout: int = 20):
        self.product_id = product_id
        self.granularity = granularity
        self.timeout = timeout

    def extract(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        # symbol ignored; we keep it for interface compatibility
        start_dt = dt.datetime.fromisoformat(start)
        end_dt = dt.datetime.fromisoformat(end)

        url = f"https://api.exchange.coinbase.com/products/{self.product_id}/candles"
        params = {
            "start": start_dt.replace(tzinfo=dt.timezone.utc).isoformat(),
            "end": end_dt.replace(tzinfo=dt.timezone.utc).isoformat(),
            "granularity": self.granularity,
        }
        r = requests.get(url, params=params, timeout=self.timeout)
        r.raise_for_status()
        candles = r.json()  # list of [time, low, high, open, close, volume]
        if not candles:
            raise ValueError(f"No crypto data returned for {self.product_id}")

        df_raw = pd.DataFrame(candles, columns=["time", "low", "high", "open", "close", "volume"])
        df_raw["time"] = pd.to_datetime(df_raw["time"], unit="s", utc=True)

        # Coinbase returns newest-first; sort ascending
        df_raw = df_raw.sort_values("time")

        df = pd.DataFrame({
            "ts": df_raw["time"].dt.strftime("%Y-%m-%d"),
            "asset_class": "crypto",
            "symbol": self.product_id,
            "open": df_raw["open"].astype(float),
            "high": df_raw["high"].astype(float),
            "low": df_raw["low"].astype(float),
            "close": df_raw["close"].astype(float),
            "volume": df_raw["volume"].astype(float),
        })
        return _ensure_standard_schema(df)


# -------------------------
# Cleaner
# -------------------------

class BasicCleaner:
    """Simple, replaceable cleaning step."""
    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        # Drop duplicates on (ts, asset_class, symbol)
        df = df.drop_duplicates(subset=["ts", "asset_class", "symbol"], keep="last")

        # Ensure types
        for c in ["open", "high", "low", "close", "volume"]:
            df[c] = pd.to_numeric(df[c], errors="coerce")

        # Basic validity filters
        df = df.dropna(subset=["close"])
        df = df[df["close"] > 0]

        # Fill volume missing with 0
        df["volume"] = df["volume"].fillna(0.0)

        # Sort by time
        df = df.sort_values(["symbol", "ts"]).reset_index(drop=True)
        return _ensure_standard_schema(df)


# -------------------------
# Transformer
# -------------------------

class FeatureTransformer:
    """
    Add common time-series features.
    Keep it replaceable: swap this class for another strategy.
    """
    def __init__(self, vol_window: int = 20):
        self.vol_window = vol_window

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["close"] = df["close"].astype(float)

        # group-wise features
        df["log_return"] = (
            df.groupby(["asset_class", "symbol"])["close"]
              .apply(lambda s: np.log(s).diff())
              .reset_index(level=[0, 1], drop=True)
        )

        df["rolling_vol"] = (
            df.groupby(["asset_class", "symbol"])["log_return"]
              .apply(lambda s: s.rolling(self.vol_window).std())
              .reset_index(level=[0, 1], drop=True)
        )

        # Keep original standard columns + features
        return df


# -------------------------
# Loader
# -------------------------

class SQLiteLoader:
    def __init__(self, db_path: str = "market_data.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
            CREATE TABLE IF NOT EXISTS prices (
                ts TEXT NOT NULL,
                asset_class TEXT NOT NULL,
                symbol TEXT NOT NULL,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                volume REAL,
                log_return REAL,
                rolling_vol REAL,
                PRIMARY KEY (ts, asset_class, symbol)
            )
            """)
            conn.commit()

    def load(self, df: pd.DataFrame, table: str = "prices") -> None:
        # Upsert via INSERT OR REPLACE (simple MVP)
        cols = list(df.columns)
        placeholders = ",".join(["?"] * len(cols))
        sql = f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) VALUES ({placeholders})"

        with sqlite3.connect(self.db_path) as conn:
            conn.executemany(sql, df[cols].itertuples(index=False, name=None))
            conn.commit()


# -------------------------
# Pipeline Orchestrator
# -------------------------

@dataclass
class ETLPipeline:
    extractor: Extractor
    cleaner: Cleaner
    transformer: Transformer
    loader: Loader

    def run(self, symbol: str, start: str, end: str, table: str = "prices") -> pd.DataFrame:
        raw = self.extractor.extract(symbol=symbol, start=start, end=end)
        clean = self.cleaner.clean(raw)
        feat = self.transformer.transform(clean)
        self.loader.load(feat, table=table)
        return feat


# -------------------------
# Demo Runner
# -------------------------

def main():
    start = "2024-01-01"
    end = "2024-06-01"

    cleaner = BasicCleaner()
    transformer = FeatureTransformer(vol_window=20)
    loader = SQLiteLoader(db_path="market_data.db")

    # Equity demo
    equity_pipeline = ETLPipeline(
        extractor=YFinanceEquityExtractor(),
        cleaner=cleaner,
        transformer=transformer,
        loader=loader,
    )
    equity_df = equity_pipeline.run(symbol="AAPL", start=start, end=end)

    # Crypto demo
    crypto_pipeline = ETLPipeline(
        extractor=CoinbaseCryptoExtractor(product_id="BTC-USD", granularity=86400),
        cleaner=cleaner,
        transformer=transformer,
        loader=loader,
    )
    crypto_df = crypto_pipeline.run(symbol="BTC-USD", start=start, end=end)

    print("Equity sample:")
    print(equity_df.tail(3).to_string(index=False))
    print("\nCrypto sample:")
    print(crypto_df.tail(3).to_string(index=False))
    print("\nData written to SQLite: market_data.db (table: prices)")

if __name__ == "__main__":
    main()