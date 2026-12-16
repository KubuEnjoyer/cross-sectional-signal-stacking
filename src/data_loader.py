from pathlib import Path
import yfinance as yf
import yaml
import pandas as pd
from datetime import datetime


def download_raw_ohlcv(tickers: list[str], start_date: str, end_date: str, interval: str = "1d") -> pd.DataFrame:
    if end_date.lower() == 'today':
        resolved_end = datetime.today().strftime('%Y-%m-%d')
    else:
        resolved_end = end_date

    raw = yf.download(
        tickers = tickers,
        start=start_date,
        end=resolved_end,
        interval=interval,
        auto_adjust=True,
        group_by="ticker",
        threads=True
    )
    df_raw = (
        raw.stack(level=0, future_stack=True)
       .rename_axis(index=["Date", "Ticker"])
       .sort_index()
    )[["Open", "High", "Low", "Close", "Volume"]]

    return df_raw


def clean_market_data(df_raw: pd.DataFrame, ffill_limit: int = 2, max_missing_pct: float = 0.10) -> pd.DataFrame:
    df = df_raw.copy()

    # 1. Calcola la % di NaN sul prezzo di chiusura per ciascun ticker (vettorizzato)
    missing_pct = df["Close"].groupby(level="Ticker").apply(lambda s: s.isna().mean())
    valid_tickers = missing_pct[missing_pct <= max_missing_pct].index.tolist()

    # 2. Filtra solo i ticker validi mantenendo il MultiIndex (Date, Ticker) ordinato
    df = df.loc[(slice(None), valid_tickers), :].sort_index()

    # 3. Forward-fill limitato rigorosamente per singolo titolo (zero look-ahead bias)
    cols_to_fill = ["Open", "High", "Low", "Close", "Volume"]
    df[cols_to_fill] = df.groupby(level="Ticker")[cols_to_fill].ffill(limit=ffill_limit)

    return df


idx = pd.MultiIndex.from_product(
    [pd.date_range("2024-01-01", periods=4), ["AAPL", "BAD"]],
    names=["Date", "Ticker"]
)
test_df = pd.DataFrame({
    "Open":   [100.0, 50.0, None, None, None, None, 103.0, None],
    "High":   [101.0, 51.0, None, None, None, None, 104.0, None],
    "Low":    [99.0,  49.0, None, None, None, None, 102.0, None],
    "Close":  [100.0, 50.0, None, None, None, None, 103.0, None],
    "Volume": [1000,  500,  None, None, None, None, 1200,  None],
}, index=idx)

print(test_df)
print(clean_market_data(test_df, ffill_limit=2, max_missing_pct=0.50))

#def compute_forward_returns(df: pd.DataFrame, horizon: int = 1) -> pd.DataFrame:
#
#def load_or_fetch_market_data(data_cfg: dict, raw_path: str | Path, processed_path: str | Path, force_download: bool = False) -> pd.DataFrame:
