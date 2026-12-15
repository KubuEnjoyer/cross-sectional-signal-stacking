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


def clean_market_data(tickers: pd.DataFrame, ffill_limit: int = 2, max_missing_pct: float = 0.10) -> pd.DataFrame:
    for ticker in tickers.index.get_level_values(1).tolist(): #substitute with the number of tickers in datafrtame
        total_count
        null_values
        perc_null_over_total = null_values/total_count
        if perc_null_over_total > max_missing_pct:
            drop_ticker
        else:
            tickers.ffill(ticker,limit=ffill_limit)
    return tickers


def compute_forward_returns(df: pd.DataFrame, horizon: int = 1) -> pd.DataFrame:

def load_or_fetch_market_data(data_cfg: dict, raw_path: str | Path, processed_path: str | Path, force_download: bool = False) -> pd.DataFrame:
