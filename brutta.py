from pathlib import Path
import yfinance as yf
import yaml
import pyarrow
import pandas as pd


with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)


raw = yf.download(tickers = cfg['data']['tickers'],
            start = cfg['data']['start_date'],
            end = cfg['data']['end_date'],
            interval= cfg['data']['interval'],
            auto_adjust=True,
            group_by="ticker",
            threads=True
            )

df_raw = (
    raw.stack(level=0, future_stack=True)
       .rename_axis(index=["Date", "Ticker"])
       .sort_index()
)[["Open", "High", "Low", "Close", "Volume"]]


output_path = Path("data/raw/prices_raw.parquet")
output_path.parent.mkdir(parents=True, exist_ok=True)

df_raw.to_parquet(output_path, engine="pyarrow", compression="snappy")
#df = (
#    raw.stack(level=0, future_stack=True)
#    .rename_axis(index=["Date", "Ticker"])
#    .sort_index()
#)[["Close", "Volume"]]
#
#print(df)


