# Modular ETL Pipeline Framework

## Overview
This project implements a modular ETL pipeline for financial time-series data.

Modules:
- Extractor
- Cleaner
- Transformer
- Loader

Each component can be replaced independently.

## Supported Asset Classes
- Equities (Yahoo Finance)
- Cryptocurrency (Coinbase API)

## Features
- OHLCV extraction
- Data cleaning
- Log return calculation
- Rolling volatility
- SQLite persistence

## Run

```bash
pip install pandas numpy requests yfinance
python etl_pipeline.py
