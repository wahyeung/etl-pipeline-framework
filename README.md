# Modular ETL Pipeline Framework

## Overview

This project implements a **modular ETL (Extract–Transform–Load) pipeline**
for processing financial time-series market data.

Each pipeline component is independently replaceable, enabling flexible
data ingestion, transformation, and storage workflows.

---

## Architecture

The pipeline follows a modular design:

Extractor → Cleaner → Transformer → Loader

### Modules

- **Extractor**
  - Retrieves market data from external APIs

- **Cleaner**
  - Removes duplicates
  - Handles missing values
  - Standardizes schema

- **Transformer**
  - Computes financial features
  - Log returns
  - Rolling volatility

- **Loader**
  - Persists processed data into SQLite

---

## Supported Asset Classes

- Equities — Yahoo Finance API (`yfinance`)
- Cryptocurrency — Coinbase Public API

---

## Features

- OHLCV market data extraction
- Data validation and cleaning
- Feature engineering
  - Log returns
  - Rolling volatility
- Modular pipeline orchestration
- SQLite data persistence

---

## Installation

Install dependencies:

```bash
pip install pandas numpy requests yfinance


⸻

Run the Pipeline

python etl_pipeline.py

Example output:

Equity sample:
Crypto sample:
Data written to SQLite database


⸻

Output

Processed data is stored locally:

market_data.db

Table schema:

Column	Description
ts	Timestamp
asset_class	Asset category
symbol	Asset ticker
open/high/low/close	OHLC prices
volume	Trading volume
log_return	Log return
rolling_vol	Rolling volatility


⸻

Design Goals
	•	Modular ETL architecture
	•	Replaceable components
	•	Multi-asset support
	•	Reproducible data pipeline
	•	Lightweight local deployment


