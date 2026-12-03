# market_source.py
"""Market data snapshot built from Yahoo Finance (yfinance).

fetch_market_data() returns the same raw columns the pipeline in data_updater.py expects.
"""
import re
import time

import numpy as np
import pandas as pd
import yfinance as yf
from yfinance import EquityQuery

EXCHANGES = ['NMS', 'NGM', 'NCM', 'NYQ', 'ASE']
SECTORS = ['Basic Materials', 'Communication Services', 'Consumer Cyclical', 'Consumer Defensive',
           'Energy', 'Financial Services', 'Healthcare', 'Industrials', 'Real Estate',
           'Technology', 'Utilities']

MIN_PRICE = 1
MIN_AVG_VOLUME_10D = 100000
PREFILTER_AVG_VOLUME_3M = 50000  # looser than the final filter so fresh volume spikes are not lost

PAGE_SIZE = 250
CHUNK_SIZE = 200
PAUSE_SECONDS = 2
MAX_ATTEMPTS = 3
MIN_DOWNLOAD_COVERAGE = 0.85

# Preferred shares, warrants, units and rights in Yahoo symbol notation
NON_COMMON_SUFFIX = re.compile(r'-(P[A-Z]?|WT[A-Z]?|WS|W|U|UN|R|RT|RI)$')


def _screen_page(query, offset):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return yf.screen(query, offset=offset, size=PAGE_SIZE, sortField='ticker', sortAsc=True)
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            print(f"Screener request failed (attempt {attempt}): {e}")
            time.sleep(10 * attempt)


def fetch_universe():
    """Return one row per US-listed common stock / ADR: symbol, sector, market cap."""
    rows = {}
    for sector in SECTORS:
        query = EquityQuery('and', [
            EquityQuery('eq', ['region', 'us']),
            EquityQuery('is-in', ['exchange'] + EXCHANGES),
            EquityQuery('eq', ['sector', sector]),
            EquityQuery('gt', ['intradayprice', MIN_PRICE]),
            EquityQuery('gt', ['avgdailyvol3m', PREFILTER_AVG_VOLUME_3M]),
        ])
        offset = 0
        while True:
            result = _screen_page(query, offset)
            quotes = result.get('quotes', [])
            for q in quotes:
                symbol = q.get('symbol')
                if not symbol or q.get('quoteType', 'EQUITY') != 'EQUITY':
                    continue
                if NON_COMMON_SUFFIX.search(symbol):
                    continue
                rows[symbol] = {'sector': sector, 'market_cap_basic': q.get('marketCap', np.nan)}
            offset += len(quotes)
            if not quotes or offset >= result.get('total', 0):
                break
            time.sleep(PAUSE_SECONDS / 2)
    if not rows:
        raise ValueError("Yahoo screener returned an empty universe.")
    return pd.DataFrame.from_dict(rows, orient='index')


def _download_chunk(symbols):
    data = yf.download(symbols, period="2y", interval="1d", auto_adjust=False,
                       group_by='ticker', threads=True, progress=False, multi_level_index=True)
    histories = {}
    if data is None or data.empty:
        return histories
    available = set(data.columns.get_level_values(0))
    for symbol in symbols:
        if symbol not in available:
            continue
        hist = data[symbol][['Open', 'High', 'Low', 'Close', 'Volume']].dropna()
        if len(hist) >= 2:
            histories[symbol] = hist
    return histories


def download_histories(symbols):
    """Download daily bars in chunks, retrying the symbols that came back empty."""
    histories = {}
    pending = list(symbols)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        for start in range(0, len(pending), CHUNK_SIZE):
            chunk = pending[start:start + CHUNK_SIZE]
            try:
                histories.update(_download_chunk(chunk))
            except Exception as e:
                print(f"Download failed for chunk starting at {chunk[0]}: {e}")
            time.sleep(PAUSE_SECONDS)
        pending = [s for s in pending if s not in histories]
        print(f"Download pass {attempt}: {len(histories)} ok, {len(pending)} missing")
        if not pending or attempt == MAX_ATTEMPTS:
            break
        time.sleep(30 * attempt)
    return histories


def _performance(close, offset):
    """Percent change against the last close on or before (last date - offset)."""
    past = close.loc[:close.index[-1] - offset]
    if past.empty or past.iloc[-1] <= 0:
        return np.nan
    return (close.iloc[-1] / past.iloc[-1] - 1) * 100


def _atr(hist, length=14):
    """Average True Range with Wilder smoothing."""
    prev_close = hist['Close'].shift(1)
    true_range = pd.concat([hist['High'] - hist['Low'],
                            (hist['High'] - prev_close).abs(),
                            (hist['Low'] - prev_close).abs()], axis=1).max(axis=1)
    if len(true_range) < length:
        return np.nan
    seeded = true_range.iloc[length - 1:].copy()
    seeded.iloc[0] = true_range.iloc[:length].mean()
    return seeded.ewm(alpha=1 / length, adjust=False).mean().iloc[-1]


def compute_metrics(hist):
    close = hist['Close']
    last = hist.iloc[-1]
    year = hist.loc[hist.index > hist.index[-1] - pd.DateOffset(weeks=52)]
    metrics = {
        'close': last['Close'],
        'open': last['Open'],
        'high': last['High'],
        'low': last['Low'],
        'change': (close.iloc[-1] / close.iloc[-2] - 1) * 100,
        'volume': last['Volume'],
        'average_volume_10d_calc': hist['Volume'].tail(10).mean(),
        'price_52_week_high': year['High'].max(),
        'price_52_week_low': year['Low'].min(),
        'Perf.W': _performance(close, pd.DateOffset(weeks=1)),
        'Perf.1M': _performance(close, pd.DateOffset(months=1)),
        'Perf.3M': _performance(close, pd.DateOffset(months=3)),
        'Perf.Y': _performance(close, pd.DateOffset(years=1)),
        'ATR': _atr(hist),
    }
    for length in (10, 20, 50, 200):
        metrics[f'SMA{length}'] = close.tail(length).mean() if len(close) >= length else np.nan
    return metrics


def fetch_market_data():
    universe = fetch_universe()
    print(f"Universe: {len(universe)} symbols")

    histories = download_histories(universe.index.tolist())
    coverage = len(histories) / len(universe)
    if coverage < MIN_DOWNLOAD_COVERAGE:
        raise ValueError(f"Price history downloaded for only {coverage:.0%} of symbols. Possible Yahoo throttling.")

    # Drop symbols whose last bar is older than the latest session (halted or partial data)
    last_dates = pd.Series({s: h.index[-1] for s, h in histories.items()})
    session = last_dates.mode().max()
    fresh = last_dates[last_dates >= session].index
    print(f"Latest session: {session.date()}, symbols with current data: {len(fresh)}")

    rows = []
    for symbol in fresh:
        metrics = compute_metrics(histories[symbol])
        display_symbol = symbol.replace('-', '.')  # BRK-B -> BRK.B, as in the previous snapshots
        rows.append({
            'ticker': display_symbol,
            'name': display_symbol,
            'type': 'stock',
            **metrics,
            'market_cap_basic': universe.at[symbol, 'market_cap_basic'],
            'sector': universe.at[symbol, 'sector'],
            'industry': None,  # filled later from the IBD / group ranking files
        })

    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df = df[(df['close'] > MIN_PRICE) & (df['average_volume_10d_calc'] > MIN_AVG_VOLUME_10D)]
    print(f"Symbols after price/volume filter: {len(df)}")
    return df.reset_index(drop=True)
