from datetime import datetime, timedelta, timezone
import gc
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
import warnings

import numpy as np
import pandas as pd
import requests
import yfinance as yf

warnings.filterwarnings("ignore")

DB_PATH = Path(__file__).resolve().parent / "cache.db"
_CALC_SEM = threading.Semaphore(2)
META_SCHEMA_VERSION = 4

BENCHMARKS = {
    "SPY": {"ticker": "SPY", "label": "S&P 500", "short": "S&P 500", "pe": 25.0},
    "VT": {"ticker": "VT", "label": "Мир (VT)", "short": "Мир (VT)", "pe": 21.0},
    "QQQ": {"ticker": "QQQ", "label": "Nasdaq 100", "short": "Nasdaq", "pe": 32.0},
}

VIRTUAL_CASH = {
    "CASH_USD": {
        "name": "Кэш USD (0% годовых)",
        "short_name": "Кэш 0%",
        "annual_rate": 0.0,
        "div_yield": 0.0,
        "role": "Кэш (0%)",
        "profile": "Наличные / свободный остаток USD (0% годовых)",
        "currency": "Кэш USD (0%)",
    },
    "CASH_MMF": {
        "name": "Денежный рынок USD (~4% годовых)",
        "short_name": "Денежный рынок 4%",
        "annual_rate": 0.04,
        "div_yield": 4.0,
        "role": "Денежный рынок (~4%)",
        "profile": "Фонд денежного рынка / T-Bills USD (~4% годовых)",
        "currency": "Денежный рынок USD (~4%)",
    },
}

SECTOR_PROXIES = {
    "Technology": "XLK",
    "Communication Services": "XLK",
    "Financial Services": "XLF",
    "Healthcare": "XLV",
    "Energy": "XLE",
    "Consumer Cyclical": "XLY",
    "Consumer Defensive": "XLP",
    "Industrials": "XLI",
    "Utilities": "XLU",
    "Basic Materials": "XLB",
    "Real Estate": "XLF",
}

SECTOR_RU = {
    "Technology": "Технологии",
    "Communication Services": "Коммуникации и медиа",
    "Financial Services": "Финансы",
    "Healthcare": "Здравоохранение",
    "Energy": "Энергетика",
    "Consumer Cyclical": "Потреб. товары (цикл.)",
    "Consumer Defensive": "Потреб. товары (защит.)",
    "Industrials": "Промышленность",
    "Utilities": "Коммунальный сектор",
    "Basic Materials": "Сырьё и материалы",
    "Real Estate": "Недвижимость",
    "Bonds": "Облигации",
    "Gold / Commodities": "Драгметаллы и сырьё",
    "Crypto": "Криптоактивы",
    "Cash": "Кэш и денежный рынок",
    "Other": "Прочее",
}

GEO_RU = {
    "US": "США",
    "Developed": "Развитые рынки (Европа / Азия)",
    "EM": "Развивающиеся рынки",
    "KZ": "Казахстан",
    "Defensive": "Защитные / Сырьё / Крипто",
    "Cash": "Кэш / Ликвидность",
}

# Реальная сквозная структура популярных ETF (сумма долей = 1.0)
SP500_SECTORS = {
    "Technology": 0.32,
    "Financial Services": 0.13,
    "Healthcare": 0.12,
    "Consumer Cyclical": 0.10,
    "Communication Services": 0.09,
    "Industrials": 0.08,
    "Consumer Defensive": 0.06,
    "Energy": 0.04,
    "Utilities": 0.02,
    "Real Estate": 0.02,
    "Basic Materials": 0.02,
}

WORLD_SECTORS = {
    "Technology": 0.25,
    "Financial Services": 0.16,
    "Industrials": 0.11,
    "Healthcare": 0.11,
    "Consumer Cyclical": 0.10,
    "Communication Services": 0.08,
    "Consumer Defensive": 0.06,
    "Energy": 0.04,
    "Basic Materials": 0.04,
    "Utilities": 0.03,
    "Real Estate": 0.02,
}

QQQ_SECTORS = {
    "Technology": 0.51,
    "Communication Services": 0.16,
    "Consumer Cyclical": 0.13,
    "Consumer Defensive": 0.06,
    "Healthcare": 0.06,
    "Industrials": 0.05,
    "Utilities": 0.01,
    "Energy": 0.01,
    "Financial Services": 0.01,
}

SCHD_SECTORS = {
    "Financial Services": 0.18,
    "Healthcare": 0.16,
    "Consumer Defensive": 0.14,
    "Industrials": 0.13,
    "Energy": 0.12,
    "Technology": 0.10,
    "Consumer Cyclical": 0.10,
    "Communication Services": 0.05,
    "Basic Materials": 0.02,
}

# Сквозная матрица стилей (3x3: large/mid/small x value/blend/growth) для популярных ETF
ETF_STYLE_MAP = {
    "SP500": {"large_value": 0.25, "large_blend": 0.38, "large_growth": 0.32, "mid_blend": 0.05},
    "VTI": {"large_value": 0.22, "large_blend": 0.33, "large_growth": 0.27, "mid_value": 0.05, "mid_blend": 0.05, "mid_growth": 0.04, "small_blend": 0.04},
    "WORLD": {"large_value": 0.24, "large_blend": 0.33, "large_growth": 0.23, "mid_value": 0.06, "mid_blend": 0.06, "mid_growth": 0.04, "small_blend": 0.04},
    "INTL": {"large_value": 0.30, "large_blend": 0.32, "large_growth": 0.18, "mid_value": 0.08, "mid_blend": 0.07, "mid_growth": 0.05},
    "QQQ": {"large_blend": 0.25, "large_growth": 0.72, "mid_growth": 0.03},
    "SEMI": {"large_blend": 0.15, "large_growth": 0.78, "mid_growth": 0.07},
    "SCHD": {"large_value": 0.65, "large_blend": 0.25, "mid_value": 0.10},
}

# Топ-холдинги популярных ETF (для выявления скрытых пересечений)
SP500_HOLDINGS = {
    "NVDA": 0.068, "AAPL": 0.068, "MSFT": 0.062, "AMZN": 0.039, "META": 0.026,
    "GOOGL": 0.038, "AVGO": 0.021, "TSLA": 0.018, "BRK-B": 0.017, "JPM": 0.014,
}

WORLD_HOLDINGS = {
    "NVDA": 0.043, "AAPL": 0.043, "MSFT": 0.039, "AMZN": 0.025, "GOOGL": 0.024,
    "META": 0.017, "AVGO": 0.013, "TSLA": 0.012, "TSM": 0.010, "BRK-B": 0.010,
}

QQQ_HOLDINGS = {
    "AAPL": 0.088, "NVDA": 0.085, "MSFT": 0.080, "AMZN": 0.056, "AVGO": 0.048,
    "META": 0.045, "GOOGL": 0.052, "TSLA": 0.034, "COST": 0.026, "NFLX": 0.024,
}

SCHD_HOLDINGS = {
    "ABBV": 0.044, "CVX": 0.042, "KO": 0.042, "PEP": 0.041, "CSCO": 0.041,
    "HD": 0.040, "BLK": 0.040, "TXN": 0.039, "AMGN": 0.039, "VZ": 0.038,
}

SMH_HOLDINGS = {
    "NVDA": 0.20, "TSM": 0.12, "AVGO": 0.085, "AMD": 0.055, "QCOM": 0.050,
    "TXN": 0.048, "AMAT": 0.047, "ASML": 0.046, "MU": 0.045, "INTC": 0.040,
}

KNOWN_ETFS = {
    "VOO": {
        "name": "Vanguard S&P 500 ETF", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "SP500",
        "ter": 0.03, "pe": 25.0, "div_yield": 1.25, "geo": {"US": 1.0}, "currency": "USD",
    },
    "SPY": {
        "name": "SPDR S&P 500 ETF", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "SP500",
        "ter": 0.09, "pe": 25.0, "div_yield": 1.22, "geo": {"US": 1.0}, "currency": "USD",
    },
    "IVV": {
        "name": "iShares Core S&P 500", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "SP500",
        "ter": 0.03, "pe": 25.0, "div_yield": 1.25, "geo": {"US": 1.0}, "currency": "USD",
    },
    "CSPX.L": {
        "name": "S&P 500 UCITS ETF", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "SP500",
        "ter": 0.07, "pe": 25.0, "div_yield": 0.0, "geo": {"US": 1.0}, "currency": "USD",
    },
    "VUAA.L": {
        "name": "Vanguard S&P 500 UCITS", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "SP500",
        "ter": 0.07, "pe": 25.0, "div_yield": 0.0, "geo": {"US": 1.0}, "currency": "USD",
    },
    "VTI": {
        "name": "Total US Market ETF", "broad": True, "proxy": "SPY",
        "sectors": SP500_SECTORS, "holdings": SP500_HOLDINGS, "style": "VTI",
        "ter": 0.03, "pe": 24.5, "div_yield": 1.30, "geo": {"US": 1.0}, "currency": "USD",
    },
    "VWRA.L": {
        "name": "FTSE All-World UCITS", "broad": True, "proxy": "SPY",
        "sectors": WORLD_SECTORS, "holdings": WORLD_HOLDINGS, "style": "WORLD",
        "ter": 0.22, "pe": 21.0, "div_yield": 0.0, "geo": {"US": 0.63, "Developed": 0.27, "EM": 0.10}, "currency": "Мультивалюта (листинг USD)",
    },
    "VT": {
        "name": "Total World Stock ETF", "broad": True, "proxy": "SPY",
        "sectors": WORLD_SECTORS, "holdings": WORLD_HOLDINGS, "style": "WORLD",
        "ter": 0.07, "pe": 21.0, "div_yield": 1.85, "geo": {"US": 0.63, "Developed": 0.27, "EM": 0.10}, "currency": "Мультивалюта (листинг USD)",
    },
    "VXUS": {
        "name": "Total International Stock ETF", "broad": True, "proxy": "SPY",
        "sectors": WORLD_SECTORS, "holdings": {}, "style": "INTL",
        "ter": 0.07, "pe": 15.5, "div_yield": 3.05, "geo": {"Developed": 0.73, "EM": 0.27}, "currency": "Мультивалюта (листинг USD)",
    },
    "VEA": {
        "name": "FTSE Developed Markets ETF", "broad": True, "proxy": "SPY",
        "sectors": WORLD_SECTORS, "holdings": {}, "style": "INTL",
        "ter": 0.06, "pe": 16.0, "div_yield": 3.10, "geo": {"Developed": 1.0}, "currency": "Мультивалюта (листинг USD)",
    },
    "VWO": {
        "name": "FTSE Emerging Markets ETF", "broad": True, "proxy": "SPY",
        "sectors": WORLD_SECTORS, "holdings": {}, "style": "INTL",
        "ter": 0.08, "pe": 14.0, "div_yield": 3.20, "geo": {"EM": 1.0}, "currency": "Мультивалюта (листинг USD)",
    },
    "QQQ": {
        "name": "Nasdaq 100 ETF", "broad": False, "proxy": "QQQ",
        "sectors": QQQ_SECTORS, "holdings": QQQ_HOLDINGS, "style": "QQQ",
        "ter": 0.20, "pe": 32.0, "div_yield": 0.58, "geo": {"US": 1.0}, "currency": "USD",
    },
    "QQQM": {
        "name": "Nasdaq 100 ETF", "broad": False, "proxy": "QQQ",
        "sectors": QQQ_SECTORS, "holdings": QQQ_HOLDINGS, "style": "QQQ",
        "ter": 0.15, "pe": 32.0, "div_yield": 0.60, "geo": {"US": 1.0}, "currency": "USD",
    },
    "SMH": {
        "name": "Semiconductor ETF", "broad": False, "proxy": "XLK",
        "sectors": {"Technology": 1.0}, "holdings": SMH_HOLDINGS, "style": "SEMI",
        "ter": 0.35, "pe": 34.0, "div_yield": 0.45, "geo": {"US": 0.80, "Developed": 0.08, "EM": 0.12}, "currency": "USD",
    },
    "SOXX": {
        "name": "Semiconductor ETF", "broad": False, "proxy": "XLK",
        "sectors": {"Technology": 1.0}, "holdings": SMH_HOLDINGS, "style": "SEMI",
        "ter": 0.35, "pe": 33.0, "div_yield": 0.65, "geo": {"US": 0.82, "Developed": 0.08, "EM": 0.10}, "currency": "USD",
    },
    "SCHD": {
        "name": "US Dividend Equity ETF", "broad": True, "proxy": "XLP",
        "sectors": SCHD_SECTORS, "holdings": SCHD_HOLDINGS, "style": "SCHD",
        "ter": 0.06, "pe": 16.5, "div_yield": 3.55, "geo": {"US": 1.0}, "currency": "USD",
    },
    "TLT": {
        "name": "US Treasury 20+ Yr ETF", "broad": False, "proxy": "VUSTX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.15, "pe": None, "div_yield": 4.20, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "IEF": {
        "name": "US Treasury 7–10 Yr ETF", "broad": False, "proxy": "VFITX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.15, "pe": None, "div_yield": 3.85, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "SHY": {
        "name": "US Treasury 1–3 Yr ETF", "broad": False, "proxy": "VFISX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.15, "pe": None, "div_yield": 4.10, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "SGOV": {
        "name": "US Treasury 0–3 Mo ETF", "broad": False, "proxy": "VFISX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.09, "pe": None, "div_yield": 4.40, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "BND": {
        "name": "Vanguard Total Bond Market", "broad": False, "proxy": "VFITX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.03, "pe": None, "div_yield": 4.10, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "AGG": {
        "name": "iShares Core US Aggregate Bond", "broad": False, "proxy": "VFITX",
        "sectors": {"Bonds": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.03, "pe": None, "div_yield": 4.05, "geo": {"US": 1.0}, "currency": "Облигации (USD)",
    },
    "GLD": {
        "name": "SPDR Gold Shares", "broad": False, "proxy": "GC=F",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.40, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Золото (USD)",
    },
    "IAU": {
        "name": "iShares Gold Trust", "broad": False, "proxy": "GC=F",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.25, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Золото (USD)",
    },
    "SGOL": {
        "name": "abrdn Physical Gold Shares", "broad": False, "proxy": "GC=F",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.17, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Золото (USD)",
    },
    "SLV": {
        "name": "iShares Silver Trust", "broad": False, "proxy": "GC=F",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.50, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Серебро (USD)",
    },
    "PPLT": {
        "name": "abrdn Physical Platinum Shares", "broad": False, "proxy": "GC=F",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.60, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Платина (USD)",
    },
    "USO": {
        "name": "United States Oil Fund", "broad": False, "proxy": "XLE",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.60, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Сырьё (USD)",
    },
    "DBC": {
        "name": "Invesco DB Commodity Tracking", "broad": False, "proxy": "XLE",
        "sectors": {"Gold / Commodities": 1.0}, "holdings": {}, "defensive": True,
        "ter": 0.85, "pe": None, "div_yield": 2.50, "geo": {"Defensive": 1.0}, "currency": "Сырьё (USD)",
    },
    "IBIT": {
        "name": "iShares Bitcoin Trust", "broad": False, "proxy": "QQQ",
        "sectors": {"Crypto": 1.0}, "holdings": {},
        "ter": 0.25, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Крипто (USD)",
    },
    "ETHA": {
        "name": "iShares Ethereum Trust", "broad": False, "proxy": "QQQ",
        "sectors": {"Crypto": 1.0}, "holdings": {},
        "ter": 0.25, "pe": None, "div_yield": 0.0, "geo": {"Defensive": 1.0}, "currency": "Крипто (USD)",
    },
}

KNOWN_STOCKS = {
    "AAPL": ("Apple Inc.", "Technology", 3400.0, 35.0, 0.45, "US"),
    "MSFT": ("Microsoft Corp.", "Technology", 3100.0, 33.0, 0.75, "US"),
    "NVDA": ("NVIDIA Corp.", "Technology", 3300.0, 46.0, 0.03, "US"),
    "AVGO": ("Broadcom Inc.", "Technology", 950.0, 38.0, 1.15, "US"),
    "TSM": ("TSMC (ADR)", "Technology", 950.0, 26.0, 1.35, "EM"),
    "ORCL": ("Oracle Corp.", "Technology", 450.0, 34.0, 0.95, "US"),
    "ASML": ("ASML Holding", "Technology", 320.0, 32.0, 0.90, "Developed"),
    "CRM": ("Salesforce Inc.", "Technology", 290.0, 32.0, 0.50, "US"),
    "AMD": ("Advanced Micro Devices", "Technology", 220.0, 36.0, 0.0, "US"),
    "CSCO": ("Cisco Systems", "Technology", 230.0, 18.0, 2.75, "US"),
    "ADBE": ("Adobe Inc.", "Technology", 210.0, 28.0, 0.0, "US"),
    "IBM": ("IBM Corp.", "Technology", 210.0, 23.0, 2.95, "US"),
    "QCOM": ("Qualcomm Inc.", "Technology", 180.0, 17.5, 2.05, "US"),
    "TXN": ("Texas Instruments", "Technology", 180.0, 31.0, 2.75, "US"),
    "INTU": ("Intuit Inc.", "Technology", 175.0, 36.0, 0.65, "US"),
    "PLTR": ("Palantir Technologies", "Technology", 160.0, 110.0, 0.0, "US"),
    "ARM": ("Arm Holdings", "Technology", 150.0, 85.0, 0.0, "Developed"),
    "AMAT": ("Applied Materials", "Technology", 145.0, 21.0, 0.90, "US"),
    "MU": ("Micron Technology", "Technology", 115.0, 16.0, 0.45, "US"),
    "INTC": ("Intel Corp.", "Technology", 100.0, None, 0.0, "US"),
    "MRVL": ("Marvell Technology", "Technology", 85.0, 40.0, 0.25, "US"),
    "PANW": ("Palo Alto Networks", "Technology", 125.0, 52.0, 0.0, "US"),
    "CRWD": ("CrowdStrike Holdings", "Technology", 90.0, 75.0, 0.0, "US"),
    "UBER": ("Uber Technologies", "Technology", 155.0, 30.0, 0.0, "US"),
    "SHOP": ("Shopify Inc.", "Technology", 130.0, 70.0, 0.0, "Developed"),
    "LITE": ("Lumentum Holdings", "Technology", 7.0, 35.0, 0.0, "US"),
    "FORM": ("FormFactor Inc.", "Technology", 3.5, 32.0, 0.0, "US"),
    "SIMO": ("Silicon Motion", "Technology", 2.0, 18.0, 3.20, "EM"),
    "AAOI": ("Applied Optoelectronics", "Technology", 1.5, None, 0.0, "US"),
    "GOOGL": ("Alphabet Inc. (Class A)", "Communication Services", 2200.0, 23.0, 0.45, "US"),
    "GOOG": ("Alphabet Inc. (Class C)", "Communication Services", 2200.0, 23.0, 0.45, "US"),
    "META": ("Meta Platforms", "Communication Services", 1500.0, 26.5, 0.35, "US"),
    "NFLX": ("Netflix Inc.", "Communication Services", 380.0, 42.0, 0.0, "US"),
    "DIS": ("Walt Disney Co.", "Communication Services", 200.0, 22.0, 0.90, "US"),
    "TMUS": ("T-Mobile US", "Communication Services", 260.0, 24.0, 1.55, "US"),
    "VZ": ("Verizon Communications", "Communication Services", 175.0, 10.5, 6.40, "US"),
    "T": ("AT&T Inc.", "Communication Services", 160.0, 11.5, 4.90, "US"),
    "AMZN": ("Amazon.com Inc.", "Consumer Cyclical", 2200.0, 38.0, 0.0, "US"),
    "TSLA": ("Tesla Inc.", "Consumer Cyclical", 1050.0, 85.0, 0.0, "US"),
    "HD": ("Home Depot Inc.", "Consumer Cyclical", 390.0, 26.0, 2.25, "US"),
    "MCD": ("McDonald's Corp.", "Consumer Cyclical", 215.0, 25.0, 2.35, "US"),
    "NKE": ("Nike Inc.", "Consumer Cyclical", 115.0, 24.0, 2.05, "US"),
    "SBUX": ("Starbucks Corp.", "Consumer Cyclical", 110.0, 28.0, 2.45, "US"),
    "BABA": ("Alibaba Group (ADR)", "Consumer Cyclical", 220.0, 13.0, 1.10, "EM"),
    "BKNG": ("Booking Holdings", "Consumer Cyclical", 165.0, 27.0, 0.70, "US"),
    "WMT": ("Walmart Inc.", "Consumer Defensive", 700.0, 34.0, 0.95, "US"),
    "COST": ("Costco Wholesale", "Consumer Defensive", 420.0, 52.0, 0.50, "US"),
    "PG": ("Procter & Gamble", "Consumer Defensive", 395.0, 26.0, 2.40, "US"),
    "KO": ("Coca-Cola Co.", "Consumer Defensive", 275.0, 24.5, 3.05, "US"),
    "PEP": ("PepsiCo Inc.", "Consumer Defensive", 220.0, 21.0, 3.45, "US"),
    "PM": ("Philip Morris Intl.", "Consumer Defensive", 195.0, 20.0, 4.20, "US"),
    "MO": ("Altria Group", "Consumer Defensive", 95.0, 10.5, 7.60, "US"),
    "BRK-B": ("Berkshire Hathaway", "Financial Services", 1000.0, 22.0, 0.0, "US"),
    "JPM": ("JPMorgan Chase", "Financial Services", 680.0, 13.5, 2.15, "US"),
    "V": ("Visa Inc.", "Financial Services", 610.0, 30.0, 0.75, "US"),
    "MA": ("Mastercard Inc.", "Financial Services", 480.0, 35.0, 0.55, "US"),
    "BAC": ("Bank of America", "Financial Services", 340.0, 13.5, 2.35, "US"),
    "WFC": ("Wells Fargo & Co.", "Financial Services", 230.0, 13.5, 2.25, "US"),
    "GS": ("Goldman Sachs", "Financial Services", 180.0, 15.5, 2.10, "US"),
    "MS": ("Morgan Stanley", "Financial Services", 200.0, 16.5, 2.95, "US"),
    "BLK": ("BlackRock Inc.", "Financial Services", 155.0, 23.0, 2.05, "US"),
    "PYPL": ("PayPal Holdings", "Financial Services", 85.0, 18.0, 0.0, "US"),
    "COIN": ("Coinbase Global", "Financial Services", 65.0, 35.0, 0.0, "US"),
    "LLY": ("Eli Lilly and Co.", "Healthcare", 750.0, 58.0, 0.65, "US"),
    "UNH": ("UnitedHealth Group", "Healthcare", 540.0, 21.0, 1.50, "US"),
    "JNJ": ("Johnson & Johnson", "Healthcare", 380.0, 16.0, 3.15, "US"),
    "ABBV": ("AbbVie Inc.", "Healthcare", 320.0, 17.5, 3.55, "US"),
    "MRK": ("Merck & Co.", "Healthcare", 260.0, 13.5, 3.15, "US"),
    "TMO": ("Thermo Fisher Scientific", "Healthcare", 210.0, 26.0, 0.30, "US"),
    "PFE": ("Pfizer Inc.", "Healthcare", 150.0, 11.0, 6.20, "US"),
    "NVO": ("Novo Nordisk (ADR)", "Healthcare", 430.0, 28.0, 1.40, "Developed"),
    "XOM": ("Exxon Mobil Corp.", "Energy", 510.0, 14.5, 3.35, "US"),
    "CVX": ("Chevron Corp.", "Energy", 285.0, 15.0, 4.25, "US"),
    "COP": ("ConocoPhillips", "Energy", 130.0, 13.5, 2.90, "US"),
    "GE": ("GE Aerospace", "Industrials", 195.0, 34.0, 0.65, "US"),
    "CAT": ("Caterpillar Inc.", "Industrials", 185.0, 17.5, 1.55, "US"),
    "RTX": ("RTX Corp.", "Industrials", 160.0, 22.0, 2.10, "US"),
    "LMT": ("Lockheed Martin", "Industrials", 125.0, 19.0, 2.60, "US"),
    "BA": ("Boeing Co.", "Industrials", 115.0, None, 0.0, "US"),
    "LIN": ("Linde plc", "Basic Materials", 215.0, 30.0, 1.25, "Developed"),
    "NEE": ("NextEra Energy", "Utilities", 155.0, 22.0, 2.85, "US"),
    "O": ("Realty Income Corp.", "Real Estate", 50.0, 14.0, 5.50, "US"),
    "KSPI": ("Kaspi.kz JSC (ADR)", "Financial Services", 20.0, 9.5, 6.80, "KZ"),
    "HSBK.IL": ("Halyk Bank (GDR)", "Financial Services", 5.5, 3.6, 12.50, "KZ"),
    "KAP.IL": ("Kazatomprom (GDR)", "Energy", 10.5, 9.0, 5.20, "KZ"),
    "AIRA.IL": ("Air Astana (GDR)", "Industrials", 0.7, 9.5, 1.80, "KZ"),
}

CRISES = [
    {"id": "dotcom", "name": "Пузырь доткомов (2000–2002)", "start": "2000-03-01", "end": "2002-10-15"},
    {"id": "gfc", "name": "Мировой фин. кризис (2008–2009)", "start": "2007-10-01", "end": "2009-03-15"},
    {"id": "covid", "name": "Обвал COVID-19 (2020)", "start": "2020-02-15", "end": "2020-04-01"},
    {"id": "rates2022", "name": "Цикл ставок ФРС (2022)", "start": "2022-01-01", "end": "2022-10-20"},
]


def _get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_cache_db() -> None:
    with _get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS price_cache (
                ticker TEXT PRIMARY KEY,
                updated_at TEXT NOT NULL,
                data_json TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta_cache (
                ticker TEXT PRIMARY KEY,
                updated_at TEXT NOT NULL,
                meta_json TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ai_cache (
                cache_key TEXT PRIMARY KEY,
                updated_ts REAL NOT NULL,
                payload TEXT NOT NULL
            )
            """
        )


def _today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


init_cache_db()


def _map_country_to_geo(country: str | None, ticker: str) -> str:
    c = (country or "").strip().lower()
    if ticker.endswith(".IL") and any(k in ticker for k in ("HSBK", "KAP", "AIRA")):
        return "KZ"
    if "kazakh" in c:
        return "KZ"
    if not c or "united states" in c or c in ("us", "usa"):
        return "US"
    if any(k in c for k in ("china", "taiwan", "india", "brazil", "mexico", "korea", "turkey", "south africa")):
        return "EM"
    return "Developed"


def _classify_unknown_etf(name: str, base_currency: str) -> dict:
    """Автоматически определяет класс, регион, валютную экспозицию и ориентир P/E незнакомого ETF."""
    u = (name or "").upper()

    if "SILVER" in u:
        return {
            "broad": False, "defensive": True, "sectors": {"Gold / Commodities": 1.0},
            "tech_weight": 0.0, "proxy": "GC=F", "geo": {"Defensive": 1.0}, "currency": f"Серебро ({base_currency})",
            "pe": None, "style": None,
        }
    if "GOLD" in u:
        return {
            "broad": False, "defensive": True, "sectors": {"Gold / Commodities": 1.0},
            "tech_weight": 0.0, "proxy": "GC=F", "geo": {"Defensive": 1.0}, "currency": f"Золото ({base_currency})",
            "pe": None, "style": None,
        }
    if any(k in u for k in ("PLATINUM", "PALLADIUM", "PRECIOUS", "COMMODIT", "OIL", "CRUDE", "URANIUM", "COPPER", "METAL")):
        return {
            "broad": False, "defensive": True, "sectors": {"Gold / Commodities": 1.0},
            "tech_weight": 0.0, "proxy": "XLE", "geo": {"Defensive": 1.0}, "currency": f"Сырьё ({base_currency})",
            "pe": None, "style": None,
        }
    if any(k in u for k in ("BITCOIN", "ETHEREUM", "CRYPTO", "SOLANA", "BTC", "ETH")):
        return {
            "broad": False, "defensive": False, "sectors": {"Crypto": 1.0},
            "tech_weight": 0.0, "proxy": "QQQ", "geo": {"Defensive": 1.0}, "currency": f"Крипто ({base_currency})",
            "pe": None, "style": None,
        }
    if any(k in u for k in ("TREASURY", "BOND", "FIXED INCOME", "AGGREGATE", "T-BILL", "CORPORATE DEBT", "TIPS")):
        return {
            "broad": False, "defensive": True, "sectors": {"Bonds": 1.0},
            "tech_weight": 0.0, "proxy": "VFITX", "geo": {"US": 1.0}, "currency": f"Облигации ({base_currency})",
            "pe": None, "style": None,
        }
    if any(k in u for k in ("WORLD", "GLOBAL", "ALL-WORLD", "ACWI")):
        return {
            "broad": True, "defensive": False, "sectors": WORLD_SECTORS,
            "tech_weight": WORLD_SECTORS.get("Technology", 0.25), "proxy": "SPY",
            "geo": {"US": 0.63, "Developed": 0.27, "EM": 0.10}, "currency": f"Мультивалюта (листинг {base_currency})",
            "pe": 21.0, "style": "WORLD",
        }
    if any(k in u for k in ("EMERGING", "CHINA", "INDIA", "BRAZIL")):
        return {
            "broad": True, "defensive": False, "sectors": WORLD_SECTORS,
            "tech_weight": 0.20, "proxy": "SPY",
            "geo": {"EM": 1.0}, "currency": f"Мультивалюта (листинг {base_currency})",
            "pe": 14.0, "style": "INTL",
        }
    if any(k in u for k in ("EX-US", "EAFE", "DEVELOPED", "EUROPE", "JAPAN", "INTERNATIONAL")):
        return {
            "broad": True, "defensive": False, "sectors": WORLD_SECTORS,
            "tech_weight": 0.18, "proxy": "SPY",
            "geo": {"Developed": 1.0}, "currency": f"Мультивалюта (листинг {base_currency})",
            "pe": 16.0, "style": "INTL",
        }

    broad = any(k in u for k in ("S&P", "TOTAL", "RUSSELL", "DOW"))
    sectors = SP500_SECTORS if broad else {"Other": 1.0}
    return {
        "broad": broad, "defensive": False, "sectors": sectors,
        "tech_weight": sectors.get("Technology", 0.25), "proxy": "SPY",
        "geo": {"US": 1.0}, "currency": base_currency,
        "pe": 25.0 if broad else 22.0, "style": "SP500" if broad else None,
    }


def _fetch_search_meta_fallback(ticker: str) -> dict:
    """Резервный запрос метаданных через поиск Yahoo (работает без crumb)."""
    try:
        resp = requests.get(
            "https://query2.finance.yahoo.com/v1/finance/search",
            params={"q": ticker, "quotesCount": 5, "newsCount": 0},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=4,
        )
        if not resp.ok:
            return {}
        for q in resp.json().get("quotes", []):
            if str(q.get("symbol", "")).upper() == ticker:
                return {
                    "shortName": q.get("shortname") or q.get("longname") or ticker,
                    "quoteType": q.get("quoteType") or "EQUITY",
                    "sector": q.get("sector") or q.get("sectorDisp") or "",
                }
    except Exception:
        pass
    return {}


def download_close_prices(tickers: list[str], start: str = "1999-12-01") -> pd.DataFrame:
    unique_tickers = sorted(set(t for t in tickers if t not in VIRTUAL_CASH))
    if not unique_tickers:
        raise ValueError("Нет рыночных тикеров для загрузки.")
    today = _today_str()

    cached_series: dict[str, pd.Series] = {}
    stale_backup: dict[str, pd.Series] = {}
    to_fetch: list[str] = []

    with _get_conn() as conn:
        placeholders = ",".join("?" for _ in unique_tickers)
        rows = conn.execute(
            f"SELECT ticker, updated_at, data_json FROM price_cache WHERE ticker IN ({placeholders})",
            unique_tickers,
        ).fetchall()

    db_map = {t: (upd, data) for t, upd, data in rows}

    for t in unique_tickers:
        if t in db_map:
            upd, data_json = db_map[t]
            parsed = json.loads(data_json)
            s = pd.Series(parsed, dtype=float)
            s.index = pd.to_datetime(s.index)
            if upd == today:
                cached_series[t] = s
            else:
                stale_backup[t] = s
                to_fetch.append(t)
        else:
            to_fetch.append(t)

    if to_fetch:
        try:
            raw = yf.download(to_fetch, start=start, auto_adjust=True, progress=False, threads=False)
            if not raw.empty:
                if isinstance(raw.columns, pd.MultiIndex):
                    closes = raw["Close"].copy()
                    if isinstance(closes, pd.Series):
                        closes = closes.to_frame(name=to_fetch[0])
                else:
                    closes = raw[["Close"]].copy() if "Close" in raw.columns else raw.copy()
                    if closes.shape[1] == 1:
                        closes.columns = [to_fetch[0]]

                if closes.index.tz is not None:
                    closes.index = closes.index.tz_localize(None)

                with _get_conn() as conn:
                    for t in to_fetch:
                        if t in closes.columns:
                            s = closes[t].dropna()
                            if not s.empty:
                                cached_series[t] = s
                                payload = json.dumps(
                                    {idx.strftime("%Y-%m-%d"): round(float(val), 4) for idx, val in s.items()}
                                )
                                conn.execute(
                                    """
                                    INSERT INTO price_cache (ticker, updated_at, data_json)
                                    VALUES (?, ?, ?)
                                    ON CONFLICT(ticker) DO UPDATE SET
                                        updated_at = excluded.updated_at,
                                        data_json = excluded.data_json
                                    """,
                                    (t, today, payload),
                                )
        except Exception:
            pass

    for t in to_fetch:
        if t not in cached_series and t in stale_backup:
            cached_series[t] = stale_backup[t]

    if not cached_series:
        raise ValueError("Не удалось загрузить котировки. Проверьте тикеры или интернет.")

    return pd.DataFrame(cached_series).sort_index()


def _parse_yf_fundamentals(info: dict) -> tuple[float | None, float | None, float | None]:
    """Извлекает (market_cap_b, pe, div_yield) из yf.Ticker().info с защитой от выбросов."""
    mcap_b = None
    try:
        mcap_raw = info.get("marketCap")
        if mcap_raw and float(mcap_raw) > 0:
            mcap_b = round(float(mcap_raw) / 1e9, 1)
    except Exception:
        pass

    pe_val = None
    try:
        pe_raw = info.get("trailingPE") or info.get("forwardPE")
        if pe_raw is not None:
            pv = float(pe_raw)
            if 1.0 <= pv <= 250.0:
                pe_val = round(pv, 1)
    except Exception:
        pass

    div_val = None
    try:
        dy_raw = info.get("dividendYield")
        if dy_raw is not None:
            dy = float(dy_raw)
            cand = round(dy * 100, 2) if dy < 0.35 else round(dy, 2)
            if 0.0 <= cand <= 25.0:
                div_val = cand
    except Exception:
        pass

    return mcap_b, pe_val, div_val


def get_asset_meta(ticker: str) -> dict:
    """Определяет тип бумаги, капитализацию, сквозные сектора, P/E, дивдоходность, TER и географию."""
    t = ticker.upper()

    if t in VIRTUAL_CASH:
        vc = VIRTUAL_CASH[t]
        return {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": vc["name"],
            "is_etf": False,
            "is_cash": True,
            "annual_rate": vc["annual_rate"],
            "broad": False,
            "defensive": True,
            "market_cap_b": 0.0,
            "sector_en": "Cash",
            "sectors": {"Cash": 1.0},
            "holdings": {},
            "style": None,
            "tech_weight": 0.0,
            "proxy": t,
            "ter": 0.0,
            "pe": None,
            "div_yield": vc["div_yield"],
            "geo": {"Cash": 1.0},
            "currency": vc["currency"],
        }

    if t in KNOWN_ETFS:
        info = KNOWN_ETFS[t]
        sectors = info["sectors"]
        return {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": info["name"],
            "is_etf": True,
            "is_cash": False,
            "annual_rate": None,
            "broad": info["broad"],
            "defensive": info.get("defensive", False),
            "market_cap_b": 0.0,
            "sector_en": "ETF",
            "sectors": sectors,
            "holdings": info.get("holdings", {}),
            "style": info.get("style"),
            "tech_weight": sectors.get("Technology", 0.0),
            "proxy": info["proxy"],
            "ter": info.get("ter", 0.15),
            "pe": info.get("pe"),
            "div_yield": info.get("div_yield", 0.0),
            "geo": info.get("geo", {"US": 1.0}),
            "currency": info.get("currency", "USD"),
        }

    cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")
    stale_meta = None

    with _get_conn() as conn:
        row = conn.execute(
            "SELECT updated_at, meta_json FROM meta_cache WHERE ticker = ?",
            (t,),
        ).fetchone()

    if row:
        upd, meta_json = row
        parsed_meta = json.loads(meta_json)
        is_valid = (
            parsed_meta.get("meta_v") == META_SCHEMA_VERSION
            and "sectors" in parsed_meta
            and "market_cap_b" in parsed_meta
            and "geo" in parsed_meta
            and "div_yield" in parsed_meta
            and (parsed_meta.get("is_etf") or parsed_meta.get("sector_en") != "Other")
        )
        if is_valid and upd >= cutoff:
            return parsed_meta
        if is_valid:
            stale_meta = parsed_meta

    if t in KNOWN_STOCKS:
        name, sector_en, mcap_b, pe_v, div_v, geo_code = KNOWN_STOCKS[t]
        try:
            yf_info = yf.Ticker(t).info or {}
            live_mcap, live_pe, live_div = _parse_yf_fundamentals(yf_info)
            if live_mcap is not None:
                mcap_b = live_mcap
            if live_pe is not None:
                pe_v = live_pe
            if live_div is not None:
                div_v = live_div
        except Exception:
            pass

        meta = {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": name,
            "is_etf": False,
            "is_cash": False,
            "annual_rate": None,
            "broad": False,
            "defensive": False,
            "market_cap_b": mcap_b,
            "sector_en": sector_en,
            "sectors": {sector_en: 1.0},
            "holdings": {},
            "style": None,
            "tech_weight": 1.0 if sector_en == "Technology" else 0.0,
            "proxy": SECTOR_PROXIES.get(sector_en, "SPY"),
            "ter": 0.0,
            "pe": pe_v,
            "div_yield": div_v,
            "geo": {geo_code: 1.0},
            "currency": "USD (выручка KZT)" if geo_code == "KZ" else "USD",
        }
        with _get_conn() as conn:
            conn.execute(
                """
                INSERT INTO meta_cache (ticker, updated_at, meta_json)
                VALUES (?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    updated_at = excluded.updated_at,
                    meta_json = excluded.meta_json
                """,
                (t, _today_str(), json.dumps(meta, ensure_ascii=False)),
            )
        return meta

    info = {}
    try:
        info = yf.Ticker(t).info or {}
    except Exception:
        info = {}

    if not info.get("sector") and info.get("quoteType") != "ETF":
        fallback = _fetch_search_meta_fallback(t)
        if fallback:
            info = {**fallback, **{k: v for k, v in info.items() if v}}

    if not info and stale_meta:
        return stale_meta

    quote_type = info.get("quoteType", "EQUITY")
    is_etf = quote_type == "ETF"
    sector_en = info.get("sector") or ("Other" if not is_etf else "ETF")
    name = info.get("shortName") or t

    live_mcap, pe_val, live_div = _parse_yf_fundamentals(info)
    market_cap_b = live_mcap or 0.0
    div_val = live_div if live_div is not None else 0.0

    ter_val = 0.0
    if is_etf:
        try:
            er = info.get("netExpenseRatio") or info.get("annualReportExpenseRatio")
            if er is not None:
                erv = float(er)
                ter_val = round(erv * 100, 2) if erv < 0.1 else round(erv, 2)
            else:
                ter_val = 0.25
        except Exception:
            ter_val = 0.25

    base_curr = str(info.get("currency") or "USD").upper()
    style_key = None

    if is_etf:
        etf_cls = _classify_unknown_etf(name, base_curr)
        broad = etf_cls["broad"]
        defensive = etf_cls["defensive"]
        sectors = etf_cls["sectors"]
        tech_weight = etf_cls["tech_weight"]
        proxy = etf_cls["proxy"]
        geo_map = etf_cls["geo"]
        currency_lbl = etf_cls["currency"]
        style_key = etf_cls.get("style")
        if defensive or "Crypto" in sectors:
            pe_val = None
        elif pe_val is None:
            pe_val = etf_cls.get("pe")
    else:
        geo_code = _map_country_to_geo(info.get("country"), t)
        broad = False
        defensive = False
        sectors = {sector_en: 1.0}
        tech_weight = 1.0 if sector_en == "Technology" else 0.0
        proxy = SECTOR_PROXIES.get(sector_en, "SPY")
        geo_map = {geo_code: 1.0}
        currency_lbl = "USD (выручка KZT)" if geo_code == "KZ" else base_curr

    meta = {
        "meta_v": META_SCHEMA_VERSION,
        "ticker": t,
        "name": name,
        "is_etf": is_etf,
        "is_cash": False,
        "annual_rate": None,
        "broad": broad,
        "defensive": defensive,
        "market_cap_b": market_cap_b,
        "sector_en": sector_en,
        "sectors": sectors,
        "holdings": {},
        "style": style_key,
        "tech_weight": tech_weight,
        "proxy": proxy,
        "ter": ter_val,
        "pe": pe_val,
        "div_yield": div_val,
        "geo": geo_map,
        "currency": currency_lbl,
    }

    if is_etf or sector_en != "Other":
        with _get_conn() as conn:
            conn.execute(
                """
                INSERT INTO meta_cache (ticker, updated_at, meta_json)
                VALUES (?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    updated_at = excluded.updated_at,
                    meta_json = excluded.meta_json
                """,
                (t, _today_str(), json.dumps(meta, ensure_ascii=False)),
            )

    return meta


def classify_position(meta: dict, beta: float, vol_pct: float) -> tuple[str, str]:
    """Возвращает (Профиль актива, Роль в портфеле) с учётом капитализации, беты и кэша."""
    if meta.get("is_cash"):
        vc = VIRTUAL_CASH[meta["ticker"]]
        return (vc["profile"], vc["role"])
    if meta.get("defensive"):
        return ("Защитный класс активов", "Стабилизатор")
    if meta["is_etf"] and meta["broad"]:
        return ("Широкий диверсифицированный фонд", "Базовое ядро")
    if meta["is_etf"]:
        return ("Тематический / отраслевой ETF", "Отраслевой фокус")

    mcap = meta.get("market_cap_b", 0.0)
    sec_ru = SECTOR_RU.get(meta["sector_en"], meta["sector_en"])

    if mcap >= 200:
        cap_label = f"Мега-кап (~${mcap:.0f} млрд)"
    elif mcap >= 30:
        cap_label = f"Крупный бизнес (~${mcap:.0f} млрд)"
    elif mcap > 0:
        cap_label = f"Средний/малый бизнес (~${mcap:.1f} млрд)"
    else:
        cap_label = "Отдельная акция"

    if beta <= 0.80:
        return (f"{cap_label} · {sec_ru}", "Стабилизатор")

    if mcap >= 200:
        if beta >= 1.35 or vol_pct >= 38:
            return (f"{cap_label} · {sec_ru}", "Волатильный лидер")
        return (f"{cap_label} · {sec_ru}", "Флагман рынка")

    if beta >= 1.35 or vol_pct >= 40:
        return (f"{cap_label} · {sec_ru}", "Точечная ставка")

    return (f"{cap_label} · {sec_ru}", "Сбалансированный актив")


def max_drawdown(returns_series: pd.Series) -> float:
    if returns_series.empty:
        return 0.0
    wealth = (1 + returns_series).cumprod()
    peak = wealth.cummax()
    dd = (wealth / peak) - 1
    return float(dd.min())


def calc_recovery_stats(returns_series: pd.Series) -> dict:
    """Считает время восстановления (в месяцах) от пика максимальной просадки до выхода в ноль."""
    wealth = (1 + returns_series).cumprod()
    peak = wealth.cummax()
    dd = (wealth / peak) - 1.0
    min_dd = float(dd.min())
    if min_dd >= -0.001:
        return {
            "recovered": True,
            "months": 0,
            "peak_date": None,
            "trough_date": None,
            "recovery_date": None,
            "label": "Без просадок",
        }

    trough_dt = dd.idxmin()
    peak_val = float(peak.loc[trough_dt])

    pre_trough = wealth.loc[:trough_dt]
    peak_candidates = pre_trough[pre_trough >= peak_val * 0.999999]
    peak_dt = peak_candidates.index[-1] if not peak_candidates.empty else wealth.index[0]

    post_trough = wealth.loc[trough_dt:]
    recovered_pts = post_trough[post_trough >= peak_val * 0.9999]

    if not recovered_pts.empty:
        rec_dt = recovered_pts.index[0]
        months = max(1, int(round((rec_dt - peak_dt).days / 30.44)))
        return {
            "recovered": True,
            "months": months,
            "peak_date": peak_dt.strftime("%m.%Y"),
            "trough_date": trough_dt.strftime("%m.%Y"),
            "recovery_date": rec_dt.strftime("%m.%Y"),
            "label": f"{months} мес. (до {rec_dt.strftime('%m.%Y')})",
        }

    end_dt = wealth.index[-1]
    months = max(1, int(round((end_dt - peak_dt).days / 30.44)))
    return {
        "recovered": False,
        "months": months,
        "peak_date": peak_dt.strftime("%m.%Y"),
        "trough_date": trough_dt.strftime("%m.%Y"),
        "recovery_date": None,
        "label": f"Ещё в просадке ({months} мес.)",
    }


def calc_annual_returns(port_ret: pd.Series, bench_ret: pd.Series) -> list[dict]:
    """Считает доходность за 5 последних полных календарных лет + текущий незавершённый год (YTD)."""
    df = pd.DataFrame({"p": port_ret, "b": bench_ret}).dropna()
    if df.empty:
        return []

    latest_dt = df.index.max()
    latest_year = int(latest_dt.year)
    is_latest_ytd = (latest_dt.month < 12 or latest_dt.day < 25)
    last_full_year = latest_year - 1 if is_latest_ytd else latest_year
    min_full_year = last_full_year - 4  # ровно 5 полных календарных лет

    out = []
    years = sorted(y for y in df.index.year.unique() if y >= min_full_year)
    first_data_year = int(df.index.min().year)

    for y in years:
        sub = df[df.index.year == y]
        is_ytd = (y == latest_year and is_latest_ytd)

        if is_ytd:
            if len(sub) < 2:
                continue
            lbl = f"{y} (YTD)"
        else:
            if len(sub) < 15:
                continue
            if y == first_data_year and len(sub) < 200:
                lbl = f"{y} (с {sub.index.min().strftime('%m.%Y')})"
            else:
                lbl = str(y)

        p_r = float((1 + sub["p"]).prod() - 1) * 100
        b_r = float((1 + sub["b"]).prod() - 1) * 100
        out.append({
            "year": lbl,
            "portfolio_pct": round(p_r, 1),
            "benchmark_pct": round(b_r, 1),
            "sp500_pct": round(b_r, 1),
            "diff_pct": round(p_r - b_r, 1),
        })
    return out


def calc_correlation_pairs(
    asset_rets: pd.DataFrame,
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
) -> dict:
    """Находит пары-двойники, слабо связанные пары и эффективное число активов (с учётом кэша)."""
    n = len(tickers)
    if n < 2:
        return {
            "twins": [],
            "defenders": [],
            "effective_n": 1.0,
            "actual_n": n,
        }

    corr_df = asset_rets[tickers].corr().fillna(0.0)
    corr_mat = corr_df.values.copy()

    for i, t_i in enumerate(tickers):
        corr_mat[i, i] = 1.0
        if metas[t_i].get("is_cash"):
            for j, t_j in enumerate(tickers):
                if i != j:
                    corr_mat[i, j] = 1.0 if metas[t_j].get("is_cash") else 0.0

    denom = float(weights.T @ corr_mat @ weights)
    eff_n = round(float(np.clip(1.0 / denom, 1.0, float(n))), 1) if denom > 0 else 1.0

    twins = []
    defenders = []
    for i in range(n):
        if metas[tickers[i]].get("is_cash"):
            continue
        for j in range(i + 1, n):
            if metas[tickers[j]].get("is_cash"):
                continue
            c_val = float(corr_mat[i, j])
            if math.isnan(c_val):
                continue
            pair = {
                "a": tickers[i],
                "b": tickers[j],
                "corr": round(c_val, 2),
            }
            if c_val >= 0.72:
                twins.append(pair)
            elif c_val <= 0.30:
                defenders.append(pair)

    twins.sort(key=lambda x: x["corr"], reverse=True)
    defenders.sort(key=lambda x: x["corr"])

    return {
        "twins": twins[:4],
        "defenders": defenders[:4],
        "effective_n": eff_n,
        "actual_n": n,
    }


def calc_composition_xray(
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    port_cagr: float,
    bench_pe: float = 25.0,
) -> dict:
    """Считает скрытые пересечения ETF, сквозной P/E, дивдоходность, географию, валюту и комиссию TER."""
    direct_map: dict[str, float] = {}
    etf_map: dict[str, float] = {}

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100)
        m = metas[t]
        if m.get("is_cash"):
            continue
        if m["is_etf"]:
            for h_sym, h_share in (m.get("holdings") or {}).items():
                etf_map[h_sym] = etf_map.get(h_sym, 0.0) + w_pct * h_share
        else:
            direct_map[t] = direct_map.get(t, 0.0) + w_pct

    all_under = set(direct_map.keys()) | set(etf_map.keys())
    top_holdings = []
    for sym in all_under:
        d_pct = direct_map.get(sym, 0.0)
        e_pct = etf_map.get(sym, 0.0)
        tot = d_pct + e_pct
        if tot >= 1.5:
            stock_name = KNOWN_STOCKS[sym][0] if sym in KNOWN_STOCKS else (metas[sym]["name"] if sym in metas else sym)
            top_holdings.append({
                "ticker": sym,
                "name": stock_name,
                "total_pct": round(tot, 1),
                "direct_pct": round(d_pct, 1),
                "via_etf_pct": round(e_pct, 1),
                "overlap": (d_pct >= 0.5 and e_pct >= 0.5),
            })
    top_holdings.sort(key=lambda x: x["total_pct"], reverse=True)
    top_holdings = top_holdings[:6]

    pe_w_sum = 0.0
    inv_pe_sum = 0.0
    for i, t in enumerate(tickers):
        pe_v = metas[t].get("pe")
        if pe_v and pe_v > 0:
            w = float(weights[i])
            pe_w_sum += w
            inv_pe_sum += w / pe_v
    portfolio_pe = round(pe_w_sum / inv_pe_sum, 1) if (pe_w_sum >= 0.05 and inv_pe_sum > 0) else None

    div_yield_pct = 0.0
    for i, t in enumerate(tickers):
        div_yield_pct += float(weights[i]) * float(metas[t].get("div_yield") or 0.0)
    div_yield_pct = round(div_yield_pct, 2)
    annual_div_10k = int(round(10000.0 * (div_yield_pct / 100.0), 0))
    monthly_div_10k = round(annual_div_10k / 12.0, 1)

    ter_pct = 0.0
    etf_weight_pct = 0.0
    cash_weight_pct = 0.0
    for i, t in enumerate(tickers):
        w = float(weights[i])
        ter_pct += w * float(metas[t].get("ter") or 0.0)
        if metas[t]["is_etf"]:
            etf_weight_pct += w * 100
        if metas[t].get("is_cash"):
            cash_weight_pct += w * 100
    ter_pct = round(ter_pct, 2)

    base_r = float(np.clip(port_cagr, 0.05, 0.14))
    val_gross_10y = 10000.0 * ((1 + base_r) ** 10)
    val_net_10y = 10000.0 * ((1 + base_r - ter_pct / 100.0) ** 10)
    fee_drag_10y_10k = int(round(max(0.0, val_gross_10y - val_net_10y)))

    geo_totals: dict[str, float] = {}
    curr_totals: dict[str, float] = {}
    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100)
        m = metas[t]
        for g_code, g_share in (m.get("geo") or {"US": 1.0}).items():
            g_lbl = GEO_RU.get(g_code, g_code)
            geo_totals[g_lbl] = geo_totals.get(g_lbl, 0.0) + w_pct * g_share

        c_lbl = m.get("currency") or "USD"
        curr_totals[c_lbl] = curr_totals.get(c_lbl, 0.0) + w_pct

    geography = {k: round(v, 1) for k, v in sorted(geo_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}
    currencies = {k: round(v, 1) for k, v in sorted(curr_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}

    return {
        "top_holdings": top_holdings,
        "portfolio_pe": portfolio_pe,
        "bench_pe": bench_pe,
        "sp500_pe": bench_pe,
        "div_yield_pct": div_yield_pct,
        "annual_div_10k": annual_div_10k,
        "monthly_div_10k": monthly_div_10k,
        "ter_pct": ter_pct,
        "etf_weight_pct": round(etf_weight_pct, 1),
        "cash_weight_pct": round(cash_weight_pct, 1),
        "fee_drag_10y_10k": fee_drag_10y_10k,
        "geography": geography,
        "currencies": currencies,
    }


def calc_style_box(tickers: list[str], weights: np.ndarray, metas: dict[str, dict]) -> dict:
    """Строит матрицу стилей 3×3 (Размер бизнеса × Стоимость/Баланс/Рост) для акционной части портфеля."""
    cells = {
        "large_value": 0.0, "large_blend": 0.0, "large_growth": 0.0,
        "mid_value": 0.0, "mid_blend": 0.0, "mid_growth": 0.0,
        "small_value": 0.0, "small_blend": 0.0, "small_growth": 0.0,
    }
    equity_pct = 0.0
    non_equity_pct = 0.0

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        sectors = m.get("sectors") or {}
        if m.get("is_cash") or m.get("defensive") or "Bonds" in sectors or "Gold / Commodities" in sectors or "Crypto" in sectors:
            non_equity_pct += w_pct
            continue

        equity_pct += w_pct
        style_key = m.get("style")
        if m.get("is_etf") and style_key in ETF_STYLE_MAP:
            for k, share in ETF_STYLE_MAP[style_key].items():
                cells[k] += w_pct * share
            continue

        # Размер бизнеса по капитализации (для незнакомого ETF — large)
        mcap = float(m.get("market_cap_b") or 0.0)
        if m.get("is_etf") or mcap == 0.0 or mcap >= 50.0:
            sz = "large"
        elif mcap >= 5.0:
            sz = "mid"
        else:
            sz = "small"

        # Стиль по P/E
        pe = m.get("pe")
        if pe is None:
            st = "growth" if m.get("sector_en") in ("Technology", "Communication Services", "Healthcare") else "blend"
        elif pe < 18.0:
            st = "value"
        elif pe <= 28.0:
            st = "blend"
        else:
            st = "growth"

        cells[f"{sz}_{st}"] += w_pct

    rounded = {k: round(v, 1) for k, v in cells.items()}
    val_total = round(rounded["large_value"] + rounded["mid_value"] + rounded["small_value"], 1)
    bld_total = round(rounded["large_blend"] + rounded["mid_blend"] + rounded["small_blend"], 1)
    grw_total = round(rounded["large_growth"] + rounded["mid_growth"] + rounded["small_growth"], 1)
    lrg_total = round(rounded["large_value"] + rounded["large_blend"] + rounded["large_growth"], 1)
    mid_total = round(rounded["mid_value"] + rounded["mid_blend"] + rounded["mid_growth"], 1)
    sml_total = round(rounded["small_value"] + rounded["small_blend"] + rounded["small_growth"], 1)

    if equity_pct < 5.0:
        dominant = "Вне акций (защита / кэш)"
    else:
        top_key = max(rounded, key=lambda k: rounded[k])
        lbl_map = {
            "large_value": "Крупный бизнес · Стоимость",
            "large_blend": "Крупный бизнес · Баланс",
            "large_growth": "Крупный бизнес · Рост",
            "mid_value": "Средний бизнес · Стоимость",
            "mid_blend": "Средний бизнес · Баланс",
            "mid_growth": "Средний бизнес · Рост",
            "small_value": "Малый бизнес · Стоимость",
            "small_blend": "Малый бизнес · Баланс",
            "small_growth": "Малый бизнес · Рост",
        }
        dominant = lbl_map.get(top_key, "Смешанный стиль")

    return {
        "cells": rounded,
        "equity_pct": round(equity_pct, 1),
        "non_equity_pct": round(non_equity_pct, 1),
        "style_totals": {"value": val_total, "blend": bld_total, "growth": grw_total},
        "size_totals": {"large": lrg_total, "mid": mid_total, "small": sml_total},
        "dominant": dominant,
    }


def calc_health_passport(
    metrics: dict,
    composition: dict,
    sectors_breakdown: dict,
    positions_table: list[dict],
    corr_info: dict,
    broad_etf_weight: float,
    defensive_and_cash_weight: float,
) -> dict:
    """Считает Паспорт здоровья портфеля: 5 осей радара (0–100), общий балл и архетип."""
    sharpe = float(metrics["sharpe"])
    bench_sharpe = float(metrics["bench_sharpe"])
    mdd_abs = abs(float(metrics["max_drawdown_pct"]))
    es_abs = abs(float(metrics["expected_shortfall_95_pct"]))
    ter = float(composition["ter_pct"])
    cash_pct = float(composition["cash_weight_pct"])

    # 1. Эффективность (КПД)
    eff_base = np.clip(45.0 + sharpe * 40.0, 10.0, 95.0)
    eff_bonus = np.clip((sharpe - bench_sharpe) * 18.0, -15.0, 15.0)
    score_eff = int(round(float(np.clip(eff_base + eff_bonus, 10.0, 100.0))))

    # 2. Диверсификация
    actual_n = max(1, int(corr_info["actual_n"]))
    eff_n = float(corr_info["effective_n"])
    top_sec = max(sectors_breakdown.values()) if sectors_breakdown else 100.0
    top_hold = composition["top_holdings"][0]["total_pct"] if composition.get("top_holdings") else 0.0

    div_eff_part = np.clip((eff_n / 4.0) * 55.0, 10.0, 55.0)
    div_sec_part = np.clip((1.0 - max(0.0, top_sec - 25.0) / 75.0) * 25.0, 0.0, 25.0)
    div_hold_part = np.clip((1.0 - max(0.0, top_hold - 12.0) / 50.0) * 20.0, 0.0, 20.0)
    if broad_etf_weight >= 50.0:
        div_hold_part = max(div_hold_part, 16.0)
    score_div = int(round(float(np.clip(div_eff_part + div_sec_part + div_hold_part, 12.0, 100.0))))

    # 3. Стрессоустойчивость
    mdd_score = np.clip(100.0 - max(0.0, mdd_abs - 8.0) * 1.65, 10.0, 100.0)
    es_score = np.clip(100.0 - max(0.0, es_abs - 4.0) * 3.2, 10.0, 100.0)
    buf_bonus = np.clip(defensive_and_cash_weight * 0.25, 0.0, 12.0)
    score_res = int(round(float(np.clip(0.55 * mdd_score + 0.45 * es_score + buf_bonus, 12.0, 100.0))))

    # 4. Контроль риска (равномерность распределения риска между позициями)
    if cash_pct >= 99.5:
        score_ctrl = 95
    else:
        max_rc = max((float(p["risk_contrib_pct"]) for p in positions_table), default=100.0)
        max_gap = max(
            (float(p["risk_contrib_pct"]) - float(p["weight_pct"]) for p in positions_table if not p.get("is_cash")),
            default=0.0,
        )
        ctrl_base = np.clip(100.0 - max(0.0, max_rc - 30.0) * 1.15, 15.0, 96.0)
        ctrl_pen = np.clip(max(0.0, max_gap - 10.0) * 1.2, 0.0, 30.0)
        if actual_n == 1 and broad_etf_weight >= 90.0:
            ctrl_base = 82.0
            ctrl_pen = 0.0
        score_ctrl = int(round(float(np.clip(ctrl_base - ctrl_pen, 15.0, 98.0))))

    # 5. Низкие издержки (TER)
    score_cost = int(round(float(np.clip(100.0 - ter * 110.0, 20.0, 100.0))))

    total_score = int(round(
        0.25 * score_eff
        + 0.23 * score_div
        + 0.22 * score_res
        + 0.20 * score_ctrl
        + 0.10 * score_cost
    ))

    # Архетип портфеля
    beta = float(metrics["beta"])
    tech_pct = float(metrics["effective_tech_pct"])
    if cash_pct >= 70.0:
        archetype = "Денежный резерв"
        subtitle = "Капитал в ожидании: минимальный риск, но доходность ограничена ставкой кэша."
    elif beta <= 0.75 and defensive_and_cash_weight >= 25.0:
        archetype = "Защитная крепость"
        subtitle = "Мягкие просадки и высокая устойчивость к рыночным штормам."
    elif broad_etf_weight >= 65.0 and beta <= 1.10:
        archetype = "Индексное ядро"
        subtitle = "Широкая диверсификация, низкие комиссии и движение в ритме рынка."
    elif beta >= 1.25 or tech_pct >= 48.0:
        archetype = "Агрессивный драйвер"
        subtitle = "Высокий потенциал роста, но глубокие просадки при коррекциях."
    elif score_ctrl < 52 or top_hold >= 25.0:
        archetype = "Концентрированная ставка"
        subtitle = "Результат портфеля сильно зависит от 1–2 ключевых компаний."
    else:
        archetype = "Сбалансированный рост"
        subtitle = "Умеренное сочетание потенциала роста и контроля просадок."

    return {
        "score": total_score,
        "archetype": archetype,
        "subtitle": subtitle,
        "axes": [
            {"key": "efficiency", "label": "КПД", "full": "Эффективность (Sharpe)", "val": score_eff},
            {"key": "diversification", "label": "Диверсиф.", "full": "Диверсификация", "val": score_div},
            {"key": "resilience", "label": "Стойкость", "full": "Стрессоустойчивость", "val": score_res},
            {"key": "risk_control", "label": "Контроль", "full": "Контроль риска", "val": score_ctrl},
            {"key": "costs", "label": "Комиссии", "full": "Низкие издержки (TER)", "val": score_cost},
        ],
    }


def _project_box_simplex(v: np.ndarray, lb: np.ndarray, ub: np.ndarray, total: float) -> np.ndarray:
    """Точная проекция вектора v на множество {w: lb <= w <= ub, sum(w) == total} методом бисекции."""
    lo = float(np.min(v - ub)) - 1.0
    hi = float(np.max(v - lb)) + 1.0
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        s = float(np.sum(np.clip(v - mid, lb, ub)))
        if s > total:
            lo = mid
        else:
            hi = mid
    return np.clip(v - 0.5 * (lo + hi), lb, ub)


def calc_max_sharpe_optimization(
    asset_rets: pd.DataFrame,
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    risk_free_rate: float = 0.04,
    stock_cap: float = 0.30,
    etf_cap: float = 0.65,
) -> dict | None:
    """
    Автооптимизатор весов по Max Sharpe Ratio:
    - фиксирует долю кэша пользователя (CASH_USD, CASH_MMF);
    - ограничивает максимум на 1 отдельную акцию до 30% (с авто-ослаблением, если акций < 4).
    """
    risky_idx = [i for i, t in enumerate(tickers) if not metas[t].get("is_cash")]
    cash_idx = [i for i, t in enumerate(tickers) if metas[t].get("is_cash")]

    if len(risky_idx) < 2:
        return None

    cash_share = float(sum(weights[i] for i in cash_idx))
    risky_budget = 1.0 - cash_share
    if risky_budget <= 0.02:
        return None

    k = len(risky_idx)
    lb = np.full(k, min(0.04, (risky_budget / k) * 0.4), dtype=float)
    raw_ub = np.array(
        [etf_cap if metas[tickers[i]]["is_etf"] else stock_cap for i in risky_idx],
        dtype=float,
    )
    ub = np.minimum(raw_ub, risky_budget)
    cap_relaxed = False

    if float(np.sum(ub)) < risky_budget - 1e-6:
        # Если, например, в портфеле 2–3 отдельные акции (3 × 30% = 90% < 100%), пропорционально расширяем потолок
        scale = risky_budget / float(np.sum(ub))
        ub = np.minimum(ub * scale + 0.02, risky_budget)
        cap_relaxed = True

    ub = np.maximum(ub, lb + 1e-4)

    n_days = len(asset_rets)
    # Среднегодовая доходность и ковариационная матрица
    mu_all = asset_rets[tickers].mean().values * 252.0
    cov_all = asset_rets[tickers].cov().values * 252.0

    base_cash_vec = np.zeros(len(tickers), dtype=float)
    for i in cash_idx:
        base_cash_vec[i] = float(weights[i])

    def _full_w(w_r: np.ndarray) -> np.ndarray:
        fw = base_cash_vec.copy()
        for pos, idx in enumerate(risky_idx):
            fw[idx] = w_r[pos]
        return fw

    def _sharpe_and_grad(w_r: np.ndarray) -> tuple[float, np.ndarray]:
        fw = _full_w(w_r)
        ret = float(fw @ mu_all)
        var = float(fw @ cov_all @ fw)
        vol = math.sqrt(max(var, 1e-10))
        excess = ret - risk_free_rate
        sr = excess / vol
        grad_full = (mu_all / vol) - (excess / (vol ** 3)) * (cov_all @ fw)
        return sr, grad_full[risky_idx]

    # Несколько стартовых точек: текущие веса, равные веса + 300 случайных допустимых точек
    rng = np.random.default_rng(42)
    starts = [
        _project_box_simplex(np.array([weights[i] for i in risky_idx], dtype=float), lb, ub, risky_budget),
        _project_box_simplex(np.full(k, risky_budget / k, dtype=float), lb, ub, risky_budget),
    ]
    best_rand_w = starts[0]
    best_rand_sr = -1e9
    for _ in range(300):
        cand = rng.dirichlet(np.ones(k)) * risky_budget
        cand = _project_box_simplex(cand, lb, ub, risky_budget)
        sr, _ = _sharpe_and_grad(cand)
        if sr > best_rand_sr:
            best_rand_sr = sr
            best_rand_w = cand
    starts.append(best_rand_w)

    best_w_r = starts[0]
    best_sr = -1e9

    for w0 in starts:
        w = w0.copy()
        sr, g = _sharpe_and_grad(w)
        step = 0.25
        for _ in range(140):
            improved = False
            cur_step = step
            for _ in range(12):
                w_new = _project_box_simplex(w + cur_step * g, lb, ub, risky_budget)
                sr_new, g_new = _sharpe_and_grad(w_new)
                if sr_new > sr + 1e-7:
                    w, sr, g = w_new, sr_new, g_new
                    step = min(0.5, cur_step * 1.25)
                    improved = True
                    break
                cur_step *= 0.5
            if not improved:
                break
        if sr > best_sr:
            best_sr = sr
            best_w_r = w

    opt_weights = _full_w(best_w_r)

    # Округляем до 0.1% с сохранением суммы 100.0% и фиксированного кэша
    pct_arr = np.round(opt_weights * 100.0, 1)
    for i in cash_idx:
        pct_arr[i] = round(float(weights[i] * 100.0), 1)
    residual = round(100.0 - float(np.sum(pct_arr)), 1)
    if abs(residual) >= 0.05:
        largest_risky = max(risky_idx, key=lambda idx: pct_arr[idx])
        pct_arr[largest_risky] = round(max(0.1, pct_arr[largest_risky] + residual), 1)

    opt_w_clean = pct_arr / 100.0
    opt_port_ret = pd.Series(asset_rets[tickers].values @ opt_w_clean, index=asset_rets.index)
    opt_cagr = float((1 + opt_port_ret).prod() ** (252 / n_days) - 1)
    opt_vol = float(opt_port_ret.std() * np.sqrt(252))
    opt_sharpe = float((opt_cagr - risk_free_rate) / opt_vol) if opt_vol > 1e-6 else 0.0
    opt_mdd = max_drawdown(opt_port_ret)

    cur_port_ret = pd.Series(asset_rets[tickers].values @ weights, index=asset_rets.index)
    cur_cagr = float((1 + cur_port_ret).prod() ** (252 / n_days) - 1)
    cur_vol = float(cur_port_ret.std() * np.sqrt(252))
    cur_sharpe = float((cur_cagr - risk_free_rate) / cur_vol) if cur_vol > 1e-6 else 0.0

    weights_diff = []
    for i, t in enumerate(tickers):
        old_p = round(float(weights[i] * 100.0), 1)
        new_p = round(float(pct_arr[i]), 1)
        weights_diff.append({
            "ticker": t,
            "name": metas[t]["name"],
            "old_pct": old_p,
            "new_pct": new_p,
            "delta_pct": round(new_p - old_p, 1),
            "fixed_cash": bool(metas[t].get("is_cash")),
        })
    weights_diff.sort(key=lambda x: x["new_pct"], reverse=True)

    return {
        "available": True,
        "already_optimal": (opt_sharpe - cur_sharpe) < 0.02,
        "cash_locked_pct": round(cash_share * 100.0, 1),
        "stock_cap_pct": int(round(stock_cap * 100)),
        "cap_relaxed": cap_relaxed,
        "current_sharpe": round(cur_sharpe, 2),
        "opt_sharpe": round(opt_sharpe, 2),
        "opt_cagr_pct": round(opt_cagr * 100.0, 1),
        "opt_vol_pct": round(opt_vol * 100.0, 1),
        "opt_mdd_pct": round(opt_mdd * 100.0, 1),
        "weights": weights_diff,
    }


def _generate_portfolio_ai_review(
    positions_table: list[dict],
    metrics: dict,
    composition: dict,
    corr_info: dict,
    recovery: dict,
    bench_info: dict,
) -> dict | None:
    """Короткий персонализированный разбор портфеля через Gemini (кэш 30 дней по составу и бенчмарку)."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None

    sig_items = sorted((p["ticker"], round(p["weight_pct"], 1)) for p in positions_table)
    sig_raw = json.dumps({"items": sig_items, "bench": bench_info["ticker"]}, ensure_ascii=False)
    cache_key = "port_ai_v2:" + hashlib.sha256(sig_raw.encode("utf-8")).hexdigest()[:24]

    with _get_conn() as conn:
        row = conn.execute(
            "SELECT updated_ts, payload FROM ai_cache WHERE cache_key = ?",
            (cache_key,),
        ).fetchone()
    if row and (time.time() - row[0]) <= 30 * 86400:
        try:
            return json.loads(row[1])
        except Exception:
            pass

    pos_str = ", ".join(
        f"{p['ticker']} ({p['weight_pct']}% веса, {p['risk_contrib_pct']}% риска, бета {p['beta']})"
        for p in positions_table[:10]
    )
    overlaps = [h for h in composition.get("top_holdings", []) if h.get("overlap")]
    ov_str = ", ".join(f"{h['ticker']} ({h['total_pct']}%)" for h in overlaps[:3]) or "нет"
    twins_str = ", ".join(f"{x['a']}-{x['b']} ({x['corr']})" for x in corr_info.get("twins", [])[:2]) or "нет"
    b_lbl = bench_info["label"]
    p_lbl = metrics["period_label"]

    prompt = (
        "Ты опытный риск-аналитик инвестиционного сообщества. Проанализируй портфель инвестора строго по фактам "
        "(без индивидуальных инвест-рекомендаций и призывов купить/продать конкретные тикеры).\n"
        f"Состав: {pos_str}\n"
        f"Эталон сравнения: {b_lbl}. Фактический период расчёта: {p_lbl}.\n"
        f"Метрики ({p_lbl}): CAGR {metrics['cagr_pct']}% ({b_lbl}: {metrics['bench_cagr_pct']}%), "
        f"Бета {metrics['beta']}, Sharpe {metrics['sharpe']} ({b_lbl}: {metrics['bench_sharpe']}), "
        f"Макс. просадка {metrics['max_drawdown_pct']}%, восстановление: {recovery['label']}, "
        f"Доля Tech: {metrics['effective_tech_pct']}%, Доля кэша: {composition['cash_weight_pct']}%, "
        f"Сквозной P/E: {composition.get('portfolio_pe') or 'н/д'}, "
        f"Див./проц. доходность: {composition['div_yield_pct']}%, TER: {composition['ter_pct']}%, "
        f"Эффект. число активов: {corr_info['effective_n']} из {corr_info['actual_n']}.\n"
        f"Скрытые пересечения ETF: {ov_str}. Синхронные пары: {twins_str}.\n"
        "Верни строго JSON с тремя полями на русском языке (живо, конкретно, по 1–2 предложения в каждом):\n"
        '{"strength": "Главная сильная сторона этого портфеля с опорой на цифры", '
        '"blind_spot": "Главное слепое пятно или скрытый риск (концентрация, ставка, валюта, кэш, пересечения)", '
        '"stress_idea": "Что именно стоит проверить в режиме «Было → Стало» (например, добавление класса активов или снижение перекоса)"}'
    )

    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.35,
            "maxOutputTokens": 650,
            "responseMimeType": "application/json",
        },
    }

    try:
        resp = requests.post(
            url,
            headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
            json=payload,
            timeout=9,
        )
        if not resp.ok:
            return None
        data = resp.json()
        text = (
            data.get("candidates", [{}])[0]
            .get("content", {})
            .get("parts", [{}])[0]
            .get("text", "")
            .strip()
        )
        if not text:
            return None
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE).strip()
        parsed = json.loads(text)
        if all(isinstance(parsed.get(k), str) and parsed[k].strip() for k in ("strength", "blind_spot", "stress_idea")):
            out = {
                "strength": parsed["strength"].strip(),
                "blind_spot": parsed["blind_spot"].strip(),
                "stress_idea": parsed["stress_idea"].strip(),
            }
            with _get_conn() as conn:
                conn.execute(
                    """
                    INSERT INTO ai_cache (cache_key, updated_ts, payload)
                    VALUES (?, ?, ?)
                    ON CONFLICT(cache_key) DO UPDATE SET
                        updated_ts = excluded.updated_ts,
                        payload = excluded.payload
                    """,
                    (cache_key, time.time(), json.dumps(out, ensure_ascii=False)),
                )
            return out
    except Exception:
        pass
    return None


def calc_capture_ratios(port_daily: pd.Series, bench_daily: pd.Series) -> tuple[float, float]:
    """Считает Upside и Downside Capture Ratio по месячным доходностям."""
    df = pd.DataFrame({"p": port_daily, "b": bench_daily})
    monthly = (1 + df).groupby(df.index.to_period("M")).prod() - 1

    up = monthly[monthly["b"] > 0]
    down = monthly[monthly["b"] < 0]

    if len(up) > 0:
        up_p = (1 + up["p"]).prod() ** (12 / len(up)) - 1
        up_b = (1 + up["b"]).prod() ** (12 / len(up)) - 1
        upside = float((up_p / up_b) * 100) if up_b != 0 else 100.0
    else:
        upside = 100.0

    if len(down) > 0:
        dn_p = (1 + down["p"]).prod() ** (12 / len(down)) - 1
        dn_b = (1 + down["b"]).prod() ** (12 / len(down)) - 1
        downside = float((dn_p / dn_b) * 100) if dn_b != 0 else 100.0
    else:
        downside = 100.0

    return round(upside, 0), round(downside, 0)


def build_growth_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
    start_amount: float = 10000.0,
) -> dict:
    """Строит облегчённый ряд роста $10 000 (портфель vs бенчмарк) для SVG-графика."""
    p_wealth = start_amount * (1 + port_ret).cumprod()
    b_wealth = start_amount * (1 + bench_ret).cumprod()

    dates_all = [start_date] + list(p_wealth.index)
    p_vals_all = [start_amount] + [float(v) for v in p_wealth.values]
    b_vals_all = [start_amount] + [float(v) for v in b_wealth.values]

    n = len(dates_all)
    max_pts = 65
    if n > max_pts:
        idxs = sorted(set(np.linspace(0, n - 1, max_pts, dtype=int).tolist()))
    else:
        idxs = list(range(n))

    dates_out = [dates_all[i].strftime("%m.%Y") for i in idxs]
    p_out = [round(p_vals_all[i], 0) for i in idxs]
    b_out = [round(b_vals_all[i], 0) for i in idxs]

    return {
        "dates": dates_out,
        "portfolio": p_out,
        "benchmark": b_out,
        "sp500": b_out,
        "start_amount": int(start_amount),
        "port_end": int(round(p_vals_all[-1], 0)),
        "bench_end": int(round(b_vals_all[-1], 0)),
        "sp500_end": int(round(b_vals_all[-1], 0)),
        "period_years": round(len(port_ret) / 252, 1),
    }


def build_drawdown_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
) -> dict:
    """Строит ряд просадок «Под водой» (в %) с bucket-min, чтобы точное дно просадки не терялось."""
    p_wealth = (1 + port_ret).cumprod()
    b_wealth = (1 + bench_ret).cumprod()

    p_dd = ((p_wealth / p_wealth.cummax()) - 1.0) * 100.0
    b_dd = ((b_wealth / b_wealth.cummax()) - 1.0) * 100.0

    dates_all = [start_date] + list(p_dd.index)
    p_all = np.array([0.0] + [float(v) for v in p_dd.values], dtype=float)
    b_all = np.array([0.0] + [float(v) for v in b_dd.values], dtype=float)

    n = len(dates_all)
    max_pts = 65
    if n > max_pts:
        edges = np.linspace(0, n, max_pts + 1, dtype=int)
        dates_out = []
        p_out = []
        b_out = []
        for k in range(max_pts):
            lo, hi = int(edges[k]), int(edges[k + 1])
            if hi <= lo:
                continue
            p_slice = p_all[lo:hi]
            b_slice = b_all[lo:hi]
            min_idx = lo + int(np.argmin(p_slice))
            dates_out.append(dates_all[min_idx].strftime("%m.%Y"))
            p_out.append(round(float(np.min(p_slice)), 1))
            b_out.append(round(float(np.min(b_slice)), 1))
        dates_out[-1] = dates_all[-1].strftime("%m.%Y")
        p_out[-1] = round(float(p_all[-1]), 1)
        b_out[-1] = round(float(b_all[-1]), 1)
    else:
        dates_out = [d.strftime("%m.%Y") for d in dates_all]
        p_out = [round(float(v), 1) for v in p_all]
        b_out = [round(float(v), 1) for v in b_all]

    return {
        "dates": dates_out,
        "portfolio": p_out,
        "benchmark": b_out,
        "port_mdd": round(float(np.min(p_all)), 1),
        "bench_mdd": round(float(np.min(b_all)), 1),
        "current_dd": round(float(p_all[-1]), 1),
        "period_years": round(len(port_ret) / 252, 1),
    }


def _attach_virtual_cash_series(df: pd.DataFrame, cash_tickers: list[str]) -> pd.DataFrame:
    """Добавляет синтетические ценовые ряды для виртуального кэша на даты df."""
    if not cash_tickers:
        return df
    out = df.copy()
    n = len(out.index)
    t_steps = np.arange(n, dtype=float)
    for ct in cash_tickers:
        rate = VIRTUAL_CASH[ct]["annual_rate"]
        if rate == 0.0:
            out[ct] = 100.0
        else:
            daily_factor = (1.0 + rate) ** (1.0 / 252.0)
            out[ct] = 100.0 * (daily_factor ** t_steps)
    return out


def _analyze_portfolio_core(
    positions: list[dict],
    benchmark: str = "SPY",
    risk_free_rate: float = 0.04,
) -> dict:
    if not positions:
        raise ValueError("Портфель пуст.")

    bench_key = (benchmark or "SPY").strip().upper()
    if bench_key not in BENCHMARKS:
        bench_key = "SPY"
    bench_info = BENCHMARKS[bench_key]
    bench_ticker = bench_info["ticker"]
    bench_label = bench_info["label"]

    merged: dict[str, float] = {}
    for p in positions:
        sym = p["ticker"].strip().upper()
        w = float(p["weight"])
        if w <= 0:
            raise ValueError("Вес каждой бумаги должен быть больше 0.")
        merged[sym] = merged.get(sym, 0.0) + w

    tickers = list(merged.keys())
    raw_weights = np.array([merged[t] for t in tickers], dtype=float)
    weights = raw_weights / raw_weights.sum()

    metas = {t: get_asset_meta(t) for t in tickers}
    real_tickers = [t for t in tickers if t not in VIRTUAL_CASH]
    cash_tickers = [t for t in tickers if t in VIRTUAL_CASH]
    proxies = list({m["proxy"] for m in metas.values() if m["proxy"] not in VIRTUAL_CASH})

    all_needed = list(set(real_tickers + [bench_ticker, "SPY"] + proxies))
    prices_full = download_close_prices(all_needed, start="1999-12-01")

    missing = [t for t in real_tickers if t not in prices_full.columns or prices_full[t].dropna().empty]
    if missing:
        raise ValueError(f"Не найдены данные по тикерам: {', '.join(missing)}")

    target_start = prices_full.index.max() - pd.DateOffset(years=5)
    cols_needed = list(dict.fromkeys(real_tickers + [bench_ticker]))
    recent_market = prices_full.loc[prices_full.index >= target_start, cols_needed].ffill().dropna()
    if len(recent_market) < 60:
        raise ValueError("Слишком короткая общая история торгов (< 60 дней) для точного расчёта.")

    actual_start = recent_market.index[0]
    limiting_ticker = None
    if (actual_start - target_start).days > 35 and real_tickers:
        latest_first = None
        for t in real_tickers:
            first_dt = prices_full[t].first_valid_index()
            if first_dt is not None and (latest_first is None or first_dt > latest_first):
                latest_first = first_dt
                limiting_ticker = t

    recent_prices = _attach_virtual_cash_series(recent_market, cash_tickers)

    rets = recent_prices.pct_change().dropna()
    asset_rets = rets[tickers]
    bench_ret = rets[bench_ticker]
    port_ret = pd.Series(asset_rets.values @ weights, index=rets.index)

    n_days = len(port_ret)
    period_years = round(n_days / 252, 1)
    period_label = "5л" if period_years >= 4.8 else f"{period_years}г"

    chart_data = build_growth_chart(port_ret, bench_ret, recent_prices.index[0])
    drawdown_data = build_drawdown_chart(port_ret, bench_ret, recent_prices.index[0])

    # Таблица доходности по годам: 5 последних полных календарных лет + текущий YTD
    latest_market_dt = prices_full.index.max()
    is_latest_ytd = (latest_market_dt.month < 12 or latest_market_dt.day < 25)
    last_full_year = int(latest_market_dt.year) - 1 if is_latest_ytd else int(latest_market_dt.year)
    annual_start = pd.Timestamp(year=last_full_year - 5, month=12, day=20)
    annual_market = prices_full.loc[prices_full.index >= annual_start, cols_needed].ffill().dropna()
    if len(annual_market) >= 2:
        annual_prices = _attach_virtual_cash_series(annual_market, cash_tickers)
        annual_rets = annual_prices.pct_change().dropna()
        annual_port_ret = pd.Series(annual_rets[tickers].values @ weights, index=annual_rets.index)
        annual_bench_ret = annual_rets[bench_ticker]
        annual_returns = calc_annual_returns(annual_port_ret, annual_bench_ret)
    else:
        annual_returns = []

    recovery_stats = calc_recovery_stats(port_ret)
    corr_info = calc_correlation_pairs(asset_rets, tickers, weights, metas)

    var_m = float(np.var(bench_ret, ddof=1))
    port_vol = float(port_ret.std() * np.sqrt(252))
    bench_vol = float(bench_ret.std() * np.sqrt(252))

    if port_vol > 1e-9 and var_m > 0:
        cov_pm = float(np.cov(port_ret, bench_ret)[0, 1])
        port_beta = cov_pm / var_m
        corr_bench = float(port_ret.corr(bench_ret))
        if math.isnan(corr_bench):
            corr_bench = 0.0
    else:
        port_beta = 0.0
        corr_bench = 0.0

    port_cagr = float((1 + port_ret).prod() ** (252 / n_days) - 1)
    bench_cagr = float((1 + bench_ret).prod() ** (252 / n_days) - 1)

    alpha = float(port_cagr - (risk_free_rate + port_beta * (bench_cagr - risk_free_rate)))
    sharpe = float((port_cagr - risk_free_rate) / port_vol) if port_vol > 1e-6 else 0.0
    bench_sharpe = float((bench_cagr - risk_free_rate) / bench_vol) if bench_vol > 1e-6 else 0.0

    downside = np.minimum(0, port_ret - risk_free_rate / 252)
    downside_dev = float(np.sqrt(np.mean(downside ** 2)) * np.sqrt(252))
    sortino = float((port_cagr - risk_free_rate) / downside_dev) if downside_dev > 1e-6 else 0.0

    port_mdd = max_drawdown(port_ret)
    bench_mdd = max_drawdown(bench_ret)
    upside_cap, downside_cap = calc_capture_ratios(port_ret, bench_ret)

    monthly_ret = (1 + port_ret).rolling(21).apply(np.prod, raw=True).dropna() - 1
    var_95 = np.percentile(monthly_ret, 5)
    expected_shortfall_95 = float(monthly_ret[monthly_ret <= var_95].mean())

    cov_matrix = asset_rets.cov().values * 252
    port_var = float(weights.T @ cov_matrix @ weights)
    if port_var > 1e-10:
        marginal_risk = cov_matrix @ weights
        pcr = (weights * marginal_risk) / port_var
    else:
        pcr = np.zeros(len(tickers), dtype=float)

    positions_table = []
    for i, t in enumerate(tickers):
        m = metas[t]
        if m.get("is_cash"):
            a_beta = 0.0
            a_vol_pct = 0.0
        else:
            a_ret = asset_rets[t]
            a_beta = float(np.cov(a_ret, bench_ret)[0, 1] / var_m) if var_m > 0 else 1.0
            a_vol_pct = float(a_ret.std() * np.sqrt(252) * 100)
        profile, factor = classify_position(m, a_beta, a_vol_pct)
        positions_table.append({
            "ticker": t,
            "name": m["name"],
            "weight_pct": round(float(weights[i] * 100), 1),
            "risk_contrib_pct": round(float(pcr[i] * 100), 1),
            "beta": round(a_beta, 2),
            "vol_pct": round(a_vol_pct, 1),
            "profile": profile,
            "factor": factor,
            "is_etf": m["is_etf"],
            "is_cash": m.get("is_cash", False),
            "broad": m["broad"],
            "ter": m.get("ter", 0.0),
            "div_yield": m.get("div_yield", 0.0),
        })
    positions_table.sort(key=lambda x: (x["risk_contrib_pct"], x["weight_pct"]), reverse=True)

    lookthrough_sectors: dict[str, float] = {}
    direct_tech_pct = 0.0
    etf_tech_pct = 0.0

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100)
        m = metas[t]
        for sec_en, sec_share in m["sectors"].items():
            sec_ru = SECTOR_RU.get(sec_en, sec_en)
            contrib = w_pct * sec_share
            lookthrough_sectors[sec_ru] = lookthrough_sectors.get(sec_ru, 0.0) + contrib
            if sec_en == "Technology":
                if m["is_etf"]:
                    etf_tech_pct += contrib
                else:
                    direct_tech_pct += contrib

    sectors_breakdown = {
        k: round(v, 1) for k, v in sorted(lookthrough_sectors.items(), key=lambda x: x[1], reverse=True) if v >= 0.5
    }
    effective_tech_pct = round(direct_tech_pct + etf_tech_pct, 1)

    composition = calc_composition_xray(tickers, weights, metas, port_cagr, bench_pe=bench_info["pe"])
    style_box = calc_style_box(tickers, weights, metas)

    broad_etf_weight = float(
        sum(
            weights[i]
            for i, t in enumerate(tickers)
            if metas[t]["broad"] and not metas[t].get("defensive") and not metas[t].get("is_cash")
        ) * 100
    )
    defensive_and_cash_weight = float(
        sum(
            weights[i]
            for i, t in enumerate(tickers)
            if metas[t].get("defensive") or metas[t].get("is_cash")
        ) * 100
    )
    single_stocks = [
        (t, float(weights[i] * 100))
        for i, t in enumerate(tickers)
        if not metas[t]["is_etf"] and not metas[t].get("is_cash")
    ]
    single_stocks.sort(key=lambda x: x[1], reverse=True)
    single_stock_total = sum(w for _, w in single_stocks)
    top_single_ticker, top_single_w = single_stocks[0] if single_stocks else ("", 0.0)
    top_risk_pos = positions_table[0]

    if composition["cash_weight_pct"] >= 99.5:
        conc_text = (
            "Портфель полностью состоит из кэша и/или инструментов денежного рынка. "
            "Рыночный риск акций отсутствует, но капитал не участвует в долгосрочном росте рынка и подвержен инфляции."
        )
    elif top_single_w >= 25:
        top_single_risk = next(p["risk_contrib_pct"] for p in positions_table if p["ticker"] == top_single_ticker)
        conc_text = (
            f"На отдельные акции приходится {single_stock_total:.0f}% портфеля, а крупнейшая ставка — "
            f"{top_single_ticker} ({top_single_w:.1f}% веса, но {top_single_risk:.1f}% общего риска). "
            f"Такая доля в одной компании создаёт заметный корпоративный риск: слабый отчёт одного эмитента сильно ударит по результату."
        )
    elif broad_etf_weight >= 50:
        conc_text = (
            f"Широкие индексные фонды акций занимают {broad_etf_weight:.0f}% портфеля — внутри них уже сотни компаний, "
            f"что страхует от проблем отдельных эмитентов. При этом главный источник колебаний сейчас — "
            f"{top_risk_pos['ticker']} (даёт {top_risk_pos['risk_contrib_pct']:.1f}% всего риска)."
        )
    elif not single_stocks:
        conc_text = (
            f"Портфель полностью собран из фондов и/или защитных инструментов "
            f"(широкие индексы акций: {broad_etf_weight:.0f}%, защитные классы и кэш: {defensive_and_cash_weight:.0f}%). "
            f"Корпоративный риск отдельных компаний отсутствует; главный драйвер волатильности — "
            f"{top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% риска)."
        )
    elif single_stock_total >= 70 and len(single_stocks) <= 5:
        conc_text = (
            f"Портфель состоит преимущественно из узкого круга отдельных акций ({single_stock_total:.0f}% в {len(single_stocks)} компаниях). "
            f"Главный генератор риска — {top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% риска). "
            f"Без индексного ядра портфель сильнее зависит от новостей по конкретным компаниям."
        )
    else:
        conc_text = (
            f"На отдельные акции приходится {single_stock_total:.0f}% портфеля (крупнейшая — {top_single_ticker}, {top_single_w:.1f}%), "
            f"широкие индексы акций занимают {broad_etf_weight:.0f}%, защитные активы и кэш — {defensive_and_cash_weight:.0f}%. "
            f"Основную волатильность задаёт {top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% общего риска)."
        )

    tech_detail = f"({direct_tech_pct:.1f}% напрямую + {etf_tech_pct:.1f}% внутри ETF)" if etf_tech_pct > 0.5 and direct_tech_pct > 0.5 else ""
    if effective_tech_pct >= 48:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}. "
            f"В самом S&P 500 технологии занимают ~32%. У вас сильный перевес в Tech: "
            f"на буме ИИ и роста это даёт ускорение, но при ротации рынка из техсектора просадка будет заметно глубже индекса."
        )
    elif effective_tech_pct >= 38:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail} — это умеренный перевес над весом в S&P 500 (~32%). "
            f"Портфель делает дополнительную ставку на техсектор: в фазе роста это помогает обгонять рынок, но повышает чувствительность к коррекциям в IT."
        )
    elif effective_tech_pct >= 26:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, что близко к весу в S&P 500 (~32%). "
            f"Портфель сбалансирован по отраслям и не делает избыточной ставки на один сектор."
        )
    else:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, что заметно ниже доли в S&P 500 (~32%). "
            f"Такой перекос в сторону традиционной экономики, защитных активов или кэша смягчает падения техгигантов, но может отставать на бычьем рынке."
        )

    crisis_results = []
    for c in CRISES:
        window = prices_full.loc[c["start"]:c["end"]]
        if "SPY" not in window.columns or window["SPY"].dropna().empty:
            continue
        spy_ret = window["SPY"].dropna().pct_change().dropna()

        b_col = window[bench_ticker].dropna() if bench_ticker in window.columns else pd.Series(dtype=float)
        if len(b_col) >= len(spy_ret) * 0.8:
            ref_ret = b_col.pct_change().reindex(spy_ret.index).fillna(0.0)
            c_bench_label = bench_info["short"]
            c_bench_fallback = False
        else:
            ref_ret = spy_ret
            c_bench_label = "S&P 500"
            c_bench_fallback = (bench_ticker != "SPY")

        ref_dd = max_drawdown(ref_ret)
        synth_port_ret = pd.Series(0.0, index=spy_ret.index)
        used_proxy = False

        for i, t in enumerate(tickers):
            m = metas[t]
            if m.get("is_cash"):
                daily_r = ((1.0 + m["annual_rate"]) ** (1.0 / 252.0) - 1.0) if m["annual_rate"] > 0 else 0.0
                r = pd.Series(daily_r, index=spy_ret.index)
            else:
                col = window[t].dropna() if t in window.columns else pd.Series(dtype=float)
                if len(col) >= len(spy_ret) * 0.8:
                    r = col.pct_change().reindex(spy_ret.index).fillna(0.0)
                else:
                    used_proxy = True
                    proxy_ticker = m["proxy"]
                    p_col = window[proxy_ticker].dropna() if proxy_ticker in window.columns else pd.Series(dtype=float)
                    if len(p_col) >= len(spy_ret) * 0.5:
                        p_ret = p_col.pct_change().reindex(spy_ret.index).fillna(0.0)
                    elif m.get("defensive"):
                        p_ret = pd.Series(0.0, index=spy_ret.index)
                    else:
                        p_ret = spy_ret

                    if m.get("defensive"):
                        r = p_ret
                    else:
                        a_beta = next(item["beta"] for item in positions_table if item["ticker"] == t)
                        scale = float(np.clip(a_beta, 0.75, 1.55))
                        r = p_ret * scale
            synth_port_ret += r * weights[i]

        port_dd = max_drawdown(synth_port_ret)
        crisis_results.append({
            "name": c["name"],
            "benchmark_dd_pct": round(ref_dd * 100, 1),
            "sp500_dd_pct": round(ref_dd * 100, 1),
            "benchmark_label": c_bench_label,
            "bench_fallback": c_bench_fallback,
            "portfolio_dd_pct": round(port_dd * 100, 1),
            "used_proxy": used_proxy,
        })

    drop_10 = round(port_beta * 10, 1)
    if port_beta > 1.15:
        beta_text = (
            f"Агрессивный профиль (бета {port_beta:.2f} к {bench_label}): при падении эталона на 10% модель ожидает просадку около {drop_10:.1f}%. "
            f"За период ({period_label}) портфель забирал {upside_cap:.0f}% роста {bench_label} в плюсовые месяцы и ловил {downside_cap:.0f}% его падений в минусовые."
        )
    elif port_beta < 0.85:
        beta_text = (
            f"Спокойный профиль (бета {port_beta:.2f} к {bench_label}): при коррекции эталона на 10% ожидаемая просадка составит около {drop_10:.1f}%. "
            f"За период ({period_label}) портфель забирал {upside_cap:.0f}% роста {bench_label}, но ловил лишь {downside_cap:.0f}% его падений."
        )
    else:
        beta_text = (
            f"Портфель движется в ритме {bench_label} (бета {port_beta:.2f}, корреляция {corr_bench:.2f}). "
            f"В растущие месяцы он забирал {upside_cap:.0f}% роста эталона, а в падающие — {downside_cap:.0f}% его снижения."
        )

    if sharpe > bench_sharpe + 0.1 and alpha > 0:
        verdict = (
            f"Риск оправдан доходностью (Risk-Adjusted выше {bench_label}): при волатильности {port_vol*100:.1f}% "
            f"портфель обгонял эталон на {((port_cagr - bench_cagr)*100):+.1f}% годовых "
            f"(альфа {alpha*100:+.1f}%, Sharpe {sharpe:.2f} против {bench_sharpe:.2f}, макс. просадка за {period_label}: {port_mdd*100:.1f}%)."
        )
    elif sharpe < bench_sharpe - 0.1:
        verdict = (
            f"Риск оплачивается хуже {bench_label}: Sharpe портфеля ({sharpe:.2f}) ниже, чем у эталона ({bench_sharpe:.2f}), "
            f"а максимальная просадка за {period_label} достигала {port_mdd*100:.1f}% против {bench_mdd*100:.1f}%. "
            f"Подумайте о снижении доли наиболее волатильных позиций с высоким вкладом в риск."
        )
    else:
        verdict = (
            f"Сбалансированный профиль на уровне {bench_label}: Sharpe {sharpe:.2f} против {bench_sharpe:.2f} "
            f"(альфа {alpha*100:+.1f}%, макс. просадка за {period_label}: {port_mdd*100:.1f}%). Риск в целом соответствует получаемой доходности."
        )

    metrics_dict = {
        "beta": round(port_beta, 2),
        "alpha_pct": round(alpha * 100, 1),
        "cagr_pct": round(port_cagr * 100, 1),
        "bench_cagr_pct": round(bench_cagr * 100, 1),
        "volatility_pct": round(port_vol * 100, 1),
        "bench_volatility_pct": round(bench_vol * 100, 1),
        "sharpe": round(sharpe, 2),
        "bench_sharpe": round(bench_sharpe, 2),
        "sortino": round(sortino, 2),
        "expected_shortfall_95_pct": round(expected_shortfall_95 * 100, 1),
        "max_drawdown_pct": round(port_mdd * 100, 1),
        "bench_max_drawdown_pct": round(bench_mdd * 100, 1),
        "upside_capture_pct": int(upside_cap),
        "downside_capture_pct": int(downside_cap),
        "correlation": round(corr_bench, 2),
        "effective_tech_pct": effective_tech_pct,
        "direct_tech_pct": round(direct_tech_pct, 1),
        "etf_tech_pct": round(etf_tech_pct, 1),
        "effective_n": corr_info["effective_n"],
        "actual_n": corr_info["actual_n"],
        "period_years": period_years,
        "period_label": period_label,
        "limiting_ticker": limiting_ticker,
        "period_start": actual_start.strftime("%m.%Y"),
        "period_end": recent_prices.index[-1].strftime("%m.%Y"),
    }

    health_passport = calc_health_passport(
        metrics_dict,
        composition,
        sectors_breakdown,
        positions_table,
        corr_info,
        broad_etf_weight,
        defensive_and_cash_weight,
    )

    optimization = calc_max_sharpe_optimization(
        asset_rets,
        tickers,
        weights,
        metas,
        risk_free_rate=risk_free_rate,
        stock_cap=0.30,
        etf_cap=0.65,
    )

    ai_review = _generate_portfolio_ai_review(
        positions_table, metrics_dict, composition, corr_info, recovery_stats, bench_info
    )

    return {
        "benchmark": {
            "code": bench_key,
            "label": bench_label,
            "short": bench_info["short"],
        },
        "metrics": metrics_dict,
        "health_passport": health_passport,
        "style_box": style_box,
        "optimization": optimization,
        "chart": chart_data,
        "drawdown_chart": drawdown_data,
        "annual_returns": annual_returns,
        "recovery": recovery_stats,
        "correlations": corr_info,
        "composition": composition,
        "ai_review": ai_review,
        "explanations": {
            "beta": beta_text,
            "concentration": conc_text,
            "tech_breadth": tech_text,
            "verdict": verdict,
        },
        "sectors": sectors_breakdown,
        "crises": crisis_results,
        "positions": positions_table,
    }


def analyze_portfolio(
    positions: list[dict],
    benchmark: str = "SPY",
    risk_free_rate: float = 0.04,
) -> dict:
    with _CALC_SEM:
        try:
            return _analyze_portfolio_core(
                positions,
                benchmark=benchmark,
                risk_free_rate=risk_free_rate,
            )
        finally:
            gc.collect()