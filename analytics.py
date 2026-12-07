from datetime import datetime, timedelta, timezone
import gc
import hashlib
import json
import logging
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

logger = logging.getLogger(__name__)

DB_PATH = Path(__file__).resolve().parent / "cache.db"
_CALC_SEM = threading.Semaphore(2)
META_SCHEMA_VERSION = 5

# Склейка разных классов акций одной компании для Look-Through пересечений
SHARE_CLASS_ALIASES = {
    "GOOG": "GOOGL",
    "BRK.B": "BRK-B",
    "BRK-A": "BRK-B",
    "BRK.A": "BRK-B",
}

# Валюты, в которых котировка приходит в 1/100 основной единицы (пенсы, центы, агорот)
MINOR_UNIT_MAP = {
    "GBp": ("GBP", 100.0),
    "ZAc": ("ZAR", 100.0),
    "ILa": ("ILS", 100.0),
    "ILA": ("ILS", 100.0),
}
MINOR_UNIT_CURRENCIES = set(MINOR_UNIT_MAP.keys())

# Прямые пары Yahoo Finance (сколько USD за 1 единицу валюты -> умножаем)
DIRECT_USD_FX = {
    "EUR": "EURUSD=X",
    "GBP": "GBPUSD=X",
    "AUD": "AUDUSD=X",
    "NZD": "NZDUSD=X",
}

# Обратные пары Yahoo Finance (сколько единиц валюты за 1 USD -> делим)
INVERSE_USD_FX = {
    "JPY": "JPY=X",
    "CHF": "CHF=X",
    "CAD": "CAD=X",
    "HKD": "HKD=X",
    "CNY": "CNY=X",
    "CNH": "CNH=X",
    "SEK": "SEK=X",
    "NOK": "NOK=X",
    "DKK": "DKK=X",
    "SGD": "SGD=X",
    "KRW": "KRW=X",
    "TWD": "TWD=X",
    "INR": "INR=X",
    "BRL": "BRL=X",
    "MXN": "MXN=X",
    "ZAR": "ZAR=X",
    "ILS": "ILS=X",
    "PLN": "PLN=X",
    "TRY": "TRY=X",
    "KZT": "KZT=X",
}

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
    "Communication Services": "SPY",
    "Financial Services": "XLF",
    "Healthcare": "XLV",
    "Energy": "XLE",
    "Consumer Cyclical": "XLY",
    "Consumer Defensive": "XLP",
    "Industrials": "XLI",
    "Utilities": "XLU",
    "Basic Materials": "XLB",
    "Real Estate": "IYR",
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


def _is_non_us_ticker(ticker: str) -> bool:
    """Возвращает True для бумаг с не-американских бирж (суффикс .L, .IL, .DE, .HK, .T и т.д.)."""
    return ticker not in VIRTUAL_CASH and "." in ticker


def _get_fx_conversion_spec(price_currency: str) -> tuple[float, str | None, str]:
    """
    Возвращает (divisor, fx_ticker, op) для перевода цены актива в USD:
    - divisor = 100.0 для минорных единиц (GBp, ZAc, ILa), иначе 1.0;
    - op = 'mul' (умножение на прямой курс), 'div' (деление на обратный курс) или 'none' (уже USD).
    """
    raw = (price_currency or "USD").strip()
    if not raw:
        return 1.0, None, "none"

    if raw in MINOR_UNIT_MAP:
        major, divisor = MINOR_UNIT_MAP[raw]
    else:
        major, divisor = raw.upper(), 1.0

    if major == "USD" or len(major) != 3 or not major.isalpha():
        return divisor, None, "none"

    if major in DIRECT_USD_FX:
        return divisor, DIRECT_USD_FX[major], "mul"
    if major in INVERSE_USD_FX:
        return divisor, INVERSE_USD_FX[major], "div"
    return divisor, f"{major}=X", "div"


def _convert_prices_to_usd(
    prices_df: pd.DataFrame,
    real_tickers: list[str],
    metas: dict[str, dict],
) -> pd.DataFrame:
    """Приводит ценовые ряды всех не-долларовых активов портфеля к USD."""
    out = prices_df.copy()
    for t in real_tickers:
        if t not in out.columns:
            continue
        raw_curr = str(metas[t].get("price_currency") or "USD").strip()
        divisor, fx_ticker, op = _get_fx_conversion_spec(raw_curr)
        if divisor != 1.0:
            out[t] = out[t] / divisor
        if fx_ticker and fx_ticker in out.columns:
            fx_s = out[fx_ticker].where(out[fx_ticker] > 0).ffill().bfill()
            if not fx_s.dropna().empty:
                if op == "mul":
                    out[t] = out[t] * fx_s
                elif op == "div":
                    out[t] = out[t] / fx_s
            else:
                logger.warning("Empty FX series %s for %s (%s); keeping local currency", fx_ticker, t, raw_curr)
        elif fx_ticker:
            logger.warning("FX pair %s unavailable for %s (%s); keeping local currency", fx_ticker, t, raw_curr)
    return out


def _map_country_to_geo(country: str | None, ticker: str) -> str:
    t = ticker.upper()
    c = (country or "").strip().lower()

    if t in ("KSPI",) or (t.endswith(".IL") and any(k in t for k in ("HSBK", "KAP", "AIRA"))):
        return "KZ"
    if "kazakh" in c:
        return "KZ"

    if c:
        if "united states" in c or c in ("us", "usa"):
            return "US"
        em_keywords = (
            "china", "taiwan", "india", "brazil", "mexico", "korea", "turkey",
            "south africa", "hong kong", "indonesia", "vietnam", "saudi",
            "united arab emirates", "poland", "chile", "argentina", "thailand",
            "malaysia", "philippines",
        )
        if any(k in c for k in em_keywords):
            return "EM"
        return "Developed"

    # Фоллбэк по суффиксу биржи, если Yahoo не вернул поле country
    if "." not in t:
        return "US"

    suffix = "." + t.rsplit(".", 1)[-1]
    if suffix in (".HK", ".SS", ".SZ", ".TW", ".NS", ".BO", ".KS", ".KQ", ".SA", ".MX", ".JK", ".BK", ".IS", ".IL"):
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
            s = s[s > 0]
            if upd == today and not s.empty:
                cached_series[t] = s
            else:
                if not s.empty:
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
                            s = s[s > 0]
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
        except Exception as e:
            logger.warning("Price download error for %s: %s", to_fetch, e)

    for t in to_fetch:
        if t not in cached_series and t in stale_backup:
            cached_series[t] = stale_backup[t]

    if not cached_series:
        raise ValueError("Не удалось загрузить котировки. Проверьте тикеры или интернет.")

    return pd.DataFrame(cached_series).sort_index()


def _parse_yf_fundamentals(info: dict, is_etf: bool = False) -> tuple[float | None, float | None, float | None]:
    """Извлекает (market_cap_b, pe, div_yield_pct) из yf.Ticker().info без x100-искажений."""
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
    raw_curr = str(info.get("currency") or "USD").strip()
    try:
        # 1. Надёжнее всего: trailingAnnualDividendYield (Yahoo отдаёт как долю: 0.0125 = 1.25%)
        tady = info.get("trailingAnnualDividendYield")
        if tady is not None:
            v = float(tady)
            if 0.0 < v <= 0.25:
                div_val = round(v * 100.0, 2)

        # 2. Для ETF/фондов: поле yield (обычно также приходит как доля: 0.015 = 1.5%)
        if div_val is None and is_etf and info.get("yield") is not None:
            v = float(info["yield"])
            if 0.0 < v <= 0.25:
                div_val = round(v * 100.0, 2)

        # 3. Расчёт напрямую из dividendRate / price (пропускаем минорные валюты вроде GBp)
        if div_val is None and raw_curr not in MINOR_UNIT_CURRENCIES:
            rate = info.get("dividendRate") or info.get("trailingAnnualDividendRate")
            price = info.get("regularMarketPrice") or info.get("previousClose") or info.get("navPrice")
            if rate is not None and price is not None and float(price) > 0:
                ratio = float(rate) / float(price)
                if 0.0 <= ratio <= 0.25:
                    div_val = round(ratio * 100.0, 2)

        # 4. Фоллбэк: dividendYield в актуальных версиях yfinance приходит уже в процентах (0.45 = 0.45%)
        if div_val is None and info.get("dividendYield") is not None:
            dy = float(info["dividendYield"])
            if 0.0 <= dy <= 25.0:
                div_val = round(dy, 2)
    except Exception:
        pass

    return mcap_b, pe_val, div_val


def _parse_yf_ter(info: dict) -> float:
    """Извлекает годовую комиссию ETF/фонда (в %) с разделением процентных и долевых полей Yahoo."""
    try:
        # netExpenseRatio в Yahoo Finance приходит уже в процентах (0.03 = 0.03%)
        ner = info.get("netExpenseRatio")
        if ner is not None:
            v = float(ner)
            if 0.0 <= v <= 5.0:
                return round(v, 2)

        # annualReportExpenseRatio / totalExpenseRatio обычно приходят в долях (0.0003 = 0.03%)
        arer = info.get("annualReportExpenseRatio") or info.get("totalExpenseRatio")
        if arer is not None:
            v = float(arer)
            if 0.0 <= v <= 0.05:
                return round(v * 100.0, 2)
            if 0.05 < v <= 5.0:
                return round(v, 2)
    except Exception:
        pass
    return 0.25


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
            "price_currency": "USD",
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
            "price_currency": "USD",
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
            and "price_currency" in parsed_meta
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
            live_mcap, live_pe, live_div = _parse_yf_fundamentals(yf_info, is_etf=False)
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
            "price_currency": "USD",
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

    if not info.get("sector") and str(info.get("quoteType") or "").upper() not in ("ETF", "MUTUALFUND"):
        fallback = _fetch_search_meta_fallback(t)
        if fallback:
            info = {**fallback, **{k: v for k, v in info.items() if v}}

    if not info and stale_meta:
        return stale_meta

    quote_type = str(info.get("quoteType") or "EQUITY").upper()
    is_etf = quote_type in ("ETF", "MUTUALFUND")
    sector_en = info.get("sector") or ("Other" if not is_etf else "ETF")
    name = info.get("shortName") or info.get("longName") or t

    live_mcap, pe_val, live_div = _parse_yf_fundamentals(info, is_etf=is_etf)
    market_cap_b = live_mcap or 0.0
    div_val = live_div if live_div is not None else 0.0
    ter_val = _parse_yf_ter(info) if is_etf else 0.0

    raw_curr = str(info.get("currency") or "USD").strip()
    display_curr = MINOR_UNIT_MAP[raw_curr][0] if raw_curr in MINOR_UNIT_MAP else raw_curr.upper()
    style_key = None

    if is_etf:
        etf_cls = _classify_unknown_etf(name, display_curr)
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
        currency_lbl = "USD (выручка KZT)" if geo_code == "KZ" else display_curr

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
        "price_currency": raw_curr,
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


def calc_expected_shortfall_95(port_ret: pd.Series) -> float:
    """Считает Expected Shortfall (95%) по непересекающимся календарным месяцам."""
    if port_ret.empty:
        return 0.0
    grouped = port_ret.groupby(port_ret.index.to_period("M"))
    counts = grouped.size()
    cal_monthly = (1 + port_ret).groupby(port_ret.index.to_period("M")).prod() - 1.0
    if (counts >= 8).sum() >= 6:
        cal_monthly = cal_monthly[counts >= 8]

    if len(cal_monthly) >= 6:
        vals = np.sort(cal_monthly.values)
        tail_n = max(1, int(math.ceil(len(vals) * 0.05)))
        return float(vals[:tail_n].mean())

    n_blocks = len(port_ret) // 21
    if n_blocks >= 2:
        blocks = [float((1 + port_ret.iloc[i * 21 : (i + 1) * 21]).prod() - 1.0) for i in range(n_blocks)]
        return float(min(blocks))
    return float((1 + port_ret).prod() - 1.0)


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
                canon = SHARE_CLASS_ALIASES.get(h_sym, h_sym)
                etf_map[canon] = etf_map.get(canon, 0.0) + w_pct * h_share
        else:
            canon = SHARE_CLASS_ALIASES.get(t, t)
            direct_map[canon] = direct_map.get(canon, 0.0) + w_pct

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
    unprofitable_eq_w = 0.0
    for i, t in enumerate(tickers):
        m = metas[t]
        w = float(weights[i])
        sectors = m.get("sectors") or {}
        is_non_equity = (
            m.get("is_cash")
            or m.get("defensive")
            or "Bonds" in sectors
            or "Gold / Commodities" in sectors
            or "Crypto" in sectors
        )
        if is_non_equity:
            continue
        pe_v = m.get("pe")
        if pe_v and pe_v > 0:
            pe_w_sum += w
            inv_pe_sum += w / pe_v
        else:
            unprofitable_eq_w += w

    portfolio_pe = round(pe_w_sum / inv_pe_sum, 1) if (pe_w_sum >= 0.05 and inv_pe_sum > 0) else None
    pe_unprofitable_pct = round(unprofitable_eq_w * 100.0, 1)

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

    # Исторический CAGR уже очищен от комиссий ETF (auto_adjust=True), поэтому сравниваем с валовой ставкой (net + TER)
    if ter_pct <= 0.0:
        fee_drag_10y_10k = 0
    else:
        net_r = float(np.clip(port_cagr, 0.02, 0.12))
        gross_r = net_r + ter_pct / 100.0
        val_gross_10y = 10000.0 * ((1.0 + gross_r) ** 10)
        val_net_10y = 10000.0 * ((1.0 + net_r) ** 10)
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
        "pe_unprofitable_pct": pe_unprofitable_pct,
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

    # 2. Диверсификация (широкие индексные ETF учитывают внутреннее число эмитентов)
    actual_n = max(1, int(corr_info["actual_n"]))
    eff_n = float(corr_info["effective_n"])
    top_sec = max(sectors_breakdown.values()) if sectors_breakdown else 100.0
    top_hold = composition["top_holdings"][0]["total_pct"] if composition.get("top_holdings") else 0.0

    eff_n_adj = eff_n + (broad_etf_weight / 100.0) * 2.5
    div_eff_part = np.clip((eff_n_adj / 4.0) * 55.0, 10.0, 55.0)
    div_sec_part = np.clip((1.0 - max(0.0, top_sec - 25.0) / 75.0) * 25.0, 0.0, 25.0)
    div_hold_part = np.clip((1.0 - max(0.0, top_hold - 12.0) / 50.0) * 20.0, 0.0, 20.0)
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
    risk_asset_rets: pd.DataFrame,
    risk_ann: float,
    calendar_years: float,
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    risk_free_rate: float = 0.04,
    stock_cap: float = 0.30,
    etf_cap: float = 0.65,
) -> dict | None:
    """
    Автооптимизатор весов по геометрическому Max Sharpe Ratio (с защитой Israelsen при CAGR <= rf):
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
        scale = risky_budget / float(np.sum(ub))
        ub = np.minimum(ub * scale + 0.02, risky_budget)
        cap_relaxed = True

    ub = np.maximum(ub, lb + 1e-4)

    R = asset_rets[tickers].values
    cov_all = risk_asset_rets[tickers].cov().values * risk_ann

    base_cash_vec = np.zeros(len(tickers), dtype=float)
    for i in cash_idx:
        base_cash_vec[i] = float(weights[i])

    def _full_w(w_r: np.ndarray) -> np.ndarray:
        fw = base_cash_vec.copy()
        for pos, idx in enumerate(risky_idx):
            fw[idx] = w_r[pos]
        return fw

    def _eval_portfolio(fw: np.ndarray) -> tuple[float, float, float, float, float]:
        p_daily = R @ fw
        one_plus = np.maximum(1.0 + p_daily, 1e-6)
        cagr = math.exp(float(np.sum(np.log(one_plus))) / calendar_years) - 1.0
        p_risk = risk_asset_rets[tickers].values @ fw
        vol = float(np.std(p_risk, ddof=1) * math.sqrt(risk_ann)) if len(p_risk) > 1 else 0.0
        excess = cagr - risk_free_rate
        sharpe = (excess / vol) if vol > 1e-6 else 0.0
        score = (excess / vol) if (excess >= 0.0 and vol > 1e-6) else (excess * max(vol, 1e-6))
        mdd = max_drawdown(pd.Series(p_daily, index=asset_rets.index))
        return cagr, vol, sharpe, score, mdd

    def _obj_and_grad(w_r: np.ndarray) -> tuple[float, np.ndarray]:
        fw = _full_w(w_r)
        p_daily = R @ fw
        one_plus = np.maximum(1.0 + p_daily, 1e-6)
        log_wealth = float(np.sum(np.log(one_plus)))
        cagr = math.exp(log_wealth / calendar_years) - 1.0
        grad_cagr = ((1.0 + cagr) / calendar_years) * (R.T @ (1.0 / one_plus))

        var = float(fw @ cov_all @ fw)
        vol = math.sqrt(max(var, 1e-10))
        grad_vol = (cov_all @ fw) / vol

        excess = cagr - risk_free_rate
        if excess >= 0.0:
            score = excess / vol
            grad_full = (grad_cagr / vol) - (excess / (vol * vol)) * grad_vol
        else:
            # Модифицированный Sharpe (Israelsen): при отрицательной сверхдоходности штрафуем рост волатильности
            score = excess * vol
            grad_full = (grad_cagr * vol) + (excess * grad_vol)
        return score, grad_full[risky_idx]

    rng = np.random.default_rng(42)
    starts = [
        _project_box_simplex(np.array([weights[i] for i in risky_idx], dtype=float), lb, ub, risky_budget),
        _project_box_simplex(np.full(k, risky_budget / k, dtype=float), lb, ub, risky_budget),
    ]
    best_rand_w = starts[0]
    best_rand_sc = -1e9
    for _ in range(300):
        cand = rng.dirichlet(np.ones(k)) * risky_budget
        cand = _project_box_simplex(cand, lb, ub, risky_budget)
        sc, _ = _obj_and_grad(cand)
        if sc > best_rand_sc:
            best_rand_sc = sc
            best_rand_w = cand
    starts.append(best_rand_w)

    best_w_r = starts[0]
    best_sc = -1e9

    for w0 in starts:
        w = w0.copy()
        sc, g = _obj_and_grad(w)
        step = 0.25
        for _ in range(140):
            improved = False
            cur_step = step
            for _ in range(12):
                w_new = _project_box_simplex(w + cur_step * g, lb, ub, risky_budget)
                sc_new, g_new = _obj_and_grad(w_new)
                if sc_new > sc + 1e-7:
                    w, sc, g = w_new, sc_new, g_new
                    step = min(0.5, cur_step * 1.25)
                    improved = True
                    break
                cur_step *= 0.5
            if not improved:
                break
        if sc > best_sc:
            best_sc = sc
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
    cur_cagr, cur_vol, cur_sharpe, cur_score, cur_mdd = _eval_portfolio(weights)
    opt_cagr, opt_vol, opt_sharpe, opt_score, opt_mdd = _eval_portfolio(opt_w_clean)

    # Гарантируем, что оптимизатор никогда не предложит портфель хуже текущего
    if opt_score <= cur_score + 1e-6:
        pct_arr = np.round(weights * 100.0, 1)
        residual_cur = round(100.0 - float(np.sum(pct_arr)), 1)
        if abs(residual_cur) >= 0.05:
            largest_idx = int(np.argmax(pct_arr))
            pct_arr[largest_idx] = round(max(0.1, pct_arr[largest_idx] + residual_cur), 1)
        opt_cagr, opt_vol, opt_sharpe, opt_score, opt_mdd = cur_cagr, cur_vol, cur_sharpe, cur_score, cur_mdd
        already_optimal = True
    else:
        if opt_cagr > risk_free_rate:
            already_optimal = (opt_sharpe - cur_sharpe) < 0.02
        else:
            already_optimal = (opt_score - cur_score) < 0.002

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
        "already_optimal": already_optimal,
        "negative_excess": bool(opt_cagr <= risk_free_rate),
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
            "maxOutputTokens": 1500,
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "OBJECT",
                "properties": {
                    "strength": {"type": "STRING"},
                    "blind_spot": {"type": "STRING"},
                    "stress_idea": {"type": "STRING"},
                },
                "required": ["strength", "blind_spot", "stress_idea"],
            },
        },
    }

    try:
        resp = requests.post(
            url,
            headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
            json=payload,
            timeout=12,
        )
        if not resp.ok:
            logger.warning("Gemini API HTTP %s: %s", resp.status_code, resp.text[:300])
            return None

        data = resp.json()
        candidates = data.get("candidates") or []
        if not candidates:
            logger.warning("Gemini API returned no candidates: %s", str(data)[:300])
            return None

        parts = candidates[0].get("content", {}).get("parts") or []
        text_parts = [
            p.get("text", "")
            for p in parts
            if isinstance(p, dict) and not p.get("thought") and isinstance(p.get("text"), str)
        ]
        text = "".join(text_parts).strip()
        if not text:
            logger.warning("Gemini API returned empty text (finishReason=%s)", candidates[0].get("finishReason"))
            return None

        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE).strip()
        start_idx, end_idx = text.find("{"), text.rfind("}")
        if start_idx != -1 and end_idx > start_idx:
            text = text[start_idx : end_idx + 1]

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
        logger.warning("Gemini JSON missing required fields: %s", text[:300])
    except Exception as e:
        logger.warning("Gemini review error: %s", e)
    return None


def calc_capture_ratios(port_daily: pd.Series, bench_daily: pd.Series) -> tuple[float, float]:
    """Считает Upside и Downside Capture Ratio по геометрическим среднемесячным доходностям."""
    df = pd.DataFrame({"p": port_daily, "b": bench_daily}).dropna()
    if df.empty:
        return 100.0, 100.0

    grouped = df.groupby(df.index.to_period("M"))
    counts = grouped.size()
    monthly = (1 + df).groupby(df.index.to_period("M")).prod() - 1.0
    if (counts >= 5).sum() >= 6:
        monthly = monthly[counts >= 5]

    up = monthly[monthly["b"] > 0]
    down = monthly[monthly["b"] < 0]

    if len(up) > 0:
        up_p = float((1 + up["p"]).prod() ** (1.0 / len(up)) - 1.0)
        up_b = float((1 + up["b"]).prod() ** (1.0 / len(up)) - 1.0)
        upside = float((up_p / up_b) * 100.0) if abs(up_b) > 1e-6 else 100.0
    else:
        upside = 100.0

    if len(down) > 0:
        dn_p = float((1 + down["p"]).prod() ** (1.0 / len(down)) - 1.0)
        dn_b = float((1 + down["b"]).prod() ** (1.0 / len(down)) - 1.0)
        downside = float((dn_p / dn_b) * 100.0) if abs(dn_b) > 1e-6 else 100.0
    else:
        downside = 100.0

    upside = float(np.clip(upside, -300.0, 400.0))
    downside = float(np.clip(downside, -300.0, 400.0))
    return round(upside, 0), round(downside, 0)


def build_growth_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
    start_amount: float = 10000.0,
    period_years: float | None = None,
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

    years_val = period_years if period_years is not None else round((dates_all[-1] - dates_all[0]).days / 365.25, 1)

    return {
        "dates": dates_out,
        "portfolio": p_out,
        "benchmark": b_out,
        "sp500": b_out,
        "start_amount": int(start_amount),
        "port_end": int(round(p_vals_all[-1], 0)),
        "bench_end": int(round(b_vals_all[-1], 0)),
        "sp500_end": int(round(b_vals_all[-1], 0)),
        "period_years": years_val,
    }


def build_drawdown_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
    period_years: float | None = None,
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

    years_val = period_years if period_years is not None else round((dates_all[-1] - dates_all[0]).days / 365.25, 1)

    return {
        "dates": dates_out,
        "portfolio": p_out,
        "benchmark": b_out,
        "port_mdd": round(float(np.min(p_all)), 1),
        "bench_mdd": round(float(np.min(b_all)), 1),
        "current_dd": round(float(p_all[-1]), 1),
        "period_years": years_val,
    }


def _attach_virtual_cash_series(df: pd.DataFrame, cash_tickers: list[str]) -> pd.DataFrame:
    """Добавляет синтетические ценовые ряды для виртуального кэша по календарным дням."""
    if not cash_tickers:
        return df
    out = df.copy()
    days_elapsed = (out.index - out.index[0]).days.astype(float)
    for ct in cash_tickers:
        rate = VIRTUAL_CASH[ct]["annual_rate"]
        if rate == 0.0:
            out[ct] = 100.0
        else:
            out[ct] = 100.0 * ((1.0 + rate) ** (days_elapsed / 365.25))
    return out


def _calc_relative_beta(asset_s: pd.Series, ref_s: pd.Series, use_weekly: bool) -> float:
    """Считает бету актива к выбранному прокси/SPY независимо от эталона пользователя."""
    pair = pd.concat([asset_s.rename("a"), ref_s.rename("r")], axis=1).dropna()
    if use_weekly:
        pair_w = pair.resample("W-FRI").last().dropna()
        if len(pair_w) >= 26:
            pair = pair_w
    rets_p = pair.pct_change().dropna()
    if len(rets_p) < 20:
        return 1.0
    var_r = float(np.var(rets_p["r"], ddof=1))
    if var_r <= 1e-10:
        return 1.0
    cov_ar = float(np.cov(rets_p["a"], rets_p["r"])[0, 1])
    b = cov_ar / var_r
    return 1.0 if math.isnan(b) else float(b)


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

    # Собираем необходимые валютные пары для приведения всех бумаг к USD
    fx_tickers: list[str] = []
    for t in real_tickers:
        _, fx_sym, _ = _get_fx_conversion_spec(metas[t].get("price_currency", "USD"))
        if fx_sym:
            fx_tickers.append(fx_sym)

    all_needed = list(set(real_tickers + [bench_ticker, "SPY"] + proxies + fx_tickers))
    prices_full = download_close_prices(all_needed, start="1999-12-01")

    missing = [t for t in real_tickers if t not in prices_full.columns or prices_full[t].dropna().empty]
    if missing:
        raise ValueError(f"Не найдены данные по тикерам: {', '.join(missing)}")

    # Конвертируем все не-долларовые активы в USD (с учётом пенсов GBp и др.)
    prices_full = _convert_prices_to_usd(prices_full, real_tickers, metas)

    bench_series_full = prices_full[bench_ticker].dropna()
    if bench_series_full.empty:
        raise ValueError(f"Не найдены данные по эталону {bench_ticker}.")
    bench_dates_full = bench_series_full.index

    # Защита от устаревших/делистинговых бумаг: не дорисовываем >5 дней пустых хвостов
    common_end = bench_dates_full[-1]
    for t in real_tickers:
        lv = prices_full[t].last_valid_index()
        if lv is not None and (common_end - lv).days > 5:
            common_end = lv

    bench_dates = bench_dates_full[bench_dates_full <= common_end]
    target_start = common_end - pd.DateOffset(years=5)
    cols_needed = list(dict.fromkeys(real_tickers + [bench_ticker]))

    # Выравниваем котировки строго по торговому календарю эталона США (лимит переноса праздников — 5 дней)
    aligned_market = prices_full[cols_needed].ffill(limit=5).reindex(bench_dates)
    recent_market = aligned_market.loc[aligned_market.index >= target_start].dropna()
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

    calendar_years = max(0.15, (recent_prices.index[-1] - recent_prices.index[0]).days / 365.25)
    period_years = round(calendar_years, 1)
    period_label = "5л" if period_years >= 4.8 else f"{period_years}г"

    # При наличии бумаг с зарубежных бирж (.L, .IL, .DE и др.) переводим риск-метрики на недельный шаг,
    # чтобы разница часовых поясов не занижала бету, корреляцию и ковариацию.
    has_non_us_exchange = any(_is_non_us_ticker(t) for t in real_tickers)
    weekly_prices = recent_prices.resample("W-FRI").last().dropna()
    weekly_rets = weekly_prices.pct_change().dropna()
    use_weekly_risk = has_non_us_exchange and len(weekly_rets) >= 26

    if use_weekly_risk:
        risk_asset_rets = weekly_rets[tickers]
        risk_bench_ret = weekly_rets[bench_ticker]
        risk_port_ret = pd.Series(risk_asset_rets.values @ weights, index=weekly_rets.index)
        risk_ann = 52.0
    else:
        risk_asset_rets = asset_rets
        risk_bench_ret = bench_ret
        risk_port_ret = port_ret
        risk_ann = 252.0

    chart_data = build_growth_chart(port_ret, bench_ret, recent_prices.index[0], period_years=period_years)
    drawdown_data = build_drawdown_chart(port_ret, bench_ret, recent_prices.index[0], period_years=period_years)

    # Таблица доходности по годам: 5 последних полных календарных лет + текущий YTD
    is_latest_ytd = (common_end.month < 12 or common_end.day < 25)
    last_full_year = int(common_end.year) - 1 if is_latest_ytd else int(common_end.year)
    annual_start = pd.Timestamp(year=last_full_year - 5, month=12, day=20)
    annual_market = aligned_market.loc[aligned_market.index >= annual_start].dropna()
    if len(annual_market) >= 2:
        annual_prices = _attach_virtual_cash_series(annual_market, cash_tickers)
        annual_rets = annual_prices.pct_change().dropna()
        annual_port_ret = pd.Series(annual_rets[tickers].values @ weights, index=annual_rets.index)
        annual_bench_ret = annual_rets[bench_ticker]
        annual_returns = calc_annual_returns(annual_port_ret, annual_bench_ret)
    else:
        annual_returns = []

    recovery_stats = calc_recovery_stats(port_ret)
    corr_info = calc_correlation_pairs(risk_asset_rets, tickers, weights, metas)

    var_m = float(np.var(risk_bench_ret, ddof=1))
    port_vol = float(risk_port_ret.std() * np.sqrt(risk_ann))
    bench_vol = float(risk_bench_ret.std() * np.sqrt(risk_ann))

    if port_vol > 1e-9 and var_m > 0:
        cov_pm = float(np.cov(risk_port_ret, risk_bench_ret)[0, 1])
        port_beta = cov_pm / var_m
        corr_bench = float(risk_port_ret.corr(risk_bench_ret))
        if math.isnan(corr_bench):
            corr_bench = 0.0
    else:
        port_beta = 0.0
        corr_bench = 0.0

    port_cagr = float((1 + port_ret).prod() ** (1.0 / calendar_years) - 1)
    bench_cagr = float((1 + bench_ret).prod() ** (1.0 / calendar_years) - 1)

    alpha = float(port_cagr - (risk_free_rate + port_beta * (bench_cagr - risk_free_rate)))
    sharpe = float((port_cagr - risk_free_rate) / port_vol) if port_vol > 1e-6 else 0.0
    bench_sharpe = float((bench_cagr - risk_free_rate) / bench_vol) if bench_vol > 1e-6 else 0.0

    downside = np.minimum(0, risk_port_ret - risk_free_rate / risk_ann)
    downside_dev = float(np.sqrt(np.mean(downside ** 2)) * np.sqrt(risk_ann))
    sortino = float((port_cagr - risk_free_rate) / downside_dev) if downside_dev > 1e-6 else 0.0

    port_mdd = max_drawdown(port_ret)
    bench_mdd = max_drawdown(bench_ret)
    upside_cap, downside_cap = calc_capture_ratios(port_ret, bench_ret)
    expected_shortfall_95 = calc_expected_shortfall_95(port_ret)

    cov_matrix = risk_asset_rets.cov().values * risk_ann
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
            a_ret = risk_asset_rets[t]
            a_beta = float(np.cov(a_ret, risk_bench_ret)[0, 1] / var_m) if var_m > 0 else 1.0
            a_vol_pct = float(a_ret.std() * np.sqrt(risk_ann) * 100)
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

    # Относительные беты каждого актива к его прокси и к SPY (не зависят от выбранного эталона)
    spy_recent_idx = recent_market.index
    proxy_cols = [c for c in dict.fromkeys(real_tickers + ["SPY"] + proxies) if c in prices_full.columns]
    recent_for_proxy = prices_full[proxy_cols].ffill(limit=5).reindex(spy_recent_idx)

    # Модель DCA (привязана строго к S&P 500 и реальным ставкам кэша, не зависит от выбранного эталона)
    cash_w = float(sum(weights[i] for i, t in enumerate(tickers) if metas[t].get("is_cash")))
    cash_contrib_rate = float(
        sum(weights[i] * float(metas[t]["annual_rate"] or 0.0) for i, t in enumerate(tickers) if metas[t].get("is_cash"))
    )
    risky_w = max(0.0, 1.0 - cash_w)

    if risky_w < 0.005:
        port_beta_spy = 0.0
        dca_base_rate = cash_contrib_rate
        dca_vol = 0.0
    else:
        if bench_ticker == "SPY":
            port_beta_spy = port_beta
            port_alpha_spy = alpha
        elif "SPY" in recent_for_proxy.columns and not recent_for_proxy["SPY"].dropna().empty:
            spy_s = recent_for_proxy["SPY"].dropna()
            spy_daily_r = spy_s.pct_change().dropna()
            if use_weekly_risk:
                spy_risk_r = spy_s.resample("W-FRI").last().dropna().pct_change().dropna()
            else:
                spy_risk_r = spy_daily_r
            aligned_spy = pd.concat([risk_port_ret.rename("p"), spy_risk_r.rename("s")], axis=1).dropna()
            var_spy = float(np.var(aligned_spy["s"], ddof=1)) if len(aligned_spy) > 10 else 0.0
            if var_spy > 1e-10 and port_vol > 1e-9:
                port_beta_spy = float(np.cov(aligned_spy["p"], aligned_spy["s"])[0, 1] / var_spy)
            else:
                port_beta_spy = port_beta
            spy_cagr = float((1 + spy_daily_r).prod() ** (1.0 / calendar_years) - 1) if len(spy_daily_r) > 0 else bench_cagr
            port_alpha_spy = float(port_cagr - (risk_free_rate + port_beta_spy * (spy_cagr - risk_free_rate)))
        else:
            port_beta_spy = port_beta
            port_alpha_spy = alpha

        alpha_adj_spy = float(np.clip(port_alpha_spy * 0.20, -0.03, 0.03))
        arith_exp = cash_contrib_rate + risky_w * risk_free_rate + port_beta_spy * 0.055 + alpha_adj_spy
        dca_base_rate = float(np.clip(arith_exp - 0.5 * (port_vol ** 2), -0.05, 0.15))
        dca_vol = port_vol

    dca_model = {
        "base_rate": round(dca_base_rate, 4),
        "vol": round(dca_vol, 4),
        "beta_spy": round(port_beta_spy, 2),
    }

    beta_to_proxy: dict[str, float] = {}
    beta_to_spy: dict[str, float] = {}
    for t in real_tickers:
        m = metas[t]
        if m.get("defensive"):
            beta_to_proxy[t] = 1.0
            beta_to_spy[t] = 1.0
            continue
        p_t = m["proxy"]
        t_non_us = _is_non_us_ticker(t)
        if p_t == t or p_t not in recent_for_proxy.columns:
            beta_to_proxy[t] = 1.0
        else:
            raw_bp = _calc_relative_beta(recent_for_proxy[t], recent_for_proxy[p_t], use_weekly=t_non_us)
            beta_to_proxy[t] = float(np.clip(raw_bp, 0.65, 1.45))

        if "SPY" in recent_for_proxy.columns and t != "SPY":
            raw_bs = _calc_relative_beta(recent_for_proxy[t], recent_for_proxy["SPY"], use_weekly=t_non_us)
            beta_to_spy[t] = float(np.clip(raw_bs, 0.65, 1.50))
        else:
            beta_to_spy[t] = 1.0

    crisis_results = []
    for c in CRISES:
        window = prices_full.loc[c["start"]:c["end"]]
        if "SPY" not in window.columns or window["SPY"].dropna().empty:
            continue
        spy_col = window["SPY"].dropna()
        spy_idx = spy_col.index
        spy_ret = spy_col.pct_change().dropna()
        if spy_ret.empty:
            continue

        b_col = window[bench_ticker].dropna() if bench_ticker in window.columns else pd.Series(dtype=float)
        if len(b_col) >= len(spy_col) * 0.8:
            ref_ret = b_col.reindex(spy_idx).ffill(limit=5).pct_change().reindex(spy_ret.index).fillna(0.0)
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
                if len(col) >= len(spy_col) * 0.8:
                    r = window[t].ffill(limit=5).reindex(spy_idx).pct_change().reindex(spy_ret.index).fillna(0.0)
                else:
                    used_proxy = True
                    proxy_ticker = m["proxy"]
                    p_col = window[proxy_ticker].dropna() if proxy_ticker in window.columns else pd.Series(dtype=float)
                    if len(p_col) >= len(spy_col) * 0.8:
                        p_ret = window[proxy_ticker].ffill(limit=5).reindex(spy_idx).pct_change().reindex(spy_ret.index).fillna(0.0)
                        scale = 1.0 if m.get("defensive") else beta_to_proxy.get(t, 1.0)
                        r = (p_ret * scale).clip(lower=-0.95)
                    elif m.get("defensive"):
                        r = pd.Series(0.0, index=spy_ret.index)
                    else:
                        scale = beta_to_spy.get(t, 1.0)
                        r = (spy_ret * scale).clip(lower=-0.95)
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
        risk_asset_rets,
        risk_ann,
        calendar_years,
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
        "dca_model": dca_model,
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