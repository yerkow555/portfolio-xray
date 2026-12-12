from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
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
_PRUNE_LOCK = threading.Lock()
_last_prune_ts = 0.0

META_SCHEMA_VERSION = 8  # v8: улучшенный парсинг UCITS/бондов/стран, санитизация котировок, ^IRX

# Нормализация тикеров на входе под формат Yahoo Finance
INPUT_TICKER_ALIASES = {
    "BRK.B": "BRK-B",
    "BRK.A": "BRK-A",
    "BF.B": "BF-B",
    "BF.A": "BF-A",
}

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

REBALANCE_MODES = {
    "annual": {"code": "annual", "label": "Ежегодная ребалансировка", "short": "Ребаланс 1р/год"},
    "none": {"code": "none", "label": "Без ребалансировки (Buy & Hold)", "short": "Buy & Hold"},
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
        "name": "Денежный рынок USD (T-Bills)",
        "short_name": "Денежный рынок",
        "annual_rate": 0.04,
        "div_yield": 4.0,
        "role": "Денежный рынок (T-Bills)",
        "profile": "Фонд денежного рынка / 3M US T-Bills (^IRX)",
        "currency": "Денежный рынок USD (T-Bills)",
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

YF_SECTOR_KEY_MAP = {
    "technology": "Technology",
    "communication_services": "Communication Services",
    "financial_services": "Financial Services",
    "healthcare": "Healthcare",
    "energy": "Energy",
    "consumer_cyclical": "Consumer Cyclical",
    "consumer_defensive": "Consumer Defensive",
    "industrials": "Industrials",
    "utilities": "Utilities",
    "basic_materials": "Basic Materials",
    "realestate": "Real Estate",
    "real_estate": "Real Estate",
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

COUNTRY_RU = {
    "US": "США",
    "CA": "Канада",
    "MX": "Мексика",
    "BR": "Бразилия",
    "AR": "Аргентина",
    "CL": "Чили",
    "CO": "Колумбия",
    "PE": "Перу",
    "UY": "Уругвай",
    "GB": "Великобритания",
    "IE": "Ирландия",
    "FR": "Франция",
    "DE": "Германия",
    "NL": "Нидерланды",
    "CH": "Швейцария",
    "ES": "Испания",
    "IT": "Италия",
    "SE": "Швеция",
    "NO": "Норвегия",
    "FI": "Финляндия",
    "DK": "Дания",
    "BE": "Бельгия",
    "AT": "Австрия",
    "LU": "Люксембург",
    "PT": "Португалия",
    "GR": "Греция",
    "PL": "Польша",
    "TR": "Турция",
    "KZ": "Казахстан",
    "CN": "Китай",
    "HK": "Гонконг",
    "TW": "Тайвань",
    "KR": "Юж. Корея",
    "JP": "Япония",
    "IN": "Индия",
    "SG": "Сингапур",
    "AU": "Австралия",
    "NZ": "Нов. Зеландия",
    "SA": "Сауд. Аравия",
    "AE": "ОАЭ",
    "IL": "Израиль",
    "ZA": "ЮАР",
    "ID": "Индонезия",
    "TH": "Таиланд",
    "MY": "Малайзия",
    "VN": "Вьетнам",
    "PH": "Филиппины",
}

COUNTRY_NAME_TO_ISO = {
    "united states": "US",
    "usa": "US",
    "us": "US",
    "canada": "CA",
    "mexico": "MX",
    "brazil": "BR",
    "argentina": "AR",
    "chile": "CL",
    "colombia": "CO",
    "peru": "PE",
    "uruguay": "UY",
    "united kingdom": "GB",
    "uk": "GB",
    "great britain": "GB",
    "ireland": "IE",
    "france": "FR",
    "germany": "DE",
    "netherlands": "NL",
    "switzerland": "CH",
    "spain": "ES",
    "italy": "IT",
    "sweden": "SE",
    "norway": "NO",
    "finland": "FI",
    "denmark": "DK",
    "belgium": "BE",
    "austria": "AT",
    "luxembourg": "LU",
    "portugal": "PT",
    "greece": "GR",
    "poland": "PL",
    "turkey": "TR",
    "türkiye": "TR",
    "kazakhstan": "KZ",
    "china": "CN",
    "hong kong": "HK",
    "taiwan": "TW",
    "south korea": "KR",
    "korea": "KR",
    "republic of korea": "KR",
    "japan": "JP",
    "india": "IN",
    "singapore": "SG",
    "australia": "AU",
    "new zealand": "NZ",
    "saudi arabia": "SA",
    "united arab emirates": "AE",
    "israel": "IL",
    "south africa": "ZA",
    "indonesia": "ID",
    "thailand": "TH",
    "malaysia": "MY",
    "vietnam": "VN",
    "philippines": "PH",
}

SUFFIX_TO_ISO = {
    ".T": "JP",
    ".L": "GB",
    ".DE": "DE",
    ".F": "DE",
    ".PA": "FR",
    ".SW": "CH",
    ".AS": "NL",
    ".MI": "IT",
    ".MC": "ES",
    ".ST": "SE",
    ".CO": "DK",
    ".OL": "NO",
    ".HE": "FI",
    ".BR": "BE",
    ".VI": "AT",
    ".WA": "PL",
    ".IS": "TR",
    ".TO": "CA",
    ".V": "CA",
    ".AX": "AU",
    ".NZ": "NZ",
    ".HK": "HK",
    ".SS": "CN",
    ".SZ": "CN",
    ".TW": "TW",
    ".TWO": "TW",
    ".KS": "KR",
    ".KQ": "KR",
    ".NS": "IN",
    ".BO": "IN",
    ".SA": "BR",
    ".MX": "MX",
    ".SI": "SG",
    ".TA": "IL",
    ".JO": "ZA",
    ".JK": "ID",
    ".BK": "TH",
    ".KL": "MY",
}

STYLE_CELL_KEYS = (
    "large_value", "large_blend", "large_growth",
    "mid_value", "mid_blend", "mid_growth",
    "small_value", "small_blend", "small_growth",
)

CRISES = [
    {"id": "dotcom", "name": "Пузырь доткомов (2000–2002)", "start": "2000-03-01", "end": "2002-10-15"},
    {"id": "gfc", "name": "Мировой фин. кризис (2008–2009)", "start": "2007-10-01", "end": "2009-03-15"},
    {"id": "covid", "name": "Обвал COVID-19 (2020)", "start": "2020-02-15", "end": "2020-04-01"},
    {"id": "rates2022", "name": "Цикл ставок ФРС (2022)", "start": "2022-01-01", "end": "2022-12-31"},
]


@contextmanager
def _db_conn():
    """Гарантированно закрывает соединение SQLite после каждой операции (без утечек дескрипторов)."""
    conn = sqlite3.connect(DB_PATH, timeout=15)
    try:
        conn.execute("PRAGMA busy_timeout=15000;")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_cache_db() -> None:
    with _db_conn() as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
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


def _maybe_prune_cache() -> None:
    """Раз в 6 часов удаляет устаревшие записи из cache.db, чтобы база не разрасталась на диске."""
    global _last_prune_ts
    now = time.time()
    if now - _last_prune_ts < 6 * 3600:
        return
    with _PRUNE_LOCK:
        if now - _last_prune_ts < 6 * 3600:
            return
        _last_prune_ts = now
    try:
        price_cut = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
        meta_cut = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%d")
        ai_cut = now - 45 * 86400
        with _db_conn() as conn:
            conn.execute("DELETE FROM price_cache WHERE updated_at < ?", (price_cut,))
            conn.execute("DELETE FROM meta_cache WHERE updated_at < ?", (meta_cut,))
            conn.execute("DELETE FROM ai_cache WHERE updated_ts < ?", (ai_cut,))
    except Exception as e:
        logger.warning("Cache prune warning: %s", e)


init_cache_db()


def _is_non_us_ticker(ticker: str) -> bool:
    """Возвращает True для бумаг с не-американских бирж (суффикс .L, .IL, .DE, .HK, .T и т.д.)."""
    return ticker not in VIRTUAL_CASH and "." in ticker and not ticker.endswith("-USD")


def _sanitize_price_series(s: pd.Series, ticker: str) -> pd.Series:
    """
    Очищает ряд цен от типичных артефактов Yahoo Finance:
    - 100-кратные скачки GBp/GBP (пенсы vs фунты на LSE) на 1–5 дней;
    - изолированные единичные выбросы > 10x / < 0.1x от локальной медианы.
    """
    if s is None or len(s) < 7 or ticker.startswith("^") or ticker.endswith("=X"):
        return s

    clean = s.copy()
    med = clean.rolling(7, center=True, min_periods=3).median()
    ratio = clean / med.replace(0, np.nan)

    # 1. Явные 100x глюки (GBp/GBP и аналоги)
    mask_100_up = (ratio >= 50.0) & (ratio <= 180.0)
    mask_100_dn = (ratio >= 0.005) & (ratio <= 0.02)
    if mask_100_up.any():
        clean.loc[mask_100_up] = clean.loc[mask_100_up] / 100.0
        logger.warning("Sanitized %d 100x upward price glitches for %s", int(mask_100_up.sum()), ticker)
    if mask_100_dn.any():
        clean.loc[mask_100_dn] = clean.loc[mask_100_dn] * 100.0
        logger.warning("Sanitized %d 100x downward price glitches for %s", int(mask_100_dn.sum()), ticker)

    # 2. Остаточные экстремальные 1-дневные выбросы (>10x или <0.1x), возвращающиеся к норме
    med2 = clean.rolling(5, center=True, min_periods=3).median()
    ratio2 = clean / med2.replace(0, np.nan)
    bad = (ratio2 > 10.0) | (ratio2 < 0.1)
    if bad.any():
        clean.loc[bad] = med2.loc[bad]
        logger.warning("Sanitized %d extreme price outliers for %s", int(bad.sum()), ticker)

    return clean[clean > 0]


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
) -> tuple[pd.DataFrame, list[str]]:
    """Приводит ценовые ряды всех не-долларовых активов к USD и возвращает список предупреждений при сбое FX."""
    out = prices_df.copy()
    fx_warnings: list[str] = []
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
                fx_warnings.append(f"Не удалось загрузить курс {fx_ticker} для {t} — расчёт по нему выполнен в {raw_curr}.")
        elif fx_ticker:
            logger.warning("FX pair %s unavailable for %s (%s); keeping local currency", fx_ticker, t, raw_curr)
            fx_warnings.append(f"Курс {fx_ticker} недоступен для {t} — расчёт по нему выполнен в {raw_curr}.")
    return out, fx_warnings


def _compute_mcap_usd_b(meta: dict, prices_df: pd.DataFrame) -> float:
    """Переводит капитализацию акции из локальной валюты листинга в млрд USD."""
    raw_b = float(meta.get("market_cap_b") or 0.0)
    if raw_b <= 0.0 or meta.get("is_etf") or meta.get("is_cash"):
        return raw_b
    raw_curr = str(meta.get("price_currency") or "USD").strip()
    _, fx_ticker, op = _get_fx_conversion_spec(raw_curr)
    if not fx_ticker or op == "none":
        return raw_b
    if fx_ticker in prices_df.columns:
        fx_valid = prices_df[fx_ticker].where(prices_df[fx_ticker] > 0).dropna()
        if not fx_valid.empty:
            rate = float(fx_valid.iloc[-1])
            if op == "mul":
                return round(raw_b * rate, 1)
            if op == "div" and rate > 0:
                return round(raw_b / rate, 1)
    return raw_b


def _map_country_to_geo(country: str | None, ticker: str) -> str:
    t = ticker.upper()
    c = (country or "").strip().lower()

    if "kazakh" in c or t == "KSPI" or (t.endswith(".IL") and any(k in t for k in ("HSBK", "KAP", "AIRA"))):
        return "KZ"

    if c:
        if "united states" in c or c in ("us", "usa"):
            return "US"
        em_keywords = (
            "china", "taiwan", "india", "brazil", "mexico", "korea", "turkey",
            "south africa", "hong kong", "indonesia", "vietnam", "saudi",
            "united arab emirates", "poland", "chile", "argentina", "uruguay",
            "colombia", "peru", "thailand", "malaysia", "philippines", "kazakhstan",
        )
        if any(k in c for k in em_keywords):
            return "EM"
        return "Developed"

    if "." not in t:
        return "US"

    suffix = "." + t.rsplit(".", 1)[-1]
    if suffix in (".HK", ".SS", ".SZ", ".TW", ".NS", ".BO", ".KS", ".KQ", ".SA", ".MX", ".JK", ".BK", ".IS", ".IL"):
        return "EM"
    return "Developed"


def _map_country_to_iso(country: str | None, ticker: str) -> str:
    """Определяет 2-буквенный ISO-код страны акции по Yahoo info['country'] или суффиксу биржи."""
    t = ticker.upper()
    c = (country or "").strip().lower()

    if "kazakh" in c or t == "KSPI" or (t.endswith(".IL") and any(k in t for k in ("HSBK", "KAP", "AIRA"))):
        return "KZ"

    if c:
        if c in COUNTRY_NAME_TO_ISO:
            return COUNTRY_NAME_TO_ISO[c]
        for k, iso in COUNTRY_NAME_TO_ISO.items():
            if len(k) >= 4 and k in c:
                return iso
        # Страна явно указана, но не США и отсутствует в словаре — не приписываем её ошибочно к США
        return ""

    if "." in t:
        suffix = "." + t.rsplit(".", 1)[-1]
        if suffix in SUFFIX_TO_ISO:
            return SUFFIX_TO_ISO[suffix]
        return ""

    return "US"


def _normalize_weights_dict(raw: dict[str, float]) -> dict[str, float]:
    clean = {k: float(v) for k, v in raw.items() if isinstance(v, (int, float)) and math.isfinite(v) and float(v) > 0.0}
    total = sum(clean.values())
    if total <= 0:
        return {}
    return {k: round(v / total, 4) for k, v in clean.items()}


def _infer_etf_style_weights(name: str, category: str, pe_val: float | None) -> dict[str, float]:
    """Определяет распределение Style Box 3×3 для акционного ETF по названию, категории Yahoo и P/E."""
    u = f"{name or ''} {category or ''}".upper()

    if any(k in u for k in ("SMALL-CAP", "SMALL CAP", "SMALL-BLEND", "SMALL BLEND", "SMALL VALUE", "SMALL GROWTH", "RUSSELL 2000", "S&P 600")):
        size = "small"
    elif any(k in u for k in ("MID-CAP", "MID CAP", "MID-BLEND", "MID BLEND", "MID VALUE", "MID GROWTH", "S&P 400", "RUSSELL MID")):
        size = "mid"
    elif any(k in u for k in ("TOTAL STOCK", "TOTAL US", "TOTAL MARKET", "ALL-WORLD", "ALL WORLD", "TOTAL WORLD", "ACWI")):
        size = "total"
    else:
        size = "large"

    if any(k in u for k in ("SEMICONDUCTOR", "NASDAQ 100", "NASDAQ-100", "TECH", "INNOVATION", "AI ", " ARTIFICIAL", "SOFTWARE")):
        return {"large_blend": 0.20, "large_growth": 0.75, "mid_growth": 0.05}
    if "GROWTH" in u or "MOMENTUM" in u:
        if size == "small":
            return {"small_growth": 0.75, "small_blend": 0.20, "mid_growth": 0.05}
        if size == "mid":
            return {"mid_growth": 0.75, "mid_blend": 0.15, "large_growth": 0.10}
        return {"large_growth": 0.75, "large_blend": 0.20, "mid_growth": 0.05}
    if any(k in u for k in ("VALUE", "DIVIDEND", "HIGH YIELD EQUITY", "INCOME EQUITY")):
        if size == "small":
            return {"small_value": 0.75, "small_blend": 0.20, "mid_value": 0.05}
        if size == "mid":
            return {"mid_value": 0.75, "mid_blend": 0.20, "large_value": 0.05}
        return {"large_value": 0.68, "large_blend": 0.24, "mid_value": 0.08}

    if size == "total":
        return {
            "large_value": 0.23, "large_blend": 0.33, "large_growth": 0.25,
            "mid_value": 0.05, "mid_blend": 0.06, "mid_growth": 0.04,
            "small_blend": 0.04,
        }
    if size == "small":
        return {"small_value": 0.32, "small_blend": 0.38, "small_growth": 0.30}
    if size == "mid":
        return {"mid_value": 0.30, "mid_blend": 0.40, "mid_growth": 0.30}

    if pe_val is not None:
        if pe_val < 18.0:
            return {"large_value": 0.65, "large_blend": 0.30, "mid_value": 0.05}
        if pe_val > 29.0:
            return {"large_growth": 0.70, "large_blend": 0.25, "mid_growth": 0.05}

    return {"large_value": 0.25, "large_blend": 0.38, "large_growth": 0.32, "mid_blend": 0.05}


def _extract_yf_funds_data(tk) -> dict:
    """Безопасно извлекает сквозные данные ETF из yfinance.Ticker.funds_data."""
    out = {
        "sectors": {},
        "holdings": {},
        "holding_names": {},
        "asset_classes": {},
        "pe": None,
        "ter": None,
    }
    try:
        fd = tk.funds_data
        if fd is None:
            return out
    except Exception:
        return out

    try:
        sw = fd.sector_weightings
        if isinstance(sw, dict) and sw:
            mapped = {}
            for k, v in sw.items():
                sec_name = YF_SECTOR_KEY_MAP.get(str(k).strip().lower())
                if sec_name and v is not None:
                    fv = float(v)
                    if fv > 1.0:
                        fv = fv / 100.0
                    if 0.0 < fv <= 1.0:
                        mapped[sec_name] = mapped.get(sec_name, 0.0) + fv
            out["sectors"] = _normalize_weights_dict(mapped)
    except Exception:
        pass

    try:
        th = fd.top_holdings
        if isinstance(th, pd.DataFrame) and not th.empty:
            pct_col = next((c for c in th.columns if "percent" in str(c).lower() or "weight" in str(c).lower()), None)
            name_col = next((c for c in th.columns if "name" in str(c).lower()), None)
            if pct_col is not None:
                for idx, row in th.head(10).iterrows():
                    sym = str(idx).strip().upper()
                    if not sym or sym in ("NAN", "NONE"):
                        continue
                    try:
                        val = float(row[pct_col])
                    except Exception:
                        continue
                    if val > 1.0:
                        val = val / 100.0
                    if 0.001 <= val <= 1.0:
                        canon = SHARE_CLASS_ALIASES.get(sym, sym)
                        out["holdings"][canon] = round(out["holdings"].get(canon, 0.0) + val, 4)
                        if name_col is not None and pd.notna(row[name_col]):
                            out["holding_names"][canon] = str(row[name_col]).strip()
    except Exception:
        pass

    try:
        ac = fd.asset_classes
        if isinstance(ac, dict) and ac:
            out["asset_classes"] = {str(k): float(v) for k, v in ac.items() if isinstance(v, (int, float)) and math.isfinite(v)}
    except Exception:
        pass

    try:
        eh = fd.equity_holdings
        if isinstance(eh, pd.DataFrame) and not eh.empty:
            for row_lbl in eh.index:
                if "price/earnings" in str(row_lbl).lower():
                    val = float(eh.loc[row_lbl].iloc[0])
                    if 0.0 < val < 1.0:
                        val = 1.0 / val
                    if 1.0 <= val <= 250.0:
                        out["pe"] = round(val, 1)
                    break
    except Exception:
        pass

    try:
        fo = fd.fund_operations
        if isinstance(fo, pd.DataFrame) and not fo.empty:
            for row_lbl in fo.index:
                if "expense ratio" in str(row_lbl).lower():
                    val = float(fo.loc[row_lbl].iloc[0])
                    if 0.0 <= val <= 0.05:
                        out["ter"] = round(val * 100.0, 2)
                    elif 0.05 < val <= 5.0:
                        out["ter"] = round(val, 2)
                    break
    except Exception:
        pass

    return out


def _classify_etf_from_yahoo(
    ticker: str,
    name: str,
    category: str,
    base_currency: str,
    fd_data: dict,
    pe_val: float | None,
    live_div: float = 0.0,
) -> dict:
    """Классифицирует ETF динамически по данным Yahoo (название, категория, asset_classes, sector_weightings)."""
    u = f"{name or ''} {category or ''}".upper()
    ac = fd_data.get("asset_classes") or {}
    bond_pos = float(ac.get("bondPosition") or 0.0)
    stock_pos = float(ac.get("stockPosition") or 0.0)
    yf_sectors = fd_data.get("sectors") or {}

    # Явный маркер аккумулирующего фонда; не обнуляем дивиденды распределяющих UCITS (вроде VUSA.L) при live_div > 0.1%
    explicit_acc = bool(re.search(r"\bACC\b|\(ACC\)|ACCUMULATING", u))
    explicit_dist = bool(re.search(r"\bDIST\b|\(DIST\)|DISTRIBUTING|\bINC\b|INCOME|DIVIDEND|YIELD", u))
    is_ucits_eu = ticker.endswith((".L", ".DE", ".AS", ".SW", ".MI", ".PA")) and ("UCITS" in u)
    is_accumulating = explicit_acc or (is_ucits_eu and not explicit_dist and live_div <= 0.1)

    # 1. Крипто-ETF
    if any(k in u for k in ("BITCOIN", "BTC")) and "BLOCKCHAIN" not in u:
        return {
            "broad": False, "defensive": False, "is_crypto": True, "accumulating": False,
            "sectors": {"Crypto": 1.0}, "proxy": "BTC-USD", "proxy_fallback": "QQQ", "proxy_exact_track": True,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Крипто ({base_currency})",
            "pe": None, "style_weights": {},
        }
    if any(k in u for k in ("ETHEREUM", "ETHER ", "ETH ")) and "BLOCKCHAIN" not in u:
        return {
            "broad": False, "defensive": False, "is_crypto": True, "accumulating": False,
            "sectors": {"Crypto": 1.0}, "proxy": "ETH-USD", "proxy_fallback": "QQQ", "proxy_exact_track": True,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Крипто ({base_currency})",
            "pe": None, "style_weights": {},
        }
    if any(k in u for k in ("CRYPTO", "SOLANA", "DIGITAL ASSET")):
        return {
            "broad": False, "defensive": False, "is_crypto": True, "accumulating": False,
            "sectors": {"Crypto": 1.0}, "proxy": "BTC-USD", "proxy_fallback": "QQQ", "proxy_exact_track": False,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Крипто ({base_currency})",
            "pe": None, "style_weights": {},
        }

    # 2. Драгметаллы и сырьё
    if "SILVER" in u and "MINER" not in u:
        return {
            "broad": False, "defensive": True, "is_crypto": False, "accumulating": False,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "GC=F", "proxy_fallback": "GC=F", "proxy_exact_track": True,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Серебро ({base_currency})",
            "pe": None, "style_weights": {},
        }
    if "GOLD" in u and "MINER" not in u:
        return {
            "broad": False, "defensive": True, "is_crypto": False, "accumulating": False,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "GC=F", "proxy_fallback": "GC=F", "proxy_exact_track": True,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Золото ({base_currency})",
            "pe": None, "style_weights": {},
        }
    if any(k in u for k in ("PLATINUM", "PALLADIUM", "PRECIOUS", "COMMODIT", "OIL FUND", "CRUDE OIL", "URANIUM", "COPPER")) and stock_pos < 0.5:
        return {
            "broad": False, "defensive": True, "is_crypto": False, "accumulating": False,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "XLE", "proxy_fallback": "XLE", "proxy_exact_track": False,
            "geo": {"Defensive": 1.0}, "geo_countries": {}, "currency": f"Сырьё ({base_currency})",
            "pe": None, "style_weights": {},
        }

    # 3. Облигации и денежный рынок (различаем США, Европу, международные и EM)
    is_bond = (bond_pos >= 0.60) or (
        stock_pos < 0.30 and any(k in u for k in ("TREASURY", "BOND", "FIXED INCOME", "AGGREGATE", "T-BILL", "CORPORATE DEBT", "TIPS", "ULTRASHORT", "MONEY MARKET", "GILT"))
    )
    if is_bond:
        if any(k in u for k in ("20+", "LONG-TERM", "LONG TERM", "EXTENDED DURATION")):
            b_proxy = "VUSTX"
        elif any(k in u for k in ("0-3", "1-3", "SHORT", "T-BILL", "ULTRASHORT", "MONEY MARKET")):
            b_proxy = "VFISX"
        else:
            b_proxy = "VFITX"

        if any(k in u for k in ("EMERGING", " EM ")):
            b_geo, b_cnt = {"EM": 1.0}, {}
        elif any(k in u for k in ("INTERNATIONAL", "EX-US", "EX US", "NON-US")):
            b_geo, b_cnt = {"Developed": 0.85, "EM": 0.15}, {}
        elif any(k in u for k in ("GLOBAL", "WORLD")):
            b_geo, b_cnt = {"US": 0.45, "Developed": 0.45, "EM": 0.10}, {}
        elif any(k in u for k in ("EURO", "EUROPE", "EUR ")):
            b_geo, b_cnt = {"Developed": 1.0}, {"DE": 0.30, "FR": 0.25, "IT": 0.20, "ES": 0.15, "NL": 0.10}
        elif any(k in u for k in ("GILT", "UK ", "UNITED KINGDOM", "GBP")):
            b_geo, b_cnt = {"Developed": 1.0}, {"GB": 1.0}
        else:
            b_geo, b_cnt = {"US": 1.0}, {"US": 1.0}

        return {
            "broad": False, "defensive": True, "is_crypto": False, "accumulating": is_accumulating,
            "sectors": {"Bonds": 1.0}, "proxy": b_proxy, "proxy_fallback": "VFITX", "proxy_exact_track": (b_geo == {"US": 1.0}),
            "geo": b_geo, "geo_countries": b_cnt, "currency": f"Облигации ({base_currency})",
            "pe": None, "style_weights": {},
        }

    # 4. Акционные ETF: разделяем All-World (с EM) и MSCI World (только развитые рынки)
    is_all_world = any(k in u for k in ("ALL-WORLD", "ALL WORLD", "TOTAL WORLD", "ACWI", "GLOBAL"))
    is_msci_world = ("WORLD" in u) and (not is_all_world)

    if is_all_world:
        geo = {"US": 0.63, "Developed": 0.27, "EM": 0.10}
        geo_countries = _normalize_weights_dict({
            "US": 0.63, "JP": 0.055, "GB": 0.035, "CN": 0.030, "CA": 0.028,
            "FR": 0.026, "CH": 0.024, "DE": 0.022, "TW": 0.020, "IN": 0.020,
            "AU": 0.018, "KR": 0.013, "NL": 0.012, "SE": 0.009, "DK": 0.008,
            "IT": 0.007, "ES": 0.007, "BR": 0.005, "SA": 0.004,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif is_msci_world:
        # MSCI World — 100% развитые рынки (~70% США, ~30% Developed ex-US, 0% EM)
        geo = {"US": 0.70, "Developed": 0.30}
        geo_countries = _normalize_weights_dict({
            "US": 0.70, "JP": 0.060, "GB": 0.038, "CA": 0.032, "FR": 0.030,
            "CH": 0.027, "DE": 0.024, "AU": 0.020, "NL": 0.014, "SE": 0.010,
            "DK": 0.009, "IT": 0.008, "ES": 0.008, "SG": 0.005, "HK": 0.005,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif any(k in u for k in ("TOTAL INTERNATIONAL", "EX-US", "EX US")) and not any(k in u for k in ("DEVELOPED", "EAFE")):
        geo = {"Developed": 0.73, "EM": 0.27}
        geo_countries = _normalize_weights_dict({
            "JP": 0.16, "GB": 0.10, "CA": 0.08, "CN": 0.08, "FR": 0.07,
            "CH": 0.06, "DE": 0.06, "TW": 0.06, "IN": 0.06, "AU": 0.05,
            "KR": 0.04, "NL": 0.03, "SE": 0.025, "DK": 0.025, "IT": 0.02,
            "ES": 0.02, "BR": 0.015, "HK": 0.015, "SG": 0.01,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif any(k in u for k in ("DEVELOPED", "EAFE")):
        geo = {"Developed": 1.0}
        geo_countries = _normalize_weights_dict({
            "JP": 0.22, "GB": 0.13, "CA": 0.10, "FR": 0.10, "CH": 0.09,
            "DE": 0.08, "AU": 0.07, "KR": 0.05, "NL": 0.04, "SE": 0.035,
            "DK": 0.03, "ES": 0.025, "IT": 0.025, "HK": 0.015, "SG": 0.015,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif "EUROPE" in u or "STOXX" in u or "EURO " in u:
        geo = {"Developed": 1.0}
        geo_countries = _normalize_weights_dict({
            "GB": 0.23, "FR": 0.17, "CH": 0.15, "DE": 0.14, "NL": 0.08,
            "SE": 0.06, "DK": 0.05, "ES": 0.05, "IT": 0.05, "IE": 0.02,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif "EMERGING" in u or " EM " in u:
        geo = {"EM": 1.0}
        geo_countries = _normalize_weights_dict({
            "CN": 0.28, "TW": 0.19, "IN": 0.19, "KR": 0.11, "BR": 0.05,
            "SA": 0.04, "ZA": 0.03, "MX": 0.03, "ID": 0.02, "MY": 0.02,
            "TH": 0.02, "PL": 0.01, "TR": 0.01,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif "JAPAN" in u or "NIKKEI" in u:
        geo = {"Developed": 1.0}
        geo_countries = {"JP": 1.0}
        curr_lbl = f"JPY (листинг {base_currency})"
        broad_geo = False
    elif "CHINA" in u or "HANG SENG" in u or "CSI 300" in u:
        geo = {"EM": 1.0}
        geo_countries = {"CN": 1.0}
        curr_lbl = f"CNY / HKD (листинг {base_currency})"
        broad_geo = False
    elif "INDIA" in u or "NIFTY" in u:
        geo = {"EM": 1.0}
        geo_countries = {"IN": 1.0}
        curr_lbl = f"INR (листинг {base_currency})"
        broad_geo = False
    elif "KOREA" in u:
        geo = {"EM": 1.0}
        geo_countries = {"KR": 1.0}
        curr_lbl = f"KRW (листинг {base_currency})"
        broad_geo = False
    elif "TAIWAN" in u:
        geo = {"EM": 1.0}
        geo_countries = {"TW": 1.0}
        curr_lbl = f"TWD (листинг {base_currency})"
        broad_geo = False
    elif "GERMANY" in u or "DAX" in u:
        geo = {"Developed": 1.0}
        geo_countries = {"DE": 1.0}
        curr_lbl = f"EUR (листинг {base_currency})"
        broad_geo = False
    elif "UNITED KINGDOM" in u or "FTSE 100" in u:
        geo = {"Developed": 1.0}
        geo_countries = {"GB": 1.0}
        curr_lbl = f"GBP (листинг {base_currency})"
        broad_geo = False
    elif "BRAZIL" in u:
        geo = {"EM": 1.0}
        geo_countries = {"BR": 1.0}
        curr_lbl = f"BRL (листинг {base_currency})"
        broad_geo = False
    elif "ASIA" in u or "PACIFIC" in u:
        geo = {"Developed": 0.45, "EM": 0.55}
        geo_countries = _normalize_weights_dict({
            "JP": 0.28, "CN": 0.24, "TW": 0.15, "IN": 0.14, "KR": 0.10, "AU": 0.06, "SG": 0.03,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif any(k in u for k in ("INTERNATIONAL", "FOREIGN")):
        geo = {"Developed": 0.75, "EM": 0.25}
        geo_countries = _normalize_weights_dict({
            "JP": 0.17, "GB": 0.11, "CA": 0.08, "CN": 0.08, "FR": 0.08,
            "CH": 0.07, "DE": 0.07, "TW": 0.06, "IN": 0.06, "AU": 0.05,
            "KR": 0.04, "NL": 0.03, "SE": 0.03, "DK": 0.03, "IT": 0.02, "ES": 0.02,
        })
        curr_lbl = f"Мультивалюта (листинг {base_currency})"
        broad_geo = True
    elif "SEMICONDUCTOR" in u:
        geo = {"US": 0.80, "EM": 0.12, "Developed": 0.08}
        geo_countries = {"US": 0.80, "TW": 0.12, "NL": 0.08}
        curr_lbl = base_currency
        broad_geo = False
    else:
        geo = {"US": 1.0}
        geo_countries = {"US": 1.0}
        curr_lbl = base_currency
        broad_geo = False

    # Сектора: приоритет Yahoo funds_data; фоллбэк — отраслевые ключевые слова
    sectors = dict(yf_sectors)
    sector_etf_proxy = None
    if not sectors:
        if any(k in u for k in ("SEMICONDUCTOR", "SOFTWARE", "CLOUD", "CYBER", "TECHNOLOGY", "TECH ")):
            sectors = {"Technology": 1.0}
            sector_etf_proxy = "XLK"
        elif any(k in u for k in ("HEALTH", "BIOTECH", "PHARMA")):
            sectors = {"Healthcare": 1.0}
            sector_etf_proxy = "XLV"
        elif any(k in u for k in ("FINANCIAL", "BANK")):
            sectors = {"Financial Services": 1.0}
            sector_etf_proxy = "XLF"
        elif "ENERGY" in u:
            sectors = {"Energy": 1.0}
            sector_etf_proxy = "XLE"
        elif any(k in u for k in ("REAL ESTATE", "REIT")):
            sectors = {"Real Estate": 1.0}
            sector_etf_proxy = "IYR"
        elif "UTILITIES" in u:
            sectors = {"Utilities": 1.0}
            sector_etf_proxy = "XLU"
        elif "INDUSTRIAL" in u:
            sectors = {"Industrials": 1.0}
            sector_etf_proxy = "XLI"
        elif "CONSUMER STAPLES" in u or "CONSUMER DEFENSIVE" in u:
            sectors = {"Consumer Defensive": 1.0}
            sector_etf_proxy = "XLP"
        elif "CONSUMER DISCRETIONARY" in u or "CONSUMER CYCLICAL" in u:
            sectors = {"Consumer Cyclical": 1.0}
            sector_etf_proxy = "XLY"
        elif "MATERIAL" in u:
            sectors = {"Basic Materials": 1.0}
            sector_etf_proxy = "XLB"

    is_sector_focus = (len(sectors) == 1 and next(iter(sectors.keys())) != "Other") or any(
        k in u for k in ("SEMICONDUCTOR", "NASDAQ 100", "NASDAQ-100", "QQQ", "SECTOR", "BIOTECH", "ARK ", "THEMATIC", "INVERSE", "SHORT ", "ULTRA", "2X", "3X")
    )
    broad = (not is_sector_focus) and (
        broad_geo
        or any(k in u for k in ("S&P 500", "S&P500", "500", "TOTAL", "RUSSELL", "DOW", "LARGE BLEND", "LARGE VALUE", "DIVIDEND EQUITY", "CORE", "ALL-CAP", "MID-CAP", "SMALL-CAP"))
    )

    if sector_etf_proxy:
        proxy = sector_etf_proxy
    elif any(k in u for k in ("NASDAQ 100", "NASDAQ-100", "GROWTH")):
        proxy = "QQQ"
    elif sectors:
        dom_sec = max(sectors, key=lambda k: sectors[k])
        proxy = SECTOR_PROXIES.get(dom_sec, "SPY") if sectors[dom_sec] >= 0.55 else "SPY"
    else:
        # Для дивидендных и value ETF используем SPY + фактическую относительную бету, а не XLP
        proxy = "SPY"

    style_weights = _infer_etf_style_weights(name, category, pe_val)

    return {
        "broad": broad,
        "defensive": False,
        "is_crypto": False,
        "accumulating": is_accumulating,
        "sectors": sectors,
        "proxy": proxy,
        "proxy_fallback": "SPY",
        "proxy_exact_track": False,
        "geo": geo,
        "geo_countries": geo_countries,
        "currency": curr_lbl,
        "pe": pe_val,
        "style_weights": style_weights,
    }


def _enrich_etf_with_gemini(ticker: str, name: str, category: str) -> dict | None:
    """
    Динамически дообогащает сквозную структуру ETF (сектора, топ-холдинги, регионы, страны, стиль, TER, P/E)
    через Gemini, когда Yahoo Finance не отдал funds_data (например, UCITS ETF вроде VWRA.L / CSPX.L).
    """
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None

    allowed_sectors = [
        "Technology", "Communication Services", "Financial Services", "Healthcare",
        "Energy", "Consumer Cyclical", "Consumer Defensive", "Industrials",
        "Utilities", "Basic Materials", "Real Estate", "Bonds", "Gold / Commodities", "Crypto",
    ]
    prompt = (
        f"Верни точную справочную сквозную структуру ETF/фонда: тикер={ticker}, название={name}, категория={category}.\n"
        f"Допустимые сектора: {', '.join(allowed_sectors)}.\n"
        "Допустимые регионы geo: US, Developed, EM, KZ, Defensive.\n"
        "Для поля countries верни топ стран фонда в 2-буквенном формате ISO-2 (US, JP, GB, FR, DE, CH, CA, CN, TW, IN, KR, AU, NL, SE, DK, ES, IT, BR, KZ и т.д.).\n"
        f"Допустимые ячейки style: {', '.join(STYLE_CELL_KEYS)}.\n"
        "Все доли (weight) указывай в долях от 0 до 1 (например 0.32 = 32%).\n"
        "Если это не акционный фонд (облигации, золото, сырьё, крипта), верни pe=0, top_holdings=[], style=[].\n"
        "Если это аккумулирующий UCITS фонд (Acc, не выплачивает дивиденды на счёт), укажи accumulating=true.\n"
        "Верни строго JSON по схеме."
    )

    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.1,
            "maxOutputTokens": 1400,
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "OBJECT",
                "properties": {
                    "broad": {"type": "BOOLEAN"},
                    "defensive": {"type": "BOOLEAN"},
                    "accumulating": {"type": "BOOLEAN"},
                    "ter_pct": {"type": "NUMBER"},
                    "pe": {"type": "NUMBER"},
                    "div_yield_pct": {"type": "NUMBER"},
                    "sectors": {
                        "type": "ARRAY",
                        "items": {
                            "type": "OBJECT",
                            "properties": {
                                "sector": {"type": "STRING"},
                                "weight": {"type": "NUMBER"},
                            },
                            "required": ["sector", "weight"],
                        },
                    },
                    "top_holdings": {
                        "type": "ARRAY",
                        "items": {
                            "type": "OBJECT",
                            "properties": {
                                "ticker": {"type": "STRING"},
                                "name": {"type": "STRING"},
                                "weight": {"type": "NUMBER"},
                            },
                            "required": ["ticker", "name", "weight"],
                        },
                    },
                    "geo": {
                        "type": "ARRAY",
                        "items": {
                            "type": "OBJECT",
                            "properties": {
                                "region": {"type": "STRING"},
                                "weight": {"type": "NUMBER"},
                            },
                            "required": ["region", "weight"],
                        },
                    },
                    "countries": {
                        "type": "ARRAY",
                        "items": {
                            "type": "OBJECT",
                            "properties": {
                                "code": {"type": "STRING"},
                                "weight": {"type": "NUMBER"},
                            },
                            "required": ["code", "weight"],
                        },
                    },
                    "style": {
                        "type": "ARRAY",
                        "items": {
                            "type": "OBJECT",
                            "properties": {
                                "cell": {"type": "STRING"},
                                "weight": {"type": "NUMBER"},
                            },
                            "required": ["cell", "weight"],
                        },
                    },
                },
                "required": ["broad", "defensive", "accumulating", "ter_pct", "pe", "sectors", "top_holdings", "geo", "countries", "style"],
            },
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
            logger.warning("Gemini ETF enrich HTTP %s for %s", resp.status_code, ticker)
            return None

        data = resp.json()
        candidates = data.get("candidates") or []
        if not candidates:
            return None
        parts = candidates[0].get("content", {}).get("parts") or []
        text = "".join(
            p.get("text", "") for p in parts
            if isinstance(p, dict) and not p.get("thought") and isinstance(p.get("text"), str)
        ).strip()
        if not text:
            return None

        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE).strip()
        s_i, e_i = text.find("{"), text.rfind("}")
        if s_i != -1 and e_i > s_i:
            text = text[s_i : e_i + 1]
        parsed = json.loads(text)

        sec_raw = {}
        for item in parsed.get("sectors") or []:
            s_name = str(item.get("sector") or "").strip()
            w = float(item.get("weight") or 0.0)
            if w > 1.0:
                w /= 100.0
            if s_name in SECTOR_RU and 0.0 < w <= 1.0:
                sec_raw[s_name] = sec_raw.get(s_name, 0.0) + w
        sectors = _normalize_weights_dict(sec_raw)

        holdings = {}
        holding_names = {}
        for item in (parsed.get("top_holdings") or [])[:10]:
            sym = str(item.get("ticker") or "").strip().upper()
            nm = str(item.get("name") or sym).strip()
            w = float(item.get("weight") or 0.0)
            if w > 1.0:
                w /= 100.0
            if sym and 0.001 <= w <= 0.50:
                canon = SHARE_CLASS_ALIASES.get(sym, sym)
                holdings[canon] = round(holdings.get(canon, 0.0) + w, 4)
                holding_names[canon] = nm

        geo_raw = {}
        for item in parsed.get("geo") or []:
            r_code = str(item.get("region") or "").strip()
            w = float(item.get("weight") or 0.0)
            if w > 1.0:
                w /= 100.0
            if r_code in GEO_RU and 0.0 < w <= 1.0:
                geo_raw[r_code] = geo_raw.get(r_code, 0.0) + w
        geo = _normalize_weights_dict(geo_raw)

        cnt_raw = {}
        for item in (parsed.get("countries") or [])[:18]:
            iso = str(item.get("code") or "").strip().upper()
            if iso == "UK":
                iso = "GB"
            w = float(item.get("weight") or 0.0)
            if w > 1.0:
                w /= 100.0
            if len(iso) == 2 and iso.isalpha() and 0.0 < w <= 1.0:
                cnt_raw[iso] = cnt_raw.get(iso, 0.0) + w
        geo_countries = _normalize_weights_dict(cnt_raw)

        style_raw = {}
        for item in parsed.get("style") or []:
            cell = str(item.get("cell") or "").strip().lower()
            w = float(item.get("weight") or 0.0)
            if w > 1.0:
                w /= 100.0
            if cell in STYLE_CELL_KEYS and 0.0 < w <= 1.0:
                style_raw[cell] = style_raw.get(cell, 0.0) + w
        style_weights = _normalize_weights_dict(style_raw)

        pe_raw = float(parsed.get("pe") or 0.0)
        ter_raw = float(parsed.get("ter_pct") or 0.0)
        div_raw = float(parsed.get("div_yield_pct") or 0.0)

        return {
            "broad": bool(parsed.get("broad")),
            "defensive": bool(parsed.get("defensive")),
            "accumulating": bool(parsed.get("accumulating")),
            "ter": round(ter_raw, 2) if 0.0 < ter_raw <= 3.0 else None,
            "pe": round(pe_raw, 1) if 3.0 <= pe_raw <= 150.0 else None,
            "div_yield": round(div_raw, 2) if 0.0 <= div_raw <= 20.0 else None,
            "sectors": sectors,
            "holdings": holdings,
            "holding_names": holding_names,
            "geo": geo,
            "geo_countries": geo_countries,
            "style_weights": style_weights,
        }
    except Exception as e:
        logger.warning("Gemini ETF enrich error for %s: %s", ticker, e)
        return None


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

    with _db_conn() as conn:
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
            s = s[s > 0] if t != "^IRX" else s[s >= 0]
            s = _sanitize_price_series(s, t)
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
            raw = yf.download(to_fetch, start=start, auto_adjust=True, progress=False, threads=True)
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

                with _db_conn() as conn:
                    for t in to_fetch:
                        if t in closes.columns:
                            s = closes[t].dropna()
                            s = s[s > 0] if t != "^IRX" else s[s >= 0]
                            s = _sanitize_price_series(s, t)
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


def _parse_yf_fundamentals(info: dict, is_etf: bool = False) -> tuple[float | None, float | None, bool, float | None]:
    """
    Извлекает (market_cap_b, trailing_pe, is_unprofitable, div_yield_pct) из yf.Ticker().info.
    Использует только фактический trailingPE (без маскировки убыточных компаний через forwardPE).
    """
    mcap_b = None
    try:
        mcap_raw = info.get("marketCap")
        if mcap_raw and float(mcap_raw) > 0:
            mcap_b = round(float(mcap_raw) / 1e9, 1)
    except Exception:
        pass

    pe_val = None
    is_unprofitable = False
    try:
        eps_raw = info.get("trailingEps")
        if not is_etf and eps_raw is not None and float(eps_raw) <= 0.0:
            is_unprofitable = True

        pe_raw = info.get("trailingPE")
        if pe_raw is not None:
            pv = float(pe_raw)
            if pv <= 0.0 and not is_etf:
                is_unprofitable = True
            elif not is_unprofitable and 1.0 <= pv <= 250.0:
                pe_val = round(pv, 1)
    except Exception:
        pass

    div_val = None
    raw_curr = str(info.get("currency") or "USD").strip()
    try:
        tady = info.get("trailingAnnualDividendYield")
        if tady is not None:
            v = float(tady)
            if 0.0 < v <= 0.25:
                div_val = round(v * 100.0, 2)

        if div_val is None and is_etf and info.get("yield") is not None:
            v = float(info["yield"])
            if 0.0 < v <= 0.25:
                div_val = round(v * 100.0, 2)

        if div_val is None:
            rate = info.get("dividendRate") or info.get("trailingAnnualDividendRate")
            price = info.get("regularMarketPrice") or info.get("previousClose") or info.get("navPrice")
            if rate is not None and price is not None and float(price) > 0:
                p_adj = float(price) / 100.0 if raw_curr in MINOR_UNIT_CURRENCIES else float(price)
                if p_adj > 0:
                    ratio = float(rate) / p_adj
                    if 0.0 <= ratio <= 0.25:
                        div_val = round(ratio * 100.0, 2)

        if div_val is None and info.get("dividendYield") is not None:
            dy = float(info["dividendYield"])
            # Различаем процентный формат (2.5 -> 2.5%) и долевой (0.025 -> 2.5% при наличии rate/ETF)
            if 0.0 < dy <= 0.20 and (is_etf or info.get("dividendRate") or info.get("trailingAnnualDividendRate")):
                # Для новых версий yfinance dividendYield обычно уже в %; проверяем, не слишком ли малое значение для плательщика
                # Если rate отсутствует, для ETF 0.015 почти наверняка доля (1.5%), если нет — оставляем %
                if is_etf and dy <= 0.15 and dy >= 0.003:
                    div_val = round(dy * 100.0, 2)
                else:
                    div_val = round(dy, 2)
            elif 0.0 <= dy <= 25.0:
                div_val = round(dy, 2)
    except Exception:
        pass

    return mcap_b, pe_val, is_unprofitable, div_val


def _parse_yf_ter(info: dict) -> float | None:
    """Извлекает годовую комиссию ETF/фонда (в %) с разделением процентных и долевых полей Yahoo."""
    try:
        ner = info.get("netExpenseRatio")
        if ner is not None:
            v = float(ner)
            if 0.0 <= v <= 5.0:
                return round(v, 2)

        arer = info.get("annualReportExpenseRatio") or info.get("totalExpenseRatio")
        if arer is not None:
            v = float(arer)
            if 0.0 <= v <= 0.05:
                return round(v * 100.0, 2)
            if 0.05 < v <= 5.0:
                return round(v, 2)
    except Exception:
        pass
    return None


def get_asset_meta(ticker: str) -> dict:
    """
    Полностью динамически получает метаданные актива с Yahoo Finance (info + funds_data)
    и при нехватке сквозных данных ETF дообогащает через Gemini (с кэшем в SQLite).
    """
    t = ticker.upper()

    if t in VIRTUAL_CASH:
        vc = VIRTUAL_CASH[t]
        return {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": vc["name"],
            "is_etf": False,
            "is_cash": True,
            "is_crypto": False,
            "annual_rate": vc["annual_rate"],
            "broad": False,
            "defensive": True,
            "market_cap_b": 0.0,
            "sector_en": "Cash",
            "sectors": {"Cash": 1.0},
            "holdings": {},
            "holding_names": {},
            "style_weights": {},
            "tech_weight": 0.0,
            "proxy": t,
            "proxy_fallback": t,
            "proxy_exact_track": True,
            "ter": 0.0,
            "pe": None,
            "is_unprofitable": False,
            "div_yield": vc["div_yield"],
            "geo": {"Cash": 1.0},
            "geo_countries": {},
            "currency": vc["currency"],
            "price_currency": "USD",
        }

    cutoff_stock = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")
    cutoff_other = (datetime.now(timezone.utc) - timedelta(days=2)).strftime("%Y-%m-%d")
    cutoff_etf = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    stale_meta = None

    with _db_conn() as conn:
        row = conn.execute(
            "SELECT updated_at, meta_json FROM meta_cache WHERE ticker = ?",
            (t,),
        ).fetchone()

    if row:
        upd, meta_json = row
        try:
            parsed_meta = json.loads(meta_json)
            is_valid = (
                parsed_meta.get("meta_v") == META_SCHEMA_VERSION
                and "sectors" in parsed_meta
                and "market_cap_b" in parsed_meta
                and "geo" in parsed_meta
                and "geo_countries" in parsed_meta
                and "div_yield" in parsed_meta
                and "price_currency" in parsed_meta
                and "style_weights" in parsed_meta
                and "is_unprofitable" in parsed_meta
            )
            if parsed_meta.get("is_etf"):
                cutoff = cutoff_etf
            elif parsed_meta.get("sector_en") == "Other":
                cutoff = cutoff_other
            else:
                cutoff = cutoff_stock
            if is_valid and upd >= cutoff:
                return parsed_meta
            if is_valid:
                stale_meta = parsed_meta
        except Exception:
            pass

    tk = yf.Ticker(t)
    info = {}
    try:
        info = tk.info or {}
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
    name = info.get("shortName") or info.get("longName") or t
    category = str(info.get("category") or "")

    live_mcap, pe_val, is_unprofitable, live_div = _parse_yf_fundamentals(info, is_etf=is_etf)
    market_cap_b = live_mcap or 0.0
    div_val = live_div if live_div is not None else 0.0

    raw_curr = str(info.get("currency") or "USD").strip()
    display_curr = MINOR_UNIT_MAP[raw_curr][0] if raw_curr in MINOR_UNIT_MAP else raw_curr.upper()

    if is_etf:
        fd_data = _extract_yf_funds_data(tk)
        if pe_val is None and fd_data.get("pe") is not None:
            pe_val = fd_data["pe"]

        ter_parsed = _parse_yf_ter(info)
        if ter_parsed is None:
            ter_parsed = fd_data.get("ter")

        etf_cls = _classify_etf_from_yahoo(t, name, category, display_curr, fd_data, pe_val, live_div=div_val)
        broad = etf_cls["broad"]
        defensive = etf_cls["defensive"]
        is_crypto = etf_cls["is_crypto"]
        accumulating = etf_cls["accumulating"]
        sectors = dict(etf_cls["sectors"])
        holdings = dict(fd_data.get("holdings") or {})
        holding_names = dict(fd_data.get("holding_names") or {})
        geo_map = dict(etf_cls["geo"])
        geo_countries = dict(etf_cls["geo_countries"])
        style_weights = dict(etf_cls["style_weights"])
        currency_lbl = etf_cls["currency"]
        proxy = etf_cls["proxy"]
        proxy_fallback = etf_cls["proxy_fallback"]
        proxy_exact_track = etf_cls["proxy_exact_track"]

        is_non_equity_etf = defensive or is_crypto or ("Bonds" in sectors) or ("Gold / Commodities" in sectors)
        needs_gemini = (not is_non_equity_etf) and (not sectors or not holdings or pe_val is None or ter_parsed is None)
        if needs_gemini:
            gem = _enrich_etf_with_gemini(t, name, category)
            if gem:
                if not sectors and gem["sectors"]:
                    sectors = gem["sectors"]
                if not holdings and gem["holdings"]:
                    holdings = gem["holdings"]
                    holding_names = {**gem["holding_names"], **holding_names}
                if gem["geo"]:
                    geo_map = gem["geo"]
                if gem["geo_countries"]:
                    geo_countries = gem["geo_countries"]
                if gem["style_weights"]:
                    style_weights = gem["style_weights"]
                if pe_val is None and gem["pe"] is not None:
                    pe_val = gem["pe"]
                if ter_parsed is None and gem["ter"] is not None:
                    ter_parsed = gem["ter"]
                if gem["accumulating"] and div_val <= 0.1:
                    accumulating = True
                elif div_val == 0.0 and gem["div_yield"] is not None and not accumulating:
                    div_val = gem["div_yield"]
                if gem["defensive"]:
                    defensive = True
                broad = gem["broad"] if not defensive else False

        if accumulating:
            div_val = 0.0
        if defensive or is_crypto:
            pe_val = None
            style_weights = {}

        if not sectors:
            sectors = {"Other": 1.0}
        ter_val = ter_parsed if ter_parsed is not None else 0.20
        tech_weight = float(sectors.get("Technology", 0.0))
        sector_en = "ETF"
        is_unprofitable = False
    else:
        sector_en = info.get("sector") or "Other"
        geo_code = _map_country_to_geo(info.get("country"), t)
        iso_code = _map_country_to_iso(info.get("country"), t)
        broad = False
        defensive = False
        is_crypto = False
        sectors = {sector_en: 1.0}
        holdings = {}
        holding_names = {}
        style_weights = {}
        tech_weight = 1.0 if sector_en == "Technology" else 0.0
        proxy = SECTOR_PROXIES.get(sector_en, "SPY")
        proxy_fallback = "SPY"
        proxy_exact_track = False
        geo_map = {geo_code: 1.0}
        geo_countries = {iso_code: 1.0} if iso_code else {}
        currency_lbl = "USD (выручка KZT)" if geo_code == "KZ" else display_curr
        ter_val = 0.0

    meta = {
        "meta_v": META_SCHEMA_VERSION,
        "ticker": t,
        "name": name,
        "is_etf": is_etf,
        "is_cash": False,
        "is_crypto": is_crypto,
        "annual_rate": None,
        "broad": broad,
        "defensive": defensive,
        "market_cap_b": market_cap_b,
        "sector_en": sector_en,
        "sectors": sectors,
        "holdings": holdings,
        "holding_names": holding_names,
        "style_weights": style_weights,
        "tech_weight": tech_weight,
        "proxy": proxy,
        "proxy_fallback": proxy_fallback,
        "proxy_exact_track": proxy_exact_track,
        "ter": ter_val,
        "pe": pe_val,
        "is_unprofitable": is_unprofitable,
        "div_yield": div_val,
        "geo": geo_map,
        "geo_countries": geo_countries,
        "currency": currency_lbl,
        "price_currency": raw_curr,
    }

    # Кэшируем все тикеры (включая sector_en == "Other" на 2 дня), чтобы не долбить Yahoo повторно
    with _db_conn() as conn:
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


def classify_position(meta: dict, beta: float, vol_pct: float, mcap_usd_b: float) -> tuple[str, str]:
    """Возвращает (Профиль актива, Роль в портфеле) с учётом капитализации в USD, беты и кэша."""
    if meta.get("is_cash"):
        vc = VIRTUAL_CASH[meta["ticker"]]
        if meta["ticker"] == "CASH_MMF":
            dy = float(meta.get("div_yield") or 4.0)
            return (f"Денежный рынок / 3M US T-Bills (тек. ~{dy:.2f}%)", vc["role"])
        return (vc["profile"], vc["role"])
    if meta.get("defensive"):
        return ("Защитный класс активов", "Стабилизатор")
    if meta.get("is_crypto"):
        return ("Крипто-ETF (высокая волатильность)", "Точечная ставка")
    if meta["is_etf"] and meta["broad"]:
        return ("Широкий диверсифицированный фонд", "Базовое ядро")
    if meta["is_etf"]:
        return ("Тематический / отраслевой ETF", "Отраслевой фокус")

    sec_ru = SECTOR_RU.get(meta["sector_en"], meta["sector_en"])

    if mcap_usd_b >= 200:
        cap_label = f"Мега-кап (~${mcap_usd_b:.0f} млрд)"
    elif mcap_usd_b >= 30:
        cap_label = f"Крупный бизнес (~${mcap_usd_b:.0f} млрд)"
    elif mcap_usd_b > 0:
        cap_label = f"Средний/малый бизнес (~${mcap_usd_b:.1f} млрд)"
    else:
        cap_label = "Отдельная акция"

    if beta <= 0.80:
        return (f"{cap_label} · {sec_ru}", "Стабилизатор")

    if mcap_usd_b >= 200:
        if beta >= 1.35 or vol_pct >= 38:
            return (f"{cap_label} · {sec_ru}", "Волатильный лидер")
        return (f"{cap_label} · {sec_ru}", "Флагман рынка")

    if beta >= 1.35 or vol_pct >= 40:
        return (f"{cap_label} · {sec_ru}", "Точечная ставка")

    return (f"{cap_label} · {sec_ru}", "Сбалансированный актив")


def simulate_portfolio_returns(
    asset_rets: pd.DataFrame,
    weights: np.ndarray,
    rebalance: str = "annual",
) -> pd.Series:
    """
    Моделирует фактическую дневную доходность портфеля без скрытой ежедневной ребалансировки:
    - 'annual': ребалансировка к целевым весам в первый торговый день каждого нового года (институциональный стандарт);
    - 'none': Buy & Hold (веса свободно дрейфуют вместе с ростом/падением бумаг);
    - 'daily': ежедневная ребалансировка.
    """
    if asset_rets.empty:
        return pd.Series(dtype=float)

    R = asset_rets.values.astype(float)
    w = np.asarray(weights, dtype=float)
    n_days = R.shape[0]

    if rebalance == "daily":
        return pd.Series(R @ w, index=asset_rets.index)

    if rebalance == "none":
        cum = np.cumprod(1.0 + R, axis=0)
        wealth = cum @ w
        prev = np.empty_like(wealth)
        prev[0] = 1.0
        prev[1:] = wealth[:-1]
        p_ret = np.where(prev > 1e-12, (wealth / prev) - 1.0, 0.0)
        return pd.Series(p_ret, index=asset_rets.index)

    # 'annual' rebalance at first trading day of each calendar year
    years = asset_rets.index.year.values
    p_ret = np.empty(n_days, dtype=float)
    holdings = w.copy()
    total_w = 1.0
    prev_year = years[0]

    for i in range(n_days):
        if years[i] != prev_year:
            holdings = total_w * w
            prev_year = years[i]
        holdings = holdings * (1.0 + R[i])
        new_w = float(np.sum(holdings))
        p_ret[i] = (new_w / total_w - 1.0) if total_w > 1e-12 else 0.0
        total_w = max(new_w, 1e-12)

    return pd.Series(p_ret, index=asset_rets.index)


def _build_rf_step_series(
    prices_full: pd.DataFrame,
    dates_index: pd.DatetimeIndex,
    fallback_rate: float = 0.04,
) -> tuple[pd.Series, float, float, bool]:
    """
    Строит исторический ряд дневной безрисковой доходности по 13-недельным US T-Bills (^IRX).
    Возвращает (rf_step_series, rf_avg_annual, rf_latest_annual, used_live_irx).
    """
    if dates_index.empty:
        return pd.Series(dtype=float), fallback_rate, fallback_rate, False

    dt_days = dates_index.to_series().diff().dt.days.fillna(1.0).clip(lower=1.0, upper=14.0)

    if "^IRX" in prices_full.columns:
        irx_raw = prices_full["^IRX"].dropna().clip(lower=0.0, upper=20.0)
        if not irx_raw.empty:
            irx_raw = irx_raw[~irx_raw.index.duplicated(keep="last")].sort_index()
            irx_aligned = irx_raw.reindex(dates_index, method="ffill").bfill()
            if not irx_aligned.dropna().empty:
                rf_step = (1.0 + irx_aligned / 100.0) ** (dt_days / 365.25) - 1.0
                rf_avg = float(irx_aligned.mean()) / 100.0
                rf_latest = float(irx_raw.iloc[-1]) / 100.0
                return rf_step.fillna(0.0), rf_avg, rf_latest, True

    rf_step = (1.0 + fallback_rate) ** (dt_days / 365.25) - 1.0
    return rf_step.fillna(0.0), fallback_rate, fallback_rate, False


def _ledoit_wolf_const_corr(returns_mat: np.ndarray, ann_factor: float) -> tuple[np.ndarray, float]:
    """
    Оценка ковариационной матрицы методом сжатия Ledoit-Wolf (2004) к цели постоянной корреляции.
    Устраняет шум выборочной ковариации и защищает оптимизатор от переобучения.
    Возвращает (shrunk_cov_annualized, shrinkage_delta).
    """
    X = np.asarray(returns_mat, dtype=float)
    T, N = X.shape
    if T < 5 or N <= 1:
        cov = np.cov(X, rowvar=False, ddof=1) if T > 1 else np.zeros((N, N))
        cov = np.atleast_2d(cov)
        return cov * ann_factor, 0.0

    Xc = X - np.mean(X, axis=0, keepdims=True)
    S = (Xc.T @ Xc) / float(T)
    var = np.diag(S).copy()
    std = np.sqrt(np.maximum(var, 1e-14))

    # Средняя попарная корреляция r_bar
    outer_std = np.outer(std, std)
    corr_mat = np.divide(S, outer_std, out=np.zeros_like(S), where=outer_std > 1e-14)
    r_bar = float((np.sum(corr_mat) - N) / (N * (N - 1)))
    r_bar = float(np.clip(r_bar, -0.95, 0.95))

    F = r_bar * outer_std
    np.fill_diagonal(F, var)

    # pi_hat: асимптотическая дисперсия элементов S
    X2 = Xc ** 2
    pi_mat = (X2.T @ X2) / float(T) - (S ** 2)
    pi_hat = float(np.sum(pi_mat))

    # rho_hat: ковариация ошибок S и F
    rho_diag = float(np.sum(np.diag(pi_mat)))
    term1 = ((Xc ** 3).T @ Xc) / float(T)
    term2 = var[:, None] * S
    theta_mat = term1 - term2
    np.fill_diagonal(theta_mat, 0.0)
    std_ratio = np.divide(std[:, None], std[None, :], out=np.zeros_like(S), where=std[None, :] > 1e-14)
    rho_off = 0.5 * r_bar * float(np.sum(std_ratio * theta_mat + std_ratio.T * theta_mat.T))
    rho_hat = rho_diag + rho_off

    # gamma_hat: квадрат нормы Фробениуса ||F - S||_F^2
    gamma_hat = float(np.sum((F - S) ** 2))
    if gamma_hat <= 1e-16:
        delta = 1.0
    else:
        kappa = (pi_hat - rho_hat) / gamma_hat
        delta = float(np.clip(kappa / float(T), 0.0, 1.0))

    shrunk = (delta * F + (1.0 - delta) * S) * (float(T) / max(1.0, float(T - 1)))
    return shrunk * ann_factor, round(delta, 2)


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
    min_full_year = last_full_year - 4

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
    """Считает скрытые пересечения ETF, сквозной P/E, дивдоходность, географию, страны, валюту и комиссию TER."""
    direct_map: dict[str, float] = {}
    etf_map: dict[str, float] = {}
    name_map: dict[str, str] = {}

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100)
        m = metas[t]
        if m.get("is_cash"):
            continue
        if m["is_etf"]:
            h_names = m.get("holding_names") or {}
            for h_sym, h_share in (m.get("holdings") or {}).items():
                canon = SHARE_CLASS_ALIASES.get(h_sym, h_sym)
                etf_map[canon] = etf_map.get(canon, 0.0) + w_pct * h_share
                if canon not in name_map and h_names.get(h_sym):
                    name_map[canon] = h_names[h_sym]
        else:
            canon = SHARE_CLASS_ALIASES.get(t, t)
            direct_map[canon] = direct_map.get(canon, 0.0) + w_pct
            name_map[canon] = m["name"]

    all_under = set(direct_map.keys()) | set(etf_map.keys())
    top_holdings = []
    for sym in all_under:
        d_pct = direct_map.get(sym, 0.0)
        e_pct = etf_map.get(sym, 0.0)
        tot = d_pct + e_pct
        if tot >= 1.5:
            top_holdings.append({
                "ticker": sym,
                "name": name_map.get(sym, sym),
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
    no_data_eq_w = 0.0

    for i, t in enumerate(tickers):
        m = metas[t]
        w = float(weights[i])
        sectors = m.get("sectors") or {}
        is_non_equity = (
            m.get("is_cash")
            or m.get("defensive")
            or m.get("is_crypto")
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
        elif m.get("is_unprofitable"):
            unprofitable_eq_w += w
        else:
            no_data_eq_w += w

    portfolio_pe = round(pe_w_sum / inv_pe_sum, 1) if (pe_w_sum >= 0.05 and inv_pe_sum > 0) else None
    pe_unprofitable_pct = round(unprofitable_eq_w * 100.0, 1)
    pe_no_data_pct = round(no_data_eq_w * 100.0, 1)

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

    if ter_pct <= 0.0:
        fee_drag_10y_10k = 0
    else:
        net_r = float(np.clip(port_cagr, 0.02, 0.12))
        gross_r = net_r + ter_pct / 100.0
        val_gross_10y = 10000.0 * ((1.0 + gross_r) ** 10)
        val_net_10y = 10000.0 * ((1.0 + net_r) ** 10)
        fee_drag_10y_10k = int(round(max(0.0, val_gross_10y - val_net_10y)))

    geo_totals: dict[str, float] = {}
    country_totals: dict[str, float] = {}
    curr_totals: dict[str, float] = {}
    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100)
        m = metas[t]
        for g_code, g_share in (m.get("geo") or {"US": 1.0}).items():
            g_lbl = GEO_RU.get(g_code, g_code)
            geo_totals[g_lbl] = geo_totals.get(g_lbl, 0.0) + w_pct * g_share

        for iso_code, c_share in (m.get("geo_countries") or {}).items():
            iso = str(iso_code).upper()
            if iso:
                country_totals[iso] = country_totals.get(iso, 0.0) + w_pct * float(c_share)

        c_lbl = m.get("currency") or "USD"
        curr_totals[c_lbl] = curr_totals.get(c_lbl, 0.0) + w_pct

    geography = {k: round(v, 1) for k, v in sorted(geo_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}
    currencies = {k: round(v, 1) for k, v in sorted(curr_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}

    sorted_countries = [
        {"code": iso, "name": COUNTRY_RU.get(iso, iso), "pct": round(val, 1)}
        for iso, val in sorted(country_totals.items(), key=lambda x: x[1], reverse=True)
        if val >= 0.3
    ]
    countries_map = {item["code"]: item["pct"] for item in sorted_countries}

    return {
        "top_holdings": top_holdings,
        "portfolio_pe": portfolio_pe,
        "pe_unprofitable_pct": pe_unprofitable_pct,
        "pe_no_data_pct": pe_no_data_pct,
        "bench_pe": round(float(bench_pe), 1),
        "sp500_pe": round(float(bench_pe), 1),
        "div_yield_pct": div_yield_pct,
        "annual_div_10k": annual_div_10k,
        "monthly_div_10k": monthly_div_10k,
        "ter_pct": ter_pct,
        "etf_weight_pct": round(etf_weight_pct, 1),
        "cash_weight_pct": round(cash_weight_pct, 1),
        "fee_drag_10y_10k": fee_drag_10y_10k,
        "geography": geography,
        "countries": sorted_countries,
        "countries_map": countries_map,
        "currencies": currencies,
    }


def calc_style_box(
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    mcap_usd_map: dict[str, float],
) -> dict:
    """Строит матрицу стилей 3×3 (Размер бизнеса в USD × Стоимость/Баланс/Рост) для акционной части портфеля."""
    cells = {k: 0.0 for k in STYLE_CELL_KEYS}
    equity_pct = 0.0
    non_equity_pct = 0.0

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        sectors = m.get("sectors") or {}
        if (
            m.get("is_cash")
            or m.get("defensive")
            or m.get("is_crypto")
            or "Bonds" in sectors
            or "Gold / Commodities" in sectors
            or "Crypto" in sectors
        ):
            non_equity_pct += w_pct
            continue

        equity_pct += w_pct
        sw = m.get("style_weights") or {}
        if m.get("is_etf") and sw:
            sw_norm = _normalize_weights_dict(sw)
            for k, share in sw_norm.items():
                if k in cells:
                    cells[k] += w_pct * share
            continue

        mcap_usd = float(mcap_usd_map.get(t, m.get("market_cap_b") or 0.0))
        if m.get("is_etf") or mcap_usd == 0.0 or mcap_usd >= 50.0:
            sz = "large"
        elif mcap_usd >= 5.0:
            sz = "mid"
        else:
            sz = "small"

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
    rf_avg_pct: float = 4.0,
) -> dict:
    """Считает Паспорт здоровья портфеля: 5 осей радара (0–100), общий балл и архетип."""
    sharpe = float(metrics["sharpe"])
    bench_sharpe = float(metrics["bench_sharpe"])
    cagr_pct = float(metrics["cagr_pct"])
    mdd_abs = abs(float(metrics["max_drawdown_pct"]))
    es_loss = max(0.0, -float(metrics["expected_shortfall_95_pct"]))
    ter = float(composition["ter_pct"])
    cash_pct = float(composition["cash_weight_pct"])
    risky_pct = max(0.0, 100.0 - cash_pct)
    broad_share_of_risky = (broad_etf_weight / risky_pct) if risky_pct >= 1.0 else 0.0

    # 1. Эффективность (КПД)
    if cash_pct >= 99.5:
        # 0% кэш теряет к инфляции и безрисковой ставке; T-Bills сохраняют ликвидность, но без премии за риск
        score_eff = 24 if cagr_pct < max(0.5, rf_avg_pct - 1.0) else 46
    else:
        eff_base = np.clip(45.0 + sharpe * 40.0, 10.0, 95.0)
        eff_bonus = np.clip((sharpe - bench_sharpe) * 18.0, -15.0, 15.0)
        score_eff = int(round(float(np.clip(eff_base + eff_bonus, 10.0, 100.0))))

    # 2. Диверсификация
    eff_n = float(corr_info["effective_n"])
    top_sec = max(sectors_breakdown.values()) if sectors_breakdown else 100.0
    if composition.get("top_holdings"):
        top_hold = float(composition["top_holdings"][0]["total_pct"])
    else:
        # Для 100% золота / 100% биткоина / одного неширокого ETF не даём бесплатные 20/20 за пустой top_holdings
        non_broad_max = max(
            (float(p["weight_pct"]) for p in positions_table if not p.get("broad") and not p.get("is_cash")),
            default=0.0,
        )
        top_hold = non_broad_max

    if cash_pct >= 99.5:
        score_div = 20
    else:
        eff_n_adj = eff_n + (broad_etf_weight / 100.0) * 2.5
        div_eff_part = np.clip((eff_n_adj / 4.0) * 55.0, 10.0, 55.0)
        div_sec_part = np.clip((1.0 - max(0.0, top_sec - 25.0) / 75.0) * 25.0, 0.0, 25.0)
        div_hold_part = np.clip((1.0 - max(0.0, top_hold - 12.0) / 50.0) * 20.0, 0.0, 20.0)
        score_div = int(round(float(np.clip(div_eff_part + div_sec_part + div_hold_part, 12.0, 100.0))))

    # 3. Стрессоустойчивость
    if cash_pct >= 99.5:
        # Для 0% кэша учитываем риск инфляционного обесценения, для T-Bills — высокий защитный балл
        score_res = 65 if cagr_pct < 0.5 else 82
    else:
        mdd_score = np.clip(100.0 - max(0.0, mdd_abs - 8.0) * 1.65, 10.0, 100.0)
        es_score = np.clip(100.0 - max(0.0, es_loss - 4.0) * 3.2, 10.0, 100.0)
        buf_bonus = np.clip(defensive_and_cash_weight * 0.25, 0.0, 12.0)
        score_res = int(round(float(np.clip(0.55 * mdd_score + 0.45 * es_score + buf_bonus, 12.0, 100.0))))

    # 4. Контроль риска (учитываем, что широкие индексные ETF вроде VOO/VT внутри уже диверсифицированы!)
    if cash_pct >= 99.5:
        score_ctrl = 72 if cagr_pct < 0.5 else 88
    elif broad_share_of_risky >= 0.85:
        # Например, 80% VOO + 20% CASH_MMF или 100% VWRA.L — риск несёт широкий индекс из сотен компаний
        score_ctrl = int(round(float(np.clip(82.0 + defensive_and_cash_weight * 0.25, 80.0, 94.0))))
    else:
        non_broad_risky = [p for p in positions_table if not p.get("is_cash") and not p.get("broad")]
        max_rc_non_broad = max((float(p["risk_contrib_pct"]) for p in non_broad_risky), default=0.0)
        # Для широкого ETF берём сглажённый вклад в риск (0.45x), чтобы VOO+кэш не штрафовались как одиночная акция
        max_rc_broad_eff = max(
            (float(p["risk_contrib_pct"]) * 0.45 for p in positions_table if p.get("broad") and not p.get("is_cash")),
            default=0.0,
        )
        eff_max_rc = max(max_rc_non_broad, max_rc_broad_eff)

        # Разрыв между вкладом в риск и весом среди рисковой части
        risky_scale = 100.0 / max(risky_pct, 1.0)
        max_gap = max(
            (
                float(p["risk_contrib_pct"]) - float(p["weight_pct"]) * risky_scale
                for p in non_broad_risky
            ),
            default=0.0,
        )
        ctrl_base = np.clip(100.0 - max(0.0, eff_max_rc - 30.0) * 1.15, 15.0, 96.0)
        ctrl_pen = np.clip(max(0.0, max_gap - 10.0) * 1.2, 0.0, 30.0)
        score_ctrl = int(round(float(np.clip(ctrl_base - ctrl_pen, 15.0, 98.0))))

    # 5. Издержки (TER)
    score_cost = int(round(float(np.clip(100.0 - ter * 110.0, 20.0, 100.0))))

    total_score = int(round(
        0.25 * score_eff
        + 0.23 * score_div
        + 0.22 * score_res
        + 0.20 * score_ctrl
        + 0.10 * score_cost
    ))

    beta = float(metrics["beta"])
    tech_pct = float(metrics["effective_tech_pct"])
    if cash_pct >= 70.0:
        archetype = "Денежный резерв"
        subtitle = "Капитал в ожидании: минимальный рыночный риск, но доходность ограничена ставкой кэша."
    elif broad_share_of_risky >= 0.80 and beta <= 1.10:
        archetype = "Индексное ядро"
        subtitle = "Широкая диверсификация через индексные фонды, низкие комиссии и контроль просадок."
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
        subtitle = "Результат портфеля сильно зависит от 1–2 ключевых позиций."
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
    rf_daily_ret: pd.Series,
    risk_rf_ret: pd.Series,
    risk_ann: float,
    calendar_years: float,
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    spy_betas: dict[str, float],
    rebalance: str = "annual",
    stock_cap: float = 0.30,
    etf_cap: float = 0.65,
) -> dict | None:
    """
    Устойчивый автооптимизатор весов Max Sharpe:
    - Ковариационная матрица: Ledoit-Wolf shrinkage (постоянная корреляция) — снижает шум;
    - Ожидаемые избыточные доходности: байесовское сжатие выборочных данных к CAPM-равновесию — защита от переобучения;
    - Оценка итоговых метрик (CAGR, Sharpe, MDD) — на фактическом симуляторе с выбранной ребалансировкой и ^IRX.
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

    # Исправлено: при 2–3 акциях не запираем веса в 48–52%, а даём разумный простор для оптимизации
    if float(np.sum(ub)) < risky_budget + 0.15:
        if k == 2:
            ub = np.full(k, min(risky_budget, max(0.80 * risky_budget, lb[0] + 0.10)), dtype=float)
        else:
            scale = risky_budget / max(float(np.sum(ub)), 1e-6)
            ub = np.minimum(np.maximum(ub * scale + 0.20, (risky_budget / k) + 0.18), risky_budget)
        cap_relaxed = True

    ub = np.maximum(ub, lb + 1e-4)

    # Ledoit-Wolf shrinkage covariance только для рисковых активов (кэш имеет нулевой риск)
    risky_tickers = [tickers[i] for i in risky_idx]
    risky_excess_mat = risk_asset_rets[risky_tickers].sub(risk_rf_ret, axis=0).dropna()
    if len(risky_excess_mat) < 15:
        return None

    cov_lw, lw_delta = _ledoit_wolf_const_corr(risky_excess_mat.values, risk_ann)

    # Байесовское сжатие ожидаемых избыточных доходностей к CAPM prior
    sample_mu = risky_excess_mat.mean(axis=0).values * risk_ann
    prior_mu = np.array([
        max(0.008, float(np.clip(spy_betas.get(t, 1.0), 0.10, 1.80)) * 0.055)
        if not metas[t].get("defensive")
        else 0.015
        for t in risky_tickers
    ], dtype=float)

    sample_trust = float(np.clip(calendar_years / (calendar_years + 5.0), 0.15, 0.50))
    shrunk_mu = sample_trust * sample_mu + (1.0 - sample_trust) * prior_mu

    base_cash_vec = np.zeros(len(tickers), dtype=float)
    for i in cash_idx:
        base_cash_vec[i] = float(weights[i])

    def _full_w(w_r: np.ndarray) -> np.ndarray:
        fw = base_cash_vec.copy()
        for pos, idx in enumerate(risky_idx):
            fw[idx] = w_r[pos]
        return fw

    def _shrunk_obj_and_grad(w_r: np.ndarray) -> tuple[float, np.ndarray]:
        mu_p = float(w_r @ shrunk_mu)
        var_p = float(w_r @ cov_lw @ w_r)
        vol_p = math.sqrt(max(var_p, 1e-10))
        grad_vol = (cov_lw @ w_r) / vol_p

        if mu_p >= 0.0:
            score = mu_p / vol_p
            grad = (shrunk_mu / vol_p) - (mu_p / (vol_p * vol_p)) * grad_vol
        else:
            score = mu_p * vol_p
            grad = (shrunk_mu * vol_p) + (mu_p * grad_vol)
        return score, grad

    def _eval_realized(fw: np.ndarray) -> tuple[float, float, float, float]:
        p_daily = simulate_portfolio_returns(asset_rets[tickers], fw, rebalance=rebalance)
        cagr = float((1.0 + p_daily).prod() ** (1.0 / calendar_years) - 1.0)
        if risk_ann <= 60.0:
            p_r = (1.0 + p_daily).resample("W-FRI").prod() - 1.0
            p_r = p_r.reindex(risk_rf_ret.index).dropna()
            ex = p_r - risk_rf_ret.reindex(p_r.index).fillna(0.0)
        else:
            p_r = p_daily
            ex = p_r - rf_daily_ret.reindex(p_r.index).fillna(0.0)
        vol = float(p_r.std(ddof=1) * math.sqrt(risk_ann)) if len(p_r) > 1 else 0.0
        ex_vol = float(ex.std(ddof=1) * math.sqrt(risk_ann)) if len(ex) > 1 else 0.0
        sharpe = float((ex.mean() * risk_ann) / ex_vol) if (vol > 1e-4 and ex_vol > 1e-6) else 0.0
        mdd = max_drawdown(p_daily)
        return cagr, vol, sharpe, mdd

    rng = np.random.default_rng(42)
    w_cur_r = np.array([weights[i] for i in risky_idx], dtype=float)
    starts = [
        _project_box_simplex(w_cur_r, lb, ub, risky_budget),
        _project_box_simplex(np.full(k, risky_budget / k, dtype=float), lb, ub, risky_budget),
    ]
    best_rand_w = starts[0]
    best_rand_sc = -1e9
    for _ in range(300):
        cand = rng.dirichlet(np.ones(k)) * risky_budget
        cand = _project_box_simplex(cand, lb, ub, risky_budget)
        sc, _ = _shrunk_obj_and_grad(cand)
        if sc > best_rand_sc:
            best_rand_sc = sc
            best_rand_w = cand
    starts.append(best_rand_w)

    best_w_r = starts[0]
    best_sc = -1e9

    for w0 in starts:
        w = w0.copy()
        sc, g = _shrunk_obj_and_grad(w)
        step = 0.25
        for _ in range(140):
            improved = False
            cur_step = step
            for _ in range(12):
                w_new = _project_box_simplex(w + cur_step * g, lb, ub, risky_budget)
                sc_new, g_new = _shrunk_obj_and_grad(w_new)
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
    pct_arr = np.round(opt_weights * 100.0, 1)
    for i in cash_idx:
        pct_arr[i] = round(float(weights[i] * 100.0), 1)
    ub_pct_map = {risky_idx[pos]: round(float(ub[pos] * 100.0), 1) for pos in range(k)}
    lb_pct_map = {risky_idx[pos]: round(float(lb[pos] * 100.0), 1) for pos in range(k)}

    residual = round(100.0 - float(np.sum(pct_arr)), 1)
    if abs(residual) >= 0.05:
        if residual > 0:
            cands = [idx for idx in risky_idx if pct_arr[idx] + residual <= ub_pct_map[idx] + 1e-6]
        else:
            cands = [idx for idx in risky_idx if pct_arr[idx] + residual >= lb_pct_map[idx] - 1e-6]
        target_idx = max(cands, key=lambda idx: pct_arr[idx]) if cands else max(risky_idx, key=lambda idx: pct_arr[idx])
        pct_arr[target_idx] = round(max(0.1, pct_arr[target_idx] + residual), 1)

    opt_w_clean = pct_arr / 100.0
    cur_shrunk_sc, _ = _shrunk_obj_and_grad(w_cur_r)
    opt_shrunk_sc, _ = _shrunk_obj_and_grad(np.array([opt_w_clean[i] for i in risky_idx], dtype=float))

    cur_cagr, cur_vol, cur_sharpe, cur_mdd = _eval_realized(weights)
    opt_cagr, opt_vol, opt_sharpe, opt_mdd = _eval_realized(opt_w_clean)

    max_w_change = float(np.max(np.abs(opt_w_clean - weights))) * 100.0
    already_optimal = (opt_shrunk_sc - cur_shrunk_sc) < 0.015 and max_w_change < 3.0

    if already_optimal:
        pct_arr = np.round(weights * 100.0, 1)
        for i in cash_idx:
            pct_arr[i] = round(float(weights[i] * 100.0), 1)
        residual_cur = round(100.0 - float(np.sum(pct_arr)), 1)
        if abs(residual_cur) >= 0.05:
            target_idx = max(risky_idx, key=lambda idx: pct_arr[idx])
            pct_arr[target_idx] = round(max(0.1, pct_arr[target_idx] + residual_cur), 1)
        opt_cagr, opt_vol, opt_sharpe, opt_mdd = cur_cagr, cur_vol, cur_sharpe, cur_mdd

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
        "robust_shrinkage": True,
        "lw_shrinkage": lw_delta,
        "negative_excess": bool(opt_sharpe <= 0.0),
        "cash_locked_pct": round(cash_share * 100.0, 1),
        "stock_cap_pct": int(round(stock_cap * 100)),
        "cap_relaxed": cap_relaxed,
        "current_sharpe": round(cur_sharpe, 2),
        "opt_sharpe": round(opt_sharpe, 2),
        "opt_cagr_pct": round(opt_cagr * 100.0, 1),
        "opt_vol_pct": round(opt_vol * 100.0, 1),
        "current_mdd_pct": round(cur_mdd * 100.0, 1),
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
    rebalance: str = "annual",
) -> dict | None:
    """Короткий персонализированный разбор портфеля через Gemini (кэш 30 дней по составу, бенчмарку и ребалансу)."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None

    sig_items = sorted((p["ticker"], round(p["weight_pct"], 1)) for p in positions_table)
    sig_raw = json.dumps({"items": sig_items, "bench": bench_info["ticker"], "rebal": rebalance}, ensure_ascii=False)
    cache_key = "port_ai_v3:" + hashlib.sha256(sig_raw.encode("utf-8")).hexdigest()[:24]

    with _db_conn() as conn:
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
    rebal_lbl = REBALANCE_MODES.get(rebalance, REBALANCE_MODES["annual"])["label"]

    prompt = (
        "Ты опытный риск-аналитик инвестиционного сообщества. Проанализируй портфель инвестора строго по фактам "
        "(без индивидуальных инвест-рекомендаций и призывов купить/продать конкретные тикеры).\n"
        f"Состав: {pos_str}\n"
        f"Эталон сравнения: {b_lbl}. Режим моделирования: {rebal_lbl}. Фактический период расчёта: {p_lbl}.\n"
        f"Метрики ({p_lbl}): CAGR {metrics['cagr_pct']}% ({b_lbl}: {metrics['bench_cagr_pct']}%), "
        f"Бета {metrics['beta']}, Альфа (Jensen) {metrics['alpha_pct']}%, "
        f"Sharpe {metrics['sharpe']} ({b_lbl}: {metrics['bench_sharpe']}), "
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
            with _db_conn() as conn:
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
    """Строит ряд просадок «Под водой» (в %) с bucket-min и отдельной финальной точкой, чтобы дно никогда не терялось."""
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
        # Бакетуем первые n-1 точек в (max_pts - 1) бакетов по минимуму, а финальную точку добавляем отдельно
        n_buckets = max_pts - 1
        edges = np.linspace(0, n - 1, n_buckets + 1, dtype=int)
        dates_out = []
        p_out = []
        b_out = []
        for k in range(n_buckets):
            lo, hi = int(edges[k]), int(edges[k + 1])
            if hi <= lo:
                continue
            p_slice = p_all[lo:hi]
            b_slice = b_all[lo:hi]
            min_idx = lo + int(np.argmin(p_slice))
            dates_out.append(dates_all[min_idx].strftime("%m.%Y"))
            p_out.append(round(float(np.min(p_slice)), 1))
            b_out.append(round(float(np.min(b_slice)), 1))
        dates_out.append(dates_all[-1].strftime("%m.%Y"))
        p_out.append(round(float(p_all[-1]), 1))
        b_out.append(round(float(b_all[-1]), 1))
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


def _attach_virtual_cash_series(
    df: pd.DataFrame,
    cash_tickers: list[str],
    rf_step_series: pd.Series | None = None,
) -> pd.DataFrame:
    """
    Добавляет синтетические ряды для виртуального кэша:
    - CASH_USD: 0% годовых (плоская линия 100.0);
    - CASH_MMF: фактическая динамическая ставка US T-Bills (^IRX) по дням.
    """
    if not cash_tickers or df.empty:
        return df
    out = df.copy()
    n_steps = max(1, len(out) - 1)
    total_years = max(0.0, (out.index[-1] - out.index[0]).days / 365.25)
    idx_arr = np.arange(len(out), dtype=float)
    for ct in cash_tickers:
        if ct == "CASH_USD":
            out[ct] = 100.0
        elif ct == "CASH_MMF" and rf_step_series is not None and not rf_step_series.empty:
            rf_aligned = rf_step_series.reindex(out.index).fillna(0.0).copy()
            rf_aligned.iloc[0] = 0.0
            out[ct] = 100.0 * (1.0 + rf_aligned).cumprod().values
        else:
            rate = VIRTUAL_CASH[ct]["annual_rate"]
            if rate == 0.0 or total_years <= 0.0:
                out[ct] = 100.0
            else:
                step_factor = (1.0 + rate) ** (total_years / n_steps)
                out[ct] = 100.0 * (step_factor ** idx_arr)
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


def _clip_proxy_beta(raw_b: float, max_b: float) -> float:
    """
    Сохраняет защитные низкие беты (вплоть до 0.15) и отрицательные беты инверсных ETF (до -2.0),
    не искажая их искусственным полом 0.65.
    """
    if raw_b < -0.15:
        return float(np.clip(raw_b, -2.0, -0.15))
    return float(np.clip(raw_b, 0.15, max_b))


def _align_to_calendar(prices_full: pd.DataFrame, cols: list[str], target_index: pd.DatetimeIndex, max_gap_days: int = 7) -> pd.DataFrame:
    """
    Выравнивает котировки к торговому календарю эталона с защитой от выходных криптовалют:
    для каждого тикера берётся его чистый ряд без NaN и выполняется ffill с допуском max_gap_days календарных дней.
    """
    aligned = {}
    tol = pd.Timedelta(days=max_gap_days)
    for col in cols:
        if col not in prices_full.columns:
            continue
        s = prices_full[col].dropna()
        if s.empty:
            continue
        s = s[~s.index.duplicated(keep="last")].sort_index()
        aligned[col] = s.reindex(target_index, method="ffill", tolerance=tol)
    return pd.DataFrame(aligned, index=target_index)


def _fetch_metas_parallel(tickers: list[str]) -> dict[str, dict]:
    """Параллельно загружает метаданные бумаг (ограничено до 4 потоков для стабильности Render)."""
    uniq = list(dict.fromkeys(tickers))
    if len(uniq) <= 1:
        return {t: get_asset_meta(t) for t in uniq}
    workers = min(4, len(uniq))
    out: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {t: pool.submit(get_asset_meta, t) for t in uniq}
        for t, fut in futs.items():
            out[t] = fut.result()
    return out


def _analyze_portfolio_core(
    tickers: list[str],
    weights: np.ndarray,
    metas: dict[str, dict],
    bench_pe: float,
    bench_key: str,
    bench_info: dict,
    rebalance: str = "annual",
    fallback_rf: float = 0.04,
) -> tuple[dict, dict]:
    bench_ticker = bench_info["ticker"]
    bench_label = bench_info["label"]

    real_tickers = [t for t in tickers if t not in VIRTUAL_CASH]
    cash_tickers = [t for t in tickers if t in VIRTUAL_CASH]

    proxies: list[str] = []
    for m in metas.values():
        for p_key in ("proxy", "proxy_fallback"):
            pt = m.get(p_key)
            if pt and pt not in VIRTUAL_CASH:
                proxies.append(pt)
    proxies = list(dict.fromkeys(proxies))

    fx_tickers: list[str] = []
    for t in real_tickers:
        _, fx_sym, _ = _get_fx_conversion_spec(metas[t].get("price_currency", "USD"))
        if fx_sym:
            fx_tickers.append(fx_sym)

    all_needed = list(set(real_tickers + [bench_ticker, "SPY", "^IRX"] + proxies + fx_tickers))
    prices_full = download_close_prices(all_needed, start="1999-12-01")

    missing = [t for t in real_tickers if t not in prices_full.columns or prices_full[t].dropna().empty]
    if missing:
        raise ValueError(f"Не найдены данные по тикерам: {', '.join(missing)}")

    mcap_usd_map = {t: _compute_mcap_usd_b(metas[t], prices_full) for t in tickers}
    prices_full, fx_warnings = _convert_prices_to_usd(prices_full, real_tickers, metas)

    bench_series_full = prices_full[bench_ticker].dropna()
    if bench_series_full.empty:
        raise ValueError(f"Не найдены данные по эталону {bench_ticker}.")
    bench_dates_full = bench_series_full.index

    common_end = bench_dates_full[-1]
    for t in real_tickers:
        lv = prices_full[t].last_valid_index()
        if lv is not None and (common_end - lv).days > 5:
            common_end = lv

    bench_dates = bench_dates_full[bench_dates_full <= common_end]
    target_start = common_end - pd.DateOffset(years=5)
    cols_needed = list(dict.fromkeys(real_tickers + [bench_ticker]))

    # Выравнивание к торговому календарю эталона ДО ffill (защита от выходных BTC-USD / ETH-USD)
    aligned_market = _align_to_calendar(prices_full, cols_needed, bench_dates, max_gap_days=7)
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

    # Динамическая безрисковая ставка ^IRX (13-Week US T-Bills)
    rf_step_recent, rf_avg, rf_latest, used_live_irx = _build_rf_step_series(
        prices_full, recent_market.index, fallback_rate=fallback_rf
    )
    if "CASH_MMF" in metas:
        metas["CASH_MMF"] = {
            **metas["CASH_MMF"],
            "annual_rate": rf_latest,
            "div_yield": round(rf_latest * 100.0, 2),
        }

    recent_prices = _attach_virtual_cash_series(recent_market, cash_tickers, rf_step_series=rf_step_recent)

    rets = recent_prices.pct_change().dropna()
    asset_rets = rets[tickers]
    bench_ret = rets[bench_ticker]
    rf_daily_ret = rf_step_recent.reindex(rets.index).fillna(0.0)

    # Симуляция доходности портфеля с выбранной ребалансировкой ('annual' или 'none')
    port_ret = simulate_portfolio_returns(asset_rets, weights, rebalance=rebalance)

    calendar_years = max(0.15, (recent_prices.index[-1] - recent_prices.index[0]).days / 365.25)
    period_years = round(calendar_years, 1)
    period_label = "5л" if period_years >= 4.8 else f"{period_years}г"

    has_non_us_exchange = any(_is_non_us_ticker(t) for t in real_tickers)
    weekly_prices = recent_prices.resample("W-FRI").last().dropna()
    weekly_rets = weekly_prices.pct_change().dropna()
    use_weekly_risk = has_non_us_exchange and len(weekly_rets) >= 26

    if use_weekly_risk:
        risk_asset_rets = weekly_rets[tickers]
        risk_bench_ret = weekly_rets[bench_ticker]
        risk_port_ret = ((1.0 + port_ret).resample("W-FRI").prod() - 1.0).reindex(weekly_rets.index).fillna(0.0)
        risk_rf_ret = ((1.0 + rf_daily_ret).resample("W-FRI").prod() - 1.0).reindex(weekly_rets.index).fillna(0.0)
        risk_ann = 52.0
    else:
        risk_asset_rets = asset_rets
        risk_bench_ret = bench_ret
        risk_port_ret = port_ret
        risk_rf_ret = rf_daily_ret
        risk_ann = 252.0

    chart_data = build_growth_chart(port_ret, bench_ret, recent_prices.index[0], period_years=period_years)
    drawdown_data = build_drawdown_chart(port_ret, bench_ret, recent_prices.index[0], period_years=period_years)

    # Доходность по годам (используем тот же режим ребалансировки и динамический ^IRX)
    is_latest_ytd = (common_end.month < 12 or common_end.day < 25)
    last_full_year = int(common_end.year) - 1 if is_latest_ytd else int(common_end.year)
    annual_start = pd.Timestamp(year=last_full_year - 5, month=12, day=20)
    annual_market = aligned_market.loc[aligned_market.index >= annual_start].dropna()
    if len(annual_market) >= 2:
        rf_step_annual, _, _, _ = _build_rf_step_series(prices_full, annual_market.index, fallback_rate=fallback_rf)
        annual_prices = _attach_virtual_cash_series(annual_market, cash_tickers, rf_step_series=rf_step_annual)
        annual_rets = annual_prices.pct_change().dropna()
        annual_port_ret = simulate_portfolio_returns(annual_rets[tickers], weights, rebalance=rebalance)
        annual_bench_ret = annual_rets[bench_ticker]
        annual_returns = calc_annual_returns(annual_port_ret, annual_bench_ret)
    else:
        annual_returns = []

    recovery_stats = calc_recovery_stats(port_ret)
    corr_info = calc_correlation_pairs(risk_asset_rets, tickers, weights, metas)

    # Согласованная арифметическая регрессия избыточных доходностей (Jensen's Alpha, Sharpe, Sortino) + геометрический CAGR
    ex_port = risk_port_ret - risk_rf_ret
    ex_bench = risk_bench_ret - risk_rf_ret

    var_m = float(np.var(ex_bench, ddof=1))
    port_vol = float(risk_port_ret.std(ddof=1) * np.sqrt(risk_ann))
    bench_vol = float(risk_bench_ret.std(ddof=1) * np.sqrt(risk_ann))
    ex_port_vol = float(ex_port.std(ddof=1) * np.sqrt(risk_ann))
    ex_bench_vol = float(ex_bench.std(ddof=1) * np.sqrt(risk_ann))

    is_pure_cash = all(metas[t].get("is_cash") for t in tickers)
    if (not is_pure_cash) and port_vol > 1e-4 and var_m > 1e-10:
        cov_pm = float(np.cov(ex_port, ex_bench)[0, 1])
        port_beta = cov_pm / var_m
        corr_bench = float(ex_port.corr(ex_bench))
        if math.isnan(corr_bench):
            corr_bench = 0.0
    else:
        port_beta = 0.0
        corr_bench = 0.0

    port_cagr = float((1 + port_ret).prod() ** (1.0 / calendar_years) - 1)
    bench_cagr = float((1 + bench_ret).prod() ** (1.0 / calendar_years) - 1)

    if is_pure_cash:
        alpha = float(ex_port.mean() * risk_ann)
        sharpe = 0.0
        sortino = 0.0
    else:
        alpha = float((ex_port.mean() - port_beta * ex_bench.mean()) * risk_ann)
        sharpe = float((ex_port.mean() * risk_ann) / ex_port_vol) if ex_port_vol > 1e-6 else 0.0
        downside = np.minimum(0.0, ex_port)
        downside_dev = float(np.sqrt(np.mean(downside ** 2)) * np.sqrt(risk_ann))
        sortino = float((ex_port.mean() * risk_ann) / downside_dev) if downside_dev > 1e-6 else 0.0

    bench_sharpe = float((ex_bench.mean() * risk_ann) / ex_bench_vol) if ex_bench_vol > 1e-6 else 0.0

    port_mdd = max_drawdown(port_ret)
    bench_mdd = max_drawdown(bench_ret)
    upside_cap, downside_cap = calc_capture_ratios(port_ret, bench_ret)
    expected_shortfall_95 = calc_expected_shortfall_95(port_ret)

    cov_matrix = risk_asset_rets.cov().values * risk_ann
    for i, t in enumerate(tickers):
        if metas[t].get("is_cash"):
            cov_matrix[i, :] = 0.0
            cov_matrix[:, i] = 0.0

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
            a_ex = risk_asset_rets[t] - risk_rf_ret
            a_beta = float(np.cov(a_ex, ex_bench)[0, 1] / var_m) if var_m > 1e-10 else 1.0
            a_vol_pct = float(risk_asset_rets[t].std(ddof=1) * np.sqrt(risk_ann) * 100)
        profile, factor = classify_position(m, a_beta, a_vol_pct, mcap_usd_map[t])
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

    composition = calc_composition_xray(tickers, weights, metas, port_cagr, bench_pe=bench_pe)
    style_box = calc_style_box(tickers, weights, metas, mcap_usd_map)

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

    spy_recent_idx = recent_market.index
    proxy_cols = [c for c in dict.fromkeys(real_tickers + ["SPY"] + proxies) if c in prices_full.columns]
    recent_for_proxy = _align_to_calendar(prices_full, proxy_cols, spy_recent_idx, max_gap_days=7)

    # Модель DCA (геометрическая медианная доходность без обрушения в минус на волатильных активах)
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
            if use_weekly_risk:
                spy_risk_r = spy_s.resample("W-FRI").last().dropna().pct_change().dropna()
            else:
                spy_risk_r = spy_s.pct_change().dropna()
            aligned_spy = pd.concat([
                risk_port_ret.rename("p"),
                spy_risk_r.rename("s"),
                risk_rf_ret.rename("rf"),
            ], axis=1).dropna()
            ex_p_s = aligned_spy["p"] - aligned_spy["rf"]
            ex_s = aligned_spy["s"] - aligned_spy["rf"]
            var_spy = float(np.var(ex_s, ddof=1)) if len(aligned_spy) > 10 else 0.0
            if var_spy > 1e-10 and port_vol > 1e-4:
                port_beta_spy = float(np.cov(ex_p_s, ex_s)[0, 1] / var_spy)
            else:
                port_beta_spy = port_beta
            port_alpha_spy = float((ex_p_s.mean() - port_beta_spy * ex_s.mean()) * risk_ann)
        else:
            port_beta_spy = port_beta
            port_alpha_spy = alpha

        alpha_adj_spy = float(np.clip(port_alpha_spy * 0.20, -0.025, 0.025))
        # Медианная (геометрическая) премия за риск рынка ~5.0% годовых поверх текущей ставки T-Bills
        eff_beta = float(np.clip(port_beta_spy, -0.5, 1.75))
        geom_exp = cash_contrib_rate + risky_w * rf_latest + eff_beta * 0.050 + alpha_adj_spy
        floor_r = -0.02 if port_beta_spy < -0.1 else 0.015
        dca_base_rate = float(np.clip(geom_exp, floor_r, 0.145))
        dca_vol = port_vol

    dca_model = {
        "base_rate": round(dca_base_rate, 4),
        "vol": round(dca_vol, 4),
        "beta_spy": round(port_beta_spy, 2),
        "rf_latest": round(rf_latest, 4),
        "inflation_rate": 0.028,
    }

    beta_to_proxy: dict[str, float] = {}
    beta_to_fallback: dict[str, float] = {}
    beta_to_spy: dict[str, float] = {}
    for t in real_tickers:
        m = metas[t]
        if m.get("defensive"):
            beta_to_proxy[t] = 1.0
            beta_to_fallback[t] = 1.0
            beta_to_spy[t] = 1.0
            continue

        t_non_us = _is_non_us_ticker(t)
        p_t = m["proxy"]
        fb_t = m.get("proxy_fallback") or "SPY"
        max_b = 2.0 if m.get("is_crypto") else 1.50

        if m.get("proxy_exact_track") or p_t == t or p_t not in recent_for_proxy.columns:
            beta_to_proxy[t] = 1.0
        else:
            raw_bp = _calc_relative_beta(recent_for_proxy[t], recent_for_proxy[p_t], use_weekly=t_non_us)
            beta_to_proxy[t] = _clip_proxy_beta(raw_bp, max_b)

        if fb_t == t or fb_t not in recent_for_proxy.columns:
            beta_to_fallback[t] = 1.0
        else:
            raw_bfb = _calc_relative_beta(recent_for_proxy[t], recent_for_proxy[fb_t], use_weekly=t_non_us)
            beta_to_fallback[t] = _clip_proxy_beta(raw_bfb, max_b)

        if "SPY" in recent_for_proxy.columns and t != "SPY":
            raw_bs = _calc_relative_beta(recent_for_proxy[t], recent_for_proxy["SPY"], use_weekly=t_non_us)
            beta_to_spy[t] = _clip_proxy_beta(raw_bs, max(1.55, max_b))
        else:
            beta_to_spy[t] = 1.0

    # Стресс-тест по историческим кризисам (с честным режимом ребалансировки и динамическим ^IRX для кэша)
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

        rf_step_c, _, _, _ = _build_rf_step_series(prices_full, spy_idx, fallback_rate=fallback_rf)
        rf_c_ret = rf_step_c.reindex(spy_ret.index).fillna(0.0)

        b_col = window[bench_ticker].dropna() if bench_ticker in window.columns else pd.Series(dtype=float)
        if len(b_col) >= len(spy_col) * 0.8:
            b_al = _align_to_calendar(window, [bench_ticker], spy_idx, max_gap_days=7)[bench_ticker]
            ref_ret = b_al.pct_change().reindex(spy_ret.index).fillna(0.0)
            c_bench_label = bench_info["short"]
            c_bench_fallback = False
        else:
            ref_ret = spy_ret
            c_bench_label = "S&P 500"
            c_bench_fallback = (bench_ticker != "SPY")

        ref_dd = max_drawdown(ref_ret)
        used_proxy = False
        crisis_asset_rets: dict[str, pd.Series] = {}

        for t in tickers:
            m = metas[t]
            if m.get("is_cash"):
                if t == "CASH_USD":
                    r = pd.Series(0.0, index=spy_ret.index)
                else:
                    r = rf_c_ret.copy()
            else:
                col = window[t].dropna() if t in window.columns else pd.Series(dtype=float)
                if len(col) >= len(spy_col) * 0.8:
                    t_al = _align_to_calendar(window, [t], spy_idx, max_gap_days=7)[t]
                    r = t_al.pct_change().reindex(spy_ret.index).fillna(0.0)
                else:
                    used_proxy = True
                    proxy_ticker = m["proxy"]
                    fb_ticker = m.get("proxy_fallback") or "SPY"
                    p_col = window[proxy_ticker].dropna() if proxy_ticker in window.columns else pd.Series(dtype=float)
                    fb_col = window[fb_ticker].dropna() if fb_ticker in window.columns else pd.Series(dtype=float)

                    # Для GC=F (золото стартует в конце авг. 2000) принимаем покрытие >= 65%
                    min_cov = 0.65 if proxy_ticker == "GC=F" else 0.80
                    if len(p_col) >= len(spy_col) * min_cov:
                        p_al = _align_to_calendar(window, [proxy_ticker], spy_idx, max_gap_days=7)[proxy_ticker]
                        p_ret = p_al.pct_change().reindex(spy_ret.index).fillna(0.0)
                        scale = 1.0 if (m.get("defensive") or m.get("proxy_exact_track")) else beta_to_proxy.get(t, 1.0)
                        r = (p_ret * scale).clip(lower=-0.95)
                    elif len(fb_col) >= len(spy_col) * 0.8:
                        fb_al = _align_to_calendar(window, [fb_ticker], spy_idx, max_gap_days=7)[fb_ticker]
                        fb_ret = fb_al.pct_change().reindex(spy_ret.index).fillna(0.0)
                        scale = 1.0 if m.get("defensive") else beta_to_fallback.get(t, 1.0)
                        r = (fb_ret * scale).clip(lower=-0.95)
                    elif m.get("defensive"):
                        r = pd.Series(0.0, index=spy_ret.index)
                    else:
                        scale = beta_to_spy.get(t, 1.0)
                        r = (spy_ret * scale).clip(lower=-0.95)
            crisis_asset_rets[t] = r

        crisis_df = pd.DataFrame(crisis_asset_rets, index=spy_ret.index)[tickers]
        synth_port_ret = simulate_portfolio_returns(crisis_df, weights, rebalance=rebalance)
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
    if downside_cap < 0:
        down_phrase = f"а в падающие месяцы эталона в среднем даже подрастал (Downside Capture {downside_cap:.0f}%)"
    else:
        down_phrase = f"и ловил {downside_cap:.0f}% его падений в минусовые"

    if composition["cash_weight_pct"] >= 99.5:
        beta_text = (
            f"Портфель полностью в кэше/денежном рынке (бета 0.00 к {bench_label}): "
            f"он не реагирует на колебания фондового рынка, но и не участвует в его росте."
        )
    elif port_beta > 1.15:
        beta_text = (
            f"Агрессивный профиль (бета {port_beta:.2f} к {bench_label}): при падении эталона на 10% модель ожидает просадку около {drop_10:.1f}%. "
            f"За период ({period_label}) портфель забирал {upside_cap:.0f}% роста {bench_label} в плюсовые месяцы, {down_phrase}."
        )
    elif port_beta < 0.85:
        beta_text = (
            f"Спокойный профиль (бета {port_beta:.2f} к {bench_label}): при коррекции эталона на 10% ожидаемая просадка составит около {drop_10:.1f}%. "
            f"За период ({period_label}) портфель забирал {upside_cap:.0f}% роста {bench_label} в плюсовые месяцы, {down_phrase}."
        )
    else:
        beta_text = (
            f"Портфель движется в ритме {bench_label} (бета {port_beta:.2f}, корреляция {corr_bench:.2f}). "
            f"В растущие месяцы он забирал {upside_cap:.0f}% роста эталона, {down_phrase}."
        )

    if composition["cash_weight_pct"] >= 99.5:
        verdict = (
            f"Капитал в безрисковом резерве: за период ({period_label}) доходность составила {port_cagr*100:.1f}% годовых "
            f"против {bench_cagr*100:.1f}% у {bench_label} при нулевой просадке. "
            f"Это защитная пауза для сохранения ликвидности, но на длинном горизонте она уступает рынку акций."
        )
    elif sharpe > bench_sharpe + 0.1 and alpha > 0:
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

    rebal_info = REBALANCE_MODES.get(rebalance, REBALANCE_MODES["annual"])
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
        "rf_avg_pct": round(rf_avg * 100, 2),
        "rf_latest_pct": round(rf_latest * 100, 2),
        "rf_dynamic": bool(used_live_irx),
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
        "rebalance": rebal_info["code"],
        "rebalance_label": rebal_info["short"],
    }

    health_passport = calc_health_passport(
        metrics_dict,
        composition,
        sectors_breakdown,
        positions_table,
        corr_info,
        broad_etf_weight,
        defensive_and_cash_weight,
        rf_avg_pct=rf_avg * 100.0,
    )

    optimization = calc_max_sharpe_optimization(
        asset_rets=asset_rets,
        risk_asset_rets=risk_asset_rets,
        rf_daily_ret=rf_daily_ret,
        risk_rf_ret=risk_rf_ret,
        risk_ann=risk_ann,
        calendar_years=calendar_years,
        tickers=tickers,
        weights=weights,
        metas=metas,
        spy_betas=beta_to_spy,
        rebalance=rebalance,
        stock_cap=0.30,
        etf_cap=0.65,
    )

    result = {
        "benchmark": {
            "code": bench_key,
            "label": bench_label,
            "short": bench_info["short"],
        },
        "rebalance": rebal_info,
        "warnings": fx_warnings,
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
        "ai_review": None,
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

    ai_ctx = {
        "positions_table": positions_table,
        "metrics": metrics_dict,
        "composition": composition,
        "corr_info": corr_info,
        "recovery": recovery_stats,
        "bench_info": bench_info,
        "rebalance": rebalance,
    }
    return result, ai_ctx


def analyze_portfolio(
    positions: list[dict],
    benchmark: str = "SPY",
    rebalance: str = "annual",
    risk_free_rate: float = 0.04,
) -> dict:
    if not positions:
        raise ValueError("Портфель пуст.")

    _maybe_prune_cache()

    bench_key = (benchmark or "SPY").strip().upper()
    if bench_key not in BENCHMARKS:
        bench_key = "SPY"
    bench_info = BENCHMARKS[bench_key]

    rebal_key = (rebalance or "annual").strip().lower()
    if rebal_key not in REBALANCE_MODES:
        rebal_key = "annual"

    merged: dict[str, float] = {}
    for p in positions:
        raw_sym = p["ticker"].strip().upper()
        sym = INPUT_TICKER_ALIASES.get(raw_sym, raw_sym)
        w = float(p["weight"])
        if not math.isfinite(w) or w <= 0:
            raise ValueError("Вес каждой бумаги должен быть конечным числом больше 0.")
        merged[sym] = merged.get(sym, 0.0) + w

    tickers = list(merged.keys())
    raw_weights = np.array([merged[t] for t in tickers], dtype=float)
    weights = raw_weights / raw_weights.sum()

    # Захват семафора ДО параллельной загрузки метаданных защищает Render от OOM и бана Yahoo
    acquired = _CALC_SEM.acquire(timeout=20)
    if not acquired:
        raise TimeoutError("Сервер занят другими расчётами.")
    try:
        all_meta_tickers = list(dict.fromkeys(tickers + [bench_info["ticker"]]))
        fetched_metas = _fetch_metas_parallel(all_meta_tickers)
        metas = {t: fetched_metas[t] for t in tickers}
        bench_pe = fetched_metas[bench_info["ticker"]].get("pe") or bench_info["pe"]

        result, ai_ctx = _analyze_portfolio_core(
            tickers=tickers,
            weights=weights,
            metas=metas,
            bench_pe=bench_pe,
            bench_key=bench_key,
            bench_info=bench_info,
            rebalance=rebal_key,
            fallback_rf=risk_free_rate,
        )
    finally:
        _CALC_SEM.release()
        gc.collect()

    result["ai_review"] = _generate_portfolio_ai_review(**ai_ctx)
    return result