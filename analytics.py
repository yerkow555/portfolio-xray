from concurrent.futures import ThreadPoolExecutor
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
logger = logging.getLogger("portfolio_xray.analytics")

DB_PATH = Path(__file__).resolve().parent / "cache.db"
_CALC_SEM = threading.Semaphore(2)
META_SCHEMA_VERSION = 5
TICKER_SYM_RE = re.compile(r"^[A-Z0-9.\-]{1,12}$")

BENCHMARKS = {
    "SPY": {"ticker": "SPY", "label": "S&P 500", "short": "S&P 500"},
    "VT": {"ticker": "VT", "label": "Мир (VT)", "short": "Мир (VT)"},
    "QQQ": {"ticker": "QQQ", "label": "Nasdaq 100", "short": "Nasdaq"},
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

# Валюты, где Yahoo-пара XXXUSD=X (умножаем цену на курс)
FX_DIRECT_PAIRS = {
    "EUR": "EURUSD=X",
    "GBP": "GBPUSD=X",
    "AUD": "AUDUSD=X",
    "NZD": "NZDUSD=X",
}

# Валюты, где Yahoo-пара XXX=X (USD за 1 единицу, делим цену на курс)
FX_INVERSE_PAIRS = {
    "JPY": "JPY=X",
    "CHF": "CHF=X",
    "CAD": "CAD=X",
    "HKD": "HKD=X",
    "SEK": "SEK=X",
    "NOK": "NOK=X",
    "DKK": "DKK=X",
    "SGD": "SGD=X",
    "CNY": "CNY=X",
    "CNH": "CNH=X",
    "KRW": "KRW=X",
    "TWD": "TWD=X",
    "INR": "INR=X",
    "BRL": "BRL=X",
    "MXN": "MXN=X",
    "ZAR": "ZAR=X",
    "TRY": "TRY=X",
    "PLN": "PLN=X",
    "KZT": "KZT=X",
    "ILS": "ILS=X",
}

# Субъединицы валют (пенсы, агорот, центы ZAR -> делим цену на 100)
SUBUNIT_CURRENCIES = {
    "GBp": ("GBP", 100.0),
    "GBX": ("GBP", 100.0),
    "ILA": ("ILS", 100.0),
    "ZAc": ("ZAR", 100.0),
    "ZAC": ("ZAR", 100.0),
}

# Суффиксы неамериканских бирж (для определения кросс-часовых портфелей)
NON_US_EXCHANGE_SUFFIXES = (
    ".L", ".IL", ".DE", ".PA", ".AS", ".SW", ".MI", ".MC", ".BR",
    ".TO", ".V", ".T", ".HK", ".SS", ".SZ", ".KS", ".KQ", ".TW",
    ".AX", ".NZ", ".SI", ".NS", ".BO", ".SA", ".MX", ".JO", ".TA",
)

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
    "Other": "Прочее / без детализации",
}

ALLOWED_EQUITY_SECTORS = set(SECTOR_PROXIES.keys())
ALLOWED_ALL_SECTORS = set(SECTOR_RU.keys())
ALLOWED_GEO_KEYS = {"US", "Developed", "EM", "KZ", "Defensive", "Cash"}
ALLOWED_STYLE_CELLS = {
    "large_value", "large_blend", "large_growth",
    "mid_value", "mid_blend", "mid_growth",
    "small_value", "small_blend", "small_growth",
}

GEO_RU = {
    "US": "США",
    "Developed": "Развитые рынки (Европа / Азия)",
    "EM": "Развивающиеся рынки",
    "KZ": "Казахстан",
    "Defensive": "Защитные / Сырьё / Крипто",
    "Cash": "Кэш / Ликвидность",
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


def _safe_float(val) -> float | None:
    try:
        if val is None:
            return None
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except Exception:
        return None


def _extract_gemini_text(data: dict) -> str:
    """Безопасно извлекает финальный текст ответа Gemini, пропуская служебные thought-блоки."""
    candidates = data.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        return ""
    content = candidates[0].get("content") or {}
    parts = content.get("parts") or []
    texts = []
    for part in parts:
        if not isinstance(part, dict):
            continue
        if part.get("thought") is True:
            continue
        t = part.get("text")
        if isinstance(t, str) and t.strip():
            texts.append(t)
    return "\n".join(texts).strip()


def _call_gemini_json(prompt: str, max_tokens: int = 900, timeout: int = 10) -> dict | None:
    """Единая точка вызова Gemini API с учётом thinking-моделей, безопасным парсингом и логированием."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None

    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"

    gen_cfg: dict = {
        "maxOutputTokens": max_tokens,
        "responseMimeType": "application/json",
    }
    if "gemini-3" in model.lower():
        # Для reasoning-моделей Gemini 3/3.5 temperature игнорируется; задаём лёгкий уровень размышлений
        gen_cfg["thinkingConfig"] = {"thinkingLevel": "LOW"}
    else:
        gen_cfg["temperature"] = 0.25

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": gen_cfg,
    }

    try:
        resp = requests.post(
            url,
            headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
            json=payload,
            timeout=timeout,
        )
        if not resp.ok:
            logger.warning("Gemini API error %s (model=%s): %s", resp.status_code, model, resp.text[:300])
            return None
        data = resp.json()
        text = _extract_gemini_text(data)
        if not text:
            logger.warning("Gemini returned empty text (model=%s)", model)
            return None
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE).strip()
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else None
    except Exception as exc:
        logger.warning("Gemini call failed (model=%s): %s", model, exc)
        return None


def _map_country_to_geo(country: str | None, ticker: str) -> str:
    c = (country or "").strip().lower()
    if ticker.endswith(".IL") and any(k in ticker for k in ("HSBK", "KAP", "AIRA")):
        return "KZ"
    if "kazakh" in c:
        return "KZ"
    if "united states" in c or c in ("us", "usa"):
        return "US"
    if any(k in c for k in (
        "china", "taiwan", "india", "brazil", "mexico", "korea", "turkey",
        "south africa", "indonesia", "thailand", "malaysia", "vietnam",
        "philippines", "saudi", "arab emirates", "qatar", "chile", "peru",
        "colombia", "poland", "hungary", "greece", "egypt", "argentina",
    )):
        return "EM"
    if c:
        return "Developed"
    # Если country отсутствует, проверяем суффикс биржи, а не слепо записываем в США
    if any(ticker.endswith(sfx) for sfx in (".HK", ".SS", ".SZ", ".TW", ".KS", ".KQ", ".NS", ".BO", ".SA", ".MX")):
        return "EM"
    if any(ticker.endswith(sfx) for sfx in (".L", ".DE", ".PA", ".AS", ".SW", ".MI", ".MC", ".T", ".TO", ".AX")):
        return "Developed"
    return "US"


def _normalize_weights_dict(raw: dict, allowed_keys: set[str], min_sum: float = 0.85, max_sum: float = 1.15) -> dict[str, float] | None:
    if not isinstance(raw, dict) or not raw:
        return None
    cleaned: dict[str, float] = {}
    for k, v in raw.items():
        if k not in allowed_keys:
            continue
        fv = _safe_float(v)
        if fv is None or fv < 0.0:
            return None
        if fv > 0.0:
            cleaned[k] = fv
    if not cleaned:
        return None
    total = sum(cleaned.values())
    # Допускаем, если источник вернул проценты 0..100 вместо долей 0..1
    if 85.0 <= total <= 115.0:
        cleaned = {k: v / 100.0 for k, v in cleaned.items()}
        total = sum(cleaned.values())
    if not (min_sum <= total <= max_sum):
        return None
    return {k: round(v / total, 4) for k, v in cleaned.items()}


def _classify_etf_from_text(name: str, category: str, base_currency: str) -> dict:
    """Честная базовая классификация ETF строго по официальному названию/категории Yahoo (без выдуманных секторов)."""
    u = f"{name or ''} {category or ''}".upper()
    is_acc = any(tok in u for tok in ("(ACC)", " ACC", "ACCUMULAT", "CAPITALIS"))

    if "SILVER" in u:
        return {
            "asset_class": "commodities", "broad": False, "defensive": True, "is_acc": is_acc,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "SI=F",
            "geo": {"Defensive": 1.0}, "currency": f"Серебро ({base_currency})",
        }
    if "GOLD" in u:
        return {
            "asset_class": "gold", "broad": False, "defensive": True, "is_acc": is_acc,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "GC=F",
            "geo": {"Defensive": 1.0}, "currency": f"Золото ({base_currency})",
        }
    if any(k in u for k in ("PLATINUM", "PALLADIUM", "PRECIOUS", "COMMODIT", "OIL", "CRUDE", "URANIUM", "COPPER", "METAL")):
        return {
            "asset_class": "commodities", "broad": False, "defensive": True, "is_acc": is_acc,
            "sectors": {"Gold / Commodities": 1.0}, "proxy": "XLE",
            "geo": {"Defensive": 1.0}, "currency": f"Сырьё ({base_currency})",
        }
    if any(k in u for k in ("BITCOIN", "ETHEREUM", "CRYPTO", "SOLANA", "BTC", "ETH")):
        return {
            "asset_class": "crypto", "broad": False, "defensive": False, "is_acc": is_acc,
            "sectors": {"Crypto": 1.0}, "proxy": "QQQ",
            "geo": {"Defensive": 1.0}, "currency": f"Крипто ({base_currency})",
        }
    if any(k in u for k in ("TREASURY", "BOND", "FIXED INCOME", "AGGREGATE", "T-BILL", "CORPORATE DEBT", "TIPS", "GILTS", "ULTRASHORT", "MONEY MARKET")):
        proxy = "VUSTX" if any(k in u for k in ("20+", "LONG", "25+")) else ("VFISX" if any(k in u for k in ("0-3", "1-3", "SHORT", "T-BILL", "ULTRASHORT")) else "VFITX")
        return {
            "asset_class": "bonds", "broad": False, "defensive": True, "is_acc": is_acc,
            "sectors": {"Bonds": 1.0}, "proxy": proxy,
            "geo": {"US": 1.0} if base_currency == "USD" else {"Developed": 1.0},
            "currency": f"Облигации ({base_currency})",
        }
    if any(k in u for k in ("ALL-WORLD", "ACWI", "FTSE ALL", "TOTAL WORLD", "MSCI WORLD", "GLOBAL")):
        return {
            "asset_class": "equity", "broad": True, "defensive": False, "is_acc": is_acc,
            "sectors": {"Other": 1.0}, "proxy": "SPY",
            "geo": {"US": 0.63, "Developed": 0.27, "EM": 0.10} if any(k in u for k in ("ALL-WORLD", "ACWI", "TOTAL WORLD")) else {"US": 0.70, "Developed": 0.30},
            "currency": f"Мультивалюта (листинг {base_currency})",
        }
    if any(k in u for k in ("EMERGING", "CHINA", "INDIA", "BRAZIL")):
        return {
            "asset_class": "equity", "broad": True, "defensive": False, "is_acc": is_acc,
            "sectors": {"Other": 1.0}, "proxy": "SPY",
            "geo": {"EM": 1.0}, "currency": f"Мультивалюта (листинг {base_currency})",
        }
    if any(k in u for k in ("EX-US", "EAFE", "DEVELOPED", "EUROPE", "JAPAN", "INTERNATIONAL", "STOXX", "FTSE 100")):
        return {
            "asset_class": "equity", "broad": True, "defensive": False, "is_acc": is_acc,
            "sectors": {"Other": 1.0}, "proxy": "SPY",
            "geo": {"Developed": 1.0}, "currency": f"Мультивалюта (листинг {base_currency})",
        }

    is_nasdaq = any(k in u for k in ("NASDAQ 100", "NASDAQ-100", "QQQ"))
    is_broad_us = any(k in u for k in ("S&P 500", "S&P500", "TOTAL STOCK", "TOTAL US", "TOTAL MARKET", "RUSSELL 1000", "RUSSELL 3000", "DIVIDEND EQUITY", "LARGE BLEND"))
    return {
        "asset_class": "equity",
        "broad": is_broad_us and not is_nasdaq,
        "defensive": False,
        "is_acc": is_acc,
        "sectors": {"Other": 1.0},
        "proxy": "QQQ" if is_nasdaq else "SPY",
        "geo": {"US": 1.0},
        "currency": base_currency,
    }


def _extract_yf_funds_data(tk: yf.Ticker) -> dict:
    """Читает живую структуру ETF из yfinance.Ticker.funds_data (сектора, топ-холдинги, TER, классы активов)."""
    out = {
        "sectors": {},
        "holdings": {},
        "holding_names": {},
        "ter": None,
        "pe": None,
        "bond_weight": 0.0,
        "stock_weight": 0.0,
        "cash_weight": 0.0,
    }
    try:
        fd = tk.funds_data
        if fd is None:
            return out
    except Exception:
        return out

    # 1. Классы активов (акции / облигации / кэш)
    try:
        ac = fd.asset_classes
        if isinstance(ac, dict):
            out["stock_weight"] = _safe_float(ac.get("stockPosition")) or 0.0
            out["bond_weight"] = _safe_float(ac.get("bondPosition")) or 0.0
            out["cash_weight"] = _safe_float(ac.get("cashPosition")) or 0.0
    except Exception:
        pass

    # 2. Сквозные сектора
    try:
        sw = fd.sector_weightings
        if isinstance(sw, dict) and sw:
            mapped: dict[str, float] = {}
            for k, v in sw.items():
                sec_en = YF_SECTOR_KEY_MAP.get(str(k).strip().lower())
                fv = _safe_float(v)
                if sec_en and fv is not None and fv > 0:
                    mapped[sec_en] = mapped.get(sec_en, 0.0) + fv
            norm = _normalize_weights_dict(mapped, ALLOWED_EQUITY_SECTORS, min_sum=0.70, max_sum=1.15)
            if norm:
                out["sectors"] = norm
    except Exception:
        pass

    # 3. Топ-холдинги
    try:
        th = fd.top_holdings
        if isinstance(th, pd.DataFrame) and not th.empty:
            pct_col = None
            for col in th.columns:
                if "percent" in str(col).lower() or "weight" in str(col).lower():
                    pct_col = col
                    break
            name_col = None
            for col in th.columns:
                if "name" in str(col).lower():
                    name_col = col
                    break
            if pct_col is not None:
                for sym, row in th.head(10).iterrows():
                    s_clean = str(sym).strip().upper()
                    w = _safe_float(row[pct_col])
                    if not s_clean or w is None or w <= 0:
                        continue
                    if w > 1.0:
                        w = w / 100.0
                    if 0.001 <= w <= 0.50 and TICKER_SYM_RE.match(s_clean):
                        out["holdings"][s_clean] = round(w, 4)
                        if name_col is not None and row[name_col]:
                            out["holding_names"][s_clean] = str(row[name_col]).strip()
    except Exception:
        pass

    # 4. Комиссия (TER) из fund_operations
    try:
        fo = fd.fund_operations
        if isinstance(fo, pd.DataFrame) and not fo.empty:
            for idx_lbl in fo.index:
                if "expense ratio" in str(idx_lbl).lower():
                    val = _safe_float(fo.loc[idx_lbl].iloc[0])
                    if val is not None and 0.0 <= val <= 0.05:
                        out["ter"] = round(val * 100.0, 2)
                        break
    except Exception:
        pass

    # 5. P/E из equity_holdings
    try:
        eh = fd.equity_holdings
        if isinstance(eh, pd.DataFrame) and not eh.empty:
            for idx_lbl in eh.index:
                low = str(idx_lbl).lower()
                if "price/earnings" in low or "p/e" in low:
                    val = _safe_float(eh.loc[idx_lbl].iloc[0])
                    if val is not None and val > 0:
                        # Yahoo иногда хранит E/P (например 0.04 -> P/E = 25)
                        pe_cand = (1.0 / val) if val < 0.25 else val
                        if 3.0 <= pe_cand <= 150.0:
                            out["pe"] = round(pe_cand, 1)
                            break
    except Exception:
        pass

    return out


def _validate_gemini_etf_structure(raw: dict, name: str, category: str, text_cls: dict) -> dict | None:
    """
    Жёсткий анти-галлюцинационный фильтр для структурных метаданных ETF от Gemini.
    Если фонд неизвестен, уверенность ниже high или есть противоречие с названием Yahoo — отбрасываем целиком.
    """
    if not isinstance(raw, dict):
        return None
    if raw.get("known_fund") is not True:
        return None
    if str(raw.get("confidence", "")).strip().lower() != "high":
        return None

    asset_class = str(raw.get("asset_class", "")).strip().lower()
    if asset_class not in ("equity", "bonds", "gold", "commodities", "crypto", "mixed"):
        return None

    # Сверяем класс активов с официальным названием/категорией Yahoo
    expected_ac = text_cls.get("asset_class")
    u = f"{name or ''} {category or ''}".upper()
    if expected_ac in ("bonds", "gold", "commodities", "crypto") and asset_class != expected_ac:
        logger.info("Rejected Gemini ETF struct: asset_class mismatch (%s vs %s) for %s", asset_class, expected_ac, name)
        return None
    if expected_ac == "equity" and asset_class in ("bonds", "gold", "commodities", "crypto"):
        # Допускаем, только если название Yahoo вообще не содержит слов про акции/индексы
        if any(k in u for k in ("S&P", "NASDAQ", "WORLD", "EQUITY", "STOCK", "MSCI", "FTSE", "RUSSELL", "DIVIDEND")):
            logger.info("Rejected Gemini ETF struct: equity fund misclassified as %s for %s", asset_class, name)
            return None

    # Проверяем сектора
    if asset_class == "bonds":
        sectors = {"Bonds": 1.0}
    elif asset_class in ("gold", "commodities"):
        sectors = {"Gold / Commodities": 1.0}
    elif asset_class == "crypto":
        sectors = {"Crypto": 1.0}
    else:
        sectors = _normalize_weights_dict(raw.get("sectors"), ALLOWED_ALL_SECTORS, min_sum=0.90, max_sum=1.10)
        if not sectors:
            return None

    # Проверяем географию и сверяем с названием фонда
    geo = _normalize_weights_dict(raw.get("geo"), ALLOWED_GEO_KEYS, min_sum=0.90, max_sum=1.10)
    if not geo:
        return None
    if any(k in u for k in ("S&P 500", "S&P500", "NASDAQ 100", "NASDAQ-100", "US EQUITY", "TOTAL US")):
        if geo.get("US", 0.0) < 0.75:
            logger.info("Rejected Gemini ETF struct: US index with low US geo for %s", name)
            return None
    if any(k in u for k in ("EX-US", "EAFE", "EUROPE", "JAPAN", "EMERGING")):
        if geo.get("US", 0.0) > 0.20:
            logger.info("Rejected Gemini ETF struct: ex-US fund with high US geo for %s", name)
            return None

    # Опциональная матрица стилей 3x3 (только для акций)
    style_cells = None
    if asset_class == "equity" and isinstance(raw.get("style_cells"), dict):
        style_cells = _normalize_weights_dict(raw.get("style_cells"), ALLOWED_STYLE_CELLS, min_sum=0.90, max_sum=1.10)

    # Опциональные топ-холдинги (проверяем тикеры и адекватность весов)
    holdings: dict[str, float] = {}
    if asset_class == "equity" and isinstance(raw.get("top_holdings"), dict):
        h_sum = 0.0
        for sym, w in list(raw["top_holdings"].items())[:10]:
            s_clean = str(sym).strip().upper()
            fw = _safe_float(w)
            if not TICKER_SYM_RE.match(s_clean) or fw is None or fw <= 0:
                continue
            if fw > 1.0:
                fw = fw / 100.0
            if 0.005 <= fw <= 0.35:
                holdings[s_clean] = round(fw, 4)
                h_sum += fw
        if h_sum > 1.02:
            holdings = {}

    return {
        "asset_class": asset_class,
        "broad": bool(raw.get("broad_index")) and asset_class == "equity",
        "defensive": asset_class in ("bonds", "gold", "commodities"),
        "is_acc": bool(raw.get("is_accumulating")),
        "sectors": sectors,
        "geo": geo,
        "style_cells": style_cells,
        "holdings": holdings,
    }


def _fetch_gemini_etf_structure(ticker: str, name: str, category: str, text_cls: dict) -> dict | None:
    """
    Запрашивает у Gemini ТОЛЬКО структурный состав ETF (для UCITS/редких фондов без funds_data на Yahoo).
    Все ответы проходят жёсткую проверку в _validate_gemini_etf_structure и кэшируются на 30 дней.
    """
    cache_key = f"etf_struct_v1:{ticker.upper()}"
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT updated_ts, payload FROM ai_cache WHERE cache_key = ?",
            (cache_key,),
        ).fetchone()
    if row:
        age = time.time() - row[0]
        try:
            cached = json.loads(row[1])
            ttl = 30 * 86400 if cached is not None else 3 * 86400
            if age <= ttl:
                return cached
        except Exception:
            pass

    prompt = (
        "Ты финансовый справочник индексов и ETF. Определи ТОЛЬКО структурный состав фонда "
        "(НЕ придумывай цены, P/E, комиссии TER или дивидендную доходность).\n"
        f"Тикер: {ticker}\n"
        f"Официальное название Yahoo Finance: {name}\n"
        f"Категория Yahoo Finance: {category or 'не указана'}\n\n"
        "КРИТИЧЕСКОЕ ПРАВИЛО ЧЕСТНОСТИ:\n"
        "Если ты НЕ уверен на 100%, какой именно базовый индекс или актив отслеживает этот конкретный тикер, "
        "ОБЯЗАТЕЛЬНО верни {\"known_fund\": false, \"confidence\": \"low\"}. Никогда не угадывай состав неизвестного фонда.\n\n"
        "Если ты точно знаешь этот фонд/индекс, верни строго JSON:\n"
        "{\n"
        '  "known_fund": true,\n'
        '  "confidence": "high",\n'
        '  "asset_class": "equity | bonds | gold | commodities | crypto | mixed",\n'
        '  "broad_index": true/false (true только для широких диверсифицированных индексов акций от 100+ компаний),\n'
        '  "is_accumulating": true/false (true для UCITS Accumulating фондов, реинвестирующих дивиденды внутри),\n'
        '  "sectors": {"Technology": 0.32, ...} (сумма = 1.0; допустимые ключи: Technology, Communication Services, Financial Services, Healthcare, Energy, Consumer Cyclical, Consumer Defensive, Industrials, Utilities, Basic Materials, Real Estate, Bonds, Gold / Commodities, Crypto),\n'
        '  "geo": {"US": 0.63, "Developed": 0.27, "EM": 0.10} (сумма = 1.0; допустимые ключи: US, Developed, EM, KZ, Defensive),\n'
        '  "style_cells": {"large_value": 0.25, "large_blend": 0.38, "large_growth": 0.32, "mid_blend": 0.05} (только для equity, сумма = 1.0; ключи: {large|mid|small}_{value|blend|growth}),\n'
        '  "top_holdings": {"NVDA": 0.068, "AAPL": 0.065, ...} (до 10 крупнейших компаний индекса в долях 0..1, только для equity, если точно известны)\n'
        "}"
    )

    raw = _call_gemini_json(prompt, max_tokens=950, timeout=8)
    validated = _validate_gemini_etf_structure(raw, name, category, text_cls) if raw else None

    with _get_conn() as conn:
        conn.execute(
            """
            INSERT INTO ai_cache (cache_key, updated_ts, payload)
            VALUES (?, ?, ?)
            ON CONFLICT(cache_key) DO UPDATE SET
                updated_ts = excluded.updated_ts,
                payload = excluded.payload
            """,
            (cache_key, time.time(), json.dumps(validated, ensure_ascii=False)),
        )
    return validated


def _fetch_search_meta_fallback(ticker: str) -> dict:
    """Резервный запрос базовых метаданных через поиск Yahoo (работает без crumb)."""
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


def _parse_yf_fundamentals(info: dict, fast_info: dict, is_etf: bool, is_acc: bool = False) -> tuple[float | None, float | None, float | None, float | None]:
    """
    Безопасно извлекает (market_cap_b, pe, div_yield_pct, ter_pct) без бага «×100».
    """
    # 1. Капитализация (в млрд USD — конвертируем из локальной валюты позже при необходимости)
    mcap_b = None
    mcap_raw = _safe_float(info.get("marketCap")) or _safe_float(fast_info.get("market_cap"))
    if mcap_raw is not None and mcap_raw > 0:
        mcap_b = round(mcap_raw / 1e9, 2)

    # 2. P/E
    pe_val = None
    pe_raw = _safe_float(info.get("trailingPE")) or _safe_float(info.get("forwardPE"))
    if pe_raw is not None and 1.0 <= pe_raw <= 250.0:
        pe_val = round(pe_raw, 1)

    # 3. Дивидендная доходность (устойчиво к форматам Yahoo Finance)
    div_val = None
    if is_acc:
        div_val = 0.0
    else:
        price = (
            _safe_float(info.get("currentPrice"))
            or _safe_float(info.get("regularMarketPrice"))
            or _safe_float(info.get("navPrice"))
            or _safe_float(info.get("previousClose"))
            or _safe_float(fast_info.get("last_price"))
        )
        div_rate = _safe_float(info.get("trailingAnnualDividendRate")) or _safe_float(info.get("dividendRate"))
        # Самый надёжный источник: явная сумма дивиденда / цена (не зависит от %/доли)
        if div_rate is not None and price is not None and price > 0 and div_rate >= 0:
            # Для британских пенсов GBp: dividendRate может быть в фунтах или пенсах — проверяем
            cand = (div_rate / price) * 100.0
            if 0.0 <= cand <= 25.0:
                div_val = round(cand, 2)

        # Второй по надёжности: trailingAnnualDividendYield или yield (у Yahoo всегда в долях 0..1)
        if div_val is None:
            tady = _safe_float(info.get("trailingAnnualDividendYield"))
            if tady is not None and 0.0 <= tady <= 0.25:
                div_val = round(tady * 100.0, 2)
        if div_val is None and is_etf:
            yld = _safe_float(info.get("yield"))
            if yld is not None and 0.0 <= yld <= 0.25:
                div_val = round(yld * 100.0, 2)

        # Последний резерв: dividendYield (в yfinance 1.x уже приходит в процентах, НЕ умножаем на 100!)
        if div_val is None:
            dy = _safe_float(info.get("dividendYield"))
            if dy is not None and 0.0 <= dy <= 25.0:
                div_val = round(dy, 2)

    # 4. Комиссия ETF (TER): разделяем netExpenseRatio (в %) и annualReportExpenseRatio (в долях)
    ter_val = 0.0 if not is_etf else None
    if is_etf:
        net_er = _safe_float(info.get("netExpenseRatio"))
        ann_er = _safe_float(info.get("annualReportExpenseRatio"))
        if net_er is not None and net_er >= 0:
            # В yfinance 1.x netExpenseRatio — уже проценты (0.03 = 0.03%), но на случай доли < 0.005:
            cand = round(net_er * 100.0, 2) if (0.0 < net_er < 0.005) else round(net_er, 2)
            if 0.0 <= cand <= 3.5:
                ter_val = cand
        elif ann_er is not None and ann_er >= 0:
            cand = round(ann_er * 100.0, 2) if ann_er < 0.10 else round(ann_er, 2)
            if 0.0 <= cand <= 3.5:
                ter_val = cand

    return mcap_b, pe_val, div_val, ter_val


def get_asset_meta(ticker: str) -> dict:
    """
    Загружает живые метаданные из Yahoo Finance (+ funds_data для ETF).
    Для редких/UCITS ETF без секторов на Yahoo использует валидируемый Gemini-фолбэк.
    """
    t = ticker.upper()

    if t in VIRTUAL_CASH:
        vc = VIRTUAL_CASH[t]
        return {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": vc["name"],
            "quote_type": "CASH",
            "is_etf": False,
            "is_cash": True,
            "is_crypto": False,
            "is_accumulating": False,
            "annual_rate": vc["annual_rate"],
            "broad": False,
            "defensive": True,
            "market_cap_b": 0.0,
            "sector_en": "Cash",
            "sectors": {"Cash": 1.0},
            "holdings": {},
            "holding_names": {},
            "style_cells": None,
            "tech_weight": 0.0,
            "proxy": t,
            "ter": 0.0,
            "pe": None,
            "div_yield": vc["div_yield"],
            "geo": {"Cash": 1.0},
            "quote_currency": "USD",
            "currency": vc["currency"],
            "meta_source": "virtual",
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
        try:
            parsed_meta = json.loads(meta_json)
            if parsed_meta.get("meta_v") == META_SCHEMA_VERSION and "quote_currency" in parsed_meta:
                if upd >= cutoff:
                    return parsed_meta
                stale_meta = parsed_meta
        except Exception:
            pass

    info: dict = {}
    fast_info: dict = {}
    tk = yf.Ticker(t)

    try:
        info = tk.info or {}
    except Exception as exc:
        logger.warning("yf.Ticker(%s).info failed: %s", t, exc)
        info = {}

    try:
        fi = tk.fast_info
        if fi is not None:
            fast_info = {
                "currency": getattr(fi, "currency", None),
                "market_cap": getattr(fi, "market_cap", None),
                "last_price": getattr(fi, "last_price", None),
            }
    except Exception:
        fast_info = {}

    if not info.get("shortName") and not info.get("quoteType"):
        fallback = _fetch_search_meta_fallback(t)
        if fallback:
            info = {**fallback, **{k: v for k, v in info.items() if v}}

    if not info and not fast_info and stale_meta:
        return stale_meta

    quote_type = str(info.get("quoteType") or ("CRYPTOCURRENCY" if t.endswith("-USD") else "EQUITY")).upper()
    is_crypto = quote_type == "CRYPTOCURRENCY"
    is_etf = quote_type in ("ETF", "MUTUALFUND")
    name = str(info.get("shortName") or info.get("longName") or t).strip()
    category = str(info.get("category") or "").strip()

    raw_quote_curr = str(info.get("currency") or fast_info.get("currency") or "USD").strip()
    display_base_curr = SUBUNIT_CURRENCIES[raw_quote_curr][0] if raw_quote_curr in SUBUNIT_CURRENCIES else raw_quote_curr.upper()

    if is_crypto:
        meta = {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": name,
            "quote_type": "CRYPTOCURRENCY",
            "is_etf": False,
            "is_cash": False,
            "is_crypto": True,
            "is_accumulating": False,
            "annual_rate": None,
            "broad": False,
            "defensive": False,
            "market_cap_b": round((_safe_float(info.get("marketCap")) or 0.0) / 1e9, 1),
            "sector_en": "Crypto",
            "sectors": {"Crypto": 1.0},
            "holdings": {},
            "holding_names": {},
            "style_cells": None,
            "tech_weight": 0.0,
            "proxy": "QQQ",
            "ter": 0.0,
            "pe": None,
            "div_yield": 0.0,
            "geo": {"Defensive": 1.0},
            "quote_currency": raw_quote_curr,
            "currency": f"Крипто ({display_base_curr})",
            "meta_source": "yahoo",
        }
        _save_meta_cache(t, meta)
        return meta

    if is_etf:
        text_cls = _classify_etf_from_text(name, category, display_base_curr)
        fd = _extract_yf_funds_data(tk)

        is_acc = text_cls["is_acc"]
        sectors = fd["sectors"] or {}
        holdings = fd["holdings"] or {}
        holding_names = fd["holding_names"] or {}
        style_cells = None
        broad = text_cls["broad"]
        defensive = text_cls["defensive"]
        geo_map = text_cls["geo"]
        currency_lbl = text_cls["currency"]
        proxy = text_cls["proxy"]
        meta_source = "yahoo"

        # Уточняем облигационные фонды по asset_classes от Yahoo
        if fd["bond_weight"] >= 0.65 and not sectors:
            sectors = {"Bonds": 1.0}
            defensive = True
            broad = False
            currency_lbl = f"Облигации ({display_base_curr})"
            proxy = "VFITX"

        # Если Yahoo не отдал сквозные сектора для акционного/смешанного ETF (часто у UCITS), пробуем валидируемый Gemini
        need_gemini_struct = (
            not sectors
            and text_cls["asset_class"] == "equity"
        )
        if need_gemini_struct:
            g_struct = _fetch_gemini_etf_structure(t, name, category, text_cls)
            if g_struct:
                sectors = g_struct["sectors"]
                geo_map = g_struct["geo"]
                broad = g_struct["broad"]
                defensive = g_struct["defensive"]
                is_acc = is_acc or g_struct["is_acc"]
                style_cells = g_struct["style_cells"]
                if not holdings and g_struct["holdings"]:
                    holdings = g_struct["holdings"]
                if g_struct["asset_class"] == "bonds":
                    currency_lbl = f"Облигации ({display_base_curr})"
                    proxy = "VFITX"
                elif g_struct["asset_class"] == "gold":
                    currency_lbl = f"Золото ({display_base_curr})"
                    proxy = "GC=F"
                elif g_struct["asset_class"] == "commodities":
                    currency_lbl = f"Сырьё ({display_base_curr})"
                    proxy = "XLE"
                elif g_struct["asset_class"] == "crypto":
                    currency_lbl = f"Крипто ({display_base_curr})"
                    proxy = "QQQ"
                elif len(geo_map) > 1 or geo_map.get("US", 0.0) < 0.8:
                    currency_lbl = f"Мультивалюта (листинг {display_base_curr})"
                meta_source = "yahoo+gemini_verified"
            else:
                sectors = text_cls["sectors"]
                meta_source = "yahoo_partial"
        elif not sectors:
            sectors = text_cls["sectors"]

        mcap_b, pe_val, div_val, ter_val = _parse_yf_fundamentals(info, fast_info, is_etf=True, is_acc=is_acc)
        if fd["ter"] is not None:
            ter_val = fd["ter"]
        if pe_val is None and fd["pe"] is not None:
            pe_val = fd["pe"]
        if defensive or "Crypto" in sectors or "Bonds" in sectors or "Gold / Commodities" in sectors:
            pe_val = None
        if is_acc:
            div_val = 0.0

        # Если широкий индекс акций (например S&P 500) не имеет style_cells, но есть P/E — оставим None, calc_style_box разложит аккуратно
        meta = {
            "meta_v": META_SCHEMA_VERSION,
            "ticker": t,
            "name": name,
            "quote_type": quote_type,
            "is_etf": True,
            "is_cash": False,
            "is_crypto": False,
            "is_accumulating": is_acc,
            "annual_rate": None,
            "broad": broad,
            "defensive": defensive,
            "market_cap_b": 0.0,
            "sector_en": "ETF",
            "sectors": sectors,
            "holdings": holdings,
            "holding_names": holding_names,
            "style_cells": style_cells,
            "tech_weight": sectors.get("Technology", 0.0),
            "proxy": proxy,
            "ter": ter_val,
            "pe": pe_val,
            "div_yield": div_val,
            "geo": geo_map,
            "quote_currency": raw_quote_curr,
            "currency": currency_lbl,
            "meta_source": meta_source,
        }
        _save_meta_cache(t, meta)
        return meta

    # Обычная акция (EQUITY)
    sector_en = str(info.get("sector") or "Other").strip()
    if sector_en not in ALLOWED_ALL_SECTORS:
        sector_en = "Other"

    mcap_b, pe_val, div_val, _ = _parse_yf_fundamentals(info, fast_info, is_etf=False)
    geo_code = _map_country_to_geo(info.get("country"), t)
    currency_lbl = "USD (выручка KZT)" if geo_code == "KZ" else display_base_curr

    meta = {
        "meta_v": META_SCHEMA_VERSION,
        "ticker": t,
        "name": name,
        "quote_type": quote_type,
        "is_etf": False,
        "is_cash": False,
        "is_crypto": False,
        "is_accumulating": False,
        "annual_rate": None,
        "broad": False,
        "defensive": False,
        "market_cap_b": mcap_b or 0.0,
        "sector_en": sector_en,
        "sectors": {sector_en: 1.0},
        "holdings": {},
        "holding_names": {},
        "style_cells": None,
        "tech_weight": 1.0 if sector_en == "Technology" else 0.0,
        "proxy": SECTOR_PROXIES.get(sector_en, "SPY"),
        "ter": 0.0,
        "pe": pe_val,
        "div_yield": div_val,
        "geo": {geo_code: 1.0},
        "quote_currency": raw_quote_curr,
        "currency": currency_lbl,
        "meta_source": "yahoo" if sector_en != "Other" else "yahoo_partial",
    }
    if sector_en != "Other" or mcap_b:
        _save_meta_cache(t, meta)
    return meta


def _save_meta_cache(ticker: str, meta: dict) -> None:
    try:
        with _get_conn() as conn:
            conn.execute(
                """
                INSERT INTO meta_cache (ticker, updated_at, meta_json)
                VALUES (?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    updated_at = excluded.updated_at,
                    meta_json = excluded.meta_json
                """,
                (ticker, _today_str(), json.dumps(meta, ensure_ascii=False)),
            )
    except Exception as exc:
        logger.warning("Failed to save meta_cache for %s: %s", ticker, exc)


def download_close_prices(tickers: list[str], start: str = "1999-12-01") -> pd.DataFrame:
    unique_tickers = sorted(set(t for t in tickers if t and t not in VIRTUAL_CASH))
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
            raw = yf.download(
                to_fetch,
                start=start,
                auto_adjust=True,
                progress=False,
                threads=False,
            )
            if raw is not None and not raw.empty:
                if isinstance(raw.columns, pd.MultiIndex):
                    if "Close" in raw.columns.get_level_values(0):
                        closes = raw["Close"].copy()
                    else:
                        closes = raw.xs("Close", axis=1, level=-1).copy()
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
                                    {idx.strftime("%Y-%m-%d"): round(float(val), 6) for idx, val in s.items()}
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
        except Exception as exc:
            logger.warning("yf.download failed for %s: %s", to_fetch, exc)

    for t in to_fetch:
        if t not in cached_series and t in stale_backup:
            cached_series[t] = stale_backup[t]

    if not cached_series:
        raise ValueError("Не удалось загрузить котировки. Проверьте тикеры или повторите чуть позже.")

    return pd.DataFrame(cached_series).sort_index()


def _convert_prices_to_usd(
    prices_full: pd.DataFrame,
    tickers: list[str],
    metas: dict[str, dict],
) -> tuple[pd.DataFrame, list[str], list[str]]:
    """
    Конвертирует ценовые ряды всех недолларовых бумаг в единую базу USD по историческим курсам Yahoo.
    Также переводит капитализацию акций из локальной валюты в USD.
    """
    out = prices_full.copy()
    fx_converted: list[str] = []
    fx_warnings: list[str] = []

    needed_fx_tickers: dict[str, tuple[str, str]] = {}  # currency -> (fx_ticker, mode: "mul"|"div")
    ticker_currency_plan: dict[str, tuple[float, str | None]] = {}  # ticker -> (subunit_div, base_curr)

    for t in tickers:
        m = metas[t]
        if m.get("is_cash") or t not in out.columns:
            continue
        raw_c = str(m.get("quote_currency") or "USD").strip()
        if raw_c == "USD":
            continue
        subunit_div = 1.0
        base_c = raw_c.upper()
        if raw_c in SUBUNIT_CURRENCIES:
            base_c, subunit_div = SUBUNIT_CURRENCIES[raw_c]

        if base_c == "USD":
            ticker_currency_plan[t] = (subunit_div, None)
        elif base_c in FX_DIRECT_PAIRS:
            needed_fx_tickers[base_c] = (FX_DIRECT_PAIRS[base_c], "mul")
            ticker_currency_plan[t] = (subunit_div, base_c)
        elif base_c in FX_INVERSE_PAIRS:
            needed_fx_tickers[base_c] = (FX_INVERSE_PAIRS[base_c], "div")
            ticker_currency_plan[t] = (subunit_div, base_c)
        else:
            fx_warnings.append(f"{t} ({raw_c})")

    fx_df = pd.DataFrame()
    if needed_fx_tickers:
        try:
            fx_syms = [v[0] for v in needed_fx_tickers.values()]
            fx_df = download_close_prices(fx_syms, start="1999-12-01")
        except Exception as exc:
            logger.warning("FX download failed: %s", exc)
            fx_df = pd.DataFrame()

    for t, (subunit_div, base_c) in ticker_currency_plan.items():
        series = out[t]
        if subunit_div != 1.0:
            series = series / subunit_div

        if base_c is None:
            out[t] = series
            continue

        fx_sym, mode = needed_fx_tickers[base_c]
        if fx_sym in fx_df.columns and not fx_df[fx_sym].dropna().empty:
            fx_aligned = fx_df[fx_sym].reindex(out.index).ffill().bfill()
            last_fx = _safe_float(fx_df[fx_sym].dropna().iloc[-1])
            if mode == "mul":
                out[t] = series * fx_aligned
                if last_fx and metas[t].get("market_cap_b", 0.0) > 0:
                    metas[t]["market_cap_b"] = round(metas[t]["market_cap_b"] * last_fx, 2)
            else:
                out[t] = series / fx_aligned.replace(0.0, np.nan)
                if last_fx and last_fx > 0 and metas[t].get("market_cap_b", 0.0) > 0:
                    metas[t]["market_cap_b"] = round(metas[t]["market_cap_b"] / last_fx, 2)
            fx_converted.append(f"{t} ({base_c}→USD)")
        else:
            out[t] = series
            fx_warnings.append(f"{t} ({base_c})")

    return out, fx_converted, fx_warnings


def classify_position(meta: dict, beta: float, vol_pct: float) -> tuple[str, str]:
    """
    Возвращает (Профиль актива, Роль в портфеле) на основе объективных критериев:
    класса активов, реальной капитализации, беты и волатильности — без ярлыка «Точечная ставка» для крупных компаний.
    """
    if meta.get("is_cash"):
        vc = VIRTUAL_CASH[meta["ticker"]]
        return (vc["profile"], vc["role"])
    if meta.get("is_crypto") or "Crypto" in (meta.get("sectors") or {}):
        return ("Криптоактив · высокая волатильность", "Высокий риск")
    if "Bonds" in (meta.get("sectors") or {}):
        return ("Облигационный фонд", "Стабилизатор")
    if meta.get("defensive"):
        return ("Защитный / сырьевой класс", "Стабилизатор")
    if meta["is_etf"] and meta["broad"]:
        return ("Широкий индексный фонд", "Базовое ядро")
    if meta["is_etf"]:
        return ("Тематический / отраслевой ETF", "Отраслевой фокус")

    mcap = float(meta.get("market_cap_b") or 0.0)
    sec_ru = SECTOR_RU.get(meta["sector_en"], meta["sector_en"])

    if mcap >= 200:
        cap_label = f"Мега-кап (~${mcap:.0f} млрд)"
    elif mcap >= 50:
        cap_label = f"Крупный бизнес (~${mcap:.0f} млрд)"
    elif mcap >= 5:
        cap_label = f"Средний бизнес (~${mcap:.1f} млрд)"
    elif mcap > 0:
        cap_label = f"Малый бизнес (~${mcap:.1f} млрд)"
    else:
        cap_label = "Отдельная акция (кап. н/д)"

    if beta <= 0.80 and vol_pct < 30.0:
        return (f"{cap_label} · {sec_ru}", "Защитная акция")

    if mcap >= 200:
        if beta >= 1.35 or vol_pct >= 38.0:
            return (f"{cap_label} · {sec_ru}", "Агрессивный лидер")
        return (f"{cap_label} · {sec_ru}", "Флагман рынка")

    if mcap >= 50:
        if beta >= 1.35 or vol_pct >= 38.0:
            return (f"{cap_label} · {sec_ru}", "Агрессивный рост")
        return (f"{cap_label} · {sec_ru}", "Крупный бизнес")

    if mcap >= 5:
        if beta >= 1.35 or vol_pct >= 40.0:
            return (f"{cap_label} · {sec_ru}", "Волатильный рост")
        return (f"{cap_label} · {sec_ru}", "Средний бизнес")

    if mcap > 0:
        if beta >= 1.25 or vol_pct >= 38.0:
            return (f"{cap_label} · {sec_ru}", "Малый кап · риск")
        return (f"{cap_label} · {sec_ru}", "Малый бизнес")

    # Если Yahoo не вернул капитализацию
    if beta >= 1.35 or vol_pct >= 38.0:
        return (f"{cap_label} · {sec_ru}", "Волатильная акция")
    return (f"{cap_label} · {sec_ru}", "Отдельная акция")
def max_drawdown(returns_series: pd.Series) -> float:
    if returns_series.empty:
        return 0.0
    wealth = (1 + returns_series).cumprod()
    peak = wealth.cummax()
    dd = (wealth / peak) - 1.0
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
    is_latest_ytd = (latest_dt.month < 12 or latest_dt.day < 28)
    last_full_year = latest_year - 1 if is_latest_ytd else latest_year
    min_full_year = last_full_year - 4  # 5 полных календарных лет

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
            first_dt_y = sub.index.min()
            is_partial_start = (y == first_data_year) and (first_dt_y.month > 1 or first_dt_y.day > 15)
            lbl = f"{y} (с {first_dt_y.strftime('%m.%Y')})" if is_partial_start else str(y)

        p_r = float((1 + sub["p"]).prod() - 1) * 100.0
        b_r = float((1 + sub["b"]).prod() - 1) * 100.0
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
    use_weekly: bool = False,
) -> dict:
    """Находит пары-двойники, слабо связанные пары и эффективное число активов (на недельных барах при кросс-биржевых активах)."""
    n = len(tickers)
    if n < 2:
        return {
            "twins": [],
            "defenders": [],
            "effective_n": 1.0,
            "actual_n": n,
        }

    src = asset_rets[tickers]
    if use_weekly and len(src) >= 40:
        src = (1.0 + src).resample("W-FRI").prod() - 1.0
        src = src.dropna(how="all")

    corr_df = src.corr().fillna(0.0)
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
    bench_pe: float | None = None,
) -> dict:
    """Считает пересечения ETF, сквозной P/E с покрытием, дивдоходность, географию, валюту и TER."""
    direct_map: dict[str, float] = {}
    etf_map: dict[str, float] = {}
    holding_names_map: dict[str, str] = {}

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        if m.get("is_cash") or m.get("is_crypto"):
            continue
        if m["is_etf"]:
            for h_sym, h_name in (m.get("holding_names") or {}).items():
                if h_sym not in holding_names_map and h_name:
                    holding_names_map[h_sym] = h_name
            for h_sym, h_share in (m.get("holdings") or {}).items():
                etf_map[h_sym] = etf_map.get(h_sym, 0.0) + w_pct * float(h_share)
        else:
            direct_map[t] = direct_map.get(t, 0.0) + w_pct
            holding_names_map[t] = m["name"]

    all_under = set(direct_map.keys()) | set(etf_map.keys())
    top_holdings = []
    for sym in all_under:
        d_pct = direct_map.get(sym, 0.0)
        e_pct = etf_map.get(sym, 0.0)
        tot = d_pct + e_pct
        if tot >= 1.5:
            stock_name = holding_names_map.get(sym) or (metas[sym]["name"] if sym in metas else sym)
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

    # Сквозной P/E (гармоническое среднее по прибыльным акциям/акционным ETF + честное покрытие)
    equity_w_total = 0.0
    pe_w_sum = 0.0
    inv_pe_sum = 0.0
    for i, t in enumerate(tickers):
        m = metas[t]
        w = float(weights[i])
        sectors = m.get("sectors") or {}
        is_non_eq = m.get("is_cash") or m.get("is_crypto") or m.get("defensive") or "Bonds" in sectors or "Gold / Commodities" in sectors or "Crypto" in sectors
        if not is_non_eq:
            equity_w_total += w
        pe_v = m.get("pe")
        if pe_v is not None and pe_v > 0:
            pe_w_sum += w
            inv_pe_sum += w / pe_v

    portfolio_pe = round(pe_w_sum / inv_pe_sum, 1) if (pe_w_sum >= 0.05 and inv_pe_sum > 0) else None
    pe_coverage_pct = round(min(100.0, (pe_w_sum / equity_w_total) * 100.0), 0) if equity_w_total > 0.01 else 0.0

    # Дивидендная / процентная доходность
    div_yield_pct = 0.0
    div_missing_pct = 0.0
    for i, t in enumerate(tickers):
        w = float(weights[i])
        dv = metas[t].get("div_yield")
        if dv is None:
            div_missing_pct += w * 100.0
        else:
            div_yield_pct += w * float(dv)
    div_yield_pct = round(div_yield_pct, 2)
    annual_div_10k = int(round(10000.0 * (div_yield_pct / 100.0), 0))
    monthly_div_10k = round(annual_div_10k / 12.0, 1)

    # Комиссия TER по ETF (без выдумывания, если Yahoo не отдал TER)
    ter_sum = 0.0
    etf_weight_pct = 0.0
    ter_missing_etf_pct = 0.0
    cash_weight_pct = 0.0
    for i, t in enumerate(tickers):
        w = float(weights[i])
        m = metas[t]
        if m.get("is_cash"):
            cash_weight_pct += w * 100.0
        if m["is_etf"]:
            etf_weight_pct += w * 100.0
            tv = m.get("ter")
            if tv is not None:
                ter_sum += w * float(tv)
            else:
                ter_missing_etf_pct += w * 100.0

    if etf_weight_pct >= 0.5 and ter_missing_etf_pct >= etf_weight_pct - 0.1:
        ter_pct = None
        fee_drag_10y_10k = None
    else:
        ter_pct = round(ter_sum, 2)
        base_r = float(np.clip(port_cagr, 0.05, 0.14))
        val_gross_10y = 10000.0 * ((1 + base_r) ** 10)
        val_net_10y = 10000.0 * ((1 + base_r - ter_pct / 100.0) ** 10)
        fee_drag_10y_10k = int(round(max(0.0, val_gross_10y - val_net_10y)))

    geo_totals: dict[str, float] = {}
    curr_totals: dict[str, float] = {}
    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        for g_code, g_share in (m.get("geo") or {"US": 1.0}).items():
            g_lbl = GEO_RU.get(g_code, g_code)
            geo_totals[g_lbl] = geo_totals.get(g_lbl, 0.0) + w_pct * float(g_share)

        c_lbl = m.get("currency") or "USD"
        curr_totals[c_lbl] = curr_totals.get(c_lbl, 0.0) + w_pct

    geography = {k: round(v, 1) for k, v in sorted(geo_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}
    currencies = {k: round(v, 1) for k, v in sorted(curr_totals.items(), key=lambda x: x[1], reverse=True) if v >= 0.5}

    return {
        "top_holdings": top_holdings,
        "portfolio_pe": portfolio_pe,
        "pe_coverage_pct": int(pe_coverage_pct),
        "bench_pe": bench_pe,
        "sp500_pe": bench_pe,
        "div_yield_pct": div_yield_pct,
        "div_missing_pct": round(div_missing_pct, 1),
        "annual_div_10k": annual_div_10k,
        "monthly_div_10k": monthly_div_10k,
        "ter_pct": ter_pct,
        "ter_missing_etf_pct": round(ter_missing_etf_pct, 1),
        "etf_weight_pct": round(etf_weight_pct, 1),
        "cash_weight_pct": round(cash_weight_pct, 1),
        "fee_drag_10y_10k": fee_drag_10y_10k,
        "geography": geography,
        "currencies": currencies,
    }


def calc_style_box(tickers: list[str], weights: np.ndarray, metas: dict[str, dict]) -> dict:
    """Строит матрицу стилей 3×3 (Размер бизнеса × Стоимость/Баланс/Рост) без додумывания для бумаг без данных."""
    cells = {
        "large_value": 0.0, "large_blend": 0.0, "large_growth": 0.0,
        "mid_value": 0.0, "mid_blend": 0.0, "mid_growth": 0.0,
        "small_value": 0.0, "small_blend": 0.0, "small_growth": 0.0,
    }
    equity_pct = 0.0
    classified_equity_pct = 0.0
    non_equity_pct = 0.0

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        sectors = m.get("sectors") or {}
        if m.get("is_cash") or m.get("is_crypto") or m.get("defensive") or "Bonds" in sectors or "Gold / Commodities" in sectors or "Crypto" in sectors:
            non_equity_pct += w_pct
            continue

        equity_pct += w_pct

        # Если есть проверенная сквозная матрица стилей ETF
        style_cells = m.get("style_cells")
        if isinstance(style_cells, dict) and style_cells:
            for k, share in style_cells.items():
                if k in cells:
                    cells[k] += w_pct * float(share)
            classified_equity_pct += w_pct
            continue

        if m.get("is_etf"):
            u_name = (m.get("name") or "").upper()
            if "SMALL" in u_name or "RUSSELL 2000" in u_name:
                sz = "small"
            elif "MID" in u_name:
                sz = "mid"
            else:
                sz = "large"

            pe = m.get("pe")
            if pe is not None:
                st = "value" if pe < 18.0 else ("blend" if pe <= 28.0 else "growth")
            elif any(k in u_name for k in ("VALUE", "DIVIDEND")):
                st = "value"
            elif any(k in u_name for k in ("GROWTH", "NASDAQ", "SEMICONDUCTOR", "TECH")):
                st = "growth"
            elif m.get("broad"):
                st = "blend"
            else:
                continue

            cells[f"{sz}_{st}"] += w_pct
            classified_equity_pct += w_pct
            continue

        # Отдельная акция: классифицируем только если есть реальная капитализация
        mcap = float(m.get("market_cap_b") or 0.0)
        if mcap <= 0.0:
            continue

        if mcap >= 50.0:
            sz = "large"
        elif mcap >= 5.0:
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
        classified_equity_pct += w_pct

    rounded = {k: round(v, 1) for k, v in cells.items()}
    val_total = round(rounded["large_value"] + rounded["mid_value"] + rounded["small_value"], 1)
    bld_total = round(rounded["large_blend"] + rounded["mid_blend"] + rounded["small_blend"], 1)
    grw_total = round(rounded["large_growth"] + rounded["mid_growth"] + rounded["small_growth"], 1)
    lrg_total = round(rounded["large_value"] + rounded["large_blend"] + rounded["large_growth"], 1)
    mid_total = round(rounded["mid_value"] + rounded["mid_blend"] + rounded["mid_growth"], 1)
    sml_total = round(rounded["small_value"] + rounded["small_blend"] + rounded["small_growth"], 1)

    if equity_pct < 5.0:
        dominant = "Вне акций (защита / кэш)"
    elif classified_equity_pct < 5.0:
        dominant = "Недостаточно данных по стилю"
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
        "classified_equity_pct": round(classified_equity_pct, 1),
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
    """Считает Паспорт здоровья портфеля (5 осей 0–100) с корректной оценкой широких ETF и кэша."""
    sharpe = float(metrics["sharpe"])
    bench_sharpe = float(metrics["bench_sharpe"])
    mdd_abs = abs(float(metrics["max_drawdown_pct"]))
    es_abs = abs(float(metrics["expected_shortfall_95_pct"]))
    ter = composition.get("ter_pct")
    cash_pct = float(composition["cash_weight_pct"])

    # 1. Эффективность (КПД)
    eff_base = np.clip(45.0 + sharpe * 40.0, 10.0, 95.0)
    eff_bonus = np.clip((sharpe - bench_sharpe) * 18.0, -15.0, 15.0)
    score_eff = int(round(float(np.clip(eff_base + eff_bonus, 10.0, 100.0))))

    # 2. Диверсификация (широкий индексный ETF не штрафуется как одна бумага)
    eff_n = float(corr_info["effective_n"])
    eff_n_adjusted = max(eff_n, 1.0 + (broad_etf_weight / 100.0) * 3.0)
    non_cash_sectors = {k: v for k, v in sectors_breakdown.items() if k != SECTOR_RU["Cash"]}
    top_sec = max(non_cash_sectors.values()) if non_cash_sectors else 0.0
    top_hold = composition["top_holdings"][0]["total_pct"] if composition.get("top_holdings") else 0.0
    geo_regions = len([k for k, v in (composition.get("geography") or {}).items() if v >= 8.0])

    div_eff_part = np.clip((eff_n_adjusted / 4.0) * 52.0, 10.0, 52.0)
    div_sec_part = np.clip((1.0 - max(0.0, top_sec - 28.0) / 72.0) * 24.0, 0.0, 24.0)
    div_hold_part = np.clip((1.0 - max(0.0, top_hold - 10.0) / 50.0) * 18.0, 0.0, 18.0)
    if broad_etf_weight >= 50.0 and top_hold < 12.0:
        div_hold_part = max(div_hold_part, 16.0)
    div_geo_bonus = min(6.0, max(0, geo_regions - 1) * 3.0)
    score_div = int(round(float(np.clip(div_eff_part + div_sec_part + div_hold_part + div_geo_bonus, 12.0, 100.0))))

    # 3. Стрессоустойчивость
    mdd_score = np.clip(100.0 - max(0.0, mdd_abs - 8.0) * 1.65, 10.0, 100.0)
    es_score = np.clip(100.0 - max(0.0, es_abs - 4.0) * 3.2, 10.0, 100.0)
    buf_bonus = np.clip(defensive_and_cash_weight * 0.25, 0.0, 12.0)
    score_res = int(round(float(np.clip(0.55 * mdd_score + 0.45 * es_score + buf_bonus, 12.0, 100.0))))

    # 4. Контроль риска: штрафуем перекос в отдельные акции / узкие тематические активы,
    # а НЕ широкое индексное ядро в паре с кэшем или облигациями
    if cash_pct >= 99.5:
        score_ctrl = 95
    else:
        concentrated_positions = [
            p for p in positions_table
            if not p.get("is_cash") and not (p.get("is_etf") and p.get("broad"))
        ]
        if not concentrated_positions:
            # Портфель целиком из широких ETF и кэша
            score_ctrl = int(round(float(np.clip(84.0 + min(12.0, defensive_and_cash_weight * 0.2), 75.0, 96.0))))
        else:
            max_conc_rc = max(float(p["risk_contrib_pct"]) for p in concentrated_positions)
            max_gap = max(
                max(0.0, float(p["risk_contrib_pct"]) - float(p["weight_pct"]))
                for p in concentrated_positions
            )
            ctrl_base = np.clip(100.0 - max(0.0, max_conc_rc - 25.0) * 1.15, 15.0, 96.0)
            ctrl_pen = np.clip(max(0.0, max_gap - 10.0) * 1.15, 0.0, 30.0)
            score_ctrl = int(round(float(np.clip(ctrl_base - ctrl_pen, 15.0, 98.0))))

    # 5. Низкие издержки (TER)
    if ter is None:
        score_cost = 75
    else:
        score_cost = int(round(float(np.clip(100.0 - float(ter) * 110.0, 20.0, 100.0))))

    total_score = int(round(
        0.25 * score_eff
        + 0.23 * score_div
        + 0.22 * score_res
        + 0.20 * score_ctrl
        + 0.10 * score_cost
    ))

    # Архетип портфеля
    beta = float(metrics["beta_vs_spy"])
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
        subtitle = "Высокий потенциал колебаний и более глубокие просадки при коррекциях."
    elif score_ctrl < 52 or top_hold >= 25.0:
        archetype = "Концентрированная ставка"
        subtitle = "Результат портфеля сильно зависит от 1–2 ключевых компаний."
    else:
        archetype = "Сбалансированный рост"
        subtitle = "Умеренное сочетание акций роста и контроля просадок."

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
    period_years: float,
    periods_per_year: float,
    risk_free_rate: float = 0.04,
    stock_cap: float = 0.30,
    etf_cap: float = 0.65,
) -> dict | None:
    """
    Исторический подбор весов по геометрическому Max Sharpe (согласованному с отображаемым CAGR/Sharpe):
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

    ret_mat = asset_rets[tickers].values
    base_cash_vec = np.zeros(len(tickers), dtype=float)
    for i in cash_idx:
        base_cash_vec[i] = float(weights[i])

    def _full_w(w_r: np.ndarray) -> np.ndarray:
        fw = base_cash_vec.copy()
        for pos, idx in enumerate(risky_idx):
            fw[idx] = w_r[pos]
        return fw

    def _geo_sharpe(w_r: np.ndarray) -> float:
        fw = _full_w(w_r)
        pr = ret_mat @ fw
        if np.any(pr <= -0.99):
            return -1e6
        cagr = float(np.exp(np.sum(np.log1p(pr)) / period_years) - 1.0)
        vol = float(np.std(pr, ddof=1) * math.sqrt(periods_per_year))
        return (cagr - risk_free_rate) / vol if vol > 1e-6 else 0.0

    def _num_grad(w_r: np.ndarray, base_val: float) -> np.ndarray:
        eps = 1e-4
        g = np.zeros(k, dtype=float)
        for j in range(k):
            w_p = w_r.copy()
            w_p[j] += eps
            g[j] = (_geo_sharpe(w_p) - base_val) / eps
        return g

    rng = np.random.default_rng(42)
    cur_r = _project_box_simplex(np.array([weights[i] for i in risky_idx], dtype=float), lb, ub, risky_budget)
    starts = [
        cur_r,
        _project_box_simplex(np.full(k, risky_budget / k, dtype=float), lb, ub, risky_budget),
    ]
    best_rand_w = cur_r
    best_rand_sr = _geo_sharpe(cur_r)
    for _ in range(250):
        cand = _project_box_simplex(rng.dirichlet(np.ones(k)) * risky_budget, lb, ub, risky_budget)
        sr = _geo_sharpe(cand)
        if sr > best_rand_sr:
            best_rand_sr = sr
            best_rand_w = cand
    starts.append(best_rand_w)

    best_w_r = cur_r
    best_sr = _geo_sharpe(cur_r)

    for w0 in starts:
        w = w0.copy()
        sr = _geo_sharpe(w)
        step = 0.18
        for _ in range(70):
            g = _num_grad(w, sr)
            g_norm = float(np.linalg.norm(g))
            if g_norm < 1e-6:
                break
            g_dir = g / g_norm
            improved = False
            cur_step = step
            for _ in range(10):
                w_new = _project_box_simplex(w + cur_step * g_dir, lb, ub, risky_budget)
                sr_new = _geo_sharpe(w_new)
                if sr_new > sr + 1e-6:
                    w, sr = w_new, sr_new
                    step = min(0.35, cur_step * 1.2)
                    improved = True
                    break
                cur_step *= 0.5
            if not improved:
                break
        if sr > best_sr:
            best_sr = sr
            best_w_r = w

    opt_weights = _full_w(best_w_r)
    pct_arr = np.round(opt_weights * 100.0, 1)
    for i in cash_idx:
        pct_arr[i] = round(float(weights[i] * 100.0), 1)
    residual = round(100.0 - float(np.sum(pct_arr)), 1)
    if abs(residual) >= 0.05:
        largest_risky = max(risky_idx, key=lambda idx: pct_arr[idx])
        pct_arr[largest_risky] = round(max(0.1, pct_arr[largest_risky] + residual), 1)

    opt_w_clean = pct_arr / 100.0
    cur_port_ret = pd.Series(ret_mat @ weights, index=asset_rets.index)
    cur_cagr = float((1 + cur_port_ret).prod() ** (1.0 / period_years) - 1.0)
    cur_vol = float(cur_port_ret.std() * math.sqrt(periods_per_year))
    cur_sharpe = float((cur_cagr - risk_free_rate) / cur_vol) if cur_vol > 1e-6 else 0.0

    opt_port_ret = pd.Series(ret_mat @ opt_w_clean, index=asset_rets.index)
    opt_cagr = float((1 + opt_port_ret).prod() ** (1.0 / period_years) - 1.0)
    opt_vol = float(opt_port_ret.std() * math.sqrt(periods_per_year))
    opt_sharpe = float((opt_cagr - risk_free_rate) / opt_vol) if opt_vol > 1e-6 else 0.0
    opt_mdd = max_drawdown(opt_port_ret)

    # Если оптимизатор не улучшил текущий Sharpe (например, из-за ограничений на доли), возвращаем текущие веса
    if opt_sharpe < cur_sharpe + 0.005:
        pct_arr = np.round(weights * 100.0, 1)
        opt_cagr, opt_vol, opt_sharpe = cur_cagr, cur_vol, cur_sharpe
        opt_mdd = max_drawdown(cur_port_ret)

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


def _store_ai_context(review_token: str, context: dict) -> None:
    try:
        with _get_conn() as conn:
            conn.execute(
                """
                INSERT INTO ai_cache (cache_key, updated_ts, payload)
                VALUES (?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    updated_ts = excluded.updated_ts,
                    payload = excluded.payload
                """,
                (f"ctx:{review_token}", time.time(), json.dumps(context, ensure_ascii=False)),
            )
    except Exception as exc:
        logger.warning("Failed to store AI context: %s", exc)


def generate_portfolio_ai_review(review_token: str) -> dict | None:
    """
    Отдельный фоновый вызов Gemini по безопасному review_token (работает вне расчётного семафора).
    Кэшируется на 7 дней с привязкой к неделе, составу и бенчмарку.
    """
    if not review_token or not re.match(r"^[a-f0-9]{16,40}$", review_token):
        return None
    if not os.getenv("GEMINI_API_KEY", "").strip():
        return None

    rev_key = f"port_ai_v3:{review_token}"
    ctx_key = f"ctx:{review_token}"

    with _get_conn() as conn:
        rev_row = conn.execute(
            "SELECT updated_ts, payload FROM ai_cache WHERE cache_key = ?",
            (rev_key,),
        ).fetchone()
        if rev_row and (time.time() - rev_row[0]) <= 7 * 86400:
            try:
                return json.loads(rev_row[1])
            except Exception:
                pass

        ctx_row = conn.execute(
            "SELECT payload FROM ai_cache WHERE cache_key = ?",
            (ctx_key,),
        ).fetchone()

    if not ctx_row:
        return None

    try:
        ctx = json.loads(ctx_row[0])
    except Exception:
        return None

    prompt = (
        "Ты опытный риск-аналитик образовательного инвестиционного сообщества. "
        "Сделай короткий, честный и конкретный разбор портфеля строго по историческим фактам.\n"
        "ЖЁСТКИЕ ПРАВИЛА:\n"
        "- Никаких индивидуальных инвестиционных рекомендаций, призывов купить/продать и целевых процентов по конкретным тикерам (НЕ пиши «снизьте тикер X до Y%»).\n"
        "- Историческая доходность не гарантирует будущего — описывай результаты в прошедшем времени («на историческом периоде…»).\n"
        "- В поле stress_idea предложи учебный сценарий для проверки в режиме «Было → Стало» на уровне классов активов или факторов риска.\n\n"
        f"Состав: {ctx['pos_str']}\n"
        f"Бенчмарк сравнения: {ctx['bench_label']}. Период расчёта: {ctx['period_label']}.\n"
        f"Метрики ({ctx['period_label']}): CAGR {ctx['cagr_pct']}% ({ctx['bench_label']}: {ctx['bench_cagr_pct']}%), "
        f"Бета {ctx['beta']}, Sharpe {ctx['sharpe']} ({ctx['bench_label']}: {ctx['bench_sharpe']}), "
        f"Макс. просадка {ctx['max_drawdown_pct']}%, восстановление: {ctx['recovery_label']}, "
        f"Доля Tech: {ctx['effective_tech_pct']}%, Доля кэша: {ctx['cash_weight_pct']}%, "
        f"Сквозной P/E: {ctx['portfolio_pe']}, Див./проц. доходность: {ctx['div_yield_pct']}%, "
        f"TER: {ctx['ter_pct']}, Эффект. число активов: {ctx['effective_n']} из {ctx['actual_n']}.\n"
        f"Скрытые пересечения ETF: {ctx['ov_str']}. Синхронные пары: {ctx['twins_str']}.\n"
        "Верни строго JSON с тремя полями на русском языке (по 1–2 лаконичных предложения в каждом):\n"
        '{"strength": "Главная историческая сильная сторона портфеля с опорой на цифры", '
        '"blind_spot": "Главное слепое пятно или скрытый риск (концентрация, отрасль, валюта, пересечения, просадки)", '
        '"stress_idea": "Нейтральный учебный сценарий для проверки в режиме «Было → Стало» без призывов к сделкам"}'
    )

    parsed = _call_gemini_json(prompt, max_tokens=750, timeout=12)
    if not parsed:
        return None
    if not all(isinstance(parsed.get(k), str) and parsed[k].strip() for k in ("strength", "blind_spot", "stress_idea")):
        logger.warning("Gemini AI review returned incomplete keys: %s", list(parsed.keys()))
        return None

    out = {
        "strength": parsed["strength"].strip(),
        "blind_spot": parsed["blind_spot"].strip(),
        "stress_idea": parsed["stress_idea"].strip(),
    }
    try:
        with _get_conn() as conn:
            conn.execute(
                """
                INSERT INTO ai_cache (cache_key, updated_ts, payload)
                VALUES (?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    updated_ts = excluded.updated_ts,
                    payload = excluded.payload
                """,
                (rev_key, time.time(), json.dumps(out, ensure_ascii=False)),
            )
    except Exception as exc:
        logger.warning("Failed to cache AI review: %s", exc)
    return out


def calc_capture_ratios(port_daily: pd.Series, bench_daily: pd.Series) -> tuple[float, float]:
    """Считает Upside и Downside Capture Ratio по месячным доходностям."""
    df = pd.DataFrame({"p": port_daily, "b": bench_daily})
    monthly = (1 + df).groupby(df.index.to_period("M")).prod() - 1

    up = monthly[monthly["b"] > 0]
    down = monthly[monthly["b"] < 0]

    if len(up) > 0:
        up_p = (1 + up["p"]).prod() ** (12 / len(up)) - 1
        up_b = (1 + up["b"]).prod() ** (12 / len(up)) - 1
        upside = float((up_p / up_b) * 100) if abs(up_b) > 1e-6 else 100.0
    else:
        upside = 100.0

    if len(down) > 0:
        dn_p = (1 + down["p"]).prod() ** (12 / len(down)) - 1
        dn_b = (1 + down["b"]).prod() ** (12 / len(down)) - 1
        downside = float((dn_p / dn_b) * 100) if abs(dn_b) > 1e-6 else 100.0
    else:
        downside = 100.0

    return round(upside, 0), round(downside, 0)


def build_growth_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
    period_years: float,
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
        "period_years": round(period_years, 1),
    }


def build_drawdown_chart(
    port_ret: pd.Series,
    bench_ret: pd.Series,
    start_date: pd.Timestamp,
    period_years: float,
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
        "period_years": round(period_years, 1),
    }


def _attach_virtual_cash_series(df: pd.DataFrame, cash_tickers: list[str]) -> pd.DataFrame:
    """Добавляет синтетические ценовые ряды для виртуального кэша по реальным календарным дням."""
    if not cash_tickers or df.empty:
        return df
    out = df.copy()
    years_elapsed = (out.index - out.index[0]).days.values.astype(float) / 365.25
    for ct in cash_tickers:
        rate = VIRTUAL_CASH[ct]["annual_rate"]
        if rate == 0.0:
            out[ct] = 100.0
        else:
            out[ct] = 100.0 * ((1.0 + rate) ** years_elapsed)
    return out


def _calc_beta_corr(s_a: pd.Series, s_b: pd.Series, use_weekly: bool) -> tuple[float, float]:
    """Считает бету и корреляцию (на недельных барах для кросс-биржевых портфелей)."""
    if use_weekly and len(s_a) >= 40:
        df = pd.DataFrame({"a": s_a, "b": s_b})
        wk = (1.0 + df).resample("W-FRI").prod() - 1.0
        wk = wk.dropna()
        if len(wk) >= 20:
            s_a, s_b = wk["a"], wk["b"]

    var_b = float(np.var(s_b, ddof=1))
    std_a = float(s_a.std())
    if std_a <= 1e-9 or var_b <= 1e-12:
        return 0.0, 0.0
    beta = float(np.cov(s_a, s_b)[0, 1] / var_b)
    corr = float(s_a.corr(s_b))
    if math.isnan(corr):
        corr = 0.0
    return beta, corr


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

    # Параллельно подгружаем живые метаданные (включая бенчмарк для актуального P/E)
    meta_targets = list(dict.fromkeys(tickers + [bench_ticker]))
    metas_all: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=min(5, len(meta_targets))) as pool:
        futures = {t: pool.submit(get_asset_meta, t) for t in meta_targets}
        for t, fut in futures.items():
            metas_all[t] = fut.result()

    metas = {t: metas_all[t] for t in tickers}
    bench_meta = metas_all[bench_ticker]

    real_tickers = [t for t in tickers if t not in VIRTUAL_CASH]
    cash_tickers = [t for t in tickers if t in VIRTUAL_CASH]
    proxies = list({m["proxy"] for m in metas.values() if m["proxy"] not in VIRTUAL_CASH})

    all_needed = list(set(real_tickers + [bench_ticker, "SPY"] + proxies))
    prices_full = download_close_prices(all_needed, start="1999-12-01")

    missing = [t for t in real_tickers if t not in prices_full.columns or prices_full[t].dropna().empty]
    if missing:
        raise ValueError(f"Не найдены данные по тикерам: {', '.join(missing)}")

    # Конвертируем все недолларовые активы в единую базу USD по историческим курсам Yahoo
    prices_full, fx_converted, fx_warnings = _convert_prices_to_usd(prices_full, real_tickers, metas)

    # Определяем, есть ли кросс-биржевые активы (Лондон/Европа/Азия) или 24/7 крипто
    has_non_us_exchange = any(t.endswith(NON_US_EXCHANGE_SUFFIXES) for t in real_tickers)
    has_crypto = any(metas[t].get("is_crypto") for t in real_tickers)
    use_weekly_beta = has_non_us_exchange or has_crypto

    # Выравниваем строго по торговым дням бенчмарка (защита от 365-дневного крипто-шума и чужих праздников)
    bench_calendar = prices_full[bench_ticker].dropna().index
    target_start = bench_calendar.max() - pd.DateOffset(years=5)
    cols_needed = list(dict.fromkeys(real_tickers + [bench_ticker, "SPY"]))

    aligned_full = prices_full[cols_needed].reindex(bench_calendar).ffill()
    recent_market = aligned_full.loc[aligned_full.index >= target_start].dropna()
    if len(recent_market) < 60:
        raise ValueError("Слишком короткая общая история торгов (< 60 торговых дней) для точного расчёта.")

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
    spy_ret_recent = rets["SPY"]
    port_ret = pd.Series(asset_rets.values @ weights, index=rets.index)

    n_days = len(port_ret)
    # Реальный календарный срок (чтобы 24/7 крипто и праздники никогда не искажали CAGR)
    period_years_exact = max(0.15, (recent_prices.index[-1] - recent_prices.index[0]).days / 365.25)
    periods_per_year = n_days / period_years_exact
    period_years = round(period_years_exact, 1)
    period_label = "5л" if period_years >= 4.8 else f"{period_years}г"

    chart_data = build_growth_chart(port_ret, bench_ret, recent_prices.index[0], period_years_exact)
    drawdown_data = build_drawdown_chart(port_ret, bench_ret, recent_prices.index[0], period_years_exact)

    # Таблица доходности по годам: 5 последних полных календарных лет + текущий YTD
    latest_market_dt = bench_calendar.max()
    is_latest_ytd = (latest_market_dt.month < 12 or latest_market_dt.day < 28)
    last_full_year = int(latest_market_dt.year) - 1 if is_latest_ytd else int(latest_market_dt.year)
    annual_start = pd.Timestamp(year=last_full_year - 5, month=12, day=20)
    annual_market = aligned_full.loc[aligned_full.index >= annual_start].dropna()
    if len(annual_market) >= 2:
        annual_prices = _attach_virtual_cash_series(annual_market, cash_tickers)
        annual_rets = annual_prices.pct_change().dropna()
        annual_port_ret = pd.Series(annual_rets[tickers].values @ weights, index=annual_rets.index)
        annual_bench_ret = annual_rets[bench_ticker]
        annual_returns = calc_annual_returns(annual_port_ret, annual_bench_ret)
    else:
        annual_returns = []

    recovery_stats = calc_recovery_stats(port_ret)
    corr_info = calc_correlation_pairs(asset_rets, tickers, weights, metas, use_weekly=use_weekly_beta)

    port_vol = float(port_ret.std() * math.sqrt(periods_per_year))
    bench_vol = float(bench_ret.std() * math.sqrt(periods_per_year))

    port_beta, corr_bench = _calc_beta_corr(port_ret, bench_ret, use_weekly=use_weekly_beta)
    port_beta_spy, _ = _calc_beta_corr(port_ret, spy_ret_recent, use_weekly=use_weekly_beta)

    port_cagr = float((1 + port_ret).prod() ** (1.0 / period_years_exact) - 1.0)
    bench_cagr = float((1 + bench_ret).prod() ** (1.0 / period_years_exact) - 1.0)
    spy_cagr = float((1 + spy_ret_recent).prod() ** (1.0 / period_years_exact) - 1.0)

    alpha = float(port_cagr - (risk_free_rate + port_beta * (bench_cagr - risk_free_rate)))
    alpha_vs_spy = float(port_cagr - (risk_free_rate + port_beta_spy * (spy_cagr - risk_free_rate)))
    sharpe = float((port_cagr - risk_free_rate) / port_vol) if port_vol > 1e-6 else 0.0
    bench_sharpe = float((bench_cagr - risk_free_rate) / bench_vol) if bench_vol > 1e-6 else 0.0

    downside = np.minimum(0.0, port_ret - risk_free_rate / periods_per_year)
    downside_dev = float(np.sqrt(np.mean(downside ** 2)) * math.sqrt(periods_per_year))
    sortino = float((port_cagr - risk_free_rate) / downside_dev) if downside_dev > 1e-6 else 0.0

    port_mdd = max_drawdown(port_ret)
    bench_mdd = max_drawdown(bench_ret)
    upside_cap, downside_cap = calc_capture_ratios(port_ret, bench_ret)

    monthly_ret = (1 + port_ret).rolling(21).apply(np.prod, raw=True).dropna() - 1.0
    if not monthly_ret.empty:
        var_95 = np.percentile(monthly_ret, 5)
        expected_shortfall_95 = float(monthly_ret[monthly_ret <= var_95].mean())
    else:
        expected_shortfall_95 = 0.0

    cov_matrix = asset_rets.cov().values * periods_per_year
    port_var = float(weights.T @ cov_matrix @ weights)
    if port_var > 1e-10:
        marginal_risk = cov_matrix @ weights
        pcr = (weights * marginal_risk) / port_var
    else:
        pcr = np.zeros(len(tickers), dtype=float)

    asset_beta_spy_map: dict[str, float] = {}
    positions_table = []
    for i, t in enumerate(tickers):
        m = metas[t]
        if m.get("is_cash"):
            a_beta = 0.0
            a_beta_spy = 0.0
            a_vol_pct = 0.0
        else:
            a_ret = asset_rets[t]
            a_beta, _ = _calc_beta_corr(a_ret, bench_ret, use_weekly=use_weekly_beta)
            a_beta_spy, _ = _calc_beta_corr(a_ret, spy_ret_recent, use_weekly=use_weekly_beta)
            a_vol_pct = float(a_ret.std() * math.sqrt(periods_per_year) * 100.0)
        asset_beta_spy_map[t] = a_beta_spy
        profile, factor = classify_position(m, a_beta_spy, a_vol_pct)
        positions_table.append({
            "ticker": t,
            "name": m["name"],
            "weight_pct": round(float(weights[i] * 100.0), 1),
            "risk_contrib_pct": round(float(pcr[i] * 100.0), 1),
            "beta": round(a_beta, 2),
            "beta_vs_spy": round(a_beta_spy, 2),
            "vol_pct": round(a_vol_pct, 1),
            "profile": profile,
            "factor": factor,
            "is_etf": m["is_etf"],
            "is_cash": m.get("is_cash", False),
            "broad": m["broad"],
            "ter": m.get("ter"),
            "div_yield": m.get("div_yield"),
        })
    positions_table.sort(key=lambda x: (x["risk_contrib_pct"], x["weight_pct"]), reverse=True)

    lookthrough_sectors: dict[str, float] = {}
    direct_tech_pct = 0.0
    etf_tech_pct = 0.0

    for i, t in enumerate(tickers):
        w_pct = float(weights[i] * 100.0)
        m = metas[t]
        for sec_en, sec_share in m["sectors"].items():
            sec_ru = SECTOR_RU.get(sec_en, sec_en)
            contrib = w_pct * float(sec_share)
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

    bench_pe = bench_meta.get("pe")
    composition = calc_composition_xray(tickers, weights, metas, port_cagr, bench_pe=bench_pe)
    style_box = calc_style_box(tickers, weights, metas)

    broad_etf_weight = float(
        sum(
            weights[i]
            for i, t in enumerate(tickers)
            if metas[t]["broad"] and not metas[t].get("defensive") and not metas[t].get("is_cash")
        ) * 100.0
    )
    defensive_and_cash_weight = float(
        sum(
            weights[i]
            for i, t in enumerate(tickers)
            if metas[t].get("defensive") or metas[t].get("is_cash")
        ) * 100.0
    )
    single_stocks = [
        (t, float(weights[i] * 100.0))
        for i, t in enumerate(tickers)
        if not metas[t]["is_etf"] and not metas[t].get("is_cash") and not metas[t].get("is_crypto")
    ]
    single_stocks.sort(key=lambda x: x[1], reverse=True)
    single_stock_total = sum(w for _, w in single_stocks)
    top_single_ticker, top_single_w = single_stocks[0] if single_stocks else ("", 0.0)
    top_risk_pos = positions_table[0]

    if composition["cash_weight_pct"] >= 99.5:
        conc_text = (
            "Портфель полностью состоит из кэша и/или инструментов денежного рынка. "
            "Рыночный риск акций отсутствует, но капитал не участвует в росте фондового рынка и подвержен инфляции."
        )
    elif top_single_w >= 25:
        top_single_risk = next(p["risk_contrib_pct"] for p in positions_table if p["ticker"] == top_single_ticker)
        conc_text = (
            f"На отдельные акции приходится {single_stock_total:.0f}% портфеля, а крупнейшая позиция — "
            f"{top_single_ticker} ({top_single_w:.1f}% веса и {top_single_risk:.1f}% общего риска). "
            f"Высокая доля в одной компании усиливает корпоративный риск: слабый отчёт одного эмитента заметно влияет на весь портфель."
        )
    elif broad_etf_weight >= 50:
        conc_text = (
            f"Широкие индексные фонды акций занимают {broad_etf_weight:.0f}% портфеля — внутри них сотни компаний, "
            f"что сглаживает риск отдельных эмитентов. При этом основной источник колебаний — "
            f"{top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% всего риска)."
        )
    elif not single_stocks:
        conc_text = (
            f"Портфель собран из фондов, защитных классов и/или кэша "
            f"(широкие индексы акций: {broad_etf_weight:.0f}%, защитные активы и кэш: {defensive_and_cash_weight:.0f}%). "
            f"Основной драйвер волатильности — {top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% риска)."
        )
    elif single_stock_total >= 70 and len(single_stocks) <= 5:
        conc_text = (
            f"Портфель состоит преимущественно из узкого круга отдельных акций ({single_stock_total:.0f}% в {len(single_stocks)} компаниях). "
            f"Главный генератор колебаний — {top_risk_pos['ticker']} ({top_risk_pos['risk_contrib_pct']:.1f}% риска)."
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
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail} против ~32% в S&P 500. "
            f"Сильный перевес в Tech усиливал рост на бычьем рынке, но повышает глубину просадок при коррекциях в техсекторе."
        )
    elif effective_tech_pct >= 38:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail} — умеренный перевес над весом в S&P 500 (~32%). "
            f"Портфель более чувствителен к динамике технологического сектора."
        )
    elif effective_tech_pct >= 26:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, что близко к доле в S&P 500 (~32%). "
            f"Отраслевой перекос в технологии отсутствует."
        )
    else:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, ниже доли в S&P 500 (~32%). "
            f"Смещение в сторону традиционных отраслей, защитных активов или кэша снижает зависимость от техгигантов."
        )

    # Расчёт беты прокси-инструментов к SPY на актуальном 5-летнем окне (чтобы не было двойного плеча в кризисах)
    proxy_beta_spy_map: dict[str, float] = {}
    for px in proxies:
        if px in prices_full.columns:
            px_s = prices_full[[px, "SPY"]].reindex(bench_calendar).ffill().loc[lambda d: d.index >= target_start].dropna()
            if len(px_s) >= 60:
                px_r = px_s.pct_change().dropna()
                pb, _ = _calc_beta_corr(px_r[px], px_r["SPY"], use_weekly=False)
                proxy_beta_spy_map[px] = pb

    # Реалистичные ставки денежного рынка по историческим кризисам
    crisis_mmf_rates = {"dotcom": 0.035, "gfc": 0.015, "covid": 0.005, "rates2022": 0.015}

    crisis_results = []
    for c in CRISES:
        window = prices_full.loc[c["start"]:c["end"]]
        if "SPY" not in window.columns or window["SPY"].dropna().empty:
            continue
        spy_c_idx = window["SPY"].dropna().index
        spy_c_ret = window["SPY"].reindex(spy_c_idx).pct_change().dropna()
        if spy_c_ret.empty:
            continue

        b_col = window[bench_ticker].dropna() if bench_ticker in window.columns else pd.Series(dtype=float)
        if len(b_col) >= len(spy_c_ret) * 0.8:
            ref_ret = b_col.reindex(spy_c_idx).ffill().pct_change().reindex(spy_c_ret.index).fillna(0.0)
            c_bench_label = bench_info["short"]
            c_bench_fallback = False
        else:
            ref_ret = spy_c_ret
            c_bench_label = "S&P 500"
            c_bench_fallback = (bench_ticker != "SPY")

        ref_dd = max_drawdown(ref_ret)
        synth_port_ret = pd.Series(0.0, index=spy_c_ret.index)
        used_proxy = False

        for i, t in enumerate(tickers):
            m = metas[t]
            if m.get("is_cash"):
                if m["ticker"] == "CASH_MMF":
                    c_rate = crisis_mmf_rates.get(c["id"], 0.02)
                    daily_r = (1.0 + c_rate) ** (1.0 / 252.0) - 1.0
                else:
                    daily_r = 0.0
                r = pd.Series(daily_r, index=spy_c_ret.index)
            else:
                col = window[t].dropna() if t in window.columns else pd.Series(dtype=float)
                if len(col) >= len(spy_c_ret) * 0.8:
                    r = col.reindex(spy_c_idx).ffill().pct_change().reindex(spy_c_ret.index).fillna(0.0)
                else:
                    used_proxy = True
                    proxy_ticker = m["proxy"]
                    p_col = window[proxy_ticker].dropna() if proxy_ticker in window.columns else pd.Series(dtype=float)
                    if len(p_col) >= len(spy_c_ret) * 0.5:
                        p_ret = p_col.reindex(spy_c_idx).ffill().pct_change().reindex(spy_c_ret.index).fillna(0.0)
                        px_beta = max(0.5, proxy_beta_spy_map.get(proxy_ticker, 1.0))
                    elif m.get("defensive"):
                        p_ret = pd.Series(0.0, index=spy_c_ret.index)
                        px_beta = 1.0
                    else:
                        p_ret = spy_c_ret
                        px_beta = 1.0

                    if m.get("defensive"):
                        r = p_ret
                    else:
                        # Относительный коэффициент к прокси (исключает двойное умножение беты и не зависит от выбранного бенчмарка)
                        rel_scale = float(np.clip(asset_beta_spy_map[t] / px_beta, 0.70, 1.45))
                        r = p_ret * rel_scale
            synth_port_ret += r * weights[i]

        port_dd = max_drawdown(synth_port_ret)
        crisis_results.append({
            "name": c["name"],
            "benchmark_dd_pct": round(ref_dd * 100.0, 1),
            "sp500_dd_pct": round(ref_dd * 100.0, 1),
            "benchmark_label": c_bench_label,
            "bench_fallback": c_bench_fallback,
            "portfolio_dd_pct": round(port_dd * 100.0, 1),
            "used_proxy": used_proxy,
        })

    drop_10 = round(port_beta * 10.0, 1)
    if port_beta > 1.15:
        beta_text = (
            f"Повышенная чувствительность к рынку (бета {port_beta:.2f} к {bench_label}): исторически при падении бенчмарка на 10% "
            f"такой портфель в среднем снижался примерно на {drop_10:.1f}%. За период ({period_label}) он забирал "
            f"{upside_cap:.0f}% роста {bench_label} в плюсовые месяцы и {downside_cap:.0f}% его падений в минусовые."
        )
    elif port_beta < 0.85:
        beta_text = (
            f"Более спокойная динамика (бета {port_beta:.2f} к {bench_label}): исторически при падении бенчмарка на 10% "
            f"такой портфель в среднем проседал примерно на {drop_10:.1f}%. За период ({period_label}) он забирал "
            f"{upside_cap:.0f}% роста {bench_label} и {downside_cap:.0f}% его снижения."
        )
    else:
        beta_text = (
            f"Портфель двигался в ритме {bench_label} (бета {port_beta:.2f}, корреляция {corr_bench:.2f}). "
            f"В растущие месяцы он забирал {upside_cap:.0f}% роста бенчмарка, а в падающие — {downside_cap:.0f}% его снижения."
        )

    if sharpe > bench_sharpe + 0.1 and alpha > 0:
        verdict = (
            f"На периоде {period_label} риск исторически окупался лучше {bench_label}: при волатильности {port_vol*100:.1f}% "
            f"портфель обгонял бенчмарк на {((port_cagr - bench_cagr)*100):+.1f}% годовых "
            f"(альфа {alpha*100:+.1f}%, Sharpe {sharpe:.2f} против {bench_sharpe:.2f}, макс. просадка: {port_mdd*100:.1f}%). "
            f"Прошлые результаты не гарантируют повторения в будущем."
        )
    elif sharpe < bench_sharpe - 0.1:
        verdict = (
            f"На периоде {period_label} доходность на единицу риска была ниже {bench_label}: Sharpe портфеля ({sharpe:.2f}) "
            f"уступал бенчмарку ({bench_sharpe:.2f}), а максимальная просадка достигала {port_mdd*100:.1f}% против {bench_mdd*100:.1f}%. "
            f"Это историческая оценка структуры риска, не прогноз на будущее."
        )
    else:
        verdict = (
            f"На периоде {period_label} соотношение доходности и риска было близко к {bench_label}: Sharpe {sharpe:.2f} против {bench_sharpe:.2f} "
            f"(альфа {alpha*100:+.1f}%, макс. просадка: {port_mdd*100:.1f}%). Прошлые показатели не гарантируют аналогичной динамики в будущем."
        )

    data_notes: list[str] = []
    if fx_converted:
        data_notes.append(f"Конвертировано в USD по историческим курсам: {', '.join(fx_converted[:5])}.")
    if fx_warnings:
        data_notes.append(f"Нет исторического FX-курса для: {', '.join(fx_warnings[:4])} — учтены в локальной валюте.")
    if use_weekly_beta:
        data_notes.append("Из-за разных часовых поясов бирж / 24/7 крипто бета и корреляция рассчитаны на недельных доходностях.")
    partial_meta = [t for t in tickers if metas[t].get("meta_source") == "yahoo_partial"]
    if partial_meta:
        data_notes.append(f"Частичные метаданные агрегатора для: {', '.join(partial_meta[:4])} — отсутствующие поля показаны как «н/д».")

    metrics_dict = {
        "beta": round(port_beta, 2),
        "beta_vs_spy": round(port_beta_spy, 2),
        "alpha_pct": round(alpha * 100.0, 1),
        "alpha_vs_spy_pct": round(alpha_vs_spy * 100.0, 1),
        "cagr_pct": round(port_cagr * 100.0, 1),
        "bench_cagr_pct": round(bench_cagr * 100.0, 1),
        "volatility_pct": round(port_vol * 100.0, 1),
        "bench_volatility_pct": round(bench_vol * 100.0, 1),
        "sharpe": round(sharpe, 2),
        "bench_sharpe": round(bench_sharpe, 2),
        "sortino": round(sortino, 2),
        "expected_shortfall_95_pct": round(expected_shortfall_95 * 100.0, 1),
        "max_drawdown_pct": round(port_mdd * 100.0, 1),
        "bench_max_drawdown_pct": round(bench_mdd * 100.0, 1),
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
        "weekly_beta_used": use_weekly_beta,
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
        period_years=period_years_exact,
        periods_per_year=periods_per_year,
        risk_free_rate=risk_free_rate,
        stock_cap=0.30,
        etf_cap=0.65,
    )

    # Готовим контекст и токен для отдельного фонового запроса /api/ai-review
    ai_review_token = None
    if os.getenv("GEMINI_API_KEY", "").strip():
        sig_items = sorted((p["ticker"], round(p["weight_pct"], 1)) for p in positions_table)
        week_tag = datetime.now(timezone.utc).strftime("%Y-W%W")
        sig_raw = json.dumps({"items": sig_items, "bench": bench_ticker, "w": week_tag}, ensure_ascii=False)
        ai_review_token = hashlib.sha256(sig_raw.encode("utf-8")).hexdigest()[:24]

        overlaps = [h for h in composition.get("top_holdings", []) if h.get("overlap")]
        ai_ctx = {
            "pos_str": ", ".join(
                f"{p['ticker']} ({p['weight_pct']}% веса, {p['risk_contrib_pct']}% риска, бета {p['beta']})"
                for p in positions_table[:10]
            ),
            "bench_label": bench_label,
            "period_label": period_label,
            "cagr_pct": metrics_dict["cagr_pct"],
            "bench_cagr_pct": metrics_dict["bench_cagr_pct"],
            "beta": metrics_dict["beta"],
            "sharpe": metrics_dict["sharpe"],
            "bench_sharpe": metrics_dict["bench_sharpe"],
            "max_drawdown_pct": metrics_dict["max_drawdown_pct"],
            "recovery_label": recovery_stats["label"],
            "effective_tech_pct": metrics_dict["effective_tech_pct"],
            "cash_weight_pct": composition["cash_weight_pct"],
            "portfolio_pe": composition.get("portfolio_pe") or "н/д",
            "div_yield_pct": composition["div_yield_pct"],
            "ter_pct": f"{composition['ter_pct']}%" if composition.get("ter_pct") is not None else "н/д",
            "effective_n": corr_info["effective_n"],
            "actual_n": corr_info["actual_n"],
            "ov_str": ", ".join(f"{h['ticker']} ({h['total_pct']}%)" for h in overlaps[:3]) or "нет",
            "twins_str": ", ".join(f"{x['a']}-{x['b']} ({x['corr']})" for x in corr_info.get("twins", [])[:2]) or "нет",
        }
        _store_ai_context(ai_review_token, ai_ctx)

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
        "ai_review": None,
        "ai_review_token": ai_review_token,
        "data_notes": data_notes,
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