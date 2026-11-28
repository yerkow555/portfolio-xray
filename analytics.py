from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import warnings

import numpy as np
import pandas as pd
import yfinance as yf

warnings.filterwarnings("ignore")

DB_PATH = Path(__file__).resolve().parent / "cache.db"

# Прокси-ETF по секторам (торгуются с 1998 года, подходят для кризисов 2000 и 2008)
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

KNOWN_ETFS = {
    "VOO": {"name": "S&P 500 ETF", "broad": True, "tech_weight": 0.32, "sector": "Широкий рынок США", "proxy": "SPY"},
    "SPY": {"name": "S&P 500 ETF", "broad": True, "tech_weight": 0.32, "sector": "Широкий рынок США", "proxy": "SPY"},
    "IVV": {"name": "S&P 500 ETF", "broad": True, "tech_weight": 0.32, "sector": "Широкий рынок США", "proxy": "SPY"},
    "CSPX.L": {"name": "S&P 500 UCITS", "broad": True, "tech_weight": 0.32, "sector": "Широкий рынок США", "proxy": "SPY"},
    "VUAA.L": {"name": "S&P 500 UCITS", "broad": True, "tech_weight": 0.32, "sector": "Широкий рынок США", "proxy": "SPY"},
    "VTI": {"name": "Total US Market", "broad": True, "tech_weight": 0.30, "sector": "Широкий рынок США", "proxy": "SPY"},
    "VWRA.L": {"name": "FTSE All-World UCITS", "broad": True, "tech_weight": 0.25, "sector": "Весь мир (Global)", "proxy": "SPY"},
    "VT": {"name": "Total World Stock", "broad": True, "tech_weight": 0.25, "sector": "Весь мир (Global)", "proxy": "SPY"},
    "QQQ": {"name": "Nasdaq 100 ETF", "broad": False, "tech_weight": 0.51, "sector": "Технологии / Growth", "proxy": "QQQ"},
    "QQQM": {"name": "Nasdaq 100 ETF", "broad": False, "tech_weight": 0.51, "sector": "Технологии / Growth", "proxy": "QQQ"},
    "SMH": {"name": "Semiconductor ETF", "broad": False, "tech_weight": 1.00, "sector": "Полупроводники", "proxy": "XLK"},
    "SOXX": {"name": "Semiconductor ETF", "broad": False, "tech_weight": 1.00, "sector": "Полупроводники", "proxy": "XLK"},
    "SCHD": {"name": "US Dividend Equity", "broad": True, "tech_weight": 0.10, "sector": "Дивидендные акции", "proxy": "XLP"},
    "TLT": {"name": "US Treasury 20+ Yr", "broad": True, "tech_weight": 0.00, "sector": "Облигации США", "proxy": "SPY"},
    "GLD": {"name": "Gold ETF", "broad": True, "tech_weight": 0.00, "sector": "Золото", "proxy": "XLP"},
}

CRISES = [
    {"id": "dotcom", "name": "Пузырь доткомов (2000–2002)", "start": "2000-03-01", "end": "2002-10-15"},
    {"id": "gfc", "name": "Мировой фин. кризис (2008–2009)", "start": "2007-10-01", "end": "2009-03-15"},
    {"id": "covid", "name": "Обвал COVID-19 (2020)", "start": "2020-02-15", "end": "2020-04-01"},
    {"id": "rates2022", "name": "Цикл ставок ФРС (2022)", "start": "2022-01-01", "end": "2022-10-20"},
]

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
}


# --- Работа с локальным кэшем SQLite ---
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


def _today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


init_cache_db()


def download_close_prices(tickers: list[str], start: str = "1999-12-01") -> pd.DataFrame:
    """Берёт свежие цены из SQLite-кэша, а недостающие скачивает с Yahoo Finance."""
    unique_tickers = sorted(set(tickers))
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
        print(f"[CACHE] Из кэша: {len(cached_series)} | Качаем с биржи: {', '.join(to_fetch)}")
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
        except Exception as e:
            print(f"[CACHE] Ошибка загрузки с Yahoo ({e}), пробуем запасной кэш...")
    else:
        print(f"[CACHE] 100% попадание в кэш ({len(cached_series)} бумаг) — мгновенный расчёт!")

    # Если какой-то тикер не скачался из-за сбоя сети, подставляем вчерашний кэш
    for t in to_fetch:
        if t not in cached_series and t in stale_backup:
            cached_series[t] = stale_backup[t]

    if not cached_series:
        raise ValueError("Не удалось загрузить котировки. Проверьте тикеры или интернет.")

    return pd.DataFrame(cached_series).sort_index()


def get_asset_meta(ticker: str) -> dict:
    """Определяет тип бумаги и сектор (кэшируется в SQLite на 7 дней)."""
    t = ticker.upper()
    if t in KNOWN_ETFS:
        info = KNOWN_ETFS[t]
        return {
            "ticker": t,
            "name": info["name"],
            "is_etf": True,
            "broad": info["broad"],
            "sector_en": info["sector"],
            "sector_ru": info["sector"],
            "tech_weight": info["tech_weight"],
            "proxy": info["proxy"],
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
        if upd >= cutoff:
            return parsed_meta
        stale_meta = parsed_meta

    try:
        info = yf.Ticker(t).info or {}
    except Exception:
        if stale_meta:
            return stale_meta
        info = {}

    quote_type = info.get("quoteType", "EQUITY")
    is_etf = quote_type == "ETF"
    sector_en = info.get("sector") or ("ETF" if is_etf else "Other")
    sector_ru = SECTOR_RU.get(sector_en, sector_en)
    name = info.get("shortName") or t

    if is_etf:
        tech_weight = 0.25
        proxy = "SPY"
    else:
        tech_weight = 1.0 if sector_en in ("Technology", "Communication Services") else 0.0
        proxy = SECTOR_PROXIES.get(sector_en, "SPY")

    meta = {
        "ticker": t,
        "name": name,
        "is_etf": is_etf,
        "broad": is_etf and ("S&P" in name or "World" in name or "Total" in name),
        "sector_en": sector_en,
        "sector_ru": sector_ru,
        "tech_weight": tech_weight,
        "proxy": proxy,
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


def classify_position(meta: dict, beta: float, years_history: float) -> tuple[str, str]:
    """Возвращает (Профиль/цикличность, Фактор) для таблицы вклада в риск."""
    if meta["is_etf"] and meta["broad"]:
        return ("Диверсифицированный фонд", "Ядро портфеля")
    if meta["is_etf"]:
        return ("Узкий / тематический ETF", "Секторная ставка")

    maturity = "Молодая компания" if years_history < 6 else "Зрелый бизнес"
    if beta >= 1.45:
        profile = f"{maturity}, высокая цикличность"
        factor = "Асимметричная ставка"
    elif beta <= 0.80:
        profile = f"{maturity}, низкая цикличность"
        factor = "Защитный якорь"
    elif meta["sector_en"] in ("Technology", "Communication Services", "Consumer Cyclical"):
        profile = f"{maturity}, умеренно-цикличный"
        factor = "Драйвер роста"
    else:
        profile = f"{maturity}, устойчивый бизнес"
        factor = "Баланс и качество"
    return profile, factor


def max_drawdown(returns_series: pd.Series) -> float:
    """Считает максимальную просадку от пика до дна."""
    wealth = (1 + returns_series).cumprod()
    peak = wealth.cummax()
    dd = (wealth / peak) - 1
    return float(dd.min())


def analyze_portfolio(positions: list[dict], risk_free_rate: float = 0.04) -> dict:
    if not positions:
        raise ValueError("Портфель пуст.")

    tickers = [p["ticker"].strip().upper() for p in positions]
    raw_weights = np.array([float(p["weight"]) for p in positions], dtype=float)
    if np.any(raw_weights <= 0):
        raise ValueError("Вес каждой бумаги должен быть больше 0.")
    weights = raw_weights / raw_weights.sum()

    metas = {t: get_asset_meta(t) for t in tickers}
    proxies = list({m["proxy"] for m in metas.values()})
    all_needed = list(set(tickers + ["^GSPC"] + proxies))

    prices_full = download_close_prices(all_needed, start="1999-12-01")

    missing = [t for t in tickers if t not in prices_full.columns or prices_full[t].dropna().empty]
    if missing:
        raise ValueError(f"Не найдены данные по тикерам: {', '.join(missing)}")

    recent_start = prices_full.index.max() - pd.DateOffset(years=5)
    recent_prices = prices_full.loc[prices_full.index >= recent_start, tickers + ["^GSPC"]].ffill().dropna()
    if len(recent_prices) < 60:
        raise ValueError("Слишком короткая общая история торгов (< 60 дней) для точного расчёта.")

    rets = recent_prices.pct_change().dropna()
    asset_rets = rets[tickers]
    bench_ret = rets["^GSPC"]
    port_ret = pd.Series(asset_rets.values @ weights, index=rets.index)

    cov_pm = np.cov(port_ret, bench_ret)[0, 1]
    var_m = np.var(bench_ret, ddof=1)
    port_beta = float(cov_pm / var_m) if var_m > 0 else 1.0

    n_days = len(port_ret)
    port_cagr = float((1 + port_ret).prod() ** (252 / n_days) - 1)
    bench_cagr = float((1 + bench_ret).prod() ** (252 / n_days) - 1)
    port_vol = float(port_ret.std() * np.sqrt(252))
    bench_vol = float(bench_ret.std() * np.sqrt(252))

    alpha = float(port_cagr - (risk_free_rate + port_beta * (bench_cagr - risk_free_rate)))
    sharpe = float((port_cagr - risk_free_rate) / port_vol) if port_vol > 0 else 0.0
    bench_sharpe = float((bench_cagr - risk_free_rate) / bench_vol) if bench_vol > 0 else 0.0

    downside = np.minimum(0, port_ret - risk_free_rate / 252)
    downside_dev = float(np.sqrt(np.mean(downside ** 2)) * np.sqrt(252))
    sortino = float((port_cagr - risk_free_rate) / downside_dev) if downside_dev > 0 else 0.0

    monthly_ret = (1 + port_ret).rolling(21).apply(np.prod, raw=True).dropna() - 1
    var_95 = np.percentile(monthly_ret, 5)
    expected_shortfall_95 = float(monthly_ret[monthly_ret <= var_95].mean())

    cov_matrix = asset_rets.cov().values * 252
    port_var = float(weights.T @ cov_matrix @ weights)
    marginal_risk = cov_matrix @ weights
    pcr = (weights * marginal_risk) / port_var if port_var > 0 else weights

    positions_table = []
    for i, t in enumerate(tickers):
        a_ret = asset_rets[t]
        a_beta = float(np.cov(a_ret, bench_ret)[0, 1] / var_m) if var_m > 0 else 1.0
        first_valid = prices_full[t].dropna().index.min()
        years_hist = (prices_full.index.max() - first_valid).days / 365.25
        profile, factor = classify_position(metas[t], a_beta, years_hist)
        positions_table.append({
            "ticker": t,
            "name": metas[t]["name"],
            "weight_pct": round(float(weights[i] * 100), 1),
            "risk_contrib_pct": round(float(pcr[i] * 100), 1),
            "beta": round(a_beta, 2),
            "profile": profile,
            "factor": factor,
            "is_etf": metas[t]["is_etf"],
            "broad": metas[t]["broad"],
        })
    positions_table.sort(key=lambda x: x["risk_contrib_pct"], reverse=True)

    sorted_by_weight = sorted(zip(tickers, weights), key=lambda x: x[1], reverse=True)
    top5_weight = float(sum(w for _, w in sorted_by_weight[:5]) * 100)
    single_stock_weight = float(sum(weights[i] for i, t in enumerate(tickers) if not metas[t]["broad"]) * 100)
    max_single_stock = max(
        [weights[i] * 100 for i, t in enumerate(tickers) if not metas[t]["broad"]],
        default=0.0,
    )

    if max_single_stock > 25 or (single_stock_weight > 70 and len(tickers) <= 5):
        conc_text = (
            f"Топ-5 позиций занимают {top5_weight:.1f}% портфеля, а крупнейшая недиверсифицированная ставка — "
            f"{max_single_stock:.1f}%. Это повышенный риск концентрации: корпоративный скандал или слабый отчёт "
            f"одной компании способны сильно ударить по всему капиталу."
        )
    elif top5_weight > 75 and single_stock_weight <= 50:
        conc_text = (
            f"Топ-5 позиций занимают {top5_weight:.1f}%, но основу составляют широкие индексные ETF — "
            f"внутри них уже сотни компаний, поэтому реальная диверсификация в порядке."
        )
    else:
        conc_text = (
            f"Топ-5 позиций занимают {top5_weight:.1f}% портфеля. Распределение весов выглядит умеренно "
            f"сбалансированным без критического перекоса в одну акцию."
        )

    effective_tech_pct = float(sum(weights[i] * metas[t]["tech_weight"] for i, t in enumerate(tickers)) * 100)
    sectors_breakdown = {}
    for i, t in enumerate(tickers):
        sec = metas[t]["sector_ru"]
        sectors_breakdown[sec] = round(sectors_breakdown.get(sec, 0.0) + float(weights[i] * 100), 1)

    if effective_tech_pct >= 45:
        tech_text = (
            f"С учётом состава ETF реальная доля технологического сектора в портфеле — около {effective_tech_pct:.0f}%. "
            f"Поскольку в самом S&P 500 технологии уже занимают ~32% и тянут индекс за собой, ваш портфель "
            f"критически зависит от узкой группы техгигантов: при ротации рынка из Tech падение будет заметно глубже индекса."
        )
    elif effective_tech_pct >= 28:
        tech_text = (
            f"Сквозная доля технологий (с учётом ETF) — около {effective_tech_pct:.0f}%. Это близко к структуре "
            f"самого S&P 500 (~32%): портфель движется в унисон с лидерами рынка, но чувствителен к росту ставок."
        )
    else:
        tech_text = (
            f"Реальная доля технологического сектора — около {effective_tech_pct:.0f}%, что ниже веса в S&P 500 (~32%). "
            f"Такой портфель меньше пострадает, если техсектор уйдёт в коррекцию, но может отставать на фазах бурного роста AI/Tech."
        )

    crisis_results = []
    for c in CRISES:
        window = prices_full.loc[c["start"]:c["end"]]
        if "^GSPC" not in window.columns or window["^GSPC"].dropna().empty:
            continue
        sp_ret = window["^GSPC"].dropna().pct_change().dropna()
        sp_dd = max_drawdown(sp_ret)

        synth_port_ret = pd.Series(0.0, index=sp_ret.index)
        used_proxy = False

        for i, t in enumerate(tickers):
            col = window[t].dropna() if t in window.columns else pd.Series(dtype=float)
            if len(col) >= len(sp_ret) * 0.8:
                r = col.pct_change().reindex(sp_ret.index).fillna(0.0)
            else:
                used_proxy = True
                proxy_ticker = metas[t]["proxy"]
                p_col = window[proxy_ticker].dropna() if proxy_ticker in window.columns else window["^GSPC"].dropna()
                p_ret = p_col.pct_change().reindex(sp_ret.index).fillna(0.0)
                a_beta = next(item["beta"] for item in positions_table if item["ticker"] == t)
                scale = float(np.clip(a_beta, 0.75, 1.55))
                r = p_ret * scale
            synth_port_ret += r * weights[i]

        port_dd = max_drawdown(synth_port_ret)
        crisis_results.append({
            "name": c["name"],
            "sp500_dd_pct": round(sp_dd * 100, 1),
            "portfolio_dd_pct": round(port_dd * 100, 1),
            "used_proxy": used_proxy,
        })

    drop_10 = round(port_beta * 10, 1)
    if port_beta > 1.15:
        beta_text = (
            f"Портфель колеблется примерно в {port_beta:.2f} раза сильнее рынка. "
            f"Если S&P 500 упадёт на 10%, ваш портфель по исторической модели потеряет около {drop_10:.1f}% "
            f"(но и на сильном росте рынка обгонит индекс)."
        )
    elif port_beta < 0.85:
        beta_text = (
            f"Портфель спокойнее рынка (бета {port_beta:.2f}). "
            f"При падении S&P 500 на 10% ожидаемая просадка составит около {drop_10:.1f}% — "
            f"это защитный профиль с более плавной кривой капитала."
        )
    else:
        beta_text = (
            f"Портфель движется почти в ногу с S&P 500 (бета {port_beta:.2f}). "
            f"При коррекции рынка на 10% просадка составит примерно {drop_10:.1f}%."
        )

    if sharpe > bench_sharpe + 0.1 and alpha > 0:
        verdict = (
            f"Риск оправдан доходностью (Risk-Adjusted выше рынка): при волатильности {port_vol*100:.1f}% "
            f"портфель исторически обгонял S&P 500 на {((port_cagr - bench_cagr)*100):+.1f}% годовых "
            f"(альфа {alpha*100:+.1f}%, Sharpe {sharpe:.2f} против {bench_sharpe:.2f} у индекса)."
        )
    elif sharpe < bench_sharpe - 0.1:
        verdict = (
            f"Вы берёте больше риска, чем платит рынок: Sharpe портфеля ({sharpe:.2f}) ниже, чем у S&P 500 "
            f"({bench_sharpe:.2f}). За последние 5 лет аналогичную доходность можно было получить с меньшими нервами через индекс."
        )
    else:
        verdict = (
            f"Сбалансированный профиль на уровне бенчмарка: Sharpe {sharpe:.2f} против {bench_sharpe:.2f} у S&P 500 "
            f"(альфа {alpha*100:+.1f}%). Риск в целом соответствует получаемой доходности."
        )

    return {
        "metrics": {
            "beta": round(port_beta, 2),
            "alpha_pct": round(alpha * 100, 1),
            "cagr_pct": round(port_cagr * 100, 1),
            "bench_cagr_pct": round(bench_cagr * 100, 1),
            "volatility_pct": round(port_vol * 100, 1),
            "sharpe": round(sharpe, 2),
            "bench_sharpe": round(bench_sharpe, 2),
            "sortino": round(sortino, 2),
            "expected_shortfall_95_pct": round(expected_shortfall_95 * 100, 1),
            "effective_tech_pct": round(effective_tech_pct, 1),
        },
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