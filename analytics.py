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
    "Gold / Commodities": "Золото и сырьё",
    "Crypto": "Криптоактивы",
    "Other": "Прочее",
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

KNOWN_ETFS = {
    "VOO": {"name": "Vanguard S&P 500 ETF", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "SPY": {"name": "SPDR S&P 500 ETF", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "IVV": {"name": "iShares Core S&P 500", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "CSPX.L": {"name": "S&P 500 UCITS ETF", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "VUAA.L": {"name": "Vanguard S&P 500 UCITS", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "VTI": {"name": "Total US Market ETF", "broad": True, "proxy": "SPY", "sectors": SP500_SECTORS},
    "VWRA.L": {"name": "FTSE All-World UCITS", "broad": True, "proxy": "SPY", "sectors": WORLD_SECTORS},
    "VT": {"name": "Total World Stock ETF", "broad": True, "proxy": "SPY", "sectors": WORLD_SECTORS},
    "QQQ": {"name": "Nasdaq 100 ETF", "broad": False, "proxy": "QQQ", "sectors": QQQ_SECTORS},
    "QQQM": {"name": "Nasdaq 100 ETF", "broad": False, "proxy": "QQQ", "sectors": QQQ_SECTORS},
    "SMH": {"name": "Semiconductor ETF", "broad": False, "proxy": "XLK", "sectors": {"Technology": 1.0}},
    "SOXX": {"name": "Semiconductor ETF", "broad": False, "proxy": "XLK", "sectors": {"Technology": 1.0}},
    "SCHD": {"name": "US Dividend Equity ETF", "broad": True, "proxy": "XLP", "sectors": SCHD_SECTORS},
    "TLT": {"name": "US Treasury 20+ Yr ETF", "broad": True, "proxy": "SPY", "sectors": {"Bonds": 1.0}, "defensive": True},
    "GLD": {"name": "SPDR Gold Shares", "broad": True, "proxy": "XLP", "sectors": {"Gold / Commodities": 1.0}, "defensive": True},
    "IBIT": {"name": "iShares Bitcoin Trust", "broad": False, "proxy": "QQQ", "sectors": {"Crypto": 1.0}},
    "ETHA": {"name": "iShares Ethereum Trust", "broad": False, "proxy": "QQQ", "sectors": {"Crypto": 1.0}},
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


def _today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


init_cache_db()


def download_close_prices(tickers: list[str], start: str = "1999-12-01") -> pd.DataFrame:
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


def get_asset_meta(ticker: str) -> dict:
    """Определяет тип бумаги, капитализацию и сквозные сектора (кэш на 7 дней)."""
    t = ticker.upper()
    if t in KNOWN_ETFS:
        info = KNOWN_ETFS[t]
        sectors = info["sectors"]
        return {
            "ticker": t,
            "name": info["name"],
            "is_etf": True,
            "broad": info["broad"],
            "defensive": info.get("defensive", False),
            "market_cap_b": 0.0,
            "sector_en": "ETF",
            "sectors": sectors,
            "tech_weight": sectors.get("Technology", 0.0),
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
        if upd >= cutoff and "sectors" in parsed_meta and "market_cap_b" in parsed_meta:
            return parsed_meta
        if "sectors" in parsed_meta and "market_cap_b" in parsed_meta:
            stale_meta = parsed_meta

    try:
        info = yf.Ticker(t).info or {}
    except Exception:
        if stale_meta:
            return stale_meta
        info = {}

    quote_type = info.get("quoteType", "EQUITY")
    is_etf = quote_type == "ETF"
    sector_en = info.get("sector") or ("Other" if not is_etf else "ETF")
    name = info.get("shortName") or t
    mcap_raw = info.get("marketCap") or 0
    market_cap_b = round(float(mcap_raw) / 1e9, 1) if mcap_raw else 0.0

    if is_etf:
        broad = any(k in name.upper() for k in ("S&P", "WORLD", "TOTAL", "ALL-WORLD", "GLOBAL"))
        sectors = SP500_SECTORS if broad else {"Other": 1.0}
        tech_weight = sectors.get("Technology", 0.25)
        proxy = "SPY"
    else:
        broad = False
        sectors = {sector_en: 1.0}
        tech_weight = 1.0 if sector_en == "Technology" else 0.0
        proxy = SECTOR_PROXIES.get(sector_en, "SPY")

    meta = {
        "ticker": t,
        "name": name,
        "is_etf": is_etf,
        "broad": broad,
        "defensive": False,
        "market_cap_b": market_cap_b,
        "sector_en": sector_en,
        "sectors": sectors,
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


def classify_position(meta: dict, beta: float, vol_pct: float) -> tuple[str, str]:
    """Возвращает (Профиль актива, Роль в портфеле) с учётом капитализации и беты."""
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
    wealth = (1 + returns_series).cumprod()
    peak = wealth.cummax()
    dd = (wealth / peak) - 1
    return float(dd.min())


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
    corr_sp = float(port_ret.corr(bench_ret))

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

    port_mdd = max_drawdown(port_ret)
    bench_mdd = max_drawdown(bench_ret)
    upside_cap, downside_cap = calc_capture_ratios(port_ret, bench_ret)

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
        a_vol_pct = float(a_ret.std() * np.sqrt(252) * 100)
        profile, factor = classify_position(metas[t], a_beta, a_vol_pct)
        positions_table.append({
            "ticker": t,
            "name": metas[t]["name"],
            "weight_pct": round(float(weights[i] * 100), 1),
            "risk_contrib_pct": round(float(pcr[i] * 100), 1),
            "beta": round(a_beta, 2),
            "vol_pct": round(a_vol_pct, 1),
            "profile": profile,
            "factor": factor,
            "is_etf": metas[t]["is_etf"],
            "broad": metas[t]["broad"],
        })
    positions_table.sort(key=lambda x: x["risk_contrib_pct"], reverse=True)

    # Сквозная (look-through) структура по секторам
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

    # Умный анализ концентрации (отдельные акции против фондов)
    broad_etf_weight = float(sum(weights[i] for i, t in enumerate(tickers) if metas[t]["broad"]) * 100)
    single_stocks = [
        (t, float(weights[i] * 100)) for i, t in enumerate(tickers) if not metas[t]["is_etf"]
    ]
    single_stocks.sort(key=lambda x: x[1], reverse=True)
    single_stock_total = sum(w for _, w in single_stocks)
    top_single_ticker, top_single_w = single_stocks[0] if single_stocks else ("", 0.0)
    top_risk_pos = positions_table[0]

    if top_single_w >= 25:
        conc_text = (
            f"На отдельные акции приходится {single_stock_total:.0f}% портфеля, а крупнейшая ставка — "
            f"{top_single_ticker} ({top_single_w:.1f}% веса, но {next(p['risk_contrib_pct'] for p in positions_table if p['ticker']==top_single_ticker):.1f}% общего риска). "
            f"Такая доля в одной компании создаёт заметный корпоративный риск: слабый отчёт одного эмитента сильно ударит по результату."
        )
    elif broad_etf_weight >= 50:
        conc_text = (
            f"Широкие индексные фонды занимают {broad_etf_weight:.0f}% портфеля — внутри них уже сотни компаний, "
            f"что страхует от проблем отдельных эмитентов. При этом главный источник колебаний сейчас — "
            f"{top_risk_pos['ticker']} (даёт {top_risk_pos['risk_contrib_pct']:.1f}% всего риска)."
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
            f"остальное распределено через фонды. Явного перекоса в один бизнес нет, но основную волатильность задаёт {top_risk_pos['ticker']} "
            f"({top_risk_pos['risk_contrib_pct']:.1f}% общего риска)."
        )

    # Текст про сквозную долю технологий
    tech_detail = f"({direct_tech_pct:.1f}% напрямую + {etf_tech_pct:.1f}% внутри ETF)" if etf_tech_pct > 0.5 and direct_tech_pct > 0.5 else ""
    if effective_tech_pct >= 45:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}. "
            f"Для сравнения: в самом S&P 500 технологии занимают ~32%. У вас сильный перевес в Tech: "
            f"на буме ИИ и роста это даёт ускорение, но при ротации рынка из техсектора просадка будет глубже индекса."
        )
    elif effective_tech_pct >= 28:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, что близко к весу в S&P 500 (~32%). "
            f"Портфель сбалансирован по отраслям и не делает экстремальной ставки на один сектор."
        )
    else:
        tech_text = (
            f"Сквозная доля технологий — {effective_tech_pct:.1f}% {tech_detail}, что заметно ниже доли в S&P 500 (~32%). "
            f"Такой перекос в сторону традиционной экономики защищает при коррекции техгигантов, но может отставать на бычьем рынке."
        )

    # Стресс-тест по историческим кризисам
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

    # Реакция на рынок + Capture Ratio
    drop_10 = round(port_beta * 10, 1)
    if port_beta > 1.15:
        beta_text = (
            f"Агрессивный профиль (бета {port_beta:.2f}): при падении S&P 500 на 10% модель ожидает просадку около {drop_10:.1f}%. "
            f"По истории за 5 лет портфель забирал {upside_cap:.0f}% роста рынка в плюсовые месяцы и ловил {downside_cap:.0f}% его падений в минусовые."
        )
    elif port_beta < 0.85:
        beta_text = (
            f"Спокойный профиль (бета {port_beta:.2f}): при коррекции S&P 500 на 10% ожидаемая просадка составит около {drop_10:.1f}%. "
            f"За 5 лет портфель забирал {upside_cap:.0f}% роста рынка, но ловил лишь {downside_cap:.0f}% его падений."
        )
    else:
        beta_text = (
            f"Портфель движется в ритме S&P 500 (бета {port_beta:.2f}, корреляция {corr_sp:.2f}). "
            f"В растущие месяцы он забирал {upside_cap:.0f}% роста индекса, а в падающие — {downside_cap:.0f}% его снижения."
        )

    if sharpe > bench_sharpe + 0.1 and alpha > 0:
        verdict = (
            f"Риск оправдан доходностью (Risk-Adjusted выше рынка): при волатильности {port_vol*100:.1f}% "
            f"портфель обгонял S&P 500 на {((port_cagr - bench_cagr)*100):+.1f}% годовых "
            f"(альфа {alpha*100:+.1f}%, Sharpe {sharpe:.2f} против {bench_sharpe:.2f} у индекса, макс. просадка за 5 лет {port_mdd*100:.1f}%)."
        )
    elif sharpe < bench_sharpe - 0.1:
        verdict = (
            f"Риск оплачивается хуже рынка: Sharpe портфеля ({sharpe:.2f}) ниже, чем у S&P 500 ({bench_sharpe:.2f}), "
            f"а максимальная просадка за 5 лет достигала {port_mdd*100:.1f}% против {bench_mdd*100:.1f}% у индекса. "
            f"Подумайте о сокращении наиболее волатильных позиций с высоким вкладом в риск."
        )
    else:
        verdict = (
            f"Сбалансированный профиль на уровне индекса: Sharpe {sharpe:.2f} против {bench_sharpe:.2f} у S&P 500 "
            f"(альфа {alpha*100:+.1f}%, макс. просадка {port_mdd*100:.1f}%). Риск в целом соответствует получаемой доходности."
        )

    return {
        "metrics": {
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
            "correlation": round(corr_sp, 2),
            "effective_tech_pct": effective_tech_pct,
            "direct_tech_pct": round(direct_tech_pct, 1),
            "etf_tech_pct": round(etf_tech_pct, 1),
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