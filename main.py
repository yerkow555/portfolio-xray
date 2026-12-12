from collections import defaultdict
import hashlib
import hmac
import json
import logging
import math
import os
from pathlib import Path
import re
import threading
import time
from urllib.parse import parse_qsl

import requests
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, field_validator

from analytics import BENCHMARKS, REBALANCE_MODES, analyze_portfolio

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("portfolio_xray")

app = FastAPI(title="Portfolio Risk X-Ray")
BASE_DIR = Path(__file__).resolve().parent


@app.middleware("http")
async def verify_cloudflare_proxy(request: Request, call_next):
    proxy_secret = os.getenv("PROXY_SECRET", "").strip()
    if not proxy_secret or request.url.path == "/health":
        return await call_next(request)

    incoming = request.headers.get("X-Proxy-Secret", "")
    if not hmac.compare_digest(incoming, proxy_secret):
        return JSONResponse(
            status_code=403,
            content={"detail": "Прямой доступ к серверу запрещён."},
        )
    return await call_next(request)


MAX_POSITIONS = 30
RATE_LIMIT_MAX_REQ = 15
SEARCH_RATE_LIMIT_MAX_REQ = 45
RATE_LIMIT_WINDOW_SEC = 60
INIT_DATA_MAX_AGE_SEC = 7200  # подпись Telegram действительна 2 часа
MEMBER_CACHE_ALLOW_TTL_SEC = 600  # 10 минут для подтверждённых подписчиков
MEMBER_CACHE_DENY_TTL_SEC = 60  # 1 минута для неподписчиков

TICKER_RE = re.compile(r"^[A-Z0-9._^=-]{1,16}$")

_rate_lock = threading.Lock()
_analyze_buckets: dict[str, list[float]] = defaultdict(list)
_search_buckets: dict[str, list[float]] = defaultdict(list)

_member_lock = threading.Lock()
_member_cache: dict[str, tuple[float, bool]] = {}

POPULAR_TICKERS = [
    {"symbol": "CASH_USD", "name": "Кэш USD (0% годовых · резерв)", "exchange": "КЭШ 0%"},
    {"symbol": "CASH_MMF", "name": "Денежный рынок USD (3M T-Bills · ^IRX)", "exchange": "КЭШ T-Bills"},
    {"symbol": "VOO", "name": "Vanguard S&P 500 ETF", "exchange": "NYSE Arca"},
    {"symbol": "SPY", "name": "SPDR S&P 500 ETF", "exchange": "NYSE Arca"},
    {"symbol": "QQQ", "name": "Invesco QQQ (Nasdaq 100)", "exchange": "NASDAQ"},
    {"symbol": "QQQM", "name": "Invesco Nasdaq 100 ETF", "exchange": "NASDAQ"},
    {"symbol": "VT", "name": "Vanguard Total World Stock ETF", "exchange": "NYSE Arca"},
    {"symbol": "VWRA.L", "name": "Vanguard FTSE All-World UCITS (USD)", "exchange": "LSE"},
    {"symbol": "VUAA.L", "name": "Vanguard S&P 500 UCITS (USD)", "exchange": "LSE"},
    {"symbol": "CSPX.L", "name": "iShares Core S&P 500 UCITS (USD)", "exchange": "LSE"},
    {"symbol": "SCHD", "name": "Schwab US Dividend Equity ETF", "exchange": "NYSE Arca"},
    {"symbol": "SMH", "name": "VanEck Semiconductor ETF", "exchange": "NASDAQ"},
    {"symbol": "TLT", "name": "iShares 20+ Year Treasury Bond ETF", "exchange": "NASDAQ"},
    {"symbol": "GLD", "name": "SPDR Gold Shares", "exchange": "NYSE Arca"},
    {"symbol": "IBIT", "name": "iShares Bitcoin Trust ETF", "exchange": "NASDAQ"},
    {"symbol": "KSPI", "name": "Kaspi.kz JSC (ADR)", "exchange": "NASDAQ"},
    {"symbol": "HSBK.IL", "name": "Halyk Bank (GDR)", "exchange": "LSE"},
    {"symbol": "KAP.IL", "name": "Kazatomprom (GDR)", "exchange": "LSE"},
    {"symbol": "NVDA", "name": "NVIDIA Corporation", "exchange": "NASDAQ"},
    {"symbol": "AAPL", "name": "Apple Inc.", "exchange": "NASDAQ"},
    {"symbol": "MSFT", "name": "Microsoft Corporation", "exchange": "NASDAQ"},
    {"symbol": "AMZN", "name": "Amazon.com, Inc.", "exchange": "NASDAQ"},
    {"symbol": "GOOGL", "name": "Alphabet Inc.", "exchange": "NASDAQ"},
    {"symbol": "META", "name": "Meta Platforms, Inc.", "exchange": "NASDAQ"},
    {"symbol": "TSLA", "name": "Tesla, Inc.", "exchange": "NASDAQ"},
    {"symbol": "AVGO", "name": "Broadcom Inc.", "exchange": "NASDAQ"},
    {"symbol": "AMD", "name": "Advanced Micro Devices", "exchange": "NASDAQ"},
    {"symbol": "KO", "name": "The Coca-Cola Company", "exchange": "NYSE"},
    {"symbol": "BRK-B", "name": "Berkshire Hathaway Inc.", "exchange": "NYSE"},
]


def _extract_client_rate_key(init_data: str, request: Request | None) -> str:
    """Извлекает персональный ключ пользователя (Telegram ID или IP из Cloudflare), чтобы лимиты не были общими."""
    if init_data:
        try:
            parsed = dict(parse_qsl(init_data, keep_blank_values=True))
            uid = json.loads(parsed.get("user", "{}")).get("id")
            if uid:
                return f"tg:{uid}"
        except Exception:
            pass
    if request is not None:
        cf_ip = request.headers.get("CF-Connecting-IP", "").strip()
        if cf_ip:
            return f"ip:{cf_ip}"
        xff = request.headers.get("X-Forwarded-For", "").strip()
        if xff:
            return f"ip:{xff.split(',')[0].strip()}"
        if request.client and request.client.host:
            return f"ip:{request.client.host}"
    return "anon"


def check_rate_limit(
    buckets: dict[str, list[float]],
    key: str,
    max_req: int = RATE_LIMIT_MAX_REQ,
    window_sec: int = RATE_LIMIT_WINDOW_SEC,
) -> None:
    now = time.time()
    with _rate_lock:
        recent = [ts for ts in buckets[key] if now - ts < window_sec]
        if len(recent) >= max_req:
            buckets[key] = recent
            raise HTTPException(
                status_code=429,
                detail="Слишком много запросов. Подождите минуту перед следующим действием.",
            )
        recent.append(now)
        buckets[key] = recent

        if len(buckets) > 500:
            stale_keys = [
                k for k, arr in buckets.items()
                if not arr or (now - arr[-1]) >= window_sec
            ]
            for k in stale_keys:
                del buckets[k]


def _check_chat_member_cached(bot_token: str, chat_id: str, user_id: str) -> bool:
    """Кэширует проверки getChatMember, если BOT_TOKEN и CHAT_ID заданы на Render."""
    now = time.time()
    cache_key = f"{chat_id}:{user_id}"

    with _member_lock:
        cached = _member_cache.get(cache_key)
        if cached is not None and now < cached[0]:
            return cached[1]

    try:
        resp = requests.get(
            f"https://api.telegram.org/bot{bot_token}/getChatMember",
            params={"chat_id": chat_id, "user_id": user_id},
            timeout=5,
        )
        data = resp.json()
    except Exception as e:
        logger.warning("Telegram getChatMember error: %s", e)
        raise HTTPException(
            status_code=503,
            detail="Не удалось связаться с Telegram для проверки подписки.",
        )

    is_member = bool(
        data.get("ok")
        and data.get("result", {}).get("status", "") in ("creator", "administrator", "member")
    )
    ttl = MEMBER_CACHE_ALLOW_TTL_SEC if is_member else MEMBER_CACHE_DENY_TTL_SEC

    with _member_lock:
        _member_cache[cache_key] = (now + ttl, is_member)
        if len(_member_cache) > 2000:
            expired_keys = [k for k, (exp, _) in _member_cache.items() if now >= exp]
            for k in expired_keys:
                del _member_cache[k]

    return is_member


def verify_telegram_access(init_data: str, request: Request | None = None) -> dict:
    """Проверяет доступ (если BOT_TOKEN/CHAT_ID не заданы — авторизация делегирована Cloudflare Worker)."""
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    chat_id = os.getenv("CHAT_ID", "").strip()

    if not bot_token or not chat_id:
        return {
            "allowed": True,
            "mode": "worker_or_open",
            "user_id": _extract_client_rate_key(init_data, request),
        }

    if not init_data:
        raise HTTPException(
            status_code=403,
            detail="Откройте приложение через кнопку в Telegram-боте.",
        )

    parsed = dict(parse_qsl(init_data, keep_blank_values=True))
    received_hash = parsed.pop("hash", "")
    if not received_hash:
        raise HTTPException(status_code=403, detail="Некорректные данные авторизации Telegram.")

    try:
        auth_date = int(parsed.get("auth_date", "0"))
    except ValueError:
        auth_date = 0
    if auth_date <= 0 or (time.time() - auth_date) > INIT_DATA_MAX_AGE_SEC:
        raise HTTPException(
            status_code=401,
            detail="Сессия устарела. Закройте и заново откройте мини-приложение в Telegram.",
        )

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(parsed.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    calc_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()

    if not hmac.compare_digest(calc_hash, received_hash):
        raise HTTPException(status_code=403, detail="Не удалось подтвердить подпись Telegram.")

    try:
        user_info = json.loads(parsed.get("user", "{}"))
        user_id = user_info.get("id")
    except Exception:
        user_id = None

    if not user_id:
        raise HTTPException(status_code=403, detail="Не удалось определить пользователя Telegram.")

    if not _check_chat_member_cached(bot_token, chat_id, str(user_id)):
        raise HTTPException(status_code=403, detail="У вас нет активной подписки на закрытый чат сообщества.")

    return {"allowed": True, "user_id": f"tg:{user_id}"}


class PositionItem(BaseModel):
    ticker: str
    weight: float

    @field_validator("ticker")
    @classmethod
    def validate_ticker(cls, v: str) -> str:
        sym = (v or "").strip().upper()
        if not TICKER_RE.match(sym):
            raise ValueError(f"Некорректный формат тикера: {v!r}")
        return sym

    @field_validator("weight")
    @classmethod
    def validate_weight(cls, v: float) -> float:
        if not isinstance(v, (int, float)) or not math.isfinite(v) or v <= 0 or v > 10000:
            raise ValueError("Вес позиции должен быть конечным числом больше 0.")
        return float(v)


class AnalyzeRequest(BaseModel):
    positions: list[PositionItem]
    benchmark: str = "SPY"
    rebalance: str = "annual"


@app.get("/")
def serve_home():
    return FileResponse(
        BASE_DIR / "index.html",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )


@app.get("/logo.jpg")
def serve_logo():
    return FileResponse(BASE_DIR / "logo.jpg")


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.post("/api/auth")
def check_auth(request: Request, x_telegram_init_data: str = Header(default="")):
    return verify_telegram_access(x_telegram_init_data, request)


@app.get("/api/search")
def search_tickers(
    request: Request,
    q: str = Query("", min_length=1, max_length=30),
    x_telegram_init_data: str = Header(default=""),
):
    auth = verify_telegram_access(x_telegram_init_data, request)
    rate_key = auth.get("user_id") or _extract_client_rate_key(x_telegram_init_data, request)
    check_rate_limit(_search_buckets, rate_key, SEARCH_RATE_LIMIT_MAX_REQ, RATE_LIMIT_WINDOW_SEC)

    query = q.strip().upper()
    results = []
    seen = set()

    for item in POPULAR_TICKERS:
        if (
            query in item["symbol"].upper()
            or query in item["name"].upper()
            or query in item["exchange"].upper()
        ):
            results.append(item)
            seen.add(item["symbol"])

    if any("А" <= ch <= "Я" or ch == "Ё" for ch in query):
        return {"results": results[:10]}

    try:
        resp = requests.get(
            "https://query2.finance.yahoo.com/v1/finance/search",
            params={"q": q.strip(), "quotesCount": 8, "newsCount": 0},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=3,
        )
        if resp.ok:
            for quote in resp.json().get("quotes", []):
                sym = quote.get("symbol")
                qtype = quote.get("quoteType", "")
                if not sym or sym in seen or qtype not in ("EQUITY", "ETF", "MUTUALFUND"):
                    continue
                results.append({
                    "symbol": sym,
                    "name": quote.get("shortname") or quote.get("longname") or sym,
                    "exchange": quote.get("exchDisp") or quote.get("exchange") or "",
                })
                seen.add(sym)
    except Exception:
        pass

    return {"results": results[:10]}


@app.post("/api/analyze")
def run_analysis(
    req: AnalyzeRequest,
    request: Request,
    x_telegram_init_data: str = Header(default=""),
):
    auth = verify_telegram_access(x_telegram_init_data, request)
    rate_key = auth.get("user_id") or _extract_client_rate_key(x_telegram_init_data, request)
    check_rate_limit(_analyze_buckets, rate_key, RATE_LIMIT_MAX_REQ, RATE_LIMIT_WINDOW_SEC)

    if not req.positions:
        raise HTTPException(status_code=400, detail="Добавьте хотя бы одну бумагу в портфель.")
    if len(req.positions) > MAX_POSITIONS:
        raise HTTPException(status_code=400, detail=f"Максимум {MAX_POSITIONS} позиций в одном расчёте.")

    bench_code = (req.benchmark or "SPY").strip().upper()
    if bench_code not in BENCHMARKS:
        bench_code = "SPY"

    rebal_code = (req.rebalance or "annual").strip().lower()
    if rebal_code not in REBALANCE_MODES:
        rebal_code = "annual"

    try:
        data = [p.model_dump() for p in req.positions]
        return analyze_portfolio(data, benchmark=bench_code, rebalance=rebal_code)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError:
        raise HTTPException(
            status_code=503,
            detail="Сервер сейчас занят другими расчётами. Повторите попытку через 5–10 секунд.",
        )
    except Exception:
        logger.exception("Unhandled error in /api/analyze")
        raise HTTPException(
            status_code=500,
            detail="Внутренняя ошибка при расчёте. Попробуйте повторить позже.",
        )