from collections import defaultdict
import hashlib
import hmac
import json
import os
from pathlib import Path
import time
from urllib.parse import parse_qsl

import requests
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from analytics import BENCHMARKS, analyze_portfolio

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
RATE_LIMIT_WINDOW_SEC = 60
INIT_DATA_MAX_AGE_SEC = 7200  # подпись Telegram действительна 2 часа

_rate_buckets: dict[str, list[float]] = defaultdict(list)

POPULAR_TICKERS = [
    {"symbol": "CASH_USD", "name": "Кэш USD (0% годовых · резерв)", "exchange": "КЭШ 0%"},
    {"symbol": "CASH_MMF", "name": "Денежный рынок USD (~4% годовых)", "exchange": "КЭШ ~4%"},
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


def check_rate_limit(key: str) -> None:
    now = time.time()
    recent = [ts for ts in _rate_buckets[key] if now - ts < RATE_LIMIT_WINDOW_SEC]
    if len(recent) >= RATE_LIMIT_MAX_REQ:
        raise HTTPException(
            status_code=429,
            detail="Слишком много запросов. Подождите минуту перед следующим расчётом.",
        )
    recent.append(now)
    _rate_buckets[key] = recent


def verify_telegram_access(init_data: str) -> dict:
    """Проверяет подпись Telegram, срок её годности и членство в закрытом чате."""
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    chat_id = os.getenv("CHAT_ID", "").strip()

    if not bot_token or not chat_id:
        return {"allowed": True, "mode": "open", "user_id": "local"}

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
            status_code=403,
            detail="Сессия устарела. Закройте и заново откройте мини-приложение в Telegram.",
        )

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(parsed.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode(), hashlib.sha256).digest()
    calc_hash = hmac.new(secret_key, data_check_string.encode(), hashlib.sha256).hexdigest()

    if not hmac.compare_digest(calc_hash, received_hash):
        raise HTTPException(status_code=403, detail="Не удалось подтвердить подпись Telegram.")

    try:
        user_info = json.loads(parsed.get("user", "{}"))
        user_id = user_info.get("id")
    except Exception:
        user_id = None

    if not user_id:
        raise HTTPException(status_code=403, detail="Не удалось определить пользователя Telegram.")

    try:
        resp = requests.get(
            f"https://api.telegram.org/bot{bot_token}/getChatMember",
            params={"chat_id": chat_id, "user_id": user_id},
            timeout=5,
        )
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=503, detail="Не удалось связаться с Telegram для проверки подписки.")

    if not data.get("ok"):
        raise HTTPException(status_code=403, detail="Доступ только для участников закрытого чата.")

    status = data.get("result", {}).get("status", "")
    if status not in ("creator", "administrator", "member"):
        raise HTTPException(status_code=403, detail="У вас нет активной подписки на закрытый чат сообщества.")

    return {"allowed": True, "user_id": str(user_id)}


class PositionItem(BaseModel):
    ticker: str
    weight: float


class AnalyzeRequest(BaseModel):
    positions: list[PositionItem]
    benchmark: str = "SPY"


@app.get("/")
def serve_home():
    return FileResponse(BASE_DIR / "index.html")


@app.get("/logo.jpg")
def serve_logo():
    return FileResponse(BASE_DIR / "logo.jpg")


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.post("/api/auth")
def check_auth(x_telegram_init_data: str = Header(default="")):
    return verify_telegram_access(x_telegram_init_data)


@app.get("/api/search")
def search_tickers(
    q: str = Query("", min_length=1, max_length=30),
    x_telegram_init_data: str = Header(default=""),
):
    verify_telegram_access(x_telegram_init_data)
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

    # Если ищут на кириллице (например «кэш» / «денежный»), не дергаем лишний раз Yahoo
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
    auth = verify_telegram_access(x_telegram_init_data)
    rate_key = auth.get("user_id") or (request.client.host if request.client else "anon")
    check_rate_limit(rate_key)

    if not req.positions:
        raise HTTPException(status_code=400, detail="Добавьте хотя бы одну бумагу в портфель.")
    if len(req.positions) > MAX_POSITIONS:
        raise HTTPException(status_code=400, detail=f"Максимум {MAX_POSITIONS} позиций в одном расчёте.")

    bench_code = (req.benchmark or "SPY").strip().upper()
    if bench_code not in BENCHMARKS:
        bench_code = "SPY"

    try:
        data = [p.model_dump() for p in req.positions]
        return analyze_portfolio(data, benchmark=bench_code)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ошибка при расчёте: {e}")