from pathlib import Path
import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel

from analytics import analyze_portfolio

app = FastAPI(title="Portfolio Risk X-Ray")
BASE_DIR = Path(__file__).resolve().parent

# Быстрый локальный список популярных бумаг (США, Европа UCITS, Казахстан)
POPULAR_TICKERS = [
    {"symbol": "VOO", "name": "Vanguard S&P 500 ETF", "exchange": "NYSE Arca"},
    {"symbol": "SPY", "name": "SPDR S&P 500 ETF", "exchange": "NYSE Arca"},
    {"symbol": "QQQ", "name": "Invesco QQQ (Nasdaq 100)", "exchange": "NASDAQ"},
    {"symbol": "QQQM", "name": "Invesco Nasdaq 100 ETF", "exchange": "NASDAQ"},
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


class PositionItem(BaseModel):
    ticker: str
    weight: float


class AnalyzeRequest(BaseModel):
    positions: list[PositionItem]


@app.get("/")
def serve_home():
    return FileResponse(BASE_DIR / "index.html")


@app.get("/api/search")
def search_tickers(q: str = Query("", min_length=1)):
    query = q.strip().upper()
    results = []
    seen = set()

    # 1. Сначала ищем в быстром списке
    for item in POPULAR_TICKERS:
        if query in item["symbol"].upper() or query in item["name"].upper():
            results.append(item)
            seen.add(item["symbol"])

    # 2. Дополняем живым поиском Yahoo Finance (глобальные акции и ETF)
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
def run_analysis(req: AnalyzeRequest):
    if not req.positions:
        raise HTTPException(status_code=400, detail="Добавьте хотя бы одну бумагу в портфель.")
    try:
        data = [p.model_dump() for p in req.positions]
        return analyze_portfolio(data)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ошибка при расчёте: {e}")
    