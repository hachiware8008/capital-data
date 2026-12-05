#!/usr/bin/env python3
"""Fetch end-of-day market data for the Capital Intelligence universe.

Sources (free, no API key):
  - Equities / indices / FX: Yahoo Finance chart API
    (https://query1.finance.yahoo.com/v8/finance/chart/<symbol>)
    Unofficial endpoint; values are end-of-day reference prices for
    personal use. Daily bars whose close is still null (latest session
    not yet published) are skipped, so `date` is always the session the
    close belongs to.
  - Crypto: CoinGecko free API (simple/price) - spot price at fetch
    time, labelled price_type="spot" (crypto has no daily close here).

Stooq was tested during setup and was unreachable from the build
environment (connection timeout on every symbol), so it is not used.

Output:
  data/latest.json               - most recent run
  data/snapshots/<YYYY-MM-DD>.json - per-run snapshot (JST run date)

Every symbol carries its own status ("ok" / "error"); failures are
recorded in the JSON, never silently dropped. Exit code is 0 when at
least one symbol succeeded, 2 when everything failed.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9))
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"}

# (code, Japanese/English name) - user holdings & watchlist + EPS-model stocks
JP_STOCKS = [
    ("7203", "トヨタ自動車"), ("7974", "任天堂"), ("9984", "ソフトバンクグループ"),
    ("8593", "三菱HCキャピタル"), ("7011", "三菱重工業"), ("1605", "INPEX"),
    ("6857", "アドバンテスト"), ("8035", "東京エレクトロン"), ("285A", "キオクシア"),
    ("5016", "JX金属"), ("3350", "メタプラネット"), ("3231", "野村不動産HD"),
    ("8306", "三菱UFJフィナンシャル・グループ"), ("9432", "NTT"), ("1911", "住友林業"),
    ("9434", "ソフトバンク"), ("3391", "ツルハHD"),
    ("4222", "児玉化学工業"), ("4404", "ミヨシ油脂"),
]
US_STOCKS = [
    ("NVDA", "NVIDIA"), ("MSFT", "Microsoft"), ("AMZN", "Amazon"),
    ("PLTR", "Palantir"), ("IONQ", "IonQ"), ("RGTI", "Rigetti Computing"),
    ("AEHR", "Aehr Test Systems"),
]
INDICES = [("^N225", "日経平均"), ("^GSPC", "S&P 500"), ("^IXIC", "NASDAQ総合")]
FX = [("JPY=X", "ドル円 (USD/JPY)")]
CRYPTO = [("bitcoin", "BTC", "Bitcoin"), ("ethereum", "ETH", "Ethereum"),
          ("solana", "SOL", "Solana")]


def http_json(url, timeout=25):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


def fetch_yahoo(yahoo_symbol):
    """Return (date_str, close, prev_close, currency) for the last session."""
    url = ("https://query1.finance.yahoo.com/v8/finance/chart/"
           + urllib.parse.quote(yahoo_symbol, safe="")
           + "?range=5d&interval=1d")
    data = http_json(url)
    result = data["chart"]["result"][0]
    meta = result["meta"]
    offset = meta.get("gmtoffset", 0)
    tz = timezone(timedelta(seconds=offset))
    bars = []
    for ts, close in zip(result["timestamp"],
                         result["indicators"]["quote"][0]["close"]):
        if close is not None:
            day = datetime.fromtimestamp(ts, tz=tz).strftime("%Y-%m-%d")
            bars.append((day, float(close)))
    if not bars:
        raise ValueError("no completed daily bars returned")
    date_str, close = bars[-1]
    prev_close = bars[-2][1] if len(bars) > 1 else None
    return date_str, close, prev_close, meta.get("currency")


def base_entry(symbol, name, market, currency, price_type, source):
    return {
        "symbol": symbol, "name": name, "market": market,
        "currency": currency, "price_type": price_type,
        "date": None, "close": None, "prev_close": None,
        "change_pct": None, "source": source,
        "status": "error", "error": None,
    }


def fetch_equity(symbol, name, market, yahoo_symbol):
    entry = base_entry(symbol, name, market, None, "daily_close",
                       "yahoo_chart")
    entry["yahoo_symbol"] = yahoo_symbol
    last_exc = None
    for attempt in range(2):
        try:
            date_str, close, prev_close, currency = fetch_yahoo(yahoo_symbol)
            entry.update(
                date=date_str, close=round(close, 2),
                prev_close=round(prev_close, 2) if prev_close else None,
                currency=currency, status="ok")
            if prev_close:
                entry["change_pct"] = round(
                    (close - prev_close) / prev_close * 100, 2)
            return entry
        except Exception as exc:  # recorded, not hidden
            last_exc = exc
            time.sleep(1.0)
    entry["error"] = f"{type(last_exc).__name__}: {last_exc}"
    return entry


def fetch_crypto():
    """One CoinGecko call for all crypto symbols."""
    ids = ",".join(c[0] for c in CRYPTO)
    url = ("https://api.coingecko.com/api/v3/simple/price?ids=" + ids
           + "&vs_currencies=usd,jpy&include_last_updated_at=true")
    entries = {}
    try:
        data = http_json(url, timeout=30)
        for cg_id, symbol, name in CRYPTO:
            entry = base_entry(symbol, name, "CRYPTO", "USD", "spot",
                               "coingecko")
            entry["coingecko_id"] = cg_id
            v = data[cg_id]
            entry["close"] = round(float(v["usd"]), 2)
            entry["close_jpy"] = round(float(v["jpy"]))
            entry["source_updated_at"] = datetime.fromtimestamp(
                v["last_updated_at"], tz=timezone.utc).isoformat()
            entry["status"] = "ok"
            entries[symbol] = entry
    except Exception as exc:
        for cg_id, symbol, name in CRYPTO:
            entry = base_entry(symbol, name, "CRYPTO", "USD", "spot",
                               "coingecko")
            entry["coingecko_id"] = cg_id
            entry["error"] = f"{type(exc).__name__}: {exc}"
            entries[symbol] = entry
    return [entries[s] for _, s, _ in CRYPTO]


def main():
    now_utc = datetime.now(timezone.utc)
    now_jst = now_utc.astimezone(JST)
    symbols = []

    for code, name in JP_STOCKS:
        symbols.append(fetch_equity(code, name, "JP", code + ".T"))
        time.sleep(0.3)
    for ticker, name in US_STOCKS:
        symbols.append(fetch_equity(ticker, name, "US", ticker))
        time.sleep(0.3)
    for ticker, name in INDICES:
        symbols.append(fetch_equity(ticker, name, "INDEX", ticker))
        time.sleep(0.3)
    for ticker, name in FX:
        entry = fetch_equity(ticker, name, "FX", ticker)
        if entry["close"] is not None:
            entry["close"] = round(entry["close"], 3)
        if entry["prev_close"] is not None:
            entry["prev_close"] = round(entry["prev_close"], 3)
        symbols.append(entry)
    symbols.extend(fetch_crypto())

    ok = sum(1 for s in symbols if s["status"] == "ok")
    doc = {
        "schema_version": 1,
        "generated_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
        "generated_at_jst": now_jst.isoformat(),
        "run_date_jst": now_jst.strftime("%Y-%m-%d"),
        "sources": {
            "equities_indices_fx": "Yahoo Finance chart API (unofficial "
                                    "endpoint, end-of-day reference prices)",
            "crypto": "CoinGecko free API (spot price at fetch time)",
            "note": "Reference prices for personal use only. Equity "
                    "dates are the exchange session each close belongs "
                    "to; crypto entries are spot, not daily closes.",
        },
        "summary": {"total": len(symbols), "ok": ok,
                    "error": len(symbols) - ok},
        "symbols": symbols,
    }

    root = os.environ.get(
        "CAPITAL_DATA_DIR",
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = os.path.join(root, "data")
    snap_dir = os.path.join(data_dir, "snapshots")
    os.makedirs(snap_dir, exist_ok=True)
    text = json.dumps(doc, ensure_ascii=False, indent=2)
    with open(os.path.join(data_dir, "latest.json"), "w",
              encoding="utf-8") as f:
        f.write(text + "\n")
    with open(os.path.join(snap_dir, doc["run_date_jst"] + ".json"), "w",
              encoding="utf-8") as f:
        f.write(text + "\n")

    for s in symbols:
        if s["status"] == "ok":
            print(f"OK   {s['market']:6} {s['symbol']:8} "
                  f"{s['date'] or 'spot':10} close={s['close']} "
                  f"chg={s['change_pct']}")
        else:
            print(f"FAIL {s['market']:6} {s['symbol']:8} {s['error']}")
    print(f"summary: {ok}/{len(symbols)} ok")
    return 0 if ok > 0 else 2


if __name__ == "__main__":
    sys.exit(main())
