#!/usr/bin/env python3
"""Fetch end-of-day market data for the Capital Intelligence universe.

Universe (expanded 2026-12-09, 343 symbols):
  - JP stocks (232): all 225 Nikkei constituents (source: Nikkei
    official profile page
    https://indexes.nikkei.co.jp/nkave/index/component, fetched
    2026-12-09) plus the user's watchlist stocks that are not Nikkei
    constituents (8593, 3350, 3231, 1911, 3391, 4222, 4404). Watchlist
    names take precedence for duplicates.
  - US stocks (104): all 101 NASDAQ-100 constituents (source:
    Wikipedia "List of NASDAQ-100 companies", composition as of
    2026-10-22, fetched 2026-12-09) plus watchlist stocks not in the
    index (IONQ, RGTI, AEHR).
  - Indices (^N225, ^GSPC, ^IXIC), FX (JPY=X), crypto (BTC/ETH/SOL).

Sources (free, no API key):
  - Equities / indices / FX: Yahoo Finance chart API
    (https://query1.finance.yahoo.com/v8/finance/chart/<symbol>)
    Unofficial endpoint; values are end-of-day reference prices for
    personal use. 1 year of daily bars is fetched per symbol so that
    screening metrics can be computed. Daily bars whose close is still
    null (latest session not yet published) are skipped, so `date` is
    always the session the close belongs to.
  - Crypto: CoinGecko free API (simple/price) - spot price at fetch
    time, labelled price_type="spot" (crypto has no daily close here).

Stooq was tested during setup and was unreachable from the build
environment (connection timeout on every symbol), so it is not used.

Screening: each Yahoo-fetched symbol gets a "metrics" object
(52-week-high drawdown, position vs the 25/75-day moving averages,
5/20-day returns). A top-level "screening" section lists rule-based
candidates; see SCREEN_RULE below for the exact rule. All JSON fields
that existed before 2026-12-09 are unchanged (additions only).

Rate limiting: 0.35s between requests; HTTP 429 and other transient
errors are retried with backoff (2s, 5s, 10s).

Output:
  data/latest.json               - most recent run
  data/snapshots/<YYYY-MM-DD>.json - per-run snapshot (JST run date)

Every symbol carries its own status ("ok" / "error"); failures are
recorded in the JSON, never silently dropped.

Publish gate (added 2026-12-10 after a Yahoo 429 storm overwrote the
published data with ok=3/343): the run only replaces latest.json and
the daily snapshot when at least MIN_OK_RATIO of symbols succeeded
and the universe has not shrunk below MIN_OK_RATIO of the previously
published total. Otherwise the degraded document is written to
data/staging-latest.json for diagnosis, the previously published
data is left untouched, and the exit code is 3. Exit code 0 means
the new data was published.

GitHub Actions standby/takeover (added 2026-12-15): the Actions run
(16:30 JST) is a backup for the local 17:36 main run, and its
workflow health-check step fails the job (sending a failure mail)
whenever the published latest.json contains any error symbol. To
keep that mail meaningful instead of noisy, an Actions run behaves
as follows. Standby (the main run published the previous weekday
with zero errors): publish only a 100%-ok document; anything less
is staged to data/staging-latest.json and the run exits 0, leaving
the healthy published data (and the health check) untouched.
Takeover (no previous-weekday publish, or the published document
has errors): the normal 90% gate and exit code 3 apply, so a real
main-run outage still surfaces. Either way the run summary is
written to data/actions-last-run.json for diagnosis, since Actions
logs are not readable with the available credentials. Failed
symbols also get one slower second-pass retry before the gate.
"""
import json
import math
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
REQUEST_INTERVAL = 0.35  # seconds between Yahoo requests
MIN_OK_RATIO = 0.9  # publish gate: fraction of symbols that must be ok
BACKOFF = [2, 5, 10]     # retry waits for 429 / transient errors

# (code, Japanese/English name) - user holdings & watchlist + EPS-model stocks.
# These are fetched first and their names win over the index lists below.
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

# Nikkei 225 constituents (Nikkei official profile, fetched 2026-12-09).
NIKKEI225 = [
    # 電気機器
    ("285A", "キオクシアホールディングス"), ("4062", "イビデン"),
    ("6479", "ミネベアミツミ"), ("6501", "日立製作所"), ("6503", "三菱電機"),
    ("6504", "富士電機"), ("6506", "安川電機"), ("6525", "KOKUSAI ELECTRIC"),
    ("6526", "ソシオネクスト"), ("6645", "オムロン"), ("6701", "日本電気"),
    ("6702", "富士通"), ("6723", "ルネサスエレクトロニクス"),
    ("6724", "セイコーエプソン"), ("6752", "パナソニック ホールディングス"),
    ("6753", "シャープ"), ("6758", "ソニーグループ"), ("6762", "TDK"),
    ("6770", "アルプスアルパイン"), ("6841", "横河電機"),
    ("6857", "アドバンテスト"), ("6861", "キーエンス"), ("6902", "デンソー"),
    ("6920", "レーザーテック"), ("6954", "ファナック"), ("6963", "ローム"),
    ("6971", "京セラ"), ("6976", "太陽誘電"), ("6981", "村田製作所"),
    ("7735", "SCREENホールディングス"), ("7751", "キヤノン"),
    ("7752", "リコー"), ("8035", "東京エレクトロン"),
    # 自動車
    ("7201", "日産自動車"), ("7202", "いすゞ自動車"), ("7203", "トヨタ自動車"),
    ("7211", "三菱自動車工業"), ("7261", "マツダ"), ("7267", "本田技研工業"),
    ("7269", "スズキ"), ("7270", "SUBARU"), ("7272", "ヤマハ発動機"),
    # 精密機器
    ("4543", "テルモ"), ("6146", "ディスコ"), ("7731", "ニコン"),
    ("7733", "オリンパス"), ("7741", "HOYA"),
    # 情報通信
    ("2432", "ディー・エヌ・エー"), ("3659", "ネクソン"), ("3697", "SHIFT"),
    ("4307", "野村総合研究所"), ("4385", "メルカリ"), ("4689", "LINEヤフー"),
    ("4704", "トレンドマイクロ"), ("7974", "任天堂"), ("9432", "NTT"),
    ("9433", "KDDI"), ("9434", "ソフトバンク"), ("9602", "東宝"),
    ("9697", "カプコン"), ("9766", "コナミグループ"),
    ("9984", "ソフトバンクグループ"),
    # 銀行
    ("5831", "しずおかフィナンシャルグループ"),
    ("7186", "横浜フィナンシャルグループ"), ("8304", "あおぞら銀行"),
    ("8306", "三菱UFJフィナンシャル・グループ"),
    ("8308", "りそなホールディングス"), ("8309", "三井住友トラストグループ"),
    ("8316", "三井住友フィナンシャルグループ"), ("8331", "千葉銀行"),
    ("8354", "ふくおかフィナンシャルグループ"),
    ("8411", "みずほフィナンシャルグループ"),
    # その他金融
    ("8253", "クレディセゾン"), ("8591", "オリックス"),
    ("8697", "日本取引所グループ"),
    # 証券
    ("8601", "大和証券グループ本社"), ("8604", "野村ホールディングス"),
    # 保険
    ("8630", "SOMPOホールディングス"),
    ("8725", "MS&ADインシュアランスグループホールディングス"),
    ("8750", "第一ライフグループ"), ("8766", "東京海上ホールディングス"),
    ("8795", "T&Dホールディングス"),
    # 水産
    ("1332", "ニッスイ"),
    # 食品
    ("2002", "日清製粉グループ本社"), ("2269", "明治ホールディングス"),
    ("2282", "日本ハム"), ("2501", "サッポロビール"),
    ("2502", "アサヒグループホールディングス"),
    ("2503", "キリンホールディングス"), ("2801", "キッコーマン"),
    ("2802", "味の素"), ("2871", "ニチレイ"), ("2914", "日本たばこ産業"),
    # 医薬品
    ("4151", "協和キリン"), ("4502", "武田薬品工業"), ("4503", "アステラス製薬"),
    ("4506", "住友ファーマ"), ("4507", "塩野義製薬"), ("4519", "中外製薬"),
    ("4523", "エーザイ"), ("4568", "第一三共"), ("4578", "大塚ホールディングス"),
    # 小売業
    ("3086", "J.フロント リテイリング"), ("3092", "ZOZO"),
    ("3099", "三越伊勢丹ホールディングス"),
    ("3382", "セブン＆アイ・ホールディングス"), ("7453", "良品計画"),
    ("7532", "パン・パシフィック・インターナショナルホールディングス"),
    ("8233", "高島屋"), ("8252", "丸井グループ"), ("8267", "イオン"),
    ("9843", "ニトリホールディングス"), ("9983", "ファーストリテイリング"),
    # サービス
    ("2413", "エムスリー"), ("4324", "電通グループ"),
    ("4661", "オリエンタルランド"), ("4751", "サイバーエージェント"),
    ("4755", "楽天グループ"), ("6098", "リクルートホールディングス"),
    ("6178", "日本郵政"), ("6532", "ベイカレント"), ("9735", "セコム"),
    # 鉱業
    ("1605", "INPEX"),
    # 繊維
    ("3401", "帝人"), ("3402", "東レ"),
    # パルプ・紙
    ("3861", "王子ホールディングス"),
    # 化学
    ("3405", "クラレ"), ("3407", "旭化成"),
    ("4004", "レゾナック・ホールディングス"), ("4005", "住友化学"),
    ("4021", "日産化学"), ("4042", "東ソー"), ("4043", "トクヤマ"),
    ("4061", "デンカ"), ("4063", "信越化学工業"), ("4183", "三井化学"),
    ("4188", "三菱ケミカルグループ"), ("4208", "UBE"), ("4452", "花王"),
    ("4901", "富士フイルムホールディングス"), ("4911", "資生堂"),
    ("6988", "日東電工"),
    # 石油
    ("5019", "出光興産"), ("5020", "ENEOSホールディングス"),
    # ゴム
    ("5101", "横浜ゴム"), ("5108", "ブリヂストン"),
    # 窯業
    ("5201", "AGC"), ("5214", "日本電気硝子"), ("5233", "太平洋セメント"),
    ("5301", "東海カーボン"), ("5332", "TOTO"), ("5333", "NGK"),
    # 鉄鋼
    ("5401", "日本製鉄"), ("5406", "神戸製鋼所"),
    ("5411", "JFEホールディングス"),
    # 非鉄・金属
    ("3436", "SUMCO"), ("5016", "JX金属"), ("5706", "三井金属"),
    ("5711", "三菱マテリアル"), ("5713", "住友金属鉱山"),
    ("5714", "DOWAホールディングス"), ("5801", "古河電気工業"),
    ("5802", "住友電気工業"), ("5803", "フジクラ"),
    # 商社
    ("2768", "双日"), ("8001", "伊藤忠商事"), ("8002", "丸紅"),
    ("8015", "豊田通商"), ("8031", "三井物産"), ("8053", "住友商事"),
    ("8058", "三菱商事"),
    # 建設
    ("1721", "コムシスホールディングス"), ("1801", "大成建設"),
    ("1802", "大林組"), ("1803", "清水建設"), ("1808", "長谷工コーポレーション"),
    ("1812", "鹿島建設"), ("1925", "大和ハウス工業"), ("1928", "積水ハウス"),
    ("1963", "日揮ホールディングス"),
    # 機械
    ("5631", "日本製鋼所"), ("6103", "オークマ"), ("6113", "アマダ"),
    ("6273", "SMC"), ("6301", "小松製作所"), ("6302", "住友重機械工業"),
    ("6305", "日立建機"), ("6326", "クボタ"), ("6361", "荏原製作所"),
    ("6367", "ダイキン工業"), ("6471", "日本精工"), ("6472", "NTN"),
    ("6473", "ジェイテクト"), ("7011", "三菱重工業"), ("7013", "IHI"),
    # 造船
    ("7012", "川崎重工業"),
    # その他製造
    ("7832", "バンダイナムコホールディングス"),
    ("7911", "TOPPANホールディングス"), ("7912", "大日本印刷"),
    ("7951", "ヤマハ"),
    # 不動産
    ("3289", "東急不動産ホールディングス"), ("8801", "三井不動産"),
    ("8802", "三菱地所"), ("8804", "東京建物"), ("8830", "住友不動産"),
    # 鉄道・バス
    ("9001", "東武鉄道"), ("9005", "東急"), ("9007", "小田急電鉄"),
    ("9008", "京王電鉄"), ("9009", "京成電鉄"), ("9020", "東日本旅客鉄道"),
    ("9021", "西日本旅客鉄道"), ("9022", "東海旅客鉄道"),
    # 陸運
    ("9064", "ヤマトホールディングス"),
    ("9147", "NIPPON EXPRESSホールディングス"),
    # 海運
    ("9101", "日本郵船"), ("9104", "商船三井"), ("9107", "川崎汽船"),
    # 空運
    ("9201", "日本航空"), ("9202", "ANAホールディングス"),
    # 電力
    ("9501", "東京電力ホールディングス"), ("9502", "中部電力"),
    ("9503", "関西電力"),
    # ガス
    ("9531", "東京瓦斯"), ("9532", "大阪瓦斯"),
]

# NASDAQ-100 constituents (Wikipedia, composition as of 2026-10-22,
# fetched 2026-12-09). 101 securities / 100 companies.
NASDAQ100 = [
    ("ADBE", "Adobe"), ("AMD", "Advanced Micro Devices"), ("ABNB", "Airbnb"),
    ("ALNY", "Alnylam Pharmaceuticals"), ("GOOGL", "Alphabet (Class A)"),
    ("GOOG", "Alphabet (Class C)"), ("AMZN", "Amazon"),
    ("AEP", "American Electric Power"), ("AMGN", "Amgen"),
    ("ADI", "Analog Devices"), ("AAPL", "Apple"),
    ("AMAT", "Applied Materials"), ("APP", "AppLovin"),
    ("ARM", "Arm Holdings"), ("ASML", "ASML Holding"),
    ("ALAB", "Astera Labs"), ("ADSK", "Autodesk"),
    ("ADP", "Automatic Data Processing"), ("AXON", "Axon Enterprise"),
    ("BKR", "Baker Hughes"), ("BKNG", "Booking Holdings"),
    ("AVGO", "Broadcom"), ("CDNS", "Cadence Design Systems"),
    ("CTAS", "Cintas"), ("CSCO", "Cisco"),
    ("CCEP", "Coca-Cola Europacific Partners"), ("CMCSA", "Comcast"),
    ("CEG", "Constellation Energy"), ("CPRT", "Copart"),
    ("CRWV", "CoreWeave"), ("COST", "Costco"), ("CRWD", "CrowdStrike"),
    ("CSX", "CSX Corporation"), ("DDOG", "Datadog"), ("DXCM", "DexCom"),
    ("FANG", "Diamondback Energy"), ("DASH", "DoorDash"), ("EXC", "Exelon"),
    ("FAST", "Fastenal"), ("FER", "Ferrovial"), ("FTNT", "Fortinet"),
    ("GEHC", "GE HealthCare"), ("GILD", "Gilead Sciences"),
    ("HONA", "Honeywell Aerospace"), ("HON", "Honeywell Technologies"),
    ("IDXX", "Idexx Laboratories"), ("INTC", "Intel"), ("INTU", "Intuit"),
    ("ISRG", "Intuitive Surgical"), ("KDP", "Keurig Dr Pepper"),
    ("KLAC", "KLA Corporation"), ("LRCX", "Lam Research"), ("LIN", "Linde"),
    ("LITE", "Lumentum"), ("MAR", "Marriott International"),
    ("MRVL", "Marvell Technology"), ("MELI", "MercadoLibre"),
    ("META", "Meta Platforms"), ("MCHP", "Microchip Technology"),
    ("MU", "Micron Technology"), ("MSFT", "Microsoft"),
    ("MSTR", "MicroStrategy"), ("MRNA", "Moderna"),
    ("MDLZ", "Mondelez International"),
    ("MPWR", "Monolithic Power Systems"), ("MNST", "Monster Beverage"),
    ("NBIS", "Nebius Group"), ("NFLX", "Netflix"), ("NVDA", "NVIDIA"),
    ("NXPI", "NXP Semiconductors"), ("ORLY", "O'Reilly Automotive"),
    ("ODFL", "Old Dominion Freight Line"), ("PCAR", "Paccar"),
    ("PLTR", "Palantir"), ("PANW", "Palo Alto Networks"),
    ("PAYX", "Paychex"), ("PYPL", "PayPal"), ("PDD", "PDD Holdings"),
    ("PEP", "PepsiCo"), ("QCOM", "Qualcomm"),
    ("REGN", "Regeneron Pharmaceuticals"), ("RKLB", "Rocket Lab"),
    ("ROP", "Roper Technologies"), ("ROST", "Ross Stores"),
    ("SNDK", "Sandisk"), ("STX", "Seagate Technology"), ("SHOP", "Shopify"),
    ("SPCX", "SpaceX"), ("SBUX", "Starbucks"), ("SNPS", "Synopsys"),
    ("TMUS", "T-Mobile US"), ("TTWO", "Take-Two Interactive"),
    ("TER", "Teradyne"), ("TSLA", "Tesla"), ("TXN", "Texas Instruments"),
    ("TRI", "Thomson Reuters"), ("VRTX", "Vertex Pharmaceuticals"),
    ("WMT", "Walmart"), ("WDC", "Western Digital"), ("WDAY", "Workday"),
    ("XEL", "Xcel Energy"),
]

# Screening rule (kept in sync with the expansion report):
#   Universe: individual stocks (market JP or US) with status "ok" and
#   complete metrics.
#   A stock is a candidate when ALL of the following hold:
#     1. Drawdown from the 52-week high is between -35% and -10%
#        (in an adjustment zone; shallower than -10% is not adjusted
#        enough, deeper than -35% is treated as an ongoing downtrend).
#     2. Close is at or above the 25-day moving average (the short-term
#        line has been reclaimed - a sign the decline is bottoming).
#     3. The 5-session return is positive (a rebound has started).
#   Candidates are sorted by drawdown (deepest adjustment first),
#   ties broken by the 5-day return, and capped at 20.
SCREEN_RULE = (
    "対象: market が JP または US の個別株で status=ok かつ metrics が"
    "揃っているもの。条件（すべて満たす）: "
    "1) 52週高値からの下落率が -35% 〜 -10% の範囲（調整圏。"
    "-10%未満は調整不足、-35%超は下落トレンド継続として除外） "
    "2) 終値が25日移動平均以上（短期線を回復し下げ止まりの兆しがある） "
    "3) 直近5営業日の騰落率がプラス（反発が始まっている）。 "
    "並び順: 下落率の大きい順（調整が深い順）、同率の場合は5日騰落率の"
    "大きい順。最大20件"
)
SCREEN_MAX = 20


def http_json(url, timeout=30):
    """GET JSON with backoff retries on 429 / transient errors."""
    last_exc = None
    for wait in [0] + BACKOFF:
        if wait:
            time.sleep(wait)
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code not in (429, 500, 502, 503, 504):
                raise
        except Exception as exc:  # transient network errors: retry too
            last_exc = exc
    raise last_exc


def fetch_yahoo_history(yahoo_symbol):
    """Return (bars, currency); bars = [(date, close, high), ...].

    Bars with a null close are skipped (session not yet published).
    Duplicate dates keep the last occurrence.
    """
    url = ("https://query1.finance.yahoo.com/v8/finance/chart/"
           + urllib.parse.quote(yahoo_symbol, safe="")
           + "?range=1y&interval=1d")
    data = http_json(url)
    result = data["chart"]["result"][0]
    meta = result["meta"]
    offset = meta.get("gmtoffset", 0)
    tz = timezone(timedelta(seconds=offset))
    quote = result["indicators"]["quote"][0]
    closes = quote.get("close") or []
    highs = quote.get("high") or [None] * len(closes)
    by_date = {}
    for ts, close, high in zip(result["timestamp"], closes, highs):
        if close is None:
            continue
        day = datetime.fromtimestamp(ts, tz=tz).strftime("%Y-%m-%d")
        by_date[day] = (day, float(close),
                        float(high) if high is not None else None)
    bars = [by_date[d] for d in sorted(by_date)]
    if not bars:
        raise ValueError("no completed daily bars returned")
    return bars, meta.get("currency")


def compute_metrics(bars, digits):
    """Screening metrics from daily bars (oldest -> newest)."""
    closes = [b[1] for b in bars]
    highs = [b[2] for b in bars if b[2] is not None]
    close = closes[-1]
    high_52w = max(highs) if highs else max(closes)

    def pct(now, base):
        return round((now / base - 1) * 100, 2) if base else None

    ma25 = (sum(closes[-25:]) / 25) if len(closes) >= 25 else None
    ma75 = (sum(closes[-75:]) / 75) if len(closes) >= 75 else None
    return {
        "bars": len(bars),
        "high_52w": round(high_52w, digits),
        "drawdown_from_52w_high_pct": pct(close, high_52w),
        "ma25": round(ma25, digits) if ma25 is not None else None,
        "ma75": round(ma75, digits) if ma75 is not None else None,
        "vs_ma25_pct": pct(close, ma25) if ma25 else None,
        "vs_ma75_pct": pct(close, ma75) if ma75 else None,
        "ret_5d_pct": pct(close, closes[-6]) if len(closes) >= 6 else None,
        "ret_20d_pct": pct(close, closes[-21]) if len(closes) >= 21 else None,
    }


def base_entry(symbol, name, market, currency, price_type, source):
    return {
        "symbol": symbol, "name": name, "market": market,
        "currency": currency, "price_type": price_type,
        "date": None, "close": None, "prev_close": None,
        "change_pct": None, "source": source,
        "status": "error", "error": None,
        "metrics": None,
    }


def fetch_equity(symbol, name, market, yahoo_symbol, digits=2):
    entry = base_entry(symbol, name, market, None, "daily_close",
                       "yahoo_chart")
    entry["yahoo_symbol"] = yahoo_symbol
    try:
        bars, currency = fetch_yahoo_history(yahoo_symbol)
        date_str, close, _ = bars[-1]
        prev_close = bars[-2][1] if len(bars) > 1 else None
        entry.update(
            date=date_str, close=round(close, digits),
            prev_close=round(prev_close, digits) if prev_close else None,
            currency=currency, status="ok")
        if prev_close:
            entry["change_pct"] = round(
                (close - prev_close) / prev_close * 100, 2)
        entry["metrics"] = compute_metrics(bars, digits)
    except Exception as exc:  # recorded, not hidden
        entry["error"] = f"{type(exc).__name__}: {exc}"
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


def build_plan():
    """Ordered fetch plan; watchlist entries come first and win names."""
    plan = []
    seen = set()

    def add(symbol, name, market, yahoo_symbol, digits=2):
        key = (market, symbol)
        if key in seen:
            return
        seen.add(key)
        plan.append((symbol, name, market, yahoo_symbol, digits))

    for code, name in JP_STOCKS:
        add(code, name, "JP", code + ".T")
    for code, name in NIKKEI225:
        add(code, name, "JP", code + ".T")
    for ticker, name in US_STOCKS:
        add(ticker, name, "US", ticker)
    for ticker, name in NASDAQ100:
        add(ticker, name, "US", ticker)
    for ticker, name in INDICES:
        add(ticker, name, "INDEX", ticker)
    for ticker, name in FX:
        add(ticker, name, "FX", ticker, digits=3)
    return plan


def screen(symbols):
    """Apply SCREEN_RULE and return the candidate list (max 20)."""
    cands = []
    for s in symbols:
        if s["market"] not in ("JP", "US") or s["status"] != "ok":
            continue
        m = s.get("metrics") or {}
        dd = m.get("drawdown_from_52w_high_pct")
        vs25 = m.get("vs_ma25_pct")
        ret5 = m.get("ret_5d_pct")
        if dd is None or vs25 is None or ret5 is None:
            continue
        if not (-35.0 <= dd <= -10.0):
            continue
        if vs25 < 0:      # close below the 25-day average
            continue
        if ret5 <= 0:     # no rebound yet
            continue
        cands.append({
            "symbol": s["symbol"], "name": s["name"],
            "market": s["market"], "date": s["date"],
            "close": s["close"], "currency": s["currency"],
            "change_pct": s["change_pct"],
            "drawdown_from_52w_high_pct": dd,
            "high_52w": m.get("high_52w"),
            "ma25": m.get("ma25"),
            "ma75": m.get("ma75"),
            "vs_ma25_pct": vs25,
            "vs_ma75_pct": m.get("vs_ma75_pct"),
            "ret_5d_pct": ret5,
            "ret_20d_pct": m.get("ret_20d_pct"),
        })
    cands.sort(key=lambda c: (c["drawdown_from_52w_high_pct"],
                              -(c["ret_5d_pct"] or 0)))
    return cands[:SCREEN_MAX]


def repeated_failures(symbols, snap_dir, run_date):
    """Symbols failing now and in the two previous published snapshots.

    Three consecutive failures point at a symbol change or delisting
    rather than a transient rate limit, so they are surfaced loudly
    instead of holding the whole publish (Claude decision 2026-12-10).
    Snapshots exist only for published runs, so this counts published
    runs, not calendar business days.
    """
    failed_now = [s["symbol"] for s in symbols
                  if s["status"] != "ok"]
    if not failed_now:
        return []
    try:
        names = sorted(n for n in os.listdir(snap_dir)
                       if n.endswith(".json") and n[:-5] < run_date)
    except OSError:
        return []
    prev_sets = []
    for name in names[-2:]:
        try:
            with open(os.path.join(snap_dir, name),
                      encoding="utf-8") as f:
                prev = json.load(f)
            prev_sets.append({s["symbol"] for s in prev["symbols"]
                              if s["status"] != "ok"})
        except Exception:
            return []
    if len(prev_sets) < 2:
        return []
    return [sym for sym in failed_now
            if all(sym in ps for ps in prev_sets)]


def previous_weekday(day):
    """Most recent Mon-Fri date strictly before `day` (a date)."""
    d = day - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def actions_mode(prev_doc, today_jst):
    """'standby' if the main run looks alive, else 'takeover'.

    Standby requires the published document to be from the previous
    weekday (or later) with zero error symbols. Anything else means
    the main run may be down, so the backup must be allowed to
    publish partial data and to fail loudly.
    """
    if not prev_doc:
        return "takeover"
    summary = prev_doc.get("summary") or {}
    if summary.get("error"):
        return "takeover"
    run_date = prev_doc.get("run_date_jst") or ""
    if run_date >= previous_weekday(today_jst).isoformat():
        return "standby"
    return "takeover"


def publish_reasons(ok, total, prev_total, floor):
    reasons = []
    if ok < floor:
        reasons.append(f"ok {ok}/{total} below publish floor ({floor})")
    if prev_total and total < math.ceil(prev_total * MIN_OK_RATIO):
        reasons.append(f"universe shrank {prev_total} -> {total}")
    return reasons


def main():
    started = time.time()
    now_utc = datetime.now(timezone.utc)
    now_jst = now_utc.astimezone(JST)
    plan = build_plan()
    symbols = []

    for i, (symbol, name, market, yahoo_symbol, digits) in enumerate(
            plan, 1):
        symbols.append(fetch_equity(symbol, name, market, yahoo_symbol,
                                     digits))
        if i % 50 == 0:
            ok_so_far = sum(1 for s in symbols if s["status"] == "ok")
            print(f"... {i}/{len(plan)} fetched ({ok_so_far} ok)",
                  flush=True)
        time.sleep(REQUEST_INTERVAL)
    symbols.extend(fetch_crypto())

    # Second pass: retry failed symbols once, slower. Skipped when
    # failures are massive (a rate-limit storm), where retrying
    # everything only prolongs the run; the publish gate handles it.
    failed = [s for s in symbols if s["status"] != "ok"]
    if failed and len(failed) <= 60:
        print(f"second pass: retrying {len(failed)} failed symbols",
              flush=True)
        time.sleep(20)
        plan_by_key = {(m, sym): (sym, name, m, ys, dg)
                       for sym, name, m, ys, dg in plan}
        for i, entry in enumerate(symbols):
            if entry["status"] == "ok":
                continue
            if entry["market"] == "CRYPTO":
                continue
            retry = fetch_equity(*plan_by_key[(entry["market"],
                                               entry["symbol"])])
            if retry["status"] == "ok":
                symbols[i] = retry
            time.sleep(1.0)
        if any(s["market"] == "CRYPTO" and s["status"] != "ok"
               for s in symbols):
            fresh = {e["symbol"]: e for e in fetch_crypto()}
            symbols = [fresh[s["symbol"]]
                       if s["market"] == "CRYPTO"
                       and fresh[s["symbol"]]["status"] == "ok"
                       else s for s in symbols]

    candidates = screen(symbols)
    ok = sum(1 for s in symbols if s["status"] == "ok")
    counts = {}
    for s in symbols:
        counts[s["market"]] = counts.get(s["market"], 0) + 1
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
        "universe": {
            "jp_stocks": counts.get("JP", 0),
            "us_stocks": counts.get("US", 0),
            "indices": counts.get("INDEX", 0),
            "fx": counts.get("FX", 0),
            "crypto": counts.get("CRYPTO", 0),
            "note": "JP = Nikkei 225 constituents (Nikkei official "
                    "profile, 2026-12-09) + watchlist extras. "
                    "US = NASDAQ-100 constituents (Wikipedia, "
                    "2026-10-22 composition) + watchlist extras.",
        },
        "summary": {"total": len(symbols), "ok": ok,
                    "error": len(symbols) - ok},
        "symbols": symbols,
        "screening": {
            "rule": SCREEN_RULE,
            "candidate_count": len(candidates),
            "candidates": candidates,
        },
    }

    root = os.environ.get(
        "CAPITAL_DATA_DIR",
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = os.path.join(root, "data")
    snap_dir = os.path.join(data_dir, "snapshots")
    os.makedirs(snap_dir, exist_ok=True)
    text = json.dumps(doc, ensure_ascii=False, indent=2)

    for s in symbols:
        if s["status"] != "ok":
            print(f"FAIL {s['market']:6} {s['symbol']:8} {s['error']}")
    print(f"summary: {ok}/{len(symbols)} ok, "
          f"screening candidates: {len(candidates)}, "
          f"elapsed: {time.time() - started:.0f}s")
    for sym in repeated_failures(symbols, snap_dir,
                                 doc["run_date_jst"]):
        print(f"REPEATED FAILURE (3+ published runs): {sym}")

    prev_doc = None
    try:
        with open(os.path.join(data_dir, "latest.json"),
                  encoding="utf-8") as f:
            prev_doc = json.load(f)
    except Exception:
        prev_doc = None
    prev_total = (prev_doc or {}).get("summary", {}).get("total")
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    mode = actions_mode(prev_doc, now_jst.date()) if in_actions else None
    # Standby backup publishes only a perfect document; every other
    # path keeps the 90% gate.
    floor = (len(symbols) if mode == "standby"
             else math.ceil(len(symbols) * MIN_OK_RATIO))
    reasons = publish_reasons(ok, len(symbols), prev_total, floor)

    def write_actions_log(published):
        if not in_actions:
            return
        log = {
            "generated_at_jst": doc["generated_at_jst"],
            "mode": mode,
            "published": published,
            "summary": doc["summary"],
            "failed_symbols": [
                {"market": s["market"], "symbol": s["symbol"],
                 "error": s.get("error")}
                for s in symbols if s["status"] != "ok"],
            "gate_reasons": reasons,
        }
        with open(os.path.join(data_dir, "actions-last-run.json"),
                  "w", encoding="utf-8") as f:
            f.write(json.dumps(log, ensure_ascii=False, indent=2)
                    + "\n")

    if reasons:
        staging_path = os.path.join(data_dir, "staging-latest.json")
        with open(staging_path, "w", encoding="utf-8") as f:
            f.write(text + "\n")
        err_counts = {}
        for s in symbols:
            if s["status"] != "ok":
                err_counts[s["error"]] = err_counts.get(
                    s["error"], 0) + 1
        top = ""
        if err_counts:
            top_err, top_n = max(err_counts.items(),
                                 key=lambda kv: kv[1])
            top = f" top_error={top_err!r} x{top_n}"
        print(f"GATE HELD: {'; '.join(reasons)}; "
              f"errors={len(symbols) - ok}{top}; latest.json and "
              f"snapshot left untouched, degraded run staged to "
              f"{staging_path}")
        write_actions_log(published=False)
        if mode == "standby":
            print("standby backup: main run is healthy, exiting 0 "
                  "without publishing")
            return 0
        return 3

    with open(os.path.join(data_dir, "latest.json"), "w",
              encoding="utf-8") as f:
        f.write(text + "\n")
    with open(os.path.join(snap_dir, doc["run_date_jst"] + ".json"), "w",
              encoding="utf-8") as f:
        f.write(text + "\n")
    write_actions_log(published=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
