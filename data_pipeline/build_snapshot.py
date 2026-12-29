"""盧媽看股（Kangu Pocket）每日盤後公開資料快照產生器

資料來源 100% 採用臺灣證券交易所（TWSE）與櫃買中心（TPEx）官方免費 OpenAPI 盤後資料，
依《政府資料開放授權條款－第 1 版》合法使用，絕不包含任何即時行情或券商 SDK。
"""

from __future__ import annotations

import json
import math
import re
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
SEED_OUT_PATH = ROOT_DIR / "public" / "seed" / "latest.json"
PRIVACY_SRC_PATH = ROOT_DIR / "public" / "privacy.html"
CDN_OUT_DIR = ROOT_DIR / "dist_cdn"
CACHE_PATH = ROOT_DIR / "data_pipeline" / "cache_history.json"

TW_TZ = timezone(timedelta(hours=8))

# 規格書 1.2 核准之官方免費 OpenAPI 端點
URL_TWSE_STOCK_DAY_ALL = "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"
URL_TPEX_DAILY_QUOTES = (
    "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes"
)
URL_TWSE_FMTQIK = "https://openapi.twse.com.tw/v1/exchangeReport/FMTQIK"
URL_TWSE_BFI82U = "https://www.twse.com.tw/rwd/zh/fund/BFI82U?response=json"
URL_TWSE_MI_MARGN = (
    "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?response=json&selectType=MS"
)

MAX_HISTORY_DAYS = 65
TOP_SCREENED_LIMIT = 60


def parse_number(value: Any, default: float = 0.0) -> float:
    """安全解析含逗號、正負號或空白字元之數值字串。"""
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else default
    text = str(value).strip().replace(",", "").replace("+", "")
    if text in {"", "--", "---", "N/A", "X"}:
        return default
    try:
        num = float(text)
        return num if math.isfinite(num) else default
    except ValueError:
        return default


def roc_to_iso_date(raw: Any) -> str | None:
    """將民國日期（如 115/12/28、1151228）或西元日期轉成 YYYY-MM-DD。"""
    text = str(raw or "").strip()
    if not text:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return text
    if re.fullmatch(r"\d{8}", text):
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    m = re.fullmatch(r"(\d{2,3})[./-](\d{1,2})[./-](\d{1,2})", text)
    if m:
        year = int(m.group(1)) + 1911
        return f"{year:04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    m2 = re.fullmatch(r"(\d{3})(\d{2})(\d{2})", text)
    if m2:
        year = int(m2.group(1)) + 1911
        return f"{year:04d}-{m2.group(2)}-{m2.group(3)}"
    return None


def is_valid_stock_or_etf(symbol: str) -> bool:
    """過濾權證與雜訊，僅保留 4 碼上市櫃個股與 00 開頭 ETF。"""
    sym = symbol.strip()
    if re.fullmatch(r"\d{4}", sym):
        return True
    if sym.startswith("00") and re.fullmatch(r"00\d{2,4}[A-Z]?", sym):
        return True
    return False


def clamp(val: float, low: float = 0.0, high: float = 100.0) -> float:
    return max(low, min(high, val))


def zone_from_score(score: float) -> tuple[str, str]:
    if score < 20:
        return ("COLD", "市場偏冷")
    if score < 40:
        return ("COOL", "氣溫微涼")
    if score < 60:
        return ("NEUTRAL", "氣候舒適")
    if score < 80:
        return ("WARM", "熱度升溫")
    return ("HOT", "情緒偏熱")


def calc_sma(values: list[float], period: int) -> float:
    sub = values[-period:] if len(values) >= period else values
    return round(sum(sub) / len(sub), 2) if sub else 0.0


def calc_rsi14(closes: list[float]) -> float:
    if len(closes) < 2:
        return 50.0
    period = min(14, len(closes) - 1)
    gains = []
    losses = []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_g = sum(gains[-period:]) / period
    avg_l = sum(losses[-period:]) / period
    if avg_l == 0:
        return 100.0 if avg_g > 0 else 50.0
    rs = avg_g / avg_l
    return round(100.0 - 100.0 / (1.0 + rs), 1)


def calc_bb_width(closes: list[float], period: int = 20) -> float:
    if len(closes) < 2:
        return 0.0
    sub = closes[-period:] if len(closes) >= period else closes
    mean = sum(sub) / len(sub)
    if mean <= 0:
        return 0.0
    var = sum((x - mean) ** 2 for x in sub) / len(sub)
    return round((4.0 * math.sqrt(var)) / mean, 4)


def fetch_json(client: httpx.Client, url: str, retries: int = 3) -> Any | None:
    """抓取官方 JSON 端點，含自動退避重試，避免 TPEx/TWSE 偶發逾時。"""
    for attempt in range(1, retries + 1):
        try:
            resp = client.get(url)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001
            print(f"[警告] 第 {attempt}/{retries} 次抓取失敗 {url}: {exc}")
            if attempt < retries:
                time.sleep(2.0 * attempt)
    return None


def parse_twse_stocks(raw: Any) -> tuple[str | None, list[dict[str, Any]]]:
    if not isinstance(raw, list) or not raw:
        return (None, [])
    trade_date: str | None = None
    items: list[dict[str, Any]] = []
    for row in raw:
        if not isinstance(row, dict):
            continue
        if trade_date is None:
            trade_date = roc_to_iso_date(row.get("Date"))
        symbol = str(row.get("Code", "")).strip()
        name = str(row.get("Name", "")).strip()
        if not is_valid_stock_or_etf(symbol):
            continue
        close = parse_number(row.get("ClosingPrice"))
        if close <= 0:
            continue
        open_p = parse_number(row.get("OpeningPrice"), close)
        high_p = parse_number(row.get("HighestPrice"), close)
        low_p = parse_number(row.get("LowestPrice"), close)
        chg = parse_number(row.get("Change"))
        prev_close = close - chg
        change_pct = round((chg / prev_close) * 100, 2) if prev_close > 0 else 0.0
        vol_shares = parse_number(row.get("TradeVolume"))
        vol_lots = int(round(vol_shares / 1000.0))
        trade_value_ntd = parse_number(row.get("TradeValue"))
        items.append(
            {
                "symbol": symbol,
                "name": name,
                "market": "TSE",
                "is_etf": symbol.startswith("00"),
                "open": round(open_p, 2),
                "high": round(high_p, 2),
                "low": round(low_p, 2),
                "close": round(close, 2),
                "change_pct": change_pct,
                "volume_lots": vol_lots,
                "trade_value_yi": round(trade_value_ntd / 1e8, 2),
            }
        )
    return (trade_date, items)


def parse_tpex_stocks(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list):
        return []
    items: list[dict[str, Any]] = []
    for row in raw:
        if not isinstance(row, dict):
            continue
        symbol = str(row.get("SecuritiesCompanyCode", "")).strip()
        name = str(row.get("CompanyName", "")).strip()
        if not is_valid_stock_or_etf(symbol):
            continue
        close = parse_number(row.get("Close"))
        if close <= 0:
            continue
        open_p = parse_number(row.get("Open"), close)
        high_p = parse_number(row.get("High"), close)
        low_p = parse_number(row.get("Low"), close)
        chg = parse_number(row.get("Change"))
        prev_close = close - chg
        change_pct = round((chg / prev_close) * 100, 2) if prev_close > 0 else 0.0
        vol_shares = parse_number(row.get("TradingShares"))
        vol_lots = int(round(vol_shares / 1000.0))
        trade_value_ntd = parse_number(row.get("TransactionAmount"))
        items.append(
            {
                "symbol": symbol,
                "name": name,
                "market": "OTC",
                "is_etf": symbol.startswith("00"),
                "open": round(open_p, 2),
                "high": round(high_p, 2),
                "low": round(low_p, 2),
                "close": round(close, 2),
                "change_pct": change_pct,
                "volume_lots": vol_lots,
                "trade_value_yi": round(trade_value_ntd / 1e8, 2),
            }
        )
    return items


def parse_taiex_summary(raw: Any) -> tuple[str | None, float, float, float]:
    """回傳 (日期, 加權收盤, 漲跌幅%, 成交金額億)。"""
    if not isinstance(raw, list) or not raw:
        return (None, 0.0, 0.0, 0.0)
    last = raw[-1]
    if not isinstance(last, dict):
        return (None, 0.0, 0.0, 0.0)
    td = roc_to_iso_date(last.get("Date"))
    close = parse_number(last.get("TAIEX"))
    chg = parse_number(last.get("Change"))
    prev = close - chg
    chg_pct = round((chg / prev) * 100, 2) if prev > 0 else 0.0
    val_yi = round(parse_number(last.get("TradeValue")) / 1e8, 1)
    return (td, round(close, 2), chg_pct, val_yi)


def parse_inst_net(raw: Any) -> tuple[float, float, float]:
    """解析三大法人買賣超金額（單位：億元），回傳 (外資, 投信, 自營商)。"""
    foreign_yi = 0.0
    trust_yi = 0.0
    dealer_yi = 0.0
    if not isinstance(raw, dict):
        return (0.0, 0.0, 0.0)
    for row in raw.get("data", []) or []:
        if not isinstance(row, list) or len(row) < 4:
            continue
        label = str(row[0])
        net_ntd = parse_number(row[3])
        net_yi = round(net_ntd / 1e8, 2)
        if "外資及陸資" in label and "外資自營" not in label:
            foreign_yi += net_yi
        elif "投信" in label:
            trust_yi += net_yi
        elif "自營商" in label:
            dealer_yi += net_yi
    return (round(foreign_yi, 2), round(trust_yi, 2), round(dealer_yi, 2))


def parse_margin_diff(raw: Any) -> tuple[float, str]:
    """解析融資金額變動（億元）。"""
    if not isinstance(raw, dict):
        return (0.0, "待更新")
    tables = raw.get("tables", []) or []
    for table in tables:
        if not isinstance(table, dict):
            continue
        for row in table.get("data", []) or []:
            if isinstance(row, list) and len(row) >= 6 and "融資金額" in str(row[0]):
                prev_k = parse_number(row[4])
                curr_k = parse_number(row[5])
                diff_yi = round((curr_k - prev_k) / 1e5, 2)
                sign = "+" if diff_yi > 0 else ""
                return (diff_yi, f"{sign}{diff_yi} 億")
    return (0.0, "待更新")


def load_cache() -> dict[str, Any]:
    if CACHE_PATH.exists():
        try:
            return json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            pass
    return {"bars": {}, "thermo_history": []}


def save_cache(cache: dict[str, Any]) -> None:
    CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    CACHE_PATH.write_text(
        json.dumps(cache, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )


def merge_bar(
    bars_map: dict[str, list[list[Any]]],
    symbol: str,
    bar: list[Any],
) -> list[list[Any]]:
    existing = bars_map.get(symbol, [])
    by_date = {str(b[0]): b for b in existing if isinstance(b, list) and len(b) == 6}
    by_date[str(bar[0])] = bar
    merged = [by_date[d] for d in sorted(by_date.keys())][-MAX_HISTORY_DAYS:]
    bars_map[symbol] = merged
    return merged


def copy_cdn_assets(snapshot_text: str) -> None:
    CDN_OUT_DIR.mkdir(parents=True, exist_ok=True)
    (CDN_OUT_DIR / "latest.json").write_text(snapshot_text, encoding="utf-8")
    if PRIVACY_SRC_PATH.exists():
        shutil.copy2(PRIVACY_SRC_PATH, CDN_OUT_DIR / "privacy.html")


def build_snapshot() -> int:
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; KanguPocketSnapshot/1.0)",
        "Accept": "application/json",
    }
    with httpx.Client(timeout=35.0, headers=headers, follow_redirects=True) as client:
        twse_raw = fetch_json(client, URL_TWSE_STOCK_DAY_ALL)
        tpex_raw = fetch_json(client, URL_TPEX_DAILY_QUOTES)
        fmtqik_raw = fetch_json(client, URL_TWSE_FMTQIK)
        bfi82u_raw = fetch_json(client, URL_TWSE_BFI82U)
        margin_raw = fetch_json(client, URL_TWSE_MI_MARGN)

    twse_date, twse_items = parse_twse_stocks(twse_raw)
    tpex_items = parse_tpex_stocks(tpex_raw)
    idx_date, taiex_close, taiex_chg_pct, total_val_yi = parse_taiex_summary(fmtqik_raw)

    all_items = twse_items + tpex_items
    if len(all_items) < 200:
        print("[提示] 外部公開 API 休市或資料不足，保留既有有效快照不覆蓋。")
        if SEED_OUT_PATH.exists():
            copy_cdn_assets(SEED_OUT_PATH.read_text(encoding="utf-8"))
        return 0

    trade_date = twse_date or idx_date or datetime.now(TW_TZ).date().isoformat()
    foreign_yi, trust_yi, dealer_yi = parse_inst_net(bfi82u_raw)
    margin_diff_yi, margin_display = parse_margin_diff(margin_raw)

    cache = load_cache()
    bars_map: dict[str, list[list[Any]]] = cache.setdefault("bars", {})

    up_count = 0
    down_count = 0
    above_ma20_cnt = 0
    above_ma60_cnt = 0
    ma_sample_cnt = 0
    daily_abs_changes: list[float] = []

    enriched: list[dict[str, Any]] = []
    for item in all_items:
        if item["change_pct"] > 0:
            up_count += 1
        elif item["change_pct"] < 0:
            down_count += 1
        daily_abs_changes.append(abs(item["change_pct"]))

        bar = [
            trade_date,
            item["open"],
            item["high"],
            item["low"],
            item["close"],
            item["volume_lots"],
        ]
        hist_bars = merge_bar(bars_map, item["symbol"], bar)
        closes = [float(b[4]) for b in hist_bars]
        ma20 = calc_sma(closes, 20)
        ma60 = calc_sma(closes, 60)
        if len(closes) >= 5:
            ma_sample_cnt += 1
            if item["close"] >= ma20:
                above_ma20_cnt += 1
            if item["close"] >= ma60:
                above_ma60_cnt += 1
        item["ma20"] = ma20
        item["rsi14"] = calc_rsi14(closes)
        item["bb_width"] = calc_bb_width(closes, 20)
        item["recent_bars"] = hist_bars
        enriched.append(item)

    total_up_down = max(1, up_count + down_count)
    adl_score = round(clamp((up_count / total_up_down) * 100), 1)
    if ma_sample_cnt > 0:
        above_ma20_pct = (above_ma20_cnt / ma_sample_cnt) * 100
        above_ma60_pct = (above_ma60_cnt / ma_sample_cnt) * 100
        ma20_score = round(above_ma20_pct, 1)
        ma60_score = round(above_ma60_pct, 1)
        ma20_display = f"{above_ma20_pct:.1f}%"
        ma60_display = f"{above_ma60_pct:.1f}%"
    else:
        ma20_score = 50.0
        ma60_score = 50.0
        ma20_display = "累積中"
        ma60_display = "累積中"
    foreign_score = round(clamp(50 + foreign_yi * 0.15), 1)
    trust_score = round(clamp(50 + trust_yi * 0.8), 1)
    dealer_score = round(clamp(50 + dealer_yi * 0.4), 1)
    turnover_score = round(clamp((total_val_yi / 6500.0) * 100), 1)
    margin_score = round(clamp(50 + margin_diff_yi * 0.6), 1)
    avg_abs_chg = sum(daily_abs_changes) / max(1, len(daily_abs_changes))
    vol_stability_score = round(clamp(100 - avg_abs_chg * 14), 1)
    index_momentum_score = round(clamp(50 + taiex_chg_pct * 12), 1)

    factors = [
        {
            "key": "adl_ratio",
            "label": "上市櫃漲跌家數比",
            "score": adl_score,
            "raw_display": f"漲 {up_count} / 跌 {down_count}",
        },
        {
            "key": "above_ma20",
            "label": "站上月線比例",
            "score": ma20_score,
            "raw_display": ma20_display,
        },
        {
            "key": "above_ma60",
            "label": "站上季線比例",
            "score": ma60_score,
            "raw_display": ma60_display,
        },
        {
            "key": "foreign_net",
            "label": "外資現貨買賣超",
            "score": foreign_score,
            "raw_display": f"{foreign_yi:+.1f} 億",
        },
        {
            "key": "trust_net",
            "label": "投信現貨買賣超",
            "score": trust_score,
            "raw_display": f"{trust_yi:+.1f} 億",
        },
        {
            "key": "dealer_net",
            "label": "自營商現貨買賣超",
            "score": dealer_score,
            "raw_display": f"{dealer_yi:+.1f} 億",
        },
        {
            "key": "turnover_ratio",
            "label": "大盤成交量能比",
            "score": turnover_score,
            "raw_display": f"{total_val_yi:,.0f} 億",
        },
        {
            "key": "margin_chg",
            "label": "融資餘額變動",
            "score": margin_score,
            "raw_display": margin_display,
        },
        {
            "key": "index_momentum",
            "label": "加權日內動能",
            "score": index_momentum_score,
            "raw_display": f"{taiex_chg_pct:+.2f}%",
        },
        {
            "key": "volatility_20d",
            "label": "市場波動穩定度",
            "score": vol_stability_score,
            "raw_display": f"均幅 {avg_abs_chg:.2f}%",
        },
    ]

    overall_score = round(sum(f["score"] for f in factors) / len(factors), 1)
    zone, zone_label = zone_from_score(overall_score)
    summary_map = {
        "COLD": "大盤量價與籌碼明顯偏冷，波動度升高，宜留意市場風險變化。",
        "COOL": "市場熱度位於偏冷區間，多空仍在尋求平衡整理。",
        "NEUTRAL": "大盤量價與籌碼處於中性區間，未見極端過熱或恐慌訊號。",
        "WARM": "多數公開指標呈現溫和偏暖格局，成交量能保持活絡。",
        "HOT": "部分市場指標處於相對高熱區間，短線波動可能放大。",
    }

    hist_list: list[dict[str, Any]] = cache.setdefault("thermo_history", [])
    hist_by_date = {str(h["trade_date"]): h for h in hist_list if isinstance(h, dict)}
    hist_by_date[trade_date] = {
        "trade_date": trade_date,
        "score": overall_score,
        "zone": zone,
    }
    history_30d = [hist_by_date[d] for d in sorted(hist_by_date.keys())][-30:]
    cache["thermo_history"] = history_30d

    # 篩選流動性前 60 檔，排除漲幅 >= 9.2% 漲停鎖死股
    candidates = [x for x in enriched if x["change_pct"] < 9.2 and x["volume_lots"] > 0]
    candidates.sort(key=lambda x: x["trade_value_yi"], reverse=True)
    screened_pools = []
    for item in candidates[:TOP_SCREENED_LIMIT]:
        if item["is_etf"]:
            tag = "ETF 流動性觀察"
        elif item["bb_width"] > 0 and item["bb_width"] <= 0.12:
            tag = "波動收斂觀察"
        elif item["close"] >= item["ma20"] and item["change_pct"] > 0:
            tag = "均線上強勢整理"
        else:
            tag = "流動性前段指標"

        screened_pools.append(
            {
                "symbol": item["symbol"],
                "name": item["name"],
                "market": item["market"],
                "is_etf": item["is_etf"],
                "close": item["close"],
                "change_pct": item["change_pct"],
                "volume_lots": item["volume_lots"],
                "trade_value_yi": item["trade_value_yi"],
                "pool_tag": tag,
                "ma20": item["ma20"],
                "rsi14": item["rsi14"],
                "bb_width": item["bb_width"],
                "recent_bars": item["recent_bars"],
            }
        )

    catalog = [
        [
            item["symbol"],
            item["name"],
            item["market"],
            1 if item["is_etf"] else 0,
            item["close"],
            item["change_pct"],
        ]
        for item in sorted(enriched, key=lambda x: x["symbol"])
    ]

    snapshot = {
        "schema_version": "1.0",
        "trade_date": trade_date,
        "generated_at": datetime.now(TW_TZ).isoformat(timespec="seconds"),
        "data_source_notice": "資料來源：臺灣證券交易所及證券櫃檯買賣中心公開盤後資料",
        "thermometer": {
            "score": overall_score,
            "zone": zone,
            "zone_label": zone_label,
            "summary": summary_map[zone],
            "taiex_close": taiex_close,
            "taiex_change_pct": taiex_chg_pct,
            "factors": factors,
            "history_30d": history_30d,
        },
        "screened_pools": screened_pools,
        "catalog": catalog,
    }

    snapshot_text = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    copy_cdn_assets(snapshot_text)
    save_cache(cache)

    # 若快取已累積至少 20 個交易日，或明確帶入 --force-seed 參數，才覆蓋內建離線種子檔
    max_bars = max((len(x["recent_bars"]) for x in screened_pools), default=0)
    force_seed = "--force-seed" in sys.argv
    if max_bars >= 20 or force_seed or not SEED_OUT_PATH.exists():
        SEED_OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        SEED_OUT_PATH.write_text(snapshot_text, encoding="utf-8")
        seed_note = "已同步更新 public/seed/latest.json"
    else:
        seed_note = f"目前僅累積 {max_bars} 日歷史，保留既有 65 日離線種子檔"

    print(
        f"[完成] 基準日 {trade_date}｜收錄 catalog {len(catalog)} 檔｜"
        f"篩選池 {len(screened_pools)} 檔｜大盤溫度 {overall_score} ({zone_label})｜"
        f"快照大小 {len(snapshot_text.encode('utf-8')) / 1024:.1f} KB｜{seed_note}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(build_snapshot())
