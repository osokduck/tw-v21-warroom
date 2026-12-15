# -*- coding: utf-8 -*-
"""
V21.9.0 GitHub Actions 雲端全自動盤後更新引擎（純 Python 內建、零外部套件依賴）
================================================================================
V21.9.0 升級項目：
1. 【大盤＋個股真實 K 線整合包】data/kline_bundle.json 新增 TAIEX（加權指數）與 OTC（櫃買指數）
   近 260 日真實日 K，並收錄 TOP10、RS 前 10 與核心權值股之真實日 K（160根）與 60分K（180根）。
2. 【全市場個股五構面得分拆解】每檔個股額外輸出 p5=[宏觀,籌碼,技術,主升基本,風控]、
   月線 ma20、量比 vr 與融資增減 mc，支援前端自動偵測籌碼背離與短線乖離過熱警訊。
3. 【30日大盤趨勢歷史曲線】自動累積並輸出近 60 個交易日之大盤 V21 總分、加權指數與站上 20MA 比例。
4. 【TAIFEX 外資期貨斷檔自動回溯】若非盤後時段或期交所表單延遲，自動承接最近有效交易日淨未平倉並標註日期。
================================================================================
"""
import csv, io, json, math, os, re, ssl, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

TZ_TW = timezone(timedelta(hours=8))
NOW_TW = datetime.now(TZ_TW)
TODAY = NOW_TW.strftime("%Y-%m-%d")

HISTORY_RANGE = "2y"
MAX_WORKERS = 16
MIN_VOL_LOTS = 500
TOP_60M_LIMIT = 50
MAX_STOCKS = None

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA_DIR = os.path.join(ROOT, "data")
os.makedirs(DATA_DIR, exist_ok=True)

DEFAULT_MACRO = {
    "ndc_score": 41, "ndc_signal": "紅燈", "ndc_trend": "上升",
    "pmi": 62.5, "pmi_new": 63.2, "pmi_elec": 52.7,
    "fed_rate": 4.25, "fed_stance": "觀望高利率",
    "note": "國發會9月景氣燈號 / 中經院10月PMI"
}

HDR = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept": "application/json,*/*"
}
CTX = ssl._create_unverified_context()


def load_macro():
    p = os.path.join(DATA_DIR, "macro_config.json")
    if os.path.exists(p):
        try:
            with open(p, "r", encoding="utf-8") as f:
                return {**DEFAULT_MACRO, **json.load(f)}
        except Exception:
            pass
    return dict(DEFAULT_MACRO)


def log(m):
    print(m, flush=True)


def sf(v, d=None):
    if v is None:
        return d
    if isinstance(v, (int, float)):
        return d if (math.isnan(v) or math.isinf(v)) else float(v)
    s = str(v).replace(",", "").replace("%", "").replace("+", "").strip()
    if s in ("", "-", "--", "---", "N/A", "nan", "None", "X0.00"):
        return d
    try:
        x = float(s)
        return d if (math.isnan(x) or math.isinf(x)) else x
    except Exception:
        return d


def parse_roc_date(s):
    if not s:
        return None
    s = str(s).strip()
    m = re.match(r"^(\d{3})[/-](\d{1,2})[/-](\d{1,2})$", s)
    if m:
        return f"{int(m.group(1)) + 1911:04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    m = re.match(r"^(\d{4})[/-](\d{1,2})[/-](\d{1,2})$", s)
    if m:
        return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    digits = re.sub(r"\D", "", s)
    if len(digits) == 7:
        return f"{int(digits[:3]) + 1911:04d}-{int(digits[3:5]):02d}-{int(digits[5:7]):02d}"
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def pick_val(d: dict, keys_or_patterns):
    if not isinstance(d, dict):
        return None
    for k in keys_or_patterns:
        if k in d and d[k] not in (None, "", "-", "--"):
            return d[k]
    low_map = {str(k).lower(): v for k, v in d.items()}
    for pat in keys_or_patterns:
        p = str(pat).lower()
        for lk, lv in low_map.items():
            if p in lk and lv not in (None, "", "-", "--"):
                return lv
    return None


def get_json(url, to=15):
    for attempt in range(2):
        try:
            req = urllib.request.Request(url, headers=HDR)
            with urllib.request.urlopen(req, timeout=to, context=CTX) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            if attempt == 0:
                time.sleep(0.5)
    return None


def get_text(url, to=15, data=None, encodings=("utf-8-sig", "cp950", "big5", "utf-8")):
    for attempt in range(2):
        try:
            body = urllib.parse.urlencode(data).encode("utf-8") if isinstance(data, dict) else data
            hdrs = dict(HDR)
            hdrs["Accept"] = "text/csv,text/plain,application/json,*/*"
            if body is not None:
                hdrs["Content-Type"] = "application/x-www-form-urlencoded"
            req = urllib.request.Request(url, data=body, headers=hdrs)
            with urllib.request.urlopen(req, timeout=to, context=CTX) as r:
                raw = r.read()
                for enc in encodings:
                    try:
                        return raw.decode(enc)
                    except Exception:
                        continue
                return raw.decode("utf-8", "replace")
        except Exception:
            if attempt == 0:
                time.sleep(0.5)
    return None


def _scale_twd_to_yi(val, unit_hint=""):
    """自動將台幣元或千元換算為『億元』"""
    if val is None:
        return None
    if "億" in unit_hint:
        return round(float(val), 2)
    if "千" in unit_hint:
        return round(float(val) / 1e5, 2)
    # 無單位標註時依量級判定：元通常 > 1e6，千元通常在 1e3 ~ 1e7
    if abs(val) >= 5e7:
        return round(float(val) / 1e8, 2)
    if abs(val) >= 5e4:
        return round(float(val) / 1e5, 2)
    return round(float(val), 2)


def parse_tpex_summary_payload(obj, fallback_dt=TODAY):
    """解析櫃買中心新版 RWD JSON（tables[0]）或舊版 OpenAPI 陣列"""
    if isinstance(obj, dict):
        tables = obj.get("tables") or []
        dt_val = parse_roc_date(obj.get("date")) or fallback_dt
        for tb in tables:
            rows = tb.get("data") or []
            if not rows:
                continue
            title_hint = str(tb.get("title") or "") + " " + " ".join(str(x) for x in (tb.get("fields") or []))
            fields = [str(x) for x in (tb.get("fields") or [])]
            diff_idx = next((i for i, x in enumerate(fields) if ("買賣超" in x or "差額" in x or "淨額" in x)), -1)
            f_v, t_v, tot_v = None, None, None
            for row in rows:
                if not isinstance(row, list) or len(row) < 2:
                    continue
                lb = str(row[0]).strip()
                val = sf(row[diff_idx] if (diff_idx >= 0 and diff_idx < len(row)) else row[-1])
                if val is None:
                    continue
                if "外資" in lb and ("不含" in lb or "合計" in lb or f_v is None):
                    f_v = val
                elif "投信" in lb:
                    t_v = val
                elif "合計" in lb and "外資" not in lb and "自營" not in lb:
                    tot_v = val
            if tot_v is not None or f_v is not None:
                f_yi = _scale_twd_to_yi(f_v or 0.0, title_hint)
                t_yi = _scale_twd_to_yi(t_v or 0.0, title_hint)
                tot_yi = _scale_twd_to_yi(tot_v if tot_v is not None else ((f_v or 0.0) + (t_v or 0.0)), title_hint)
                return {"dt": dt_val, "f": f_yi, "t": t_yi, "tot": tot_yi}
    if isinstance(obj, list) and obj:
        li = obj[-1]
        if isinstance(li, dict):
            dt_val = parse_roc_date(pick_val(li, ["Date", "日期"])) or fallback_dt
            f_v = sf(pick_val(li, ["ForeignInvestorsDiff", "外資及陸資(不含外資自營商)-買賣超", "外資及陸資-買賣超", "Foreign"]))
            t_v = sf(pick_val(li, ["SecuritiesInvestmentTrustCompaniesDiff", "投信-買賣超", "Trust"]))
            tot_v = sf(pick_val(li, ["TotalDiff", "三大法人合計-買賣超", "三大法人-買賣超", "Total"]))
            if tot_v is not None or f_v is not None:
                return {
                    "dt": dt_val,
                    "f": _scale_twd_to_yi(f_v or 0.0, ""),
                    "t": _scale_twd_to_yi(t_v or 0.0, ""),
                    "tot": _scale_twd_to_yi(tot_v if tot_v is not None else ((f_v or 0.0) + (t_v or 0.0)), ""),
                }
    return {}


def fetch_tpex_3insti_summary():
    """上櫃三大法人買賣金額彙總（雙端點＋近 5 日自動回溯）"""
    # 來源 1：TPEx 2026 RWD JSON（優先最新，再逐日回溯）
    urls = ["https://www.tpex.org.tw/www/zh-tw/insti/summary?type=Daily&response=json"]
    for dlt in range(5):
        ds = (NOW_TW - timedelta(days=dlt)).strftime("%Y/%m/%d")
        urls.append(f"https://www.tpex.org.tw/www/zh-tw/insti/summary?type=Daily&date={ds}&response=json")
    for u in urls:
        j = get_json(u, 12)
        res = parse_tpex_summary_payload(j)
        if res and (res.get("tot") is not None or res.get("f") is not None):
            return res
    # 來源 2：TPEx OpenAPI
    ois = get_json("https://www.tpex.org.tw/openapi/v1/tpex_3insti_summary", 12)
    return parse_tpex_summary_payload(ois)


def parse_tpex_daily_payload(obj):
    """解析櫃買中心新版 RWD JSON（24欄 / 16欄自動校驗）與 OpenAPI 個股法人明細"""
    out = {}
    if isinstance(obj, dict):
        tables = obj.get("tables") or []
        for tb in tables:
            rows = tb.get("data") or []
            if not rows:
                continue
            fields = [str(x) for x in (tb.get("fields") or [])]
            # 動態判定欄位索引，同時兼容 24 欄（新版）與 16 欄（舊版）
            ix_f = next((i for i, x in enumerate(fields) if "外資及陸資" in x and ("淨" in x or "買賣超" in x) and "自營" not in x), -1)
            ix_t = next((i for i, x in enumerate(fields) if "投信" in x and ("淨" in x or "買賣超" in x)), -1)
            ix_tot = next((i for i, x in enumerate(fields) if "三大法人" in x and ("淨" in x or "買賣超" in x or "合計" in x)), -1)
            for row in rows:
                if not isinstance(row, list) or len(row) < 10:
                    continue
                c = str(row[0]).strip()
                if not c or not c[0].isdigit():
                    continue
                if ix_f >= 0 and ix_t >= 0 and ix_tot >= 0 and max(ix_f, ix_t, ix_tot) < len(row):
                    fsh = sf(row[ix_f], 0.0)
                    tsh = sf(row[ix_t], 0.0)
                    tot = sf(row[ix_tot], fsh + tsh)
                elif len(row) >= 24:
                    # 2025-2026 TPEx RWD 標準 24 欄：[4]外資不含自營淨、[10]外資合計淨、[13]投信淨、[23]三大法人合計
                    fsh = sf(row[10], sf(row[4], 0.0))
                    tsh = sf(row[13], 0.0)
                    tot = sf(row[23], fsh + tsh)
                elif len(row) >= 16:
                    fsh = sf(row[4], 0.0)
                    tsh = sf(row[7], 0.0)
                    tot = sf(row[-1], fsh + tsh)
                else:
                    continue
                out[c] = {"f": round(fsh / 1000.0, 1), "t": round(tsh / 1000.0, 1), "tot": round(tot / 1000.0, 1)}
            if out:
                return out
    if isinstance(obj, list):
        for it in obj:
            if not isinstance(it, dict):
                continue
            c = str(pick_val(it, ["SecuritiesCompanyCode", "代號", "股票代號", "Code"]) or "").strip()
            if not c or not c[0].isdigit():
                continue
            fsh = sf(pick_val(it, [
                "ForeignInvestorsIncludeMainlandAreaInvestorsNetBuySell",
                "ForeignInvestorsNetBuySell",
                "外資及陸資-買賣超股數",
                "外資及陸資(不含外資自營商)-買賣超股數",
                "外資及陸資買賣超股數",
            ]), 0.0)
            tsh = sf(pick_val(it, [
                "SecuritiesInvestmentTrustCompaniesNetBuySell",
                "投信-買賣超股數",
                "投信買賣超股數",
            ]), 0.0)
            tot = sf(pick_val(it, [
                "TotalNetBuySell",
                "三大法人買賣超股數合計",
                "三大法人買賣超股數",
            ]), fsh + tsh)
            out[c] = {"f": round(fsh / 1000.0, 1), "t": round(tsh / 1000.0, 1), "tot": round(tot / 1000.0, 1)}
    return out


def fetch_tpex_3insti_daily():
    """上櫃個股三大法人買賣超明細（雙端點＋近 5 日自動回溯）"""
    urls = ["https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade?type=Daily&sect=EW&response=json"]
    for dlt in range(5):
        ds = (NOW_TW - timedelta(days=dlt)).strftime("%Y/%m/%d")
        urls.append(f"https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade?type=Daily&sect=EW&date={ds}&response=json")
    for u in urls:
        j = get_json(u, 15)
        res = parse_tpex_daily_payload(j)
        if len(res) >= 50:
            return res
    oid = get_json("https://www.tpex.org.tw/openapi/v1/tpex_3insti_daily_trading", 15)
    return parse_tpex_daily_payload(oid)


def parse_taifex_csv_foreign_tx(csv_text, fallback_dt=TODAY):
    """解析期交所 futContractsDateDown CSV 取得外資臺股期貨（大台）淨未平倉口數"""
    if not csv_text or ("臺股期貨" not in csv_text and "台股期貨" not in csv_text):
        return {}
    rows = list(csv.reader(io.StringIO(csv_text)))
    if len(rows) < 2:
        return {}
    hdr = [c.strip() for c in rows[0]]
    ix_l = next((i for i, h in enumerate(hdr) if "多方未平倉" in h and "口數" in h), 9)
    ix_s = next((i for i, h in enumerate(hdr) if "空方未平倉" in h and "口數" in h), 11)
    ix_net = next((i for i, h in enumerate(hdr) if "未平倉" in h and "淨額" in h and "口數" in h), 13)
    for row in rows[1:]:
        if len(row) <= max(ix_l, ix_s, ix_net):
            continue
        joined = " ".join(row[:4])
        if ("臺股期貨" in joined or "台股期貨" in joined) and "小型" not in joined and "微型" not in joined and "外資" in joined:
            dt_v = parse_roc_date(row[0]) or fallback_dt
            lv = sf(row[ix_l], 0.0)
            sv = sf(row[ix_s], 0.0)
            nv = sf(row[ix_net])
            if nv is None:
                nv = lv - sv
            return {"dt": dt_v, "net": int(nv), "l": int(lv), "s": int(sv)}
    return {}


def fetch_taifex_foreign_tx():
    """外資臺股期貨淨未平倉（三重備援：TAIFEX 官網 CSV → TAIFEX OpenAPI → FinMind 公開 API）"""
    # 來源 1：TAIFEX 官網 futContractsDateDown CSV（近 6 日回溯，支援 GET 與 POST）
    for dlt in range(6):
        dt_obj = NOW_TW - timedelta(days=dlt)
        ds = dt_obj.strftime("%Y/%m/%d")
        ds_iso = dt_obj.strftime("%Y-%m-%d")
        qs = urllib.parse.urlencode({"queryStartDate": ds, "queryEndDate": ds, "commodityId": "TXF"})
        txt = get_text(f"https://www.taifex.com.tw/cht/3/futContractsDateDown?{qs}", 12, encodings=("cp950", "big5", "utf-8-sig"))
        res = parse_taifex_csv_foreign_tx(txt, ds_iso)
        if res:
            return res
        txt_post = get_text(
            "https://www.taifex.com.tw/cht/3/futContractsDateDown",
            12,
            data={"queryStartDate": ds, "queryEndDate": ds, "commodityId": "TXF", "commodity_id": "TXF", "down_type": "1"},
            encodings=("cp950", "big5", "utf-8-sig"),
        )
        res = parse_taifex_csv_foreign_tx(txt_post, ds_iso)
        if res:
            return res

    # 來源 2：TAIFEX OpenAPI
    tf = get_json("https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate", 12)
    res = parse_taifex_foreign_tx(tf)
    if res:
        return res

    # 來源 3：FinMind 免費公開 API
    sd = (NOW_TW - timedelta(days=12)).strftime("%Y-%m-%d")
    fm = get_json(f"https://api.finmindtrade.com/api/v4/data?dataset=TaiwanFuturesInstitutionalInvestors&data_id=TX&start_date={sd}", 12)
    if isinstance(fm, dict) and isinstance(fm.get("data"), list):
        f_rows = [r for r in fm["data"] if "Foreign" in str(r.get("institutional_investors", ""))]
        if f_rows:
            f_rows.sort(key=lambda x: str(x.get("date", "")))
            last = f_rows[-1]
            lv = sf(last.get("long_open_interest_balance_volume"), 0.0)
            sv = sf(last.get("short_open_interest_balance_volume"), 0.0)
            return {"dt": str(last.get("date", TODAY))[:10], "net": int(lv - sv), "l": int(lv), "s": int(sv)}
    return {}


def analyze_us_market_impact(gsum, trade_dt):
    """
    V21.9.0 美股最新收盤連動分析引擎（每日 06:00 CST 美股收盤後自動納入評分與開盤預判）
    ================================================================================
    - 依據 TSM ADR (35%)、費城半導體 SOX (30%)、輝達 NVDA (20%)、那斯達克 NASDAQ (15%)
      計算「美股科技對台股傳導脈衝 (impulsePct)」，並結合美債10Y (^TNX) 與台幣匯率 (TWD=X)
      判定開盤風向、自動加減宏觀評分（指標 04）並寫入首頁風險警示與操作策略。
    ================================================================================
    """
    def _chg(k):
        return gsum.get(k, {}).get("chg")

    def _val(k):
        return gsum.get(k, {}).get("c")

    us_dates = [gsum[k]["dt"] for k in ("SOX", "TSM", "NVDA", "NASDAQ", "SP500", "DJI") if k in gsum and gsum[k].get("dt")]
    us_dt = max(us_dates) if us_dates else trade_dt

    comp = [("TSM", 0.35), ("SOX", 0.30), ("NVDA", 0.20), ("NASDAQ", 0.15)]
    w_sum, v_sum = 0.0, 0.0
    for k, w in comp:
        ch = _chg(k)
        if ch is not None:
            v_sum += ch * w
            w_sum += w
    impulse = round(v_sum / w_sum, 2) if w_sum > 0 else 0.0

    sox_ch = _chg("SOX") or 0.0
    tsm_ch = _chg("TSM") or 0.0
    nvda_ch = _chg("NVDA") or 0.0
    ixic_ch = _chg("NASDAQ") or 0.0
    spx_ch = _chg("SP500") or 0.0
    u10 = _val("US10Y") or 4.5
    u10_ch = _chg("US10Y") or 0.0
    twd = _val("USDTWD") or 32.0

    # 判定目前處於「美股晨間開盤前預判」還是「台股盤後覆核」
    is_pre_open = (NOW_TW.hour < 14) or (us_dt >= trade_dt)
    session_mode = "PRE_OPEN" if is_pre_open else "POST_CLOSE"
    session_label = "☀️ 美股晨間開盤前預判" if is_pre_open else "🌙 盤後美股基準覆核"

    if impulse >= 2.0:
        tone, tone_label, score_delta, alert_lvl = "STRONG_BULL", "🚀 美股科技強攻・有利台股開高", 0.8, "ok"
        est_open = "預估台股半導體與 AI 權值股開盤具強勁跳空反彈動能，惟防開高後短線獲利賣壓，觀察 09:30 後是否守穩早盤均價。"
        action_note = "開盤若跳空大漲勿追市價，待 09:30 回測日均價不破且 2,000 檔廣度擴張，再依位階倉位上限擇優承接。"
    elif impulse >= 0.7:
        tone, tone_label, score_delta, alert_lvl = "MILD_BULL", "📈 美股偏多收紅・有助短線止穩", 0.4, "ok"
        est_open = "美股科技股溫和收紅，有助緩和台股電子權值賣壓，盤中觀察台積電與 OTC 中小型股是否同步轉強。"
        action_note = "順勢觀察強勢雙流股與抗跌主流，仍須嚴守目前位階總倉位上限。"
    elif impulse > -0.7:
        tone, tone_label, score_delta, alert_lvl = "NEUTRAL", "⚖️ 美股震盪中性・回歸台股內資", 0.0, "ok"
        est_open = "美股漲跌互見、外部干擾中性，台股開盤預計回歸自身均線支撐與內資族群輪動表現。"
        action_note = "依台股自身 60分K 三刀流與 3% 停損紀律執行，不預設多空立場。"
    elif impulse > -2.0:
        tone, tone_label, score_delta, alert_lvl = "MILD_BEAR", "⚠️ 美股科技偏弱・留意開盤壓回", -0.4, "warn"
        est_open = "費半／ADR 收黑，台股電子權值開盤易承壓震盪，切忌開盤急拉搶反彈。"
        action_note = "開盤前 30 分鐘以觀望防禦為主，優先檢視持股是否跌破 60分K 20MA 或 3% 停損位。"
    else:
        tone, tone_label, score_delta, alert_lvl = "STRONG_BEAR", "🚨 美股半導體重挫・嚴防開盤跳空殺盤", -0.8, "danger"
        est_open = "費半與台積電 ADR 同步重挫，台股開盤面臨跳空下殺與外資提款高壓，半導體／AI 族群慎防開低走低。"
        action_note = "嚴禁早盤抄底接刀，務必保留高比例現金並嚴格執行弱勢持股減碼與破線停損。"

    semi_div = round(sox_ch - spx_ch, 2)
    extra_notes = []
    if semi_div <= -2.5:
        extra_notes.append(f"費半明顯落後標普 {semi_div:+.2f}%（半導體遭針對性提款）")
    elif semi_div >= 2.5:
        extra_notes.append(f"費半大幅領先標普 {semi_div:+.2f}%（資金回流半導體主流）")
    if u10 >= 4.5:
        extra_notes.append(f"美債10Y 維持高檔 {u10}%（{u10_ch:+.2f}%）壓抑估值")
    if twd >= 32.5:
        extra_notes.append(f"台幣偏貶 {twd} 不利外資回補")

    extra_txt = "；".join(extra_notes)
    headline = f"{tone_label}（傳導脈衝 {impulse:+.2f}%｜費半 {sox_ch:+.2f}%／TSM {tsm_ch:+.2f}%／NVDA {nvda_ch:+.2f}%）"
    detail = f"美股最新收盤基準日 {us_dt}（{session_label}）。{est_open}" + (f" 附加觀察：{extra_txt}。" if extra_txt else "")

    return {
        "usDate": us_dt,
        "sessionMode": session_mode,
        "sessionLabel": session_label,
        "impulsePct": impulse,
        "tone": tone,
        "toneLabel": tone_label,
        "scoreDelta": score_delta,
        "alertLevel": alert_lvl,
        "soxChg": sox_ch,
        "tsmChg": tsm_ch,
        "nvdaChg": nvda_ch,
        "nasdaqChg": ixic_ch,
        "semiDivPct": semi_div,
        "us10y": u10,
        "usdtwd": twd,
        "estOpenNote": est_open,
        "actionNote": action_note,
        "extraNote": extra_txt,
        "headline": headline,
        "detail": detail,
    }


def pick_conservative_pos(pos_v21, pos_regime):
    """取『V21 總分建議倉位』與『2年位階模型建議倉位』兩者上限較低（較保守）者，確保全報告口徑 100% 一致"""
    def _upper(s):
        nums = [int(x) for x in re.findall(r"\d+", str(s or ""))]
        return max(nums) if nums else 100
    if not pos_regime:
        return pos_v21, False
    if _upper(pos_regime) < _upper(pos_v21):
        return pos_regime, True
    return pos_v21, False


def parse_tpex_margin_payload(obj, seen_set=None):
    """解析櫃買中心 2026 新版 RWD JSON 與 OpenAPI 上櫃個股融資淨變動（張）"""
    out = {}
    if isinstance(obj, dict):
        tables = obj.get("tables") or []
        for tb in tables:
            rows = tb.get("data") or []
            if not rows:
                continue
            title_hint = str(tb.get("title") or "") + " " + " ".join(str(x) for x in (tb.get("fields") or []))
            div = 1000.0 if ("股" in title_hint and "張" not in title_hint) else 1.0
            fields = [str(x).replace(" ", "") for x in (tb.get("fields") or [])]
            ix_prev = next((i for i, x in enumerate(fields) if "前資餘額" in x or ("前日" in x and "資" in x)), -1)
            ix_curr = next((i for i, x in enumerate(fields) if x in ("資餘額", "今日餘額", "融資餘額") or ("資餘額" in x and "前" not in x)), -1)
            ix_buy = next((i for i, x in enumerate(fields) if "資買" in x), -1)
            ix_sell = next((i for i, x in enumerate(fields) if "資賣" in x), -1)
            ix_rep = next((i for i, x in enumerate(fields) if "現償" in x or "資償" in x), -1)
            for row in rows:
                if not isinstance(row, list) or len(row) < 7:
                    continue
                c = str(row[0]).strip()
                if not c or not c[0].isdigit():
                    continue
                if seen_set is not None and c not in seen_set:
                    continue
                d_val = None
                if ix_prev >= 0 and ix_curr >= 0 and max(ix_prev, ix_curr) < len(row):
                    pv, cv = sf(row[ix_prev]), sf(row[ix_curr])
                    if pv is not None and cv is not None:
                        d_val = (cv - pv) / div
                if d_val is None and ix_buy >= 0 and ix_sell >= 0 and max(ix_buy, ix_sell) < len(row):
                    bv, sv = sf(row[ix_buy]), sf(row[ix_sell])
                    rv = sf(row[ix_rep], 0.0) if (ix_rep >= 0 and ix_rep < len(row)) else 0.0
                    if bv is not None and sv is not None:
                        d_val = (bv - sv - rv) / div
                if d_val is None and len(row) >= 10:
                    # 2025-2026 TPEx RWD 標準融資融券 19/20 欄：[2]前資餘額 [3]資買 [4]資賣 [5]現償 [6]資餘額
                    pv, cv = sf(row[2]), sf(row[6])
                    if pv is not None and cv is not None:
                        d_val = (cv - pv) / div
                if d_val is not None and abs(d_val) < 500000:
                    out[c] = round(d_val, 0)
            if out:
                return out
    if isinstance(obj, list):
        for it in obj:
            if not isinstance(it, dict):
                continue
            c = str(pick_val(it, ["SecuritiesCompanyCode", "股票代號", "代號", "Code"]) or "").strip()
            if not c or not c[0].isdigit():
                continue
            if seen_set is not None and c not in seen_set:
                continue
            d_m = parse_margin_delta(it)
            if d_m is not None and abs(d_m) < 500000:
                out[c] = round(d_m, 0)
    return out


def fetch_tpex_margin_balance(seen_set=None):
    """上櫃個股融資淨變動（TPEx RWD 2026 JSON 近5日回溯 → OpenAPI 備援）"""
    urls = ["https://www.tpex.org.tw/www/zh-tw/margin/balance?type=Daily&response=json"]
    for dlt in range(5):
        ds = (NOW_TW - timedelta(days=dlt)).strftime("%Y/%m/%d")
        urls.append(f"https://www.tpex.org.tw/www/zh-tw/margin/balance?type=Daily&date={ds}&response=json")
    for u in urls:
        j = get_json(u, 15)
        res = parse_tpex_margin_payload(j, seen_set)
        if len(res) >= 50:
            return res
    arr = get_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance", 15)
    return parse_tpex_margin_payload(arr, seen_set)


def fetch_index_60m(sym, max_dt=None, daily_fallback_rows=None):
    """
    抓取大盤指數（加權 ^TWII / 櫃買 ^TWOII）近 6 個月真實 60分K，
    精準計算 60分K 20MA / 60MA / 240MA、乖離率、斜率與三刀流狀態，
    並回傳最近 340 根 K 棒供前端繪製完整 60分K MA240 曲線。
    若 Yahoo 未提供該指數 60分K（如櫃買 ^TWOII），自動以日K等比例 5/13/53MA 估算備援。
    """
    rows = yf_ohlcv(sym, "6mo", "60m")
    if max_dt and rows:
        clipped = [r for r in rows if r[0][:10] <= max_dt]
        if len(clipped) >= 245:
            rows = clipped
    if len(rows) < 245:
        if daily_fallback_rows and len(daily_fallback_rows) >= 60:
            drows = [r for r in daily_fallback_rows if (not max_dt or r[0][:10] <= max_dt)]
            if len(drows) >= 60:
                dcl = [float(r[4]) for r in drows]
                dm5, dm13, dm53 = sma(dcl, 5), sma(dcl, 13), sma(dcl, 53)
                c, b20, b60, b240 = dcl[-1], dm5[-1], dm13[-1], dm53[-1]
                if None not in (b20, b60, b240, dm5[-2], dm13[-2], dm53[-2]) and b240 > 0:
                    bull_ok = (c > b20 > b60 > b240) and (b20 > dm5[-2]) and (b60 > dm13[-2]) and (b240 > dm53[-2])
                    bear_ok = (c < b20 < b60 < b240) and (b20 < dm5[-2]) and (b60 < dm13[-2]) and (b240 < dm53[-2])
                    status = "✅ 三刀多頭(日K等效)" if bull_ok else ("🔻 三刀空頭(日K等效)" if bear_ok else ("⚠️ 站上60K 240MA(等效)" if c >= b240 else "⚠️ 跌破60K 240MA(等效)"))
                    return {
                        "dt": drows[-1][0][:10],
                        "c": round(c, 2),
                        "m20": round(b20, 2),
                        "m60": round(b60, 2),
                        "m240": round(b240, 2),
                        "b20": round(((c / b20) - 1.0) * 100.0, 2) if b20 > 0 else 0.0,
                        "b60": round(((c / b60) - 1.0) * 100.0, 2) if b60 > 0 else 0.0,
                        "b240": round(((c / b240) - 1.0) * 100.0, 2),
                        "sl20": round(((b20 / dm5[-2]) - 1.0) * 100.0, 2) if dm5[-2] > 0 else 0.0,
                        "sl240": round(((b240 / dm53[-2]) - 1.0) * 100.0, 3) if dm53[-2] > 0 else 0.0,
                        "above240": bool(c >= b240),
                        "dir": 1 if bull_ok else (-1 if bear_ok else 0),
                        "status": status,
                        "proxy": True,
                        "bars": [],
                    }
        return None
    cl = [r[4] for r in rows]
    m20, m60, m240 = sma(cl, 20), sma(cl, 60), sma(cl, 240)
    c, b20, b60, b240 = cl[-1], m20[-1], m60[-1], m240[-1]
    if None in (b20, b60, b240, m20[-4], m60[-4], m240[-4]) or b240 <= 0:
        return None
    bull_ok = (c > b20 > b60 > b240) and (b20 > m20[-4]) and (b60 > m60[-4]) and (b240 > m240[-4])
    bear_ok = (c < b20 < b60 < b240) and (b20 < m20[-4]) and (b60 < m60[-4]) and (b240 < m240[-4])
    d_val = 1 if bull_ok else (-1 if bear_ok else 0)
    status = "✅ 60分K三刀多頭" if bull_ok else ("🔻 60分K三刀空頭" if bear_ok else ("⚠️ 站上60分K 240MA" if c >= b240 else "⚠️ 跌破60分K 240MA"))
    b20_pct = round(((c / b20) - 1.0) * 100.0, 2) if b20 > 0 else 0.0
    b60_pct = round(((c / b60) - 1.0) * 100.0, 2) if b60 > 0 else 0.0
    b240_pct = round(((c / b240) - 1.0) * 100.0, 2)
    sl20 = round(((b20 / m20[-4]) - 1.0) * 100.0, 2) if m20[-4] > 0 else 0.0
    sl240 = round(((b240 / m240[-4]) - 1.0) * 100.0, 3) if m240[-4] > 0 else 0.0
    bars = [
        {"t": r[0][5:], "o": round(r[1], 2), "h": round(r[2], 2), "l": round(r[3], 2), "c": round(r[4], 2), "v": int(r[5] // 1000)}
        for r in rows[-340:]
    ]
    return {
        "dt": rows[-1][0],
        "c": round(c, 2),
        "m20": round(b20, 2),
        "m60": round(b60, 2),
        "m240": round(b240, 2),
        "b20": b20_pct,
        "b60": b60_pct,
        "b240": b240_pct,
        "sl20": sl20,
        "sl240": sl240,
        "above240": bool(c >= b240),
        "dir": d_val,
        "status": status,
        "bars": bars,
    }



def build_push_digest(meta_out, stocks_list=None):
    """組裝精簡高密度的 Telegram / LINE 主動推播戰情摘要"""
    m = meta_out or {}
    tx = m.get("taiex") or {}
    otc = m.get("otc") or {}
    br = m.get("breadth") or {}
    ua = m.get("usAnalysis") or {}
    rg = (m.get("marketRegime") or {}).get("current") or {}
    rw = (m.get("marketRegime") or {}).get("reboundWatch") or {}
    sa = m.get("sectorAnalysis") or {}
    im = m.get("instiMarket") or {}
    smap = {str(s.get("c") or s.get("code") or ""): s for s in (stocks_list or [])}

    sess = m.get("sessionLabel") or "盤後戰情"
    lines = [
        f"📊 【台股 V21.9.0 {sess}】{m.get('date', TODAY)}",
        f"加權 {tx.get('close', 0):,.1f} ({tx.get('chg', 0):+.2f}%)｜櫃買 {otc.get('close', 0):,.2f} ({otc.get('chg', 0):+.2f}%)",
    ]
    if tx.get("k60m"):
        k60 = tx["k60m"]
        lines.append(f"加權 60K 240MA：{k60.get('m240', 0):,.1f} ({k60.get('b240', 0):+.2f}%)")
    lines.append(
        f"🎯 V21 總分：{m.get('marketScore', 0)}/100（{m.get('marketState', '')}）｜位階：{rg.get('regimeName', '—')}"
    )
    lines.append(f"🛡️ 建議總倉位上限：{m.get('positionAdvice', '—')}")
    if ua.get("headline"):
        lines.append(f"🇺🇸 美股連動({ua.get('usDate', '')})：{ua.get('headline')}")
    lines.append(
        f"📈 全市場廣度({br.get('totalStocks', 0)}檔實算)：漲{br.get('up', 0)}/跌{br.get('down', 0)}/漲停{br.get('limitUp', 0)}｜站20MA {br.get('above20ma', 0)}%"
    )
    if rw.get("checks"):
        lamps = " ".join(f"{'✅' if ck.get('ok') else '⬜'}燈{i+1}" for i, ck in enumerate(rw["checks"]))
        lines.append(f"🚦 轉折抄底三燈號：{rw.get('passedCount', 0)}/3（{lamps}）")
    lines.append(
        f"🏛️ 上市法人：{im.get('twseTotal', 0):+.1f}億（外{im.get('twseForeign', 0):+.1f}／投{im.get('twseTrust', 0):+.1f}）"
    )
    # 連續流出流入重點板塊
    hi_al = [a for a in (sa.get("streakAlerts") or []) if a.get("type") in ("inflow_streak", "outflow_streak")][:2]
    if hi_al:
        lines.append("💰 連續資金板塊：" + "；".join(f"{a.get('ind')}({a.get('tag')})" for a in hi_al))
    # TOP3
    top3 = m.get("top3") or []
    if top3:
        t3_str = []
        for i, t in enumerate(top3[:3], 1):
            c = str(t.get("code", ""))
            st = smap.get(c) or {}
            px = st.get("p", st.get("price", ""))
            sl = st.get("sl", "")
            v21 = st.get("s", st.get("v21", ""))
            t3_str.append(f"{i}.{c}{t.get('name','')} 現{px}/V21:{v21}/停損{sl}")
        lines.append("🏆 突破TOP3：" + "｜".join(t3_str))
    # 大盤趨勢反轉提醒
    mtr = m.get("marketTrendReversal") or {}
    if mtr.get("label"):
        lines.append(f"🧭 大盤趨勢反轉：{mtr.get('label')}（空翻多{mtr.get('bullTurnScore',0)}分／多翻空{mtr.get('bearTurnScore',0)}分）")
    # 熱門股焦點
    hs = m.get("hotStocks") or {}
    hs_top = (hs.get("top20") or [])[:3]
    if hs_top:
        hs_s = "｜".join(f"{x['c']}{x['n']} {x['tYi']:.0f}億({x['ch']:+.1f}%·{x['hotTag']})" for x in hs_top)
        lines.append(f"🔥 熱門股Top3(佔大盤{hs.get('summary',{}).get('top20SharePct',0)}%)：{hs_s}")
    # 個股資金流入焦點
    si = m.get("stockInflow") or {}
    si_top = (si.get("top25") or [])[:3]
    if si_top:
        si_s = "｜".join(f"{x['c']}{x['n']} 法人{x['iYi']:+.1f}億/價量{x['pvYi']:+.1f}億(連{x['pvStk']}日)" for x in si_top)
        lines.append(f"💸 個股資金流入Top3：{si_s}")
    # 三刀流剛突破 240MA
    b240 = m.get("blade240Breakout") or {}
    b240_top = [x for x in (b240.get("list") or []) if x.get("st", 0) >= 2][:3]
    if b240_top:
        b240_s = "｜".join(f"{x['c']}{x['n']} 240MA:{x['m240']}({x['b240']:+.1f}%·{x['agoTxt']})" for x in b240_top)
        lines.append(f"⚔️ 三刀流剛突破240MA({b240.get('summary',{}).get('inflowDual240Cnt',0)}檔吸金共振)：{b240_s}")
    # 資金連入 × 股價反轉買入提醒
    rev_hits = [s for s in (stocks_list or []) if isinstance(s.get("rv"), dict) and s["rv"].get("lv") == 2]
    rev_hits.sort(key=lambda x: (1 if x["rv"].get("inflow") else 0, x["rv"].get("sc", 0), x.get("s", 0)), reverse=True)
    if rev_hits:
        rv_str = "｜".join(f"{x.get('c')}{x.get('n')} 現{x.get('p')}/停損{x.get('sl')}({x['rv'].get('sc')}分)" for x in rev_hits[:3])
        lines.append(f"🔄 股價反轉買入提醒({len(rev_hits)}檔)：{rv_str}")
    return "\n".join(lines)


def send_push_notifications(meta_out, stocks_list=None):
    """可選式主動推播（Telegram Bot / LINE Messaging API Push），未設 Secrets 時自動略過"""
    tg_token = (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    tg_chat = (os.environ.get("TELEGRAM_CHAT_ID") or "").strip()
    line_token = (os.environ.get("LINE_CHANNEL_TOKEN") or "").strip()
    line_user = (os.environ.get("LINE_USER_ID") or "").strip()
    if not ((tg_token and tg_chat) or (line_token and line_user)):
        return

    text = build_push_digest(meta_out, stocks_list)

    if tg_token and tg_chat:
        try:
            payload = json.dumps({"chat_id": tg_chat, "text": text, "disable_web_page_preview": True}).encode("utf-8")
            req = urllib.request.Request(
                f"https://api.telegram.org/bot{tg_token}/sendMessage",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=12, context=CTX) as resp:
                if resp.status == 200:
                    log("  📨 Telegram 戰情推播發送成功！")
        except Exception as e:
            log(f"  ⚠️ Telegram 推播失敗（不影響網站更新）：{e}")

    if line_token and line_user:
        try:
            payload = json.dumps({"to": line_user, "messages": [{"type": "text", "text": text[:4900]}]}).encode("utf-8")
            req = urllib.request.Request(
                "https://api.line.me/v2/bot/message/push",
                data=payload,
                headers={"Content-Type": "application/json", "Authorization": f"Bearer {line_token}"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=12, context=CTX) as resp:
                if resp.status == 200:
                    log("  📨 LINE Messaging API 戰情推播發送成功！")
        except Exception as e:
            log(f"  ⚠️ LINE 推播失敗（不影響網站更新）：{e}")


def check_macro_stale(macro_cfg):
    """檢查 macro_config.json 是否超過 35 天未更新"""
    up_str = str(macro_cfg.get("updated_at") or "").strip()[:10]
    days_old = None
    if re.match(r"^\d{4}-\d{2}-\d{2}$", up_str):
        try:
            dt_u = datetime.strptime(up_str, "%Y-%m-%d").replace(tzinfo=TZ_TW)
            days_old = (NOW_TW - dt_u).days
        except Exception:
            days_old = None
    else:
        p = os.path.join(DATA_DIR, "macro_config.json")
        if os.path.exists(p):
            try:
                mtime = datetime.fromtimestamp(os.path.getmtime(p), TZ_TW)
                days_old = (NOW_TW - mtime).days
            except Exception:
                pass
    if days_old is not None and days_old >= 35:
        return f"⚠️ 宏觀設定已逾 {days_old} 天未更新，建議檢查國發會最新景氣燈號與 PMI"
    return ""


def try_fast_us_morning_refresh(MACRO, gsum, trade_dt, t0):
    """
    V21.9.0 早上 06:00 美股極速重算模式（5 分鐘 → ~20 秒）：
    若為 06:00 晨間／開盤前時段，且既有 data/v21_latest.json 已是最新官方台股收盤日 (trade_dt)
    且已具備 V21.9.0 完整欄位（含大盤 60分K MA240），則不重抓 2,140 檔台股，
    直接用最新美股收盤價重算指標 03/04、全市場 V21 評分、首頁風險卡與每日報告。
    """
    if os.environ.get("FORCE_FULL") == "1" or NOW_TW.hour >= 14:
        return False
    latest_path = os.path.join(DATA_DIR, "v21_latest.json")
    rg_path = os.path.join(DATA_DIR, "taiex_regime_backtest.json")
    md_path = os.path.join(DATA_DIR, "V21_最新每日報告.md")
    if not (os.path.exists(latest_path) and os.path.exists(rg_path) and os.path.exists(md_path)):
        return False
    try:
        old_data = json.load(open(latest_path, "r", encoding="utf-8"))
        old_meta = old_data.get("meta") or {}
        old_stocks = old_data.get("stocks") or []
        if old_meta.get("date") != trade_dt or len(old_stocks) < 1500:
            return False
        if old_meta.get("version") != "V21.9.0" or not old_meta.get("taiex", {}).get("k60m") or not old_meta.get("breadth", {}).get("fullMarketScan") or not old_meta.get("sectorAnalysis") or ("pe" not in (old_stocks[0] or {})):
            return False
    except Exception:
        return False

    log(f"⚡ [極速晨間模式] 台股基準日 {trade_dt} 已是最新 V21.9.0 完整結構，僅重算最新美股收盤與連動分析！")
    us_impact = analyze_us_market_impact(gsum, trade_dt)
    log(f"  🇺🇸 最新美股連動（{us_impact['usDate']}）：{us_impact['headline']}（宏觀調整 {us_impact['scoreDelta']:+.1f} 分）")

    u10 = gsum.get("US10Y", {}).get("c", 4.5)
    twd = gsum.get("USDTWD", {}).get("c", 32.0)
    dxy = gsum.get("DXY", {}).get("c", 103.0)
    new_s03 = 3.5 if u10 < 3.8 else (2.5 if u10 < 4.5 else 1.5)
    s04_base = 3.5 if twd < 31.2 else (2.5 if twd < 32.5 else 1.5)
    new_s04 = round(max(0.5, min(4.0, s04_base + us_impact["scoreDelta"])), 1)

    inds = old_meta.get("indicators") or []
    old_macro = sum(float(x.get("sc", 0.0)) for x in inds if x.get("id") in ("01", "02", "03", "04"))
    for it in inds:
        if it.get("id") == "03":
            it["sc"] = new_s03
            it["note"] = f"Fed {MACRO['fed_rate']}%,美債10Y {u10}%"
        elif it.get("id") == "04":
            it["sc"] = new_s04
            it["note"] = f"DXY {dxy},台幣 {twd},美股連動{us_impact['impulsePct']:+.2f}%(費半{us_impact['soxChg']:+.2f}%/TSM{us_impact['tsmChg']:+.2f}%)"
    new_macro = round(sum(float(x.get("sc", 0.0)) for x in inds if x.get("id") in ("01", "02", "03", "04")), 1)
    macro_delta = round(new_macro - old_macro, 1)
    mkt_tot = round(sum(float(x.get("sc", 0.0)) for x in inds), 1)
    st_m, act_m = lbl(mkt_tot)

    # 同步平移全市場個股宏觀分與 V21 總分
    if abs(macro_delta) >= 0.05:
        for st in old_stocks:
            if isinstance(st.get("p5"), list) and len(st["p5"]) == 5:
                st["p5"][0] = new_macro
                st["s"] = round(min(100.0, max(0.0, sum(st["p5"]))), 1)
            else:
                st["s"] = round(min(100.0, max(0.0, float(st.get("s", 50.0)) + macro_delta)), 1)
        old_stocks.sort(key=lambda x: x.get("s", 0.0), reverse=True)

    # 更新 9 項全球指標清單
    global_list = []
    for k in ("DJI", "SP500", "NASDAQ", "SOX", "NVDA", "TSM", "US10Y", "DXY", "USDTWD"):
        if k in gsum:
            g = gsum[k]
            global_list.append({"k": k, "name": g["lb"], "sym": g["sym"], "val": g["c"], "chg": g["chg"], "dt": g["dt"]})

    # 更新 taiex_regime_backtest.json 中的美股風險卡片與倉位口徑
    rg = json.load(open(rg_path, "r", encoding="utf-8"))
    if isinstance(rg.get("current"), dict):
        rg["current"]["mktV21"] = mkt_tot
    if isinstance(rg.get("reboundWatch"), dict):
        rg["reboundWatch"]["syncedAt"] = NOW_TW.strftime("%Y-%m-%d %H:%M")
    alerts = [a for a in (rg.get("riskAlerts") or []) if "美股" not in str(a.get("tag", ""))]
    us_tag = "美股晨間預判" if us_impact.get("sessionMode") == "PRE_OPEN" else "美股連動分析"
    alerts.append({
        "level": us_impact.get("alertLevel", "warn"),
        "tag": us_tag,
        "title": us_impact["headline"],
        "detail": f"{us_impact['detail']} 應對策略：{us_impact['actionNote']}",
    })
    rg["riskAlerts"] = alerts

    pos_v21 = "70%～85%" if mkt_tot >= 80 else ("50%～65%" if mkt_tot >= 65 else "30%～45%")
    pos_rg = (rg.get("current") or {}).get("posCap") if rg.get("calibrated") else None
    pos, pos_tightened = pick_conservative_pos(pos_v21, pos_rg)
    pos_note = f"{pos}（依 {rg['current']['regimeName']} 風控上限覆核）" if pos_tightened else pos

    # 重建風險警示與策略
    old_ra = [x for x in (old_meta.get("warnings") or []) if not x.startswith("美股最新收盤") and not x.startswith("美債10Y") and not x.startswith("大盤 V21 僅") and not x.startswith("大盤處於")]
    new_ra = []
    if us_impact["tone"] in ("STRONG_BEAR", "MILD_BEAR"):
        new_ra.append(f"美股最新收盤（{us_impact['usDate']}）偏空：{us_impact['headline']}；{us_impact['estOpenNote']}")
    elif us_impact["tone"] == "STRONG_BULL":
        new_ra.append(f"美股最新收盤（{us_impact['usDate']}）強彈：{us_impact['headline']}；留意開高短線獲利賣壓不盲追。")
    if u10 >= 4.5:
        new_ra.append(f"美債10Y殖利率 {u10}% 偏高，壓抑高估值 AI 科技股。")
    new_ra.extend(old_ra)
    if pos_tightened:
        new_ra.append(f"大盤處於 {rg['current']['regimeName']}（風險 {rg['current']['riskLevel']}/5），總倉位上限強制收緊至 {pos}。")
    elif mkt_tot < 60:
        new_ra.append(f"大盤 V21 僅 {mkt_tot} 分（{st_m}），嚴控總倉位 {pos} 不追高。")
    if not new_ra:
        new_ra.append("系統風險可控，嚴守單筆 3% 停損紀律。")

    ts_now = NOW_TW.strftime("%Y-%m-%d %H:%M")
    old_meta["sessionLabel"] = us_impact["sessionLabel"]
    old_meta["usAnalysis"] = us_impact
    old_meta["marketRegime"] = rg
    old_meta["generatedAt"] = f"{ts_now} ({us_impact['sessionLabel']}・極速同步)"
    if isinstance(old_meta.get("breadth"), dict):
        old_meta["breadth"]["syncedAt"] = ts_now
    old_meta["marketScore"] = mkt_tot
    old_meta["marketState"] = st_m
    old_meta["marketAction"] = act_m
    old_meta["positionAdvice"] = pos
    old_meta["global"] = global_list
    old_meta["indicators"] = inds
    old_meta["warnings"] = new_ra
    old_meta["strategy"] = [
        f"【統一風控總倉位】建議持股上限嚴守 {pos_note}；開盤前 30 分鐘不市價追高。",
        f"【美股最新連動（{us_impact['usDate']}）】{us_impact['headline']} → {us_impact['actionNote']}",
        f"大盤年線 240MA 參考位階約 {old_meta.get('taiex', {}).get('ma240', 0):,} 點，站上月線比例 {old_meta.get('breadth', {}).get('above20ma', 0)}%。",
        "所有部位嚴守朱家泓 3% 停損與 60分K 20MA（小藍短刀）防守紀律，破線立即減碼退場。"
    ]

    with open(rg_path, "w", encoding="utf-8") as f:
        json.dump(rg, f, ensure_ascii=False, indent=2)
    with open(latest_path, "w", encoding="utf-8") as f:
        json.dump(
            {"meta": old_meta, "stocks": old_stocks, "sourceInfo": f"V21.9.0 晨間美股極速更新 {ts_now}（台股 {trade_dt}｜美股 {us_impact['usDate']}）"},
            f, ensure_ascii=False, separators=(",", ":")
        )

    # 同步刷新每日 Markdown 報告中的美股與評分區塊
    try:
        md_txt = open(md_path, "r", encoding="utf-8").read()
        stale_note = check_macro_stale(MACRO)
        sec1_lines = ["## 1｜全球經濟與美股"]
        for g in global_list:
            sec1_lines.append(f"- **{g['name']} (`{g['sym']}`)**：`{g['val']}`（`{g['chg']:+.2f}%`，`{g['dt']}`）")
        sec1_lines += [
            f"- **🇺🇸→🇹🇼 美股最新收盤連動預判（{us_impact['usDate']}｜{us_impact['sessionLabel']}）**：**{us_impact['headline']}**（已納入指標 04 評分 `{us_impact['scoreDelta']:+.1f}` 分）。{us_impact['estOpenNote']}",
            f"- **開盤應對建議**：{us_impact['actionNote']}",
            f"- **宏觀設定**：{MACRO['note']}；景氣 `{MACRO['ndc_score']}` 分（{MACRO['ndc_signal']}）、PMI `{MACRO['pmi']}%`、Fed `{MACRO['fed_rate']}%`。" + (f" {stale_note}" if stale_note else ""),
            "",
        ]
        md_txt = re.sub(
            r"\*\*美股最新基準日\*\*：.*?\*\*大盤 V21 總分\*\*：.*",
            f"**美股最新基準日**：`{us_impact['usDate']}`（{us_impact['sessionLabel']}・極速同步）｜**產出時間**：{ts_now}｜**有效樣本**：`{len(old_stocks)}` 檔｜**大盤 V21 總分**：**`{mkt_tot}/100`（{st_m}／{act_m}）**",
            md_txt,
            count=1,
        )
        md_txt = re.sub(r"## 1｜全球經濟與美股[\s\S]*?(?=## 2｜台股大盤趨勢)", "\n".join(sec1_lines) + "\n", md_txt, count=1)
        md_txt = re.sub(r"\| 03 \| Fed利率 \| 4 \| \*\*.*?\*\* \| .*? \|", f"| 03 | Fed利率 | 4 | **{new_s03}** | Fed {MACRO['fed_rate']}%,美債10Y {u10}% |", md_txt, count=1)
        md_txt = re.sub(r"\| 04 \| 匯率與美股連動 \| 4 \| \*\*.*?\*\* \| .*? \|", f"| 04 | 匯率與美股連動 | 4 | **{new_s04}** | DXY {dxy},台幣 {twd},美股連動{us_impact['impulsePct']:+.2f}%(費半{us_impact['soxChg']:+.2f}%/TSM{us_impact['tsmChg']:+.2f}%) |", md_txt, count=1)
        md_txt = re.sub(r"\| \*\*總計\*\* \| \*\*V21 綜合評分\*\* \| \*\*100\*\* \| \*\*.*?\*\* \| \*\*.*?\*\* \|", f"| **總計** | **V21 綜合評分** | **100** | **{mkt_tot}** | **{st_m} — {act_m}** |", md_txt, count=1)
        sec13_14 = "\n".join(
            ["## 13｜市場風險警示"] + [f"- {x}" for x in new_ra] + [
                "\n## 14｜隔日／開盤操作策略",
                f"- **統一建議總倉位**：**{pos_note}**；開盤前 30 分鐘不追高，鎖定突破 TOP3 與主升段 TOP10，回測日均價或 60分K 20MA 承接並嚴守 **3% 停損**。",
                f"- **美股最新連動應對（{us_impact['usDate']}）**：{us_impact['actionNote']}\n",
            ]
        )
        md_txt = re.sub(r"## 13｜市場風險警示[\s\S]*?(?=## 15｜模型預測與實際結果檢討)", sec13_14 + "\n", md_txt, count=1)
        al_lines = ["### 今日系統位階風險提醒"]
        for al in alerts:
            ic = "🚨" if al["level"] == "danger" else ("⚠️" if al["level"] == "warn" else "✅")
            al_lines.append(f"- {ic} **[{al['tag']}] {al['title']}**：{al['detail']}")
        md_txt = re.sub(r"### 今日系統位階風險提醒[\s\S]*$", "\n".join(al_lines), md_txt, count=1)
        with open(md_path, "w", encoding="utf-8") as f:
            f.write(md_txt)
    except Exception as e:
        log(f"  ⚠️ 晨間極速更新 MD 異常：{e}")

    send_push_notifications(old_meta, old_stocks)
    log(f"🎉 V21.9.0 晨間美股極速重算完成！（耗時 {time.time() - t0:.1f} 秒｜美股日 {us_impact['usDate']}｜大盤 V21 {mkt_tot}）")
    return True


def yf_global_quote(sym, dec=2):
    """精準抓取美股/美債/匯率最新收盤（採用交易所當地 gmtoffset 去重並結合 regularMarketPrice，避免美股收盤後同日重複或 UTC+8 換日誤差）"""
    qs = urllib.parse.quote(sym, safe="")
    for h in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        j = get_json(f"https://{h}/v8/finance/chart/{qs}?range=15d&interval=1d&events=history", 12)
        if not j:
            continue
        try:
            r0 = (j.get("chart", {}).get("result") or [None])[0]
            if not r0:
                continue
            meta = r0.get("meta") or {}
            off_sec = meta.get("gmtoffset")
            tz_ex = timezone(timedelta(seconds=int(off_sec))) if isinstance(off_sec, (int, float)) else timezone(timedelta(hours=-5))
            ts = r0.get("timestamp") or []
            cl = ((r0.get("indicators", {}).get("quote") or [{}])[0]).get("close") or []
            by_dt = {}
            for i, t in enumerate(ts):
                c = cl[i] if i < len(cl) else None
                if c is None or (isinstance(c, float) and math.isnan(c)) or c <= 0:
                    continue
                d_str = datetime.fromtimestamp(t, tz_ex).strftime("%Y-%m-%d")
                by_dt[d_str] = float(c)
            reg_px = meta.get("regularMarketPrice")
            reg_t = meta.get("regularMarketTime")
            latest_dt = max(by_dt.keys()) if by_dt else ""
            latest_c = by_dt.get(latest_dt, 0.0) if latest_dt else 0.0
            if reg_px is not None and float(reg_px) > 0:
                latest_c = float(reg_px)
                if reg_t:
                    reg_dt = datetime.fromtimestamp(int(reg_t), tz_ex).strftime("%Y-%m-%d")
                    if (not latest_dt) or reg_dt >= latest_dt:
                        latest_dt = reg_dt
                if latest_dt:
                    by_dt[latest_dt] = latest_c
            if not latest_c or latest_c <= 0 or not latest_dt:
                continue
            prev_dts = sorted(d for d in by_dt.keys() if d < latest_dt and by_dt[d] > 0)
            prev_c = by_dt[prev_dts[-1]] if prev_dts else float(meta.get("previousClose") or meta.get("chartPreviousClose") or 0.0)
            chg = (latest_c - prev_c) / prev_c * 100.0 if prev_c and prev_c > 0 else 0.0
            return {"dt": latest_dt, "c": round(latest_c, dec), "chg": round(chg, 2)}
        except Exception:
            continue
    return None


def yf_ohlcv(sym, rng="2y", iv="1d"):
    qs = urllib.parse.quote(sym, safe="")
    for h in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        j = get_json(f"https://{h}/v8/finance/chart/{qs}?range={rng}&interval={iv}&events=history", 12)
        if not j:
            continue
        try:
            r0 = (j.get("chart", {}).get("result") or [None])[0]
            if not r0:
                continue
            ts = r0.get("timestamp") or []
            q = (r0.get("indicators", {}).get("quote") or [{}])[0]
            op, hi, lo, cl, vo = q.get("open") or [], q.get("high") or [], q.get("low") or [], q.get("close") or [], q.get("volume") or []
            rows = []
            fmt = "%Y-%m-%d %H:%M" if iv != "1d" else "%Y-%m-%d"
            for i, t in enumerate(ts):
                c = cl[i] if i < len(cl) else None
                if c is None or (isinstance(c, float) and math.isnan(c)) or c <= 0:
                    continue
                o = op[i] if i < len(op) and op[i] is not None else c
                hh = hi[i] if i < len(hi) and hi[i] is not None else max(o, c)
                ll = lo[i] if i < len(lo) and lo[i] is not None else min(o, c)
                v = vo[i] if i < len(vo) and vo[i] is not None else 0.0
                dt_str = datetime.fromtimestamp(t, TZ_TW).strftime(fmt)
                rows.append((dt_str, float(o), float(hh), float(ll), float(c), float(v)))
            if rows:
                return rows
        except Exception:
            continue
    return []


def upsert_daily_bar(rows, bar, explicit_date=True):
    if not bar or not bar[0] or not bar[4] or bar[4] <= 0:
        return rows
    dt, o, h, l, c, v = bar
    o = float(o) if (o and o > 0) else float(c)
    c = float(c)
    h = max(float(h) if (h and h > 0) else c, o, c)
    l = min(float(l) if (l and l > 0) else c, o, c)
    v = float(v or 0.0)
    if (not explicit_date) and rows:
        last = rows[-1]
        if last[0][:10] < dt and abs(last[4] - c) < 1e-6 and abs(last[1] - o) < 1e-6 and abs(last[2] - h) < 1e-6 and abs(last[3] - l) < 1e-6:
            return rows
    out = [r for r in (rows or []) if r[0][:10] != dt]
    out.append((dt, o, h, l, c, v))
    out.sort(key=lambda x: x[0])
    return out


def normalize_taiex_vol(raw_vol, hist_rows):
    if not raw_vol or raw_vol <= 0:
        return 0.0
    vols = sorted(r[5] for r in (hist_rows or [])[-30:] if r[5] and r[5] > 0)
    if not vols:
        return float(raw_vol)
    med = vols[len(vols) // 2]
    ratio = raw_vol / max(med, 1.0)
    if ratio > 500:
        return float(raw_vol) / 1000.0
    if ratio > 50:
        return float(raw_vol) / 100.0
    return float(raw_vol)


def patch_official_indices(gsum, gfr):
    official_dt = None
    ohlc_map, vol_map, chg_map = {}, {}, {}

    mi5 = get_json("https://www.twse.com.tw/rwd/zh/indicesReport/MI_5MINS_HIST?response=json", 12)
    if isinstance(mi5, dict) and mi5.get("stat") == "OK" and mi5.get("data"):
        for row in mi5["data"]:
            if len(row) >= 5:
                dt = parse_roc_date(row[0])
                o, h, l, c = sf(row[1]), sf(row[2]), sf(row[3]), sf(row[4])
                if dt and c and c > 0:
                    ohlc_map[dt] = (o or c, h or c, l or c, c)

    fmtqik = get_json("https://www.twse.com.tw/rwd/zh/afterTrading/FMTQIK?response=json", 12)
    if isinstance(fmtqik, dict) and fmtqik.get("stat") == "OK" and fmtqik.get("data"):
        for row in fmtqik["data"]:
            if len(row) >= 6:
                dt = parse_roc_date(row[0])
                vol = sf(row[1], 0.0)
                cl = sf(row[4])
                ch = sf(row[5], 0.0)
                if dt and cl and cl > 0:
                    vol_map[dt] = vol
                    chg_map[dt] = ch
                    if dt not in ohlc_map:
                        prev_cl = cl - ch if (cl - ch) > 0 else cl
                        ohlc_map[dt] = (prev_cl, max(prev_cl, cl), min(prev_cl, cl), cl)

    if not ohlc_map:
        mi = get_json("https://openapi.twse.com.tw/v1/exchangeReport/MI_INDEX", 12)
        if isinstance(mi, list):
            for it in mi:
                nm = str(pick_val(it, ["指數", "Index", "Name"]) or "")
                if "發行量加權股價指數" in nm and "未含" not in nm:
                    dt = parse_roc_date(pick_val(it, ["日期", "Date"])) or TODAY
                    cl = sf(pick_val(it, ["收盤指數", "Close"]))
                    ch = sf(pick_val(it, ["漲跌點數", "Change"]), 0.0)
                    if "-" in str(pick_val(it, ["漲跌", "Dir"]) or "") and ch > 0:
                        ch = -ch
                    if cl and cl > 0:
                        prev_cl = cl - ch if (cl - ch) > 0 else cl
                        ohlc_map[dt] = (prev_cl, max(prev_cl, cl), min(prev_cl, cl), cl)
                        chg_map[dt] = ch
                    break

    if ohlc_map:
        tx_hist = list(gfr.get("TAIEX", []))
        prev_vol_by_dt = {r[0][:10]: r[5] for r in tx_hist if r[5] and r[5] > 0}
        dts = sorted(ohlc_map.keys())
        last_dt = dts[-1]
        for dt in dts:
            o, h, l, cl = ohlc_map[dt]
            raw_v = vol_map.get(dt, 0.0)
            nv = normalize_taiex_vol(raw_v, tx_hist) if raw_v and raw_v > 0 else prev_vol_by_dt.get(dt, 0.0)
            tx_hist = upsert_daily_bar(tx_hist, (dt, o, h, l, cl, nv), explicit_date=True)
        # 嚴格封鎖盤中未結算 K 棒污染（裁切至官方已結算基準日 <= last_dt）
        tx_hist = [r for r in tx_hist if r[0][:10] <= last_dt]
        gfr["TAIEX"] = tx_hist
        last_dt = dts[-1]
        official_dt = last_dt
        last_cl = ohlc_map[last_dt][3]
        last_ch = chg_map.get(last_dt)
        if last_ch is None and len(tx_hist) >= 2:
            last_ch = tx_hist[-1][4] - tx_hist[-2][4]
        last_ch = last_ch or 0.0
        prev_cl = last_cl - last_ch
        chg_pct = (last_ch / prev_cl * 100.0) if prev_cl > 0 else 0.0
        gsum["TAIEX"] = {"lb": "加權指數", "sym": "^TWII(TWSE)", "dt": last_dt, "c": round(last_cl, 2), "chg": round(chg_pct, 2)}
        log(f"  🔧 官方校正加權指數：{last_cl:,.2f}（{chg_pct:+.2f}%，基準日 {last_dt}）")

    for url in (
        "https://www.tpex.org.tw/openapi/v1/tpex_index",
        "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_index",
    ):
        arr = get_json(url, 12)
        if isinstance(arr, list) and arr:
            parsed = []
            for it in arr:
                dt = parse_roc_date(pick_val(it, ["Date", "日期"]))
                cl = sf(pick_val(it, ["Close", "收盤", "指數", "Index"]))
                ch = sf(pick_val(it, ["Change", "漲跌", "Diff"]))
                op = sf(pick_val(it, ["Open", "開盤"]), cl)
                hi = sf(pick_val(it, ["High", "最高"]), cl)
                lo = sf(pick_val(it, ["Low", "最低"]), cl)
                if dt and cl and cl > 0:
                    parsed.append((dt, op, hi, lo, cl, ch))
            if parsed:
                parsed.sort(key=lambda x: x[0])
                otc_hist = list(gfr.get("OTC", []))
                for r in parsed:
                    otc_hist = upsert_daily_bar(otc_hist, (r[0], r[1], r[2], r[3], r[4], 0.0), explicit_date=True)
                otc_last_dt = parsed[-1][0]
                otc_hist = [r for r in otc_hist if r[0][:10] <= (official_dt or otc_last_dt)]
                gfr["OTC"] = otc_hist
                dt, _, _, _, cl, ch = parsed[-1]
                if ch is None and len(parsed) >= 2:
                    ch = cl - parsed[-2][4]
                ch = ch or 0.0
                prev_cl = cl - ch
                chg_pct = (ch / prev_cl * 100.0) if prev_cl > 0 else 0.0
                gsum["OTC"] = {"lb": "櫃買指數", "sym": "TPEx官方", "dt": dt, "c": round(cl, 2), "chg": round(chg_pct, 2)}
                if not official_dt:
                    official_dt = dt
                log(f"  🔧 官方校正櫃買指數：{cl:,.2f}（{chg_pct:+.2f}%，基準日 {dt}）")
                break

    return official_dt or gsum.get("TAIEX", {}).get("dt") or TODAY


def parse_margin_delta(it: dict):
    prev_b = sf(pick_val(it, ["融資前日餘額", "MarginPurchasePreBalance", "MarginPurchaseYesterdayBalance", "PreBalance"]))
    curr_b = sf(pick_val(it, ["融資今日餘額", "MarginPurchaseBalance", "MarginPurchaseTodayBalance", "TodayBalance"]))
    if prev_b is not None and curr_b is not None:
        return curr_b - prev_b
    buy = sf(pick_val(it, ["融資買進", "MarginPurchaseBuy", "Buy"]))
    sell = sf(pick_val(it, ["融資賣出", "MarginPurchaseSell", "Sell"]))
    repay = sf(pick_val(it, ["融資現金償還", "MarginPurchaseCashRepayment", "CashRedemption"]), 0.0)
    if buy is not None and sell is not None:
        return buy - sell - repay
    return None


def parse_taifex_foreign_tx(tf_list):
    if not isinstance(tf_list, list):
        return {}
    for it in tf_list:
        if not isinstance(it, dict):
            continue
        vals_str = " ".join(str(v) for v in it.values())
        code_v = str(pick_val(it, ["ContractCode", "商品代號", "契約代號"]) or "").strip().upper()
        if ("臺股期貨" in vals_str or "台股期貨" in vals_str or code_v in ("TX", "TXF")) and "小型" not in vals_str and "微型" not in vals_str and ("外資" in vals_str or "FINI" in vals_str.upper()):
            net_v = sf(pick_val(it, ["未平倉餘額多空淨額口數", "未平倉多空淨額口數", "OpenInterestNetContracts", "NetOpenInterestContracts", "NetOpenInterestLot", "NetOI"]))
            long_v = sf(pick_val(it, ["未平倉餘額多方口數", "未平倉多方口數", "OpenInterestLongPositionContracts", "LongOpenInterestContracts", "LongOpenInterestLot"]))
            short_v = sf(pick_val(it, ["未平倉餘額空方口數", "未平倉空方口數", "OpenInterestShortPositionContracts", "ShortOpenInterestContracts", "ShortOpenInterestLot"]))
            if net_v is None and long_v is not None and short_v is not None:
                net_v = long_v - short_v
            if net_v is not None:
                return {"dt": parse_roc_date(pick_val(it, ["日期", "Date"])) or TODAY, "net": int(net_v), "l": int(long_v or 0), "s": int(short_v or 0)}
    return {}


def sma(vals, n):
    out = [None] * len(vals)
    if len(vals) < n:
        return out
    s = sum(vals[:n])
    out[n - 1] = s / n
    for i in range(n, len(vals)):
        s += vals[i] - vals[i - n]
        out[i] = s / n
    return out


def ema(vals, sp):
    if not vals:
        return []
    a = 2.0 / (sp + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(a * v + (1.0 - a) * out[-1])
    return out


def stds(vals):
    n = len(vals)
    if n < 2:
        return 0.0
    m = sum(vals) / n
    return math.sqrt(sum((x - m) ** 2 for x in vals) / (n - 1))


def calc_tech(rows, tx_ret):
    if len(rows) < 65:
        return None
    op = [r[1] for r in rows]
    hi = [r[2] for r in rows]
    lo = [r[3] for r in rows]
    cl = [r[4] for r in rows]
    vo = [r[5] for r in rows]
    c, pc = cl[-1], cl[-2]
    if c <= 0 or pc <= 0:
        return None
    chg = (c - pc) / pc * 100.0
    lots = int(vo[-1] // 1000)

    def rn(n):
        if len(cl) <= n:
            return None
        b = cl[-1 - n]
        return ((c / b) - 1.0) * 100.0 if b > 0 else None

    r20, r60, r120 = rn(20), rn(60), rn(120)
    rs20 = r20 - tx_ret.get(20, 0.0) if r20 is not None else None
    rs60 = r60 - tx_ret.get(60, 0.0) if r60 is not None else None
    rs120 = r120 - tx_ret.get(120, 0.0) if r120 is not None else None
    wrs = [x for x in (rs20 * 0.45 if rs20 is not None else None, rs60 * 0.35 if rs60 is not None else None, rs120 * 0.20 if rs120 is not None else None) if x is not None]
    rs_raw = sum(wrs) / len(wrs) if wrs else 0.0

    ma5, ma10, ma13, ma20, ma53, ma60, ma120, ma240 = (
        sma(cl, 5), sma(cl, 10), sma(cl, 13), sma(cl, 20), sma(cl, 53), sma(cl, 60), sma(cl, 120), sma(cl, 240)
    )
    m5, m10, m20, m60, m120, m240 = ma5[-1], ma10[-1], ma20[-1], ma60[-1], ma120[-1], ma240[-1]
    m20p = ma20[-5] if len(ma20) >= 5 and ma20[-5] else m20
    m20sl = ((m20 - m20p) / m20p * 100.0) if m20p > 0 else 0.0
    ma_sc = (3.0 if c > m5 > m10 > m20 else (1.5 if c > m20 else 0.0)) + (2.0 if (m20 > m60 and m20sl > 0) else 0.0) + (1.0 if (m120 and c > m120) else 0.0) + (1.0 if (m240 and c > m240) else 0.0)

    e12, e26 = ema(cl, 12), ema(cl, 26)
    dif = [a - b for a, b in zip(e12, e26)]
    dea = ema(dif, 9)
    hist = [a - b for a, b in zip(dif, dea)]
    macd_sc = (1.5 if (dif[-1] > 0 and dea[-1] > 0) else 0.0) + (1.5 if hist[-1] > 0 else 0.0) + (1.0 if hist[-1] > hist[-2] else 0.0)

    kv, dv = 50.0, 50.0
    kv_prev, dv_prev = 50.0, 50.0
    for idx in range(max(8, len(cl) - 30), len(cl)):
        kv_prev, dv_prev = kv, dv
        l9, h9 = min(lo[idx - 8:idx + 1]), max(hi[idx - 8:idx + 1])
        rsv = ((cl[idx] - l9) / (h9 - l9) * 100.0) if h9 > l9 else 50.0
        kv = (2 / 3) * kv + (1 / 3) * rsv
        dv = (2 / 3) * dv + (1 / 3) * kv
    df14 = [cl[i] - cl[i - 1] for i in range(len(cl) - 14, len(cl))]
    ag = sum(x for x in df14 if x > 0) / 14.0
    al = sum(-x for x in df14 if x < 0) / 14.0
    rsi = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    kd_sc = (1.5 if (kv > dv and 30 <= kv <= 85) else 0.0) + (1.5 if 50 <= rsi <= 78 else (0.8 if rsi > 78 else 0.0))

    sd20 = stds(cl[-20:])
    bbu = m20 + 2 * sd20
    bbw = (4 * sd20 / m20 * 100.0) if m20 > 0 else 0.0
    pbbw = (4 * stds(cl[-30:-10]) / ma20[-10] * 100.0) if (len(cl) >= 30 and ma20[-10]) else bbw
    atr = sum(max(hi[i] - lo[i], abs(hi[i] - cl[i - 1]), abs(lo[i] - cl[i - 1])) for i in range(len(cl) - 14, len(cl))) / 14.0
    bb_sc = 3.0 if (c > m20 and c >= bbu * 0.98 and bbw > pbbw) else (2.4 if (c > m20 and bbw < 12.0) else 1.0)

    v5, v20 = sum(vo[-5:]) / 5.0, sum(vo[-20:]) / 20.0
    vr = (vo[-1] / v20) if v20 > 0 else 1.0
    v_sc = 5.0 if (chg > 1.5 and vr >= 1.5) else (3.8 if (chg > 0 and v5 > v20) else (0.5 if (chg < -2.0 and vr >= 1.8) else 1.5))

    gap_t, gap_sc = "無明顯缺口", 2.0
    for lb in range(1, min(6, len(cl) - 1)):
        ix = len(cl) - lb
        ph, pl, cll, chh = hi[ix - 1], lo[ix - 1], lo[ix], hi[ix]
        if cll > ph * 1.003:
            ma_l = min(lo[ix:])
            gs = cll - ph
            fp = min(100.0, round(max(0.0, cll - ma_l) / gs * 100.0, 1)) if gs > 0 else 0.0
            sup = round(ph, 2)
            if fp == 0:
                gap_t, gap_sc = f"向上突破缺口(未回補,支撐{sup})", (4.0 if vr >= 1.2 else 3.3)
            elif fp < 50:
                gap_t, gap_sc = f"向上缺口(回補{fp}%,支撐{sup})", 3.0
            else:
                gap_t, gap_sc = f"向上缺口回補({fp}%)", 1.8
            break
        elif chh < pl * 0.997:
            gap_t, gap_sc = f"向下缺口(壓力{round(pl, 2)})", 0.8
            break

    hh = max(hi[-10:]) > max(hi[-25:-10])
    hl = min(lo[-10:]) > min(lo[-25:-10])
    lh = max(hi[-10:]) < max(hi[-25:-10])
    ll = min(lo[-10:]) < min(lo[-25:-10])
    zhu = bool((c > m5 > m10 > m20) and (m20sl > 0) and hh and hl)
    zhu_bear = bool((c < m5 < m10 < m20) and (m20sl < 0) and lh and ll)
    zhu_dir = 1 if zhu else (-1 if zhu_bear else 0)
    bias20 = round(((c / m20) - 1.0) * 100.0, 2) if m20 and m20 > 0 else 0.0
    pat_sc = 3.5 if zhu else (2.2 if (c > m20 and hl) else 1.0)

    tc = cl[-250:]
    dr = [(tc[i] - tc[i - 1]) / tc[i - 1] for i in range(1, len(tc)) if tc[i - 1] > 0]
    avol = stds(dr) * math.sqrt(252) * 100.0 if len(dr) > 20 else 35.0
    pk, mdd = tc[0], 0.0
    for px in tc:
        if px > pk:
            pk = px
        dd = (px / pk - 1.0) * 100.0
        if dd < mdd:
            mdd = dd

    vs20 = sum(vo[-20:])
    vwap = sum(px * vl for px, vl in zip(cl[-20:], vo[-20:])) / vs20 if vs20 > 0 else m20
    sl = round(c * 0.97, 2)
    t1 = round(c + max(c * 0.10, 2.5 * atr), 2)
    t2 = round(c + max(c * 0.20, 4.5 * atr), 2)
    rr = round((t1 - c) / max(c - sl, 0.01), 2)
    r_sc = 3.8 if (avol <= 45 and abs(mdd) <= 30 and rr >= 2.5) else (2.8 if (avol <= 60 and rr >= 2.0) else (1.2 if (avol > 75 or abs(mdd) > 45) else 2.0))

    # V21.9.1 真實日K多日「股價反轉買入」技術型態偵測（破底翻／站回均線／KD金叉／MACD翻紅）
    o_today = op[-1] if op[-1] > 0 else pc
    m5_prev = ma5[-2] if len(ma5) >= 2 and ma5[-2] else m5
    m20_prev = ma20[-2] if len(ma20) >= 2 and ma20[-2] else m20
    hi20 = max(hi[-20:])
    lo5 = min(lo[-5:])
    pullback_pct = round(((hi20 - lo5) / hi20) * 100.0, 2) if hi20 > 0 else 0.0
    had_pullback = (pullback_pct >= 4.0) or (pc <= m20_prev * 1.008) or (pc <= m5_prev * 1.005) or (len(cl) >= 3 and cl[-2] < cl[-3])
    reclaim_ma20 = bool(m20_prev > 0 and pc <= m20_prev * 1.006 and c > m20)
    reclaim_ma5 = bool(m5_prev > 0 and pc <= m5_prev * 1.005 and c > m5 and c >= o_today)
    lower_shadow_flip = bool(lo[-1] <= lo[-2] * 1.003 and c > pc and c > o_today)
    bull_candle = bool(c >= o_today * 0.996 and chg >= 0.8)
    kd_golden = bool((kv > dv and kv_prev <= dv_prev and kv <= 68) or (kv > dv and kv > kv_prev + 2.0 and kv <= 55))
    macd_turn = bool(hist[-1] > hist[-2] and ((hist[-1] > 0 >= hist[-2]) or (hist[-2] < 0 and hist[-1] > hist[-2] * 0.72)))
    vol_expand = bool(vr >= 1.2 or (vo[-2] > 0 and vo[-1] >= vo[-2] * 1.25))

    rev_tech_sc = 0
    rev_tech_reasons = []
    if had_pullback and bull_candle and (-6.0 <= bias20 <= 6.5):
        if reclaim_ma20:
            rev_tech_sc += 28
            rev_tech_reasons.append("破底翻站回20MA月線")
        elif reclaim_ma5:
            rev_tech_sc += 18
            rev_tech_reasons.append("帶紅K重返5MA")
        elif c > m20 and bias20 <= 4.0:
            rev_tech_sc += 14
            rev_tech_reasons.append("回測月線支撐轉強")
        if lower_shadow_flip:
            rev_tech_sc += 10
            rev_tech_reasons.append("下影線破底翻紅")
        if vol_expand:
            rev_tech_sc += 14
            rev_tech_reasons.append(f"量能放大({round(vr, 2)}x)")
        if kd_golden:
            rev_tech_sc += 12
            rev_tech_reasons.append(f"KD低檔轉強({round(kv, 0):.0f}/{round(dv, 0):.0f})")
        if macd_turn:
            rev_tech_sc += 10
            rev_tech_reasons.append("MACD柱體翻揚")
        if gap_t.startswith("向上突破缺口"):
            rev_tech_sc += 10
            rev_tech_reasons.append("向上跳空突破")

    return {
        "dt": rows[-1][0][:10],
        "price": round(c, 2), "chg": round(chg, 2), "lots": lots, "vr": round(vr, 2),
        "rs20": round(rs20, 1) if rs20 is not None else None, "rs60": round(rs60, 1) if rs60 is not None else None, "rs_raw": rs_raw,
        "ma5": round(m5, 2), "ma20": round(m20, 2), "ma_sc": round(ma_sc, 2), "macd_sc": round(macd_sc, 2),
        "k": round(kv, 1), "d": round(dv, 1), "rsi": round(rsi, 1), "kd_sc": round(kd_sc, 2),
        "bbw": round(bbw, 2), "atr": round(atr, 2), "bb_sc": round(bb_sc, 2), "v_sc": round(v_sc, 2),
        "gap_t": gap_t, "gap_sc": round(gap_sc, 2), "zhu": zhu, "zhu_bear": zhu_bear, "zhu_dir": zhu_dir, "m20sl": round(m20sl, 2), "bias20": bias20, "pat_sc": round(pat_sc, 2),
        "vwap": round(vwap, 2), "avol": round(avol, 1), "mdd": round(mdd, 1),
        "sl": sl, "t1": t1, "t2": t2, "rr": rr, "r_sc": round(r_sc, 2),
        "rev_tech_sc": rev_tech_sc, "rev_tech_reasons": rev_tech_reasons, "pullback_pct": pullback_pct,
        "m53": round(ma53[-1], 2) if ma53[-1] else None,
        "b53": round(((c / ma53[-1]) - 1.0) * 100.0, 2) if (ma53[-1] and ma53[-1] > 0) else None,
        "fresh240_px": bool(
            ma53[-1] and ma53[-1] > 0 and c >= ma53[-1] and ((c / ma53[-1]) - 1.0) * 100.0 <= 6.5
            and c >= m5 and (ma13[-1] is None or c >= ma13[-1])
            and any(cl[j] < ma53[j] for j in range(max(53, len(cl) - 5), len(cl) - 1) if ma53[j])
        ),
        "near240_px": bool(
            ma53[-1] and ma53[-1] > 0 and -2.5 <= ((c / ma53[-1]) - 1.0) * 100.0 < 0.0
            and c >= m5 and chg > 0
        ),
        "cross_days_px": next(
            (len(cl) - 1 - j for j in range(len(cl) - 1, max(53, len(cl) - 6), -1)
             if ma53[j] and ma53[j - 1] and cl[j] >= ma53[j] and cl[j - 1] < ma53[j - 1]),
            None
        )
    }


def check_60m(tk, max_dt=None):
    rows = yf_ohlcv(tk, "6mo", "60m")
    if max_dt and rows:
        clipped = [r for r in rows if r[0][:10] <= max_dt]
        if len(clipped) >= 245:
            rows = clipped
    if len(rows) < 245:
        return None
    cl = [r[4] for r in rows]
    m20, m60, m240 = sma(cl, 20), sma(cl, 60), sma(cl, 240)
    c, b20, b60, b240 = cl[-1], m20[-1], m60[-1], m240[-1]
    if None in (b20, b60, b240, m20[-4], m60[-4], m240[-4]) or b240 <= 0:
        return None
    ok = (c > b20 > b60 > b240) and (b20 > m20[-4]) and (b60 > m60[-4]) and (b240 > m240[-4])
    bear_ok = (c < b20 < b60 < b240) and (b20 < m20[-4]) and (b60 < m60[-4]) and (b240 < m240[-4])
    b60_dir = 1 if ok else (-1 if bear_ok else 0)
    sl20 = round(((b20 / m20[-4]) - 1.0) * 100.0, 2) if m20[-4] > 0 else 0.0
    sl240 = round(((b240 / m240[-4]) - 1.0) * 100.0, 3) if m240[-4] > 0 else 0.0
    bias20 = round(((c / b20) - 1.0) * 100.0, 2) if b20 > 0 else 0.0
    bias240 = round(((c / b240) - 1.0) * 100.0, 2)

    daily_60m = {}
    for idx in range(243, len(rows)):
        a20, a60, a240 = m20[idx], m60[idx], m240[idx]
        p20, p60, p240 = m20[idx - 3], m60[idx - 3], m240[idx - 3]
        if None in (a20, a60, a240, p20, p60, p240) or a20 <= 0 or p20 <= 0:
            continue
        px = cl[idx]
        d_str = rows[idx][0][:10]
        is_b = (px > a20 > a60 > a240) and (a20 > p20) and (a60 > p60) and (a240 > p240)
        is_s = (px < a20 < a60 < a240) and (a20 < p20) and (a60 < p60) and (a240 < p240)
        daily_60m[d_str] = {
            "dir": 1 if is_b else (-1 if is_s else 0),
            "m20": round(a20, 2),
            "m240": round(a240, 2),
            "bias20": round(((px / a20) - 1.0) * 100.0, 2),
            "slope20": round(((a20 / p20) - 1.0) * 100.0, 2),
        }

    # V21.9.3 三刀流剛突破 60分K 240MA 精準偵測（回溯近 15 根 60分K ≈ 3 交易日）
    cross_bars_ago = None
    for j in range(len(rows) - 1, max(240, len(rows) - 16), -1):
        if m240[j] and m240[j - 1] and cl[j] >= m240[j] and cl[j - 1] < m240[j - 1]:
            cross_bars_ago = (len(rows) - 1 - j) + 1
            break
    # 也檢查是否剛形成三刀多頭（先前 1~10 根內尚未成三刀多頭）
    trio_just_formed = False
    if ok:
        for j in range(max(243, len(rows) - 11), len(rows) - 1):
            a20, a60, a240 = m20[j], m60[j], m240[j]
            if None in (a20, a60, a240) or not (cl[j] > a20 > a60 > a240):
                trio_just_formed = True
                break
    fresh_cross_240 = bool(cross_bars_ago is not None and c >= b240 and 0.0 <= bias240 <= 7.0)
    near_240 = bool(-2.5 <= bias240 < 0.0 and c >= b20 and sl20 > 0)
    if ok and (fresh_cross_240 or (trio_just_formed and 0.0 <= bias240 <= 6.5) or (0.0 <= bias240 <= 4.0)):
        blade240_stage = 3  # ⚔️ 三刀多頭・剛破240MA起漲
    elif fresh_cross_240 and c >= b20:
        blade240_stage = 2  # ⚡ 剛突破60K 240MA・蓄勢三刀
    elif near_240:
        blade240_stage = 1  # 🔍 貼近60K 240MA・待突破
    else:
        blade240_stage = 0

    return {
        "ok": ok, "bear_ok": bear_ok, "dir": b60_dir,
        "m20": round(b20, 2), "m60": round(b60, 2), "m240": round(b240, 2),
        "slope20": sl20, "slope240": sl240, "bias20": bias20, "bias240": bias240, "daily_60m": daily_60m,
        "crossBarsAgo": cross_bars_ago, "trioJustFormed": trio_just_formed,
        "blade240Stage": blade240_stage,
        "bars": [{"t": r[0][5:], "o": round(r[1], 2), "h": round(r[2], 2), "l": round(r[3], 2), "c": round(r[4], 2), "v": int(r[5] // 1000)} for r in rows[-340:]]
    }


def run_dual_backtest_2000(stocks, daily_cache_mem, k60_state_mem, trade_dt, tx_rw=None, mkt_tot=50.0, max_stocks=2000, k60_budget_sec=210):
    """
    V21.7.1 雙流共振（朱家泓日K × 60分K三刀流）全市場 2,000 檔近 3 個月「實戰精準微調」回測引擎
    ================================================================================
    V21.7.1 兩大精準升級：
    1. 【多空截止日獨立計算】：
       - 看漲多頭波段保留 10 交易日結算（cutoff = len - 11），保留反洗盤 buf15 大波段盈虧比。
       - 看跌空頭急跌獨立使用 5 交易日結算（cutoff = len - 6），不再被多頭切掉最新一週盤勢。
    2. 【大盤 20MA 順風 / 逆風對照組 (bullByMarketRegime)】：
       - 自動拆分「大盤站上月線 (tx_abv=True) 做多」vs.「大盤跌破月線 (tx_abv=False) 做多」
         各自的觸發筆數、勝率、單筆均淨報與獲利因子 (PF)，精準驗證大盤翻多後的爆發力。
    ================================================================================
    """
    COST_PCT = 0.4425
    HOLD_BULL = 10      # 多頭波段持有上限：10 交易日
    HOLD_BEAR = 5       # 空頭急跌持有上限：5 交易日
    LOOKBACK_DAYS = 63  # 近 3 個月交易日

    # 建立大盤零前視日期對照表（20日漲幅與大盤是否站上 20MA）
    tx_map = {}
    if tx_rw and len(tx_rw) >= 25:
        tx_cl = [r[4] for r in tx_rw]
        tx_ma20 = sma(tx_cl, 20)
        for i in range(20, len(tx_rw)):
            d_str = tx_rw[i][0][:10]
            r20 = ((tx_cl[i] / tx_cl[i - 20]) - 1.0) * 100.0 if tx_cl[i - 20] > 0 else 0.0
            tx_map[d_str] = {
                "r20": r20,
                "above20": bool(tx_ma20[i] and tx_cl[i] > tx_ma20[i]),
            }

    valid_eq = [
        s for s in stocks
        if s.get("tp") != "ETF" and s["code"] in daily_cache_mem and len(daily_cache_mem[s["code"]]) >= 100
    ]
    valid_etf = [
        s for s in stocks
        if s.get("tp") == "ETF" and s["code"] in daily_cache_mem and len(daily_cache_mem[s["code"]]) >= 100
    ]
    valid_eq.sort(key=lambda x: x.get("lots", 0), reverse=True)
    valid_etf.sort(key=lambda x: x.get("lots", 0), reverse=True)
    picked = (valid_eq + valid_etf)[:max_stocks]

    bull_start_seen, bull_end_seen = "9999-99-99", "0000-00-00"
    bear_start_seen, bear_end_seen = "9999-99-99", "0000-00-00"
    stock_candidates = {}

    for s in picked:
        code = s["code"]
        bars = daily_cache_mem.get(code, [])
        if len(bars) < 100:
            continue
        cl = [b["c"] for b in bars]
        hi = [b["h"] for b in bars]
        lo = [b["l"] for b in bars]
        vo = [b["v"] for b in bars]
        ma5 = sma(cl, 5)
        ma10 = sma(cl, 10)
        ma13 = sma(cl, 13)
        ma20 = sma(cl, 20)
        ma53 = sma(cl, 53)

        # 多空獨立窗口：多頭需預留 10 日結算、空頭僅需預留 5 日結算
        end_bull = len(bars) - HOLD_BULL - 1
        start_bull = max(58, end_bull - LOOKBACK_DAYS)
        end_bear = len(bars) - HOLD_BEAR - 1
        start_bear = max(58, end_bear - LOOKBACK_DAYS)

        if start_bull >= end_bull or start_bear >= end_bear:
            continue

        if bars[start_bull]["t"] < bull_start_seen:
            bull_start_seen = bars[start_bull]["t"]
        if bars[end_bull]["t"] > bull_end_seen:
            bull_end_seen = bars[end_bull]["t"]
        if bars[start_bear]["t"] < bear_start_seen:
            bear_start_seen = bars[start_bear]["t"]
        if bars[end_bear]["t"] > bear_end_seen:
            bear_end_seen = bars[end_bear]["t"]

        scan_start = min(start_bull, start_bear)
        scan_end = max(end_bull, end_bear)

        hits = []
        for t in range(scan_start, scan_end + 1):
            c = cl[t]
            m5, m10, m13, m20, m53 = ma5[t], ma10[t], ma13[t], ma20[t], ma53[t]
            m20p = ma20[t - 4]
            if None in (m5, m10, m13, m20, m53, m20p) or c <= 0 or m20 <= 0 or m20p <= 0 or m5 <= 0:
                continue

            m20sl = (m20 / m20p - 1.0) * 100.0
            hh = max(hi[t - 9:t + 1]) > max(hi[t - 24:t - 9])
            hl = min(lo[t - 9:t + 1]) > min(lo[t - 24:t - 9])
            lh = max(hi[t - 9:t + 1]) < max(hi[t - 24:t - 9])
            ll = min(lo[t - 9:t + 1]) < min(lo[t - 24:t - 9])

            zhu_bull = (start_bull <= t <= end_bull) and (c > m5 > m10 > m20) and (m20sl > 0) and hh and hl
            zhu_bear = (start_bear <= t <= end_bear) and (c < m5 < m10 < m20) and (m20sl < 0) and lh and ll
            if not zhu_bull and not zhu_bear:
                continue

            v5_avg = sum(vo[t - 5:t]) / 5.0
            vr = round(vo[t] / v5_avg, 2) if v5_avg > 0 else 1.0
            st_r20 = ((c / cl[t - 20]) - 1.0) * 100.0 if cl[t - 20] > 0 else 0.0
            tx_info = tx_map.get(bars[t]["t"], {"r20": 0.0, "above20": True})
            rs_ex = round(st_r20 - tx_info["r20"], 2)

            m5p, m13p, m53p = ma5[t - 1], ma13[t - 1], ma53[t - 1]
            hits.append((
                t, 1 if zhu_bull else -1, c, m5, m13, m20, m53,
                m5p or m5, m13p or m13, m53p or m53, m20sl, vr, rs_ex, tx_info["above20"]
            ))

        if hits:
            stock_candidates[code] = (s, bars, ma5, ma20, hits)

    need_60m = [v[0] for c, v in stock_candidates.items() if c not in k60_state_mem]
    need_60m.sort(key=lambda x: x.get("lots", 0), reverse=True)
    if need_60m and k60_budget_sec > 0:
        log(f"  ⏱️ 2,000 檔日K掃描完成（{len(stock_candidates)} 檔曾觸發朱家泓架構），多執行緒驗證真實 60分K（預算 {k60_budget_sec} 秒）...")
        t_bt0 = time.time()
        batch_sz = 40
        for b_start in range(0, len(need_60m), batch_sz):
            if time.time() - t_bt0 >= k60_budget_sec:
                log(f"  ⚡ 已達 60分K 抓取時間上限（累計真實 60分K {len(k60_state_mem)} 檔），其餘由等比例 5/13/53MA 代理補齊。")
                break
            chunk = need_60m[b_start:b_start + batch_sz]
            with ThreadPoolExecutor(max_workers=10) as ex:
                fm = {ex.submit(check_60m, st["tk"], trade_dt): st for st in chunk}
                for f in as_completed(fm):
                    st = fm[f]
                    try:
                        res = f.result()
                        if res and res.get("daily_60m"):
                            k60_state_mem[st["code"]] = res
                    except Exception:
                        pass

    bull_events, bear_events = [], []
    real_60m_used, proxy_used = 0, 0

    for code, (s, bars, ma5_arr, ma20_arr, hits) in stock_candidates.items():
        k60_info = k60_state_mem.get(code)
        d60_map = k60_info.get("daily_60m", {}) if k60_info else {}
        if d60_map:
            real_60m_used += 1
        else:
            proxy_used += 1

        for (t, z_dir, c, m5, m13, m20, m53, m5p, m13p, m53p, m20sl, vr, rs_ex, tx_abv) in hits:
            dt_t = bars[t]["t"]
            st60 = d60_map.get(dt_t)
            if st60:
                b60_dir = st60["dir"]
                bias = st60["bias20"]
                slope = st60["slope20"]
            else:
                is_pb = (c > m5 > m13 > m53) and (m5 > m5p) and (m13 > m13p) and (m53 > m53p)
                is_ps = (c < m5 < m13 < m53) and (m5 < m5p) and (m13 < m13p) and (m53 < m53p)
                b60_dir = 1 if is_pb else (-1 if is_ps else 0)
                bias = round((c / m5 - 1.0) * 100.0, 2)
                slope = round((m5 / m5p - 1.0) * 100.0, 2) if m5p > 0 else round(m20sl, 2)

            if z_dir == 1 and b60_dir != 1:
                continue
            if z_dir == -1 and b60_dir != -1:
                continue

            h_days = HOLD_BULL if z_dir == 1 else HOLD_BEAR
            fwd = []
            for k in range(1, h_days + 1):
                fb = bars[t + k]
                f60 = d60_map.get(fb["t"])
                ref_short_ma = f60["m20"] if f60 else (ma5_arr[t + k] or ma20_arr[t + k] or fb["c"])
                fwd.append((fb["h"], fb["l"], fb["c"], ref_short_ma, ma20_arr[t + k] or fb["c"]))

            ev = (code, t, c, bias, vr, slope, rs_ex, tx_abv, fwd)
            if z_dir == 1:
                bull_events.append(ev)
            else:
                bear_events.append(ev)

    def summarize_rets(rets):
        cnt = len(rets)
        if cnt == 0:
            return {"trades": 0, "winRate": 0.0, "avgRet": 0.0, "pf": 0.0, "maxLoss": 0.0}
        wins = [x for x in rets if x > 0]
        losses = [x for x in rets if x <= 0]
        gw, gl = sum(wins), abs(sum(losses))
        return {
            "trades": cnt,
            "winRate": round(len(wins) / cnt * 100.0, 1),
            "avgRet": round(sum(rets) / cnt, 2),
            "pf": round(gw / gl, 2) if gl > 0.001 else (9.99 if gw > 0 else 0.0),
            "maxLoss": round(min(rets), 2),
        }

    # 多頭網格尋優：含 RS 超額報酬濾網、反洗盤緩衝出場 (-1.5% / 日20MA) 與大盤20MA順逆風對照組
    def eval_bull_grid(events):
        sl_opts = (3.0, 4.0, 5.0)
        exit_opts = ("buf15", "daily20")
        ev_rows = []
        for (code, t, entry, bias, vr, slope, rs_ex, tx_abv, fwd) in events:
            r_map = {}
            for em in exit_opts:
                for sl_pct in sl_opts:
                    sl_px = entry * (1.0 - sl_pct / 100.0)
                    exit_px = fwd[-1][2]
                    for (fh, fl, fc, fm20, fd20) in fwd:
                        if fl <= sl_px:
                            exit_px = sl_px
                            break
                        if em == "buf15" and fc < fm20 * 0.985:
                            exit_px = fc
                            break
                        if em == "daily20" and fc < fd20:
                            exit_px = fc
                            break
                    r_map[(em, sl_pct)] = ((exit_px / entry) - 1.0) * 100.0 - COST_PCT
            ev_rows.append((code, t, bias, vr, slope, rs_ex, tx_abv, r_map))

        grid_results = []
        for bias_lim in (3.5, 5.0, 7.0):
            for vr_min in (1.0, 1.2, 1.5):
                for slope_min in (0.3, 0.6):
                    for rs_ex_min in (0.0, 6.0, 12.0):
                        selected = []
                        last_t = {}
                        for (code, t, bias, vr, slope, rs_ex, tx_abv, r_map) in ev_rows:
                            if not (0.0 <= bias <= bias_lim and vr >= vr_min and slope >= slope_min and rs_ex >= rs_ex_min):
                                continue
                            lt = last_t.get(code)
                            if lt is not None and (t - lt) < HOLD_BULL:
                                continue
                            last_t[code] = t
                            selected.append((tx_abv, r_map))
                        cnt = len(selected)
                        if cnt == 0:
                            continue
                        for em in exit_opts:
                            for sl_pct in sl_opts:
                                rets = [m[(em, sl_pct)] for (_, m) in selected]
                                st = summarize_rets(rets)
                                sample_bonus = min(1.0, cnt / 30.0)
                                obj = round((st["avgRet"] * 2.2 + (min(st["pf"], 4.0) - 1.0) * 1.8 + (st["winRate"] - 50.0) * 0.06) * sample_bonus, 3)
                                grid_results.append({
                                    "biasMax": bias_lim,
                                    "vrMin": vr_min,
                                    "slopeMin": slope_min,
                                    "rsExMin": rs_ex_min,
                                    "exitMode": em,
                                    "slPct": sl_pct,
                                    **st,
                                    "score": obj,
                                })

        valid = [g for g in grid_results if g["trades"] >= 30] or [g for g in grid_results if g["trades"] >= 10] or grid_results
        valid.sort(key=lambda x: (x["score"], x["pf"], x["winRate"], x["trades"]), reverse=True)
        best = valid[0] if valid else {
            "biasMax": 4.5, "vrMin": 1.2, "slopeMin": 0.6, "rsExMin": 0.0, "exitMode": "buf15", "slPct": 3.0,
            "trades": 0, "winRate": 0.0, "avgRet": 0.0, "pf": 0.0, "maxLoss": 0.0, "score": 0.0, "fallback": True
        }

        # 拆解最佳多頭參數在「大盤站上 20MA (順風)」vs.「大盤跌破 20MA (逆風)」的真實表現
        abv_rets, blw_rets = [], []
        last_abv, last_blw = {}, {}
        em_b, sl_b = best.get("exitMode", "buf15"), best.get("slPct", 3.0)
        for (code, t, bias, vr, slope, rs_ex, tx_abv, r_map) in ev_rows:
            if not (0.0 <= bias <= best["biasMax"] and vr >= best["vrMin"] and slope >= best["slopeMin"] and rs_ex >= best.get("rsExMin", 0.0)):
                continue
            r_val = r_map.get((em_b, sl_b))
            if r_val is None:
                continue
            if tx_abv:
                lt = last_abv.get(code)
                if lt is None or (t - lt) >= HOLD_BULL:
                    last_abv[code] = t
                    abv_rets.append(r_val)
            else:
                lt = last_blw.get(code)
                if lt is None or (t - lt) >= HOLD_BULL:
                    last_blw[code] = t
                    blw_rets.append(r_val)

        regime_split = {
            "above20ma": summarize_rets(abv_rets),
            "below20ma": summarize_rets(blw_rets),
        }
        return best, valid[:5], regime_split

    # 空頭網格尋優：獨立採用 5 日結算窗口（覆蓋最新一週行情）
    def eval_bear_grid(events):
        sl_opts = (3.0, 4.0, 5.0)
        ev_rows = []
        for (code, t, entry, bias, vr, slope, rs_ex, tx_abv, fwd) in events:
            r_by_sl = {}
            for sl_pct in sl_opts:
                sl_px = entry * (1.0 + sl_pct / 100.0)
                exit_px = fwd[-1][2]
                for (fh, fl, fc, fm20, fd20) in fwd:
                    if fh >= sl_px:
                        exit_px = sl_px
                        break
                    if fc > fm20:
                        exit_px = fc
                        break
                r_by_sl[sl_pct] = ((entry - exit_px) / entry) * 100.0 - COST_PCT
            ev_rows.append((code, t, bias, vr, slope, r_by_sl))

        grid_results = []
        for bias_lim in (3.5, 5.0, 7.0):
            for vr_min in (0.9, 1.2, 1.5):
                for slope_min in (0.0, 0.3, 0.6):
                    selected = []
                    last_t = {}
                    for (code, t, bias, vr, slope, r_by_sl) in ev_rows:
                        if not (-bias_lim <= bias <= 0.0 and vr >= vr_min and slope <= -slope_min):
                            continue
                        lt = last_t.get(code)
                        if lt is not None and (t - lt) < HOLD_BEAR:
                            continue
                        last_t[code] = t
                        selected.append(r_by_sl)
                    cnt = len(selected)
                    if cnt == 0:
                        continue
                    for sl_pct in sl_opts:
                        rets = [m[sl_pct] for m in selected]
                        st = summarize_rets(rets)
                        sample_bonus = min(1.0, cnt / 30.0)
                        obj = round((st["avgRet"] * 2.2 + (min(st["pf"], 4.0) - 1.0) * 1.8 + (st["winRate"] - 50.0) * 0.06) * sample_bonus, 3)
                        grid_results.append({
                            "biasMax": -bias_lim, "vrMin": vr_min, "slopeMin": -slope_min, "slPct": sl_pct,
                            **st, "score": obj,
                        })

        valid = [g for g in grid_results if g["trades"] >= 30] or [g for g in grid_results if g["trades"] >= 10] or grid_results
        valid.sort(key=lambda x: (x["score"], x["pf"], x["winRate"], x["trades"]), reverse=True)
        best = valid[0] if valid else {
            "biasMax": -7.0, "vrMin": 0.9, "slopeMin": -0.6, "slPct": 4.0,
            "trades": 0, "winRate": 0.0, "avgRet": 0.0, "pf": 0.0, "maxLoss": 0.0, "score": 0.0, "fallback": True
        }
        return best, valid[:5]

    best_bull, bull_top5, bull_by_regime = eval_bull_grid(bull_events)
    best_bear, bear_top5 = eval_bear_grid(bear_events)

    # 負期望值自動保護盾 (Circuit Breaker) 與三大市場位階動態建議
    bull_status = "ACTIVE" if (best_bull["pf"] >= 1.15 and best_bull["avgRet"] > 0) else ("CAUTION" if best_bull["pf"] >= 1.0 else "DEFENSIVE")
    rec_regime = "ATTACK" if mkt_tot >= 75 else ("RANGE" if mkt_tot >= 60 else "DEFENSIVE")

    regime_presets = {
        "DEFENSIVE": {
            "name": "🛡️ 空頭防禦（V21 < 60）",
            "bull": {"biasMax": 4.5, "vrMin": 1.2, "slopeMin": 0.6, "v21Min": 62, "rsMin": 85, "instiPos": True, "slPct": 3.0},
            "bear": {"biasMax": -7.0, "vrMin": 0.9, "slopeMin": -0.6, "v21Max": 45, "rsMax": 60, "slPct": 4.0}
        },
        "RANGE": {
            "name": "⚖️ 盤整震盪（V21 60~75）",
            "bull": {"biasMax": 5.0, "vrMin": 1.2, "slopeMin": 0.3, "v21Min": 60, "rsMin": 75, "instiPos": True, "slPct": 3.5},
            "bear": {"biasMax": -5.0, "vrMin": 1.2, "slopeMin": -0.6, "v21Max": 45, "rsMax": 50, "slPct": 4.0}
        },
        "ATTACK": {
            "name": "🚀 多頭攻擊（V21 ≥ 75）",
            "bull": {"biasMax": 7.0, "vrMin": 1.2, "slopeMin": 0.3, "v21Min": 58, "rsMin": 65, "instiPos": False, "slPct": 4.0},
            "bear": {"biasMax": -5.0, "vrMin": 1.5, "slopeMin": -0.6, "v21Max": 42, "rsMax": 40, "slPct": 3.5}
        }
    }

    return {
        "calibrated": True,
        "version": "V21.9.0",
        "tradeDate": trade_dt,
        "windowStart": bear_start_seen if bear_start_seen != "9999-99-99" else trade_dt,
        "windowEnd": bear_end_seen if bear_end_seen != "0000-00-00" else trade_dt,
        "bullWindow": {
            "start": bull_start_seen if bull_start_seen != "9999-99-99" else trade_dt,
            "end": bull_end_seen if bull_end_seen != "0000-00-00" else trade_dt,
            "holdDays": HOLD_BULL,
        },
        "bearWindow": {
            "start": bear_start_seen if bear_start_seen != "9999-99-99" else trade_dt,
            "end": bear_end_seen if bear_end_seen != "0000-00-00" else trade_dt,
            "holdDays": HOLD_BEAR,
        },
        "sampleSize": len(picked),
        "triggeredStocks": len(stock_candidates),
        "real60mCount": real_60m_used,
        "proxyCount": proxy_used,
        "gridCombos": 405,
        "cooldownDays": HOLD_BEAR,
        "holdDays": HOLD_BULL,
        "holdDaysBear": HOLD_BEAR,
        "costPct": COST_PCT,
        "bullTotalSignals": len(bull_events),
        "bearTotalSignals": len(bear_events),
        "bullStatus": bull_status,
        "recommendedRegime": rec_regime,
        "bullByMarketRegime": bull_by_regime,
        "regimePresets": regime_presets,
        "sampleCodesPreview": [f"{s['code']} {s['name']}" for s in picked[:50]],
        "bestBull": {
            **best_bull,
            "v21Min": 62 if bull_status == "DEFENSIVE" else 58,
            "rsMin": 85 if bull_status == "DEFENSIVE" else 70,
            "instiPos": bull_status == "DEFENSIVE",
        },
        "bestBear": {**best_bear, "v21Max": 45, "rsMax": 60},
        "bullTop5": bull_top5,
        "bearTop5": bear_top5,
    }
def run_taiex_2y_regime_backtest(tx_rw, otc_rw, breadth_hist, dual_bt, mkt_tot, trade_dt, us_impact=None):
    """
    V21.8.1 大盤 2 年位階回測 × 2,000 檔市場廣度與雙流共振風險警示引擎（實測微調版）
    ================================================================================
    V21.8.1 依據近 2 年 486 交易日實測數據完成三大精準微調：
    1. 【拆解高檔過熱（六階控倉模型）】：
       - 原 OVERHEAT 占比達 31.5% 且 20日勝率 71.9%，一刀切降倉至 50% 過於保守。
       - 細分為「⚡ 強勢軋空高檔 (STRONG_SURGE, 權重 70%，廣度健康 ≥38% 且非極端噴出)」與
         「🔥 極端過熱／拉積背離 (OVERHEAT, 權重 45%，拉積盤廣度 <38% 或月/季/年線乖離極端噴出)」。
    2. 【收緊最毒主跌段權重】：
       - 實測顯示 BEAR_DEFENSE 未來 5/10 日均為負報酬且 20日平均回撤 -7.36%，將防禦權重由 25% 收緊至 20%（建議倉位 20%～35%），
         同時將 BULL_ATTACK 提至 90%、CONSOLIDATION 提至 60%，顯著拉高多頭參與率並守穩 MDD。
    3. 【新增「右側轉折抄底觀察指標 (reboundWatch)」】：
       - 實測 CRASH_ALERT 危機區 20日反彈勝率高達 90.2%，於空頭／危機期間自動追蹤三大右側確認條件
         （①重站回 240MA 年線、②2,000 檔站月線脫離冰點突破 15%、③站上 5MA 且 5MA 翻揚），直接顯示於首頁警示卡。
    ================================================================================
    """
    REGIME_META = {
        "BULL_ATTACK":   {"name": "🚀 多頭攻擊主升",     "riskLevel": 1, "riskLabel": "低風險・順勢進攻",     "posCap": "75%～90%", "weight": 0.90, "cls": "b-up"},
        "STRONG_SURGE":  {"name": "⚡ 強勢軋空高檔",     "riskLevel": 2, "riskLabel": "中低風險・廣度健康續抱", "posCap": "60%～75%", "weight": 0.70, "cls": "b-up"},
        "CONSOLIDATION": {"name": "⚖️ 震盪整理換手",     "riskLevel": 2, "riskLabel": "中低風險・區間操作",   "posCap": "45%～60%", "weight": 0.60, "cls": "b-cyan"},
        "OVERHEAT":      {"name": "🔥 極端過熱／拉積背離", "riskLevel": 3, "riskLabel": "中度警戒・防背離急殺", "posCap": "35%～50%", "weight": 0.45, "cls": "b-amber"},
        "BEAR_DEFENSE":  {"name": "🛡️ 空頭防禦修正",     "riskLevel": 4, "riskLabel": "高風險・嚴控水位",     "posCap": "20%～35%", "weight": 0.20, "cls": "b-amber"},
        "CRASH_ALERT":   {"name": "🚨 系統性破線危機",   "riskLevel": 5, "riskLabel": "極高風險・現金為王",   "posCap": "0%～15%",  "weight": 0.10, "cls": "b-down"},
    }
    ORDER = ("BULL_ATTACK", "STRONG_SURGE", "OVERHEAT", "CONSOLIDATION", "BEAR_DEFENSE", "CRASH_ALERT")

    if not tx_rw or len(tx_rw) < 120:
        return {"calibrated": False, "version": "V21.9.0", "note": "大盤歷史資料不足 120 日"}

    dts = [r[0][:10] for r in tx_rw]
    cl = [float(r[4]) for r in tx_rw]
    hi = [float(r[2]) for r in tx_rw]
    lo = [float(r[3]) for r in tx_rw]
    n = len(cl)

    ma5 = sma(cl, 5)
    ma20 = sma(cl, 20)
    ma60 = sma(cl, 60)
    ma120 = sma(cl, 120)
    ma240 = sma(cl, 240)

    # OTC 20日相對強弱對照表
    otc_r20 = {}
    if otc_rw and len(otc_rw) >= 25:
        ocl = [float(r[4]) for r in otc_rw]
        for i in range(20, len(otc_rw)):
            if ocl[i - 20] > 0:
                otc_r20[otc_rw[i][0][:10]] = ((ocl[i] / ocl[i - 20]) - 1.0) * 100.0

    # 確保至少有 60MA 暖機，優先取完整 2 年 (~500 交易日)
    min_warm = 240 if n >= 300 else 60
    start_idx = max(min_warm, n - 500)

    def classify_day(t):
        c = cl[t]
        m5 = ma5[t] or c
        m5p = ma5[t - 1] if (t >= 1 and ma5[t - 1]) else m5
        m20 = ma20[t] or c
        m60 = ma60[t] or m20
        m120 = ma120[t] or m60
        m240 = ma240[t] or m120
        m20p = ma20[t - 4] if (t >= 4 and ma20[t - 4]) else m20
        m60p = ma60[t - 4] if (t >= 4 and ma60[t - 4]) else m60

        m5sl = ((m5 / m5p) - 1.0) * 100.0 if m5p > 0 else 0.0
        m20sl = ((m20 / m20p) - 1.0) * 100.0 if m20p > 0 else 0.0
        m60sl = ((m60 / m60p) - 1.0) * 100.0 if m60p > 0 else 0.0
        b20 = ((c / m20) - 1.0) * 100.0 if m20 > 0 else 0.0
        b60 = ((c / m60) - 1.0) * 100.0 if m60 > 0 else 0.0
        b240 = ((c / m240) - 1.0) * 100.0 if m240 > 0 else 0.0

        win_h = max(hi[max(0, t - 249):t + 1])
        dd250 = ((c / win_h) - 1.0) * 100.0 if win_h > 0 else 0.0

        rets20 = [(cl[j] / cl[j - 1] - 1.0) for j in range(max(1, t - 19), t + 1) if cl[j - 1] > 0]
        vol20 = round(stds(rets20) * math.sqrt(252) * 100.0, 1) if len(rets20) >= 5 else 18.0

        bh = (breadth_hist or {}).get(dts[t])
        has_br = bool(bh and bh.get("tot", 0) >= 100)
        if has_br:
            tot_b = max(bh["tot"], 1)
            abv20_p = round(bh["abv20"] / tot_b * 100.0, 1)
            abv60_p = round(bh["abv60"] / tot_b * 100.0, 1)
            zb_cnt = int(bh.get("zb", 0))
            zs_cnt = int(bh.get("zs", 0))
            bbr = round(zs_cnt / max(zb_cnt, 1), 2)
        else:
            abv20_p, abv60_p, zb_cnt, zs_cnt, bbr = None, None, 0, 0, 1.0

        tx_r20 = ((c / cl[t - 20]) - 1.0) * 100.0 if (t >= 20 and cl[t - 20] > 0) else 0.0
        o_r20 = otc_r20.get(dts[t])
        otc_rel = round(o_r20 - tx_r20, 2) if o_r20 is not None else 0.0

        # 六大位階判定規則（整合大盤均線架構 ＋ 2,000 檔市場廣度）
        is_extreme_blowoff = (b20 >= 8.0 or b60 >= 18.0 or b240 >= 32.0)
        is_breadth_div = (abv20_p is not None and abv20_p < 38.0 and b20 >= 1.5)
        is_mod_extended = (b20 >= 5.0 or b60 >= 11.0 or b240 >= 22.0)

        if (c < m240 * 0.97) or (dd250 <= -15.0 and ((abv20_p is not None and abv20_p < 15.0) or c < m240)):
            rg = "CRASH_ALERT"
        elif (c < m20 and (c < m60 or (abv20_p is not None and abv20_p < 25.0) or (has_br and bbr >= 2.2))) or (c < m240):
            rg = "BEAR_DEFENSE"
        elif (c > m20 and c > m60) and (is_extreme_blowoff or is_breadth_div):
            rg = "OVERHEAT"
        elif (c > m20 and c > m60) and is_mod_extended and (abv20_p is None or abv20_p >= 38.0):
            rg = "STRONG_SURGE"
        elif (c > m20 > m60) and (m20sl > 0) and (abv20_p is None or abv20_p >= 42.0):
            rg = "BULL_ATTACK"
        else:
            rg = "CONSOLIDATION"

        return {
            "dt": dts[t], "rg": rg, "c": round(c, 2),
            "m5": round(m5, 2), "m5sl": round(m5sl, 2),
            "m20": round(m20, 2), "m60": round(m60, 2), "m120": round(m120, 2), "m240": round(m240, 2),
            "high250": round(win_h, 2), "dd250": round(dd250, 2),
            "m20sl": round(m20sl, 2), "m60sl": round(m60sl, 2),
            "b20": round(b20, 2), "b60": round(b60, 2), "b240": round(b240, 2),
            "vol20": vol20, "abv20Pct": abv20_p, "abv60Pct": abv60_p,
            "zbCnt": zb_cnt, "zsCnt": zs_cnt, "bearBullRatio": bbr,
            "otcRel20": otc_rel, "hasBreadth": has_br,
        }

    daily_states = [classify_day(t) for t in range(start_idx, n)]
    total_days = len(daily_states)

    # 統計六大位階的未來 5/10/20 日大盤勝率、均報酬與 20 日回撤風險
    buckets = {k: {"f5": [], "f10": [], "f20": [], "dd20": [], "days": 0} for k in ORDER}
    for idx_rel, st in enumerate(daily_states):
        t = start_idx + idx_rel
        rk = st["rg"]
        buckets[rk]["days"] += 1
        c0 = cl[t]
        if c0 <= 0:
            continue
        if t + 5 < n:
            buckets[rk]["f5"].append((cl[t + 5] / c0 - 1.0) * 100.0)
        if t + 10 < n:
            buckets[rk]["f10"].append((cl[t + 10] / c0 - 1.0) * 100.0)
        if t + 20 < n:
            buckets[rk]["f20"].append((cl[t + 20] / c0 - 1.0) * 100.0)
            min_l = min(lo[t + 1:t + 21])
            buckets[rk]["dd20"].append((min_l / c0 - 1.0) * 100.0)

    def _agg(arr):
        if not arr:
            return {"n": 0, "winRate": 0.0, "avgRet": 0.0}
        return {
            "n": len(arr),
            "winRate": round(sum(1 for x in arr if x > 0) / len(arr) * 100.0, 1),
            "avgRet": round(sum(arr) / len(arr), 2),
        }

    regime_stats = []
    for k in ORDER:
        bk = buckets[k]
        m_info = REGIME_META[k]
        f5, f10, f20 = _agg(bk["f5"]), _agg(bk["f10"]), _agg(bk["f20"])
        dd_list = bk["dd20"]
        regime_stats.append({
            "key": k,
            "name": m_info["name"],
            "riskLevel": m_info["riskLevel"],
            "posCap": m_info["posCap"],
            "weight": m_info["weight"],
            "days": bk["days"],
            "pctDays": round(bk["days"] / max(total_days, 1) * 100.0, 1),
            "win5": f5["winRate"], "ret5": f5["avgRet"],
            "win10": f10["winRate"], "ret10": f10["avgRet"],
            "win20": f20["winRate"], "ret20": f20["avgRet"],
            "avgDd20": round(sum(dd_list) / len(dd_list), 2) if dd_list else 0.0,
            "worstDd20": round(min(dd_list), 2) if dd_list else 0.0,
        })

    # 2 年零前視動態控倉回測：今日收盤決定明日持股水位（扣 0.15% 換倉摩擦成本）
    eq_bh, eq_st = [100.0], [100.0]
    ret_bh, ret_st = [], []
    prev_w = REGIME_META[daily_states[0]["rg"]]["weight"]
    eq_dates = [daily_states[0]["dt"]]

    for idx_rel in range(total_days - 1):
        t = start_idx + idx_rel
        w = REGIME_META[daily_states[idx_rel]["rg"]]["weight"]
        dr = (cl[t + 1] / cl[t] - 1.0) if cl[t] > 0 else 0.0
        turnover_cost = abs(w - prev_w) * 0.0015
        prev_w = w
        sr = w * dr - turnover_cost
        ret_bh.append(dr)
        ret_st.append(sr)
        eq_bh.append(eq_bh[-1] * (1.0 + dr))
        eq_st.append(eq_st[-1] * (1.0 + sr))
        eq_dates.append(daily_states[idx_rel + 1]["dt"])

    def perf_metrics(eq, rets):
        if len(eq) < 2:
            return {"totalRet": 0.0, "cagr": 0.0, "mdd": 0.0, "annVol": 0.0, "sharpe": 0.0, "calmar": 0.0}
        tot_r = (eq[-1] / eq[0] - 1.0) * 100.0
        yrs = max(len(rets) / 252.0, 0.1)
        cagr = ((eq[-1] / eq[0]) ** (1.0 / yrs) - 1.0) * 100.0
        pk, mdd = eq[0], 0.0
        for v in eq:
            if v > pk:
                pk = v
            dd = (v / pk - 1.0) * 100.0
            if dd < mdd:
                mdd = dd
        avol = stds(rets) * math.sqrt(252) * 100.0 if len(rets) >= 5 else 0.0
        sharpe = round((sum(rets) / len(rets) * 252.0) / max(stds(rets) * math.sqrt(252), 1e-6), 2) if rets else 0.0
        calmar = round(cagr / abs(mdd), 2) if abs(mdd) > 0.1 else 0.0
        return {
            "totalRet": round(tot_r, 2),
            "cagr": round(cagr, 2),
            "mdd": round(mdd, 2),
            "annVol": round(avol, 1),
            "sharpe": sharpe,
            "calmar": calmar,
        }

    bh_perf = perf_metrics(eq_bh, ret_bh)
    st_perf = perf_metrics(eq_st, ret_st)
    dd_saved = round(abs(bh_perf["mdd"]) - abs(st_perf["mdd"]), 2)
    avg_w = round(sum(REGIME_META[s["rg"]]["weight"] for s in daily_states) / max(total_days, 1) * 100.0, 1)

    # 抽樣約 70 點曲線供前端 Canvas 繪圖
    step = max(1, len(eq_dates) // 70)
    curve_pts = [
        {"dt": eq_dates[i], "bh": round(eq_bh[i], 2), "st": round(eq_st[i], 2), "rg": daily_states[min(i, total_days - 1)]["rg"]}
        for i in range(0, len(eq_dates), step)
    ]
    if curve_pts[-1]["dt"] != eq_dates[-1]:
        curve_pts.append({"dt": eq_dates[-1], "bh": round(eq_bh[-1], 2), "st": round(eq_st[-1], 2), "rg": daily_states[-1]["rg"]})

    # === 產出「當日最新位階判斷警示」、「右側轉折抄底觀察」與「2,000 檔交叉風險提醒」 ===
    cur = daily_states[-1]
    cur_meta = REGIME_META[cur["rg"]]
    risk_alerts = []

    # 1. 大盤均線位階防線警示
    if cur["c"] < cur["m240"]:
        gap_240 = round(cur["m240"] - cur["c"], 1)
        gap_240_pct = round(((cur["m240"] / cur["c"]) - 1.0) * 100.0, 2) if cur["c"] > 0 else 0.0
        risk_alerts.append({
            "level": "danger", "tag": "破年線警報",
            "title": f"加權指數跌破 240MA 年線（{cur['m240']:,.0f} 點，需反彈 +{gap_240:,.0f} 點收復）",
            "detail": f"目前收盤 {cur['c']:,.1f} 點（年線乖離 {cur['b240']:+.2f}%、距收復 +{gap_240_pct:.2f}%），屬於中長期空頭警戒區，建議倉位壓低至 {cur_meta['posCap']}。"
        })
    elif cur["b240"] <= 3.0:
        risk_alerts.append({
            "level": "warn", "tag": "年線保衛戰",
            "title": f"指數緊貼 240MA 年線支撐（僅距 {cur['b240']:+.2f}%）",
            "detail": f"年線 {cur['m240']:,.0f} 點為最後多頭防線；上方月線 {cur['m20']:,.0f} 點與季線 {cur['m60']:,.0f} 點仍有反壓，嚴防反彈遇壓回測。"
        })
    elif cur["c"] < cur["m20"]:
        risk_alerts.append({
            "level": "warn", "tag": "月線下方修正",
            "title": f"指數低於 20MA 月線（{cur['m20']:,.0f} 點，乖離 {cur['b20']:+.2f}%）",
            "detail": f"短中期趨勢轉弱（月線斜率 {cur['m20sl']:+.2f}%），站回 {cur['m20']:,.0f} 點前以反彈減碼、守防線為主。"
        })
    else:
        risk_alerts.append({
            "level": "ok", "tag": "均線多頭結構",
            "title": f"指數站穩 20MA（{cur['m20']:,.0f}）與年線（{cur['m240']:,.0f}）上方",
            "detail": f"目前距離月線 {cur['b20']:+.2f}%、季線 {cur['b60']:+.2f}%，短線防守以不破月線為準。"
        })

    # 2. 2,000 檔市場廣度背離警示
    abv20 = cur["abv20Pct"]
    if abv20 is not None:
        if cur["c"] > cur["m20"] and abv20 < 38.0:
            risk_alerts.append({
                "level": "danger", "tag": "拉積盤背離",
                "title": f"指數創高／站月線，但 2,000 檔站上月線僅 {abv20}%",
                "detail": "呈現權值撐盤、超過六成個股走弱的嚴重結構背離，已將位階壓回「🔥 極端過熱／拉積背離」（倉位上限 35%～50%），務必嚴控個股 3% 停損。"
            })
        elif abv20 < 15.0:
            risk_alerts.append({
                "level": "danger", "tag": "廣度極度冰點",
                "title": f"2,000 檔僅 {abv20}% 站上月線（多空家數比 1 : {cur['bearBullRatio']}）",
                "detail": f"全市場朱家泓多頭僅 {cur['zbCnt']} 檔、空頭高達 {cur['zsCnt']} 檔，屬極度弱勢盤，切忌搶短攤平，僅能輕倉佈局極少數逆勢抗跌股。"
            })
        elif abv20 < 38.0:
            risk_alerts.append({
                "level": "warn", "tag": "廣度偏弱",
                "title": f"2,000 檔站上月線比例偏低（{abv20}%）",
                "detail": f"多數個股仍在月線下方整理（站季線 {cur['abv60Pct']}%），選股須加嚴 RS ≥ 85 與法人買超濾網。"
            })
        else:
            risk_alerts.append({
                "level": "ok", "tag": "廣度健康",
                "title": f"2,000 檔站上月線比例達 {abv20}%（站季線 {cur['abv60Pct']}%）",
                "detail": f"全市場多頭排列 {cur['zbCnt']} 檔，結構支撐良好，高檔強勢盤可維持 60%～90% 水位順勢抱牢。"
            })

    # 3. 2,000 檔雙流回測交叉驗證警示
    if isinstance(dual_bt, dict) and dual_bt.get("calibrated"):
        bb = dual_bt.get("bestBull") or {}
        bs = dual_bt.get("bestBear") or {}
        b_sig = dual_bt.get("bullTotalSignals", 0)
        s_sig = dual_bt.get("bearTotalSignals", 0)
        ratio_sb = round(s_sig / max(b_sig, 1), 2)
        if float(bb.get("pf", 0)) < 1.0:
            risk_alerts.append({
                "level": "danger", "tag": "2000檔逆風護盾",
                "title": f"近 3 月 2,000 檔看漲 PF 僅 {bb.get('pf')}（空頭訊號為多頭 {ratio_sb} 倍）",
                "detail": f"實測看漲均報 {bb.get('avgRet', 0):+.2f}% 處負期望值區，但看跌雙流 PF 達 {bs.get('pf')}（均報 {bs.get('avgRet', 0):+.2f}%）。已自動鎖緊看漲門檻並強化自選股破線警示。"
            })
        else:
            risk_alerts.append({
                "level": "ok", "tag": "2000檔順風確認",
                "title": f"近 3 月 2,000 檔看漲雙流正期望（PF {bb.get('pf')}｜勝率 {bb.get('winRate')}%）",
                "detail": f"多空訊號比正常，搭配大盤位階 {cur_meta['name']} 可依計畫執行 10 日波段與反洗盤緩衝出場。"
            })

    # 4. 乖離過熱 / 空頭急彈與波動率風險提醒
    if cur["c"] >= cur["m240"] and (cur["b20"] >= 8.0 or cur["b60"] >= 18.0 or cur["b240"] >= 32.0):
        risk_alerts.append({
            "level": "warn", "tag": "極端噴出過熱",
            "title": f"大盤正乖離達極端過熱區（月線 {cur['b20']:+.2f}% / 季線 {cur['b60']:+.2f}% / 年線 {cur['b240']:+.2f}%）",
            "detail": "歷史 2 年回測顯示極端正乖離易出現急跌洗盤，嚴禁開盤追高，建議分批獲利了結並把倉位壓在 50% 以內。"
        })
    elif cur["c"] < cur["m240"] and cur["b20"] >= 4.0:
        risk_alerts.append({
            "level": "warn", "tag": "空頭急彈過熱",
            "title": f"破年線格局下短線急彈乖離過大（月線 {cur['b20']:+.2f}%）",
            "detail": "中長線仍在 240MA 下方，急彈乖離擴大屬逃命波風險區，切忌追漲，逢彈優先檢視弱勢股減碼。"
        })
    elif cur["vol20"] >= 25.0:
        risk_alerts.append({
            "level": "warn", "tag": "高波動震盪",
            "title": f"大盤 20 日年化波動率攀升至 {cur['vol20']}%（距高點回撤 {cur['dd250']:+.1f}%）",
            "detail": "盤中上下劇烈洗盤風險高，新進部位請縮減單筆部位至原本一半，絕不使用融資擴張槓桿。"
        })

    # 5. 右側轉折抄底三燈號監控（附前 4 日收盤和與前日 5MA，供前端盤中即時同步精準重算）
    c_ma240_ok = cur["c"] >= cur["m240"]
    c_br15_ok = (abv20 is not None and abv20 >= 15.0)
    c_ma5_ok = (cur["c"] >= cur["m5"] and cur["m5sl"] > 0)
    rebound_score = int(c_ma240_ok) + int(c_br15_ok) + int(c_ma5_ok)
    prev4_closes = [round(float(x), 2) for x in cl[-5:-1]] if len(cl) >= 5 else [round(float(x), 2) for x in cl[:-1]]
    prev4_sum = round(sum(prev4_closes), 2)
    last4_closes = [round(float(x), 2) for x in cl[-4:]] if len(cl) >= 4 else [round(float(x), 2) for x in cl]
    last4_sum = round(sum(last4_closes), 2)
    prev_m5_val = round(float(ma5[-2]), 2) if (len(ma5) >= 2 and ma5[-2]) else cur["m5"]
    rebound_watch = {
        "active": cur["rg"] in ("CRASH_ALERT", "BEAR_DEFENSE"),
        "tradeDate": cur["dt"],
        "syncedAt": NOW_TW.strftime("%Y-%m-%d %H:%M"),
        "passedCount": rebound_score,
        "totalChecks": 3,
        "ma240Val": cur["m240"],
        "ma5Val": cur["m5"],
        "prevM5": prev_m5_val,
        "prev4CloseSum": prev4_sum,
        "last4CloseSum": last4_sum,
        "abv20Pct": abv20,
        "checks": [
            {"id": "ma240", "label": f"重站回 240MA 年線（{cur['m240']:,.0f} 點）", "ok": c_ma240_ok, "now": f"{cur['c']:,.1f}（{cur['b240']:+.2f}%）"},
            {"id": "breadth15", "label": "2,000 檔站月線脫離冰點（≥ 15%）", "ok": c_br15_ok, "now": f"{abv20}%" if abv20 is not None else "N/A"},
            {"id": "ma5", "label": f"短線站上 5MA（{cur['m5']:,.0f}）且 5MA 翻揚", "ok": c_ma5_ok, "now": f"5MA斜率 {cur['m5sl']:+.2f}%"},
        ],
    }
    if rebound_watch["active"]:
        cur_stat_tmp = next((x for x in regime_stats if x["key"] == cur["rg"]), regime_stats[0])
        chk_txt = "｜".join(f"{'✅' if ck['ok'] else '⬜'} {ck['label']}" for ck in rebound_watch["checks"])
        risk_alerts.append({
            "level": "ok" if rebound_score >= 2 else "warn",
            "tag": f"右側轉折監控 {rebound_score}/3",
            "title": f"達標 {rebound_score}/3 項右側翻多訊號（本位階歷史 20 日反彈勝率 {cur_stat_tmp['win20']}%）",
            "detail": f"目前先嚴守低水位現金、絕不左側接刀；待以下條件至少亮 2 顆 ✅ 再分批加碼：{chk_txt}。"
        })

    # 6. 美股最新收盤連動提醒（每日 06:00 CST 美股收盤更新後直接納入首頁風險看板）
    if isinstance(us_impact, dict) and us_impact.get("headline"):
        us_tag = "美股晨間預判" if us_impact.get("sessionMode") == "PRE_OPEN" else "美股連動分析"
        risk_alerts.append({
            "level": us_impact.get("alertLevel", "warn"),
            "tag": us_tag,
            "title": us_impact["headline"],
            "detail": f"{us_impact['detail']} 應對策略：{us_impact['actionNote']}",
        })

    # 綜合 V21 大盤分數做最終倉位保守取交集
    if mkt_tot < 55 and cur["rg"] in ("BULL_ATTACK", "STRONG_SURGE", "CONSOLIDATION"):
        risk_alerts.append({
            "level": "warn", "tag": "V21 總分防禦覆核",
            "title": f"大盤 V21 綜合得分僅 {mkt_tot} 分（偏弱），強制下修倉位上限",
            "detail": "雖單日反彈或站均線，但綜合籌碼、美債殖利率與市場廣度仍偏弱，實戰總倉位建議不超過 30%～45%。"
        })

    cur_stat = next((x for x in regime_stats if x["key"] == cur["rg"]), regime_stats[0])
    recent_20 = [
        {"dt": s["dt"], "c": s["c"], "rg": s["rg"], "b20": s["b20"], "abv20": s["abv20Pct"]}
        for s in daily_states[-20:]
    ]

    return {
        "calibrated": True,
        "version": "V21.9.0",
        "tradeDate": trade_dt,
        "windowStart": daily_states[0]["dt"],
        "windowEnd": daily_states[-1]["dt"],
        "tradingDays": total_days,
        "breadthCoveredDays": sum(1 for s in daily_states if s["hasBreadth"]),
        "current": {
            **cur,
            "regimeKey": cur["rg"],
            "regimeName": cur_meta["name"],
            "riskLevel": cur_meta["riskLevel"],
            "riskLabel": cur_meta["riskLabel"],
            "posCap": "30%～45%" if (mkt_tot < 55 and cur_meta["weight"] > 0.45) else cur_meta["posCap"],
            "badgeCls": cur_meta["cls"],
            "mktV21": mkt_tot,
            "histWin20": cur_stat["win20"],
            "histRet20": cur_stat["ret20"],
            "histAvgDd20": cur_stat["avgDd20"],
        },
        "reboundWatch": rebound_watch,
        "riskAlerts": risk_alerts,
        "regimeStats": regime_stats,
        "strategyVsBuyHold": {
            "buyHold": bh_perf,
            "v21Regime": st_perf,
            "avgWeightPct": avg_w,
            "drawdownSavedPct": dd_saved,
            "volReducedPct": round(bh_perf["annVol"] - st_perf["annVol"], 1),
        },
        "equityCurve": curve_pts,
        "recent20": recent_20,
    }
def build_sector_flow_analysis(stocks, daily_cache_mem, ph, trade_dt, ts_now):
    """
    V21.9.0 台股版塊資金流出流入深度分析 × 連續流向提醒 × 主要版塊 10 檔核心個股引擎
    ================================================================================
    - 真實金額口徑（億元）：同時計算各產業「成交額(億) / 佔比%」、「量價淨資金流(億, 紅盤成交額−黑盤成交額)」、
      「三大法人估計買賣超金額(億)（外資/投信拆解）」。
    - 雙源連續天數（Day 1 即刻生效）：
      1. 由 daily_cache_mem 近 10 個交易日全市場真實日K回溯計算各版塊每日量價淨資金流，得出「連續流入/流出天數 (priceStreak)」與近5日紅綠燈。
      2. 寫入並累積 v21_hist.json['_sector_hist'] 近 30 日官方法人買賣超金額，計算「法人連買/連賣天數 (instiStreak)」。
    - 每個主要流入/流出版塊精選 10 檔最具代表性之核心個股（含成交額億、法人張數/億、外資/投信、RS、V21、3%停損與定位）。
    ================================================================================
    """
    eq_stocks = [s for s in stocks if s.get("tp") == "股票" and s.get("ind") and s.get("ind") != "ETF"]
    by_ind = {}
    for s in eq_stocks:
        by_ind.setdefault(s["ind"], []).append(s)

    total_turnover_yi = sum((s["price"] * s["lots"] * 1000.0) / 1e8 for s in eq_stocks) or 1.0
    total_insti_yi = round(sum((s["il"] * s["price"] * 1000.0) / 1e8 for s in eq_stocks), 2)

    # 1. 由全市場日K快取回溯近 12 個交易日各產業量價淨資金流（紅盤成交額 - 黑盤成交額，單位：億元）
    hist_pv = {}  # {ind: {dt: pv_net_yi}}
    all_recent_dts = set()
    for ind, members in by_ind.items():
        if len(members) < 3:
            continue
        d_acc = {}
        for s in members:
            bars = daily_cache_mem.get(s["code"]) or []
            if len(bars) < 2:
                continue
            tail = bars[-13:]
            for k in range(1, len(tail)):
                b = tail[k]
                pb = tail[k - 1]
                dt_b = b["t"][:10]
                if dt_b > trade_dt:
                    continue
                val_yi = (float(b["c"]) * float(b["v"]) * 1000.0) / 1e8
                diff = float(b["c"]) - float(pb["c"])
                sgn = 1.0 if diff > 0 else (-1.0 if diff < 0 else 0.0)
                d_acc[dt_b] = d_acc.get(dt_b, 0.0) + sgn * val_yi
                all_recent_dts.add(dt_b)
        hist_pv[ind] = d_acc

    recent_dts = sorted(d for d in all_recent_dts if d <= trade_dt)[-10:]
    if trade_dt not in recent_dts:
        recent_dts = (recent_dts + [trade_dt])[-10:]

    # 讀取歷史官方法人版塊紀錄（用於累積法人連買/連賣天數）
    sec_hist = ph.get("_sector_hist")
    if not isinstance(sec_hist, dict):
        sec_hist = {}
    prev_sec_dts = sorted(d for d in sec_hist.keys() if re.match(r"^\d{4}-\d{2}-\d{2}$", d) and d < trade_dt)

    def calc_streak(vals):
        """從最後一天往回數連續同號天數（正＝連流入、負＝連流出）"""
        if not vals:
            return 0
        last = vals[-1]
        if abs(last) < 1e-6:
            return 0
        want_pos = last > 0
        cnt = 0
        for v in reversed(vals):
            if want_pos and v > 0:
                cnt += 1
            elif (not want_pos) and v < 0:
                cnt += 1
            else:
                break
        return cnt if want_pos else -cnt

    def pick_top10_stocks(members, is_inflow):
        """為主要流入／流出版塊精選 10 檔主要個股（兼顧成交重心、法人主導力與領漲/領跌指標）"""
        enriched = []
        for s in members:
            t_yi = round((s["price"] * s["lots"] * 1000.0) / 1e8, 2)
            i_yi = round((s["il"] * s["price"] * 1000.0) / 1e8, 2)
            f_yi = round((s["fl"] * s["price"] * 1000.0) / 1e8, 2)
            tr_yi = round((s["tl"] * s["price"] * 1000.0) / 1e8, 2)
            dir_sgn = 1.0 if is_inflow else -1.0
            # 排序權重：成交額核心度 + 同方向法人資金推力 + 同方向漲跌幅 + V21/RS 代表性
            rank_sc = (
                math.log1p(max(t_yi, 0.0) * 10.0) * 4.5
                + max(0.0, dir_sgn * i_yi) * 1.4
                + (dir_sgn * s["chg"]) * 0.45
                + (s["v21"] * 0.03 if is_inflow else (100.0 - s["v21"]) * 0.03)
            )
            if is_inflow:
                if s["chg"] >= 5.0 and s["il"] > 0:
                    role = "🔥 領漲法人主力"
                elif s["chg"] >= 5.0:
                    role = "🚀 強勢領漲指標"
                elif s["il"] > 0 and i_yi >= 1.0:
                    role = "🏦 法人吸籌核心"
                elif t_yi >= 10.0:
                    role = "💎 權值成交核心"
                else:
                    role = "📈 順勢活躍股"
            else:
                if s["chg"] <= -4.0 and s["il"] < 0:
                    role = "🚨 領跌法人提款"
                elif s["il"] < 0 and i_yi <= -1.0:
                    role = "🏦 法人調節重心"
                elif s["chg"] <= -4.0:
                    role = "📉 弱勢領跌指標"
                elif s["il"] > 0 and i_yi >= 0.5:
                    role = "🛡️ 逆勢法人護盤"
                elif t_yi >= 10.0:
                    role = "💎 權值成交重心"
                else:
                    role = "⚠️ 走弱觀察股"
            enriched.append((rank_sc, {
                "c": s["code"], "n": s["name"], "m": s["mkt"],
                "p": s["price"], "ch": s["chg"], "v": s["lots"], "vr": s.get("vr", 1.0),
                "tYi": t_yi, "il": s["il"], "iYi": i_yi,
                "fl": s["fl"], "tl": s["tl"], "fYi": f_yi, "trYi": tr_yi,
                "rs": s["rs_rk"], "s": s["v21"], "sl": s["sl"],
                "b": s["b60s"], "z": s["zhu"], "zd": s.get("zhu_dir", 1 if s["zhu"] else 0),
                "bd": s.get("b60_dir", 1 if s.get("b60") else 0),
                "rv": s.get("rv"), "role": role,
            }))
        enriched.sort(key=lambda x: x[0], reverse=True)
        return [x[1] for x in enriched[:10]]

    all_sectors = []
    today_sec_snapshot = {}

    for ind, members in by_ind.items():
        if len(members) < 3:
            continue
        cnt = len(members)
        achg = round(sum(x["chg"] for x in members) / cnt, 2)
        ars = round(sum(x["rs_rk"] for x in members) / cnt, 1)
        av21 = round(sum(x["v21"] for x in members) / cnt, 1)
        il_lots = round(sum(x["il"] for x in members), 1)
        fl_lots = round(sum(x["fl"] for x in members), 1)
        tl_lots = round(sum(x["tl"] for x in members), 1)

        t_yi = round(sum((x["price"] * x["lots"] * 1000.0) / 1e8 for x in members), 2)
        t_share = round(t_yi / total_turnover_yi * 100.0, 2)
        insti_yi = round(sum((x["il"] * x["price"] * 1000.0) / 1e8 for x in members), 2)
        foreign_yi = round(sum((x["fl"] * x["price"] * 1000.0) / 1e8 for x in members), 2)
        trust_yi = round(sum((x["tl"] * x["price"] * 1000.0) / 1e8 for x in members), 2)

        # 當日量價淨資金流（億元）
        pv_today = round(sum((1.0 if x["chg"] > 0 else (-1.0 if x["chg"] < 0 else 0.0)) * (x["price"] * x["lots"] * 1000.0) / 1e8 for x in members), 2)
        up_cnt = sum(1 for x in members if x["chg"] > 0)
        dn_cnt = sum(1 for x in members if x["chg"] < 0)
        abv20_p = round(sum(1 for x in members if x["price"] > x["ma20"]) / cnt * 100.0, 1)

        # 補齊當日量價流並計算連續流入/流出天數
        d_map = dict(hist_pv.get(ind) or {})
        d_map[trade_dt] = pv_today
        pv_series = [round(d_map.get(d, 0.0), 2) for d in recent_dts]
        price_streak = calc_streak(pv_series)
        prev_streak = calc_streak(pv_series[:-1]) if len(pv_series) >= 2 else 0
        cum5d_yi = round(sum(pv_series[-5:]), 2)
        streak5d = ["+" if v > 0 else ("-" if v < 0 else "0") for v in pv_series[-5:]]

        # 法人連買/連賣天數（結合 v21_hist.json 滾動累積）
        insti_series = [float((sec_hist.get(d) or {}).get(ind, {}).get("iYi", 0.0)) for d in prev_sec_dts[-9:]] + [insti_yi]
        insti_streak = calc_streak(insti_series)

        # 綜合資金流向定性標籤
        if pv_today > 0 and insti_yi > 0:
            flow_tag = "🔥 真金白銀雙流入"
        elif pv_today > 0 and insti_yi <= -5.0:
            flow_tag = "⚠️ 拉價法人出貨背離"
        elif pv_today < 0 and insti_yi >= 3.0:
            flow_tag = "💎 壓盤法人暗中吸籌"
        elif pv_today < 0 and insti_yi < 0:
            flow_tag = "🧊 價跌法人雙提款"
        elif pv_today > 0:
            flow_tag = "📈 內資價量流入"
        else:
            flow_tag = "📉 資金調節流出"

        # 綜合流向強度分數（結合量價淨額億 + 法人金額億*1.6 + 平均漲跌）
        flow_score = round(pv_today + insti_yi * 1.6 + achg * 2.5, 2)

        today_sec_snapshot[ind] = {"pvYi": pv_today, "iYi": insti_yi, "achg": achg, "tYi": t_yi}
        # V21.9.1 同步計算本板塊個股「股價反轉買入 (rv)」與「雙流統計」
        sec_inflow_consec = (price_streak >= 2) or (insti_streak >= 2)
        dual_bull_cnt = 0
        dual_bear_cnt = 0
        rev_buy_cnt = 0
        for s in members:
            zd_v = s.get("zhu_dir", 1 if s.get("zhu") else 0)
            bd_v = s.get("b60_dir", 1 if s.get("b60") else 0)
            if zd_v == 1 and bd_v == 1:
                dual_bull_cnt += 1
            elif zd_v == -1 and bd_v == -1:
                dual_bear_cnt += 1
            base_sc = int(s.get("rev_tech_sc") or 0)
            if base_sc >= 24:
                reasons = list(s.get("rev_tech_reasons") or [])
                tot_sc = base_sc
                if bd_v == 1:
                    tot_sc += 14
                    reasons.append("60分K三刀多頭支撐")
                elif s.get("b240_60") is not None and s.get("b240_60") >= 0:
                    tot_sc += 7
                    reasons.append("站上60分K 240MA")
                if zd_v == 1:
                    tot_sc += 10
                    reasons.append("朱家泓日K多頭")
                if s.get("fl", 0) > 0 and s.get("tl", 0) > 0:
                    tot_sc += 12
                    reasons.append("土洋法人同買")
                elif s.get("il", 0) > 0:
                    tot_sc += 8
                    reasons.append(f"法人買超+{int(round(s['il']))}張")
                if s.get("mc", 0) < 0:
                    tot_sc += 5
                    reasons.append("融資減少籌碼沉澱")
                if sec_inflow_consec:
                    tot_sc += 12
                    st_t = f"連{price_streak}日流入" if price_streak >= 2 else f"法人連{insti_streak}日買"
                    reasons.insert(0, f"板塊{st_t}")
                tot_sc = min(100, tot_sc)
                if tot_sc >= 54:
                    lv = 2 if tot_sc >= 70 else 1
                    tag = ("🔄 資金連入・反轉買入" if (lv == 2 and sec_inflow_consec) else ("🔄 強勢反轉買入" if lv == 2 else "⚡ 反轉起漲觀察"))
                    s["rv"] = {
                        "lv": lv, "sc": tot_sc, "tag": tag,
                        "inflow": sec_inflow_consec,
                        "reasons": reasons[:5],
                        "pb": s.get("pullback_pct", 0.0)
                    }
                    if lv == 2:
                        rev_buy_cnt += 1

        all_sectors.append({
            "ind": ind, "cnt": cnt, "upCnt": up_cnt, "downCnt": dn_cnt,
            "achg": achg, "ars": ars, "av21": av21, "abv20Pct": abv20_p,
            "tYi": t_yi, "tShare": t_share,
            "pvYi": pv_today, "iYi": insti_yi, "fYi": foreign_yi, "trYi": trust_yi,
            "il": il_lots, "fl": fl_lots, "tl": tl_lots,
            "priceStreak": price_streak, "prevStreak": prev_streak, "instiStreak": insti_streak,
            "cum5dYi": cum5d_yi, "streak5d": streak5d,
            "dualBullCnt": dual_bull_cnt, "dualBearCnt": dual_bear_cnt, "revBuyCnt": rev_buy_cnt,
            "flowScore": flow_score, "flowTag": flow_tag,
        })

    # 寫回滾動 30 日版塊歷史
    sec_hist[trade_dt] = today_sec_snapshot
    keep_sec_dts = sorted(d for d in sec_hist.keys() if re.match(r"^\d{4}-\d{2}-\d{2}$", d))[-30:]
    ph["_sector_hist"] = {d: sec_hist[d] for d in keep_sec_dts}

    # 產出主要流入前 6 大版塊 & 主要流出前 6 大版塊，並各自掛載 10 檔主要個股
    inflow_raw = sorted(all_sectors, key=lambda x: (x["flowScore"], x["pvYi"], x["achg"]), reverse=True)[:6]
    outflow_raw = sorted(all_sectors, key=lambda x: (x["flowScore"], x["pvYi"], x["achg"]))[:6]

    inflow_sectors = []
    for sec in inflow_raw:
        inflow_sectors.append({**sec, "top10": pick_top10_stocks(by_ind.get(sec["ind"], []), is_inflow=True)})

    outflow_sectors = []
    for sec in outflow_raw:
        outflow_sectors.append({**sec, "top10": pick_top10_stocks(by_ind.get(sec["ind"], []), is_inflow=False)})

    # 產出「連續流出流入提醒 (streakAlerts)」
    streak_alerts = []
    consec_in = sorted([x for x in all_sectors if x["priceStreak"] >= 3 or x["instiStreak"] >= 3], key=lambda x: (max(x["priceStreak"], x["instiStreak"]), x["cum5dYi"]), reverse=True)
    consec_out = sorted([x for x in all_sectors if x["priceStreak"] <= -3 or x["instiStreak"] <= -3], key=lambda x: (min(x["priceStreak"], x["instiStreak"]), x["cum5dYi"]))

    for x in consec_in[:4]:
        st_lbl = f"連 {x['priceStreak']} 日量價淨流入" if x["priceStreak"] >= 3 else f"法人連 {x['instiStreak']} 日買超"
        streak_alerts.append({
            "type": "inflow_streak", "level": "ok", "ind": x["ind"],
            "streak": max(x["priceStreak"], x["instiStreak"]),
            "tag": f"🔥 連續流入・{st_lbl}",
            "title": f"{x['ind']}（{st_lbl}｜近5日累計 {x['cum5dYi']:+.1f} 億｜今日 {x['achg']:+.2f}%）",
            "detail": f"今日成交 {x['tYi']:.1f} 億（佔大盤 {x['tShare']}%），量價淨流 {x['pvYi']:+.1f} 億、法人 {x['iYi']:+.1f} 億（{x['il']:+,.0f} 張），定性：{x['flowTag']}。"
        })

    for x in consec_out[:4]:
        st_days = abs(x["priceStreak"]) if x["priceStreak"] <= -3 else abs(x["instiStreak"])
        st_lbl = f"連 {abs(x['priceStreak'])} 日量價淨流出" if x["priceStreak"] <= -3 else f"法人連 {abs(x['instiStreak'])} 日賣超"
        streak_alerts.append({
            "type": "outflow_streak", "level": "danger", "ind": x["ind"],
            "streak": -st_days,
            "tag": f"🚨 連續流出・{st_lbl}",
            "title": f"{x['ind']}（{st_lbl}｜近5日累計 {x['cum5dYi']:+.1f} 億｜今日 {x['achg']:+.2f}%）",
            "detail": f"今日成交 {x['tYi']:.1f} 億（佔大盤 {x['tShare']}%），量價淨流 {x['pvYi']:+.1f} 億、法人 {x['iYi']:+.1f} 億（{x['il']:+,.0f} 張），建議避開弱勢失血族群。"
        })

    # 偵測「終結連跌首日轉流入」或「拉價出貨大背離」重點提醒
    turn_in = [x for x in all_sectors if x["prevStreak"] <= -2 and x["priceStreak"] == 1 and x["pvYi"] >= 5.0]
    turn_in.sort(key=lambda x: x["pvYi"], reverse=True)
    for x in turn_in[:2]:
        streak_alerts.append({
            "type": "turn_in", "level": "warn", "ind": x["ind"], "streak": 1,
            "tag": "🔄 終結連跌轉流入",
            "title": f"{x['ind']} 終結連 {abs(x['prevStreak'])} 日流出，今日首轉淨流入 {x['pvYi']:+.1f} 億",
            "detail": f"今日均漲 {x['achg']:+.2f}%、法人 {x['iYi']:+.1f} 億；可觀察明日是否續紅確認真轉折。"
        })

    div_out = [x for x in all_sectors if x["pvYi"] >= 10.0 and x["iYi"] <= -10.0]
    div_out.sort(key=lambda x: x["iYi"])
    for x in div_out[:2]:
        streak_alerts.append({
            "type": "divergence", "level": "warn", "ind": x["ind"], "streak": x["priceStreak"],
            "tag": "⚠️ 價漲法人大賣背離",
            "title": f"{x['ind']} 量價收紅 {x['pvYi']:+.1f} 億，但三大法人反手大賣 {x['iYi']:+.1f} 億",
            "detail": f"外資 {x['fYi']:+.1f} 億／投信 {x['trYi']:+.1f} 億，提防拉高出貨風險、切勿市價追高。"
        })

    if not streak_alerts:
        top_in = inflow_sectors[0] if inflow_sectors else None
        top_out = outflow_sectors[0] if outflow_sectors else None
        streak_alerts.append({
            "type": "neutral", "level": "ok", "ind": top_in["ind"] if top_in else "", "streak": 0,
            "tag": "⚖️ 族群快速輪動",
            "title": f"目前無連續 3 日以上極端單邊流向（今日最強：{top_in['ind'] if top_in else '—'}｜最弱：{top_out['ind'] if top_out else '—'}）",
            "detail": "資金呈現一日輪動格局，操作以個股雙流共振與低乖離拉回為主。"
        })

    return {
        "version": "V21.9.0",
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "recentDates": recent_dts[-5:],
        "totalTurnoverYi": round(total_turnover_yi, 1),
        "totalInstiYi": total_insti_yi,
        "streakAlerts": streak_alerts,
        "inflowSectors": inflow_sectors,
        "outflowSectors": outflow_sectors,
        "allSectors": sorted(all_sectors, key=lambda x: x["flowScore"], reverse=True),
    }



def build_market_trend_reversal(tx_rw, tx_60m, otc_60m, taiex_bt, m_inst, tx_oi, p20, up_all, down_all, lu_all, trade_dt, ts_now):
    """
    V21.9.2 大盤雙向趨勢反轉提醒引擎（空翻多築底確認 × 多翻空做頭警戒）
    整合日K均線結構、60分K MA240/三刀流、全市場廣度、三大法人/期貨籌碼與 MACD/KD 轉折。
    """
    cur = (taiex_bt or {}).get("current") or {}
    rg_key = cur.get("regimeKey") or cur.get("rg") or "CONSOLIDATION"
    c = float(cur.get("c") or (tx_rw[-1][4] if tx_rw else 0.0))
    m5 = float(cur.get("m5") or c)
    m5sl = float(cur.get("m5sl") or 0.0)
    m20 = float(cur.get("m20") or c)
    m20sl = float(cur.get("m20sl") or 0.0)
    m60 = float(cur.get("m60") or c)
    m240 = float(cur.get("m240") or c)

    # 計算加權日K MACD 與 KD 轉折狀態
    macd_bull_turn, macd_bear_turn = False, False
    kd_bull_turn, kd_bear_turn = False, False
    k_val, d_val = 50.0, 50.0
    if tx_rw and len(tx_rw) >= 35:
        cl = [float(r[4]) for r in tx_rw]
        hi = [float(r[2]) for r in tx_rw]
        lo = [float(r[3]) for r in tx_rw]
        e12, e26 = ema(cl, 12), ema(cl, 26)
        dif = [a - b for a, b in zip(e12, e26)]
        dea = ema(dif, 9)
        hist = [a - b for a, b in zip(dif, dea)]
        if len(hist) >= 3:
            macd_bull_turn = (hist[-1] > hist[-2]) and ((hist[-1] > 0 >= hist[-2]) or (hist[-2] < 0 and hist[-1] > hist[-2] * 0.78))
            macd_bear_turn = (hist[-1] < hist[-2]) and ((hist[-1] < 0 <= hist[-2]) or (hist[-2] > 0 and hist[-1] < hist[-2] * 0.78))
        kv, dv = 50.0, 50.0
        kv_p, dv_p = 50.0, 50.0
        for idx in range(max(8, len(cl) - 30), len(cl)):
            kv_p, dv_p = kv, dv
            l9, h9 = min(lo[idx - 8:idx + 1]), max(hi[idx - 8:idx + 1])
            rsv = ((cl[idx] - l9) / (h9 - l9) * 100.0) if h9 > l9 else 50.0
            kv = (2 / 3) * kv + (1 / 3) * rsv
            dv = (2 / 3) * dv + (1 / 3) * kv
        k_val, d_val = round(kv, 1), round(dv, 1)
        kd_bull_turn = (kv > dv and kv <= 65 and (kv_p <= dv_p or kv > kv_p + 2.0))
        kd_bear_turn = (kv < dv and kv >= 40 and (kv_p >= dv_p or kv < kv_p - 2.0))

    tw_tot = float((m_inst or {}).get("twse", {}).get("tot") or 0.0)
    tw_f = float((m_inst or {}).get("twse", {}).get("f") or 0.0)
    oi_net = (tx_oi or {}).get("net")
    k60_above240 = bool(tx_60m and tx_60m.get("above240"))
    k60_dir = int((tx_60m or {}).get("dir") or 0)
    k60_m240 = float((tx_60m or {}).get("m240") or 0.0)

    # 1. 空翻多反轉（5項檢核，滿分100）
    b1 = (c >= m20) or (m240 > 0 and c >= m240 and c >= m5)
    b2 = (c >= m5 and m5sl > 0) or (k60_dir == 1) or k60_above240
    b3 = (p20 >= 15.0) and (up_all > down_all)
    b4 = (tw_tot > 0) or (tw_f > 30.0)
    b5 = macd_bull_turn or kd_bull_turn
    bull_checks = [
        {"id": "ma", "label": f"重返關鍵均線（月線 {m20:,.0f} / 年線 {m240:,.0f}）", "ok": b1, "w": 25, "now": f"收盤 {c:,.1f}"},
        {"id": "k60", "label": "短線 5MA 翻揚或站上 60分K 240MA", "ok": b2, "w": 20, "now": f"5MA斜率 {m5sl:+.2f}%｜60K {k60_m240:,.0f}" if k60_m240 else f"5MA斜率 {m5sl:+.2f}%"},
        {"id": "br", "label": "廣度脫離冰點（站20MA ≥ 15% 且漲大於跌）", "ok": b3, "w": 20, "now": f"站20MA {p20}%｜漲{up_all}/跌{down_all}"},
        {"id": "chip", "label": "上市法人止賣轉買（淨額 > 0 億）", "ok": b4, "w": 15, "now": f"三大法人 {tw_tot:+.1f}億（外{tw_f:+.1f}億）"},
        {"id": "osc", "label": "日K動能翻揚（MACD翻揚或KD低檔轉強）", "ok": b5, "w": 20, "now": f"KD({k_val}/{d_val})"},
    ]
    bull_score = sum(x["w"] for x in bull_checks if x["ok"])
    bull_cnt = sum(1 for x in bull_checks if x["ok"])

    # 2. 多翻空反轉（5項檢核，滿分100）
    s1 = (c < m20) or (m20sl < 0) or (m240 > 0 and c < m240)
    s2 = (c < m5 and m5sl < 0) or (k60_dir == -1) or (tx_60m is not None and not k60_above240)
    s3 = (p20 < 38.0) or (down_all > up_all * 1.35)
    s4 = (tw_tot <= -150.0) or (oi_net is not None and oi_net <= -35000)
    s5 = macd_bear_turn or kd_bear_turn
    bear_checks = [
        {"id": "ma", "label": f"跌破月線（{m20:,.0f}）或月線斜率下彎", "ok": s1, "w": 25, "now": f"月線斜率 {m20sl:+.2f}%｜收盤 {c:,.1f}"},
        {"id": "k60", "label": "跌破 5MA 下彎或失守 60分K 240MA", "ok": s2, "w": 20, "now": f"5MA {m5:,.0f} ({m5sl:+.2f}%)"},
        {"id": "br", "label": "全市場廣度背離／急縮（站20MA < 38%）", "ok": s3, "w": 20, "now": f"站20MA {p20}%｜跌{down_all}家"},
        {"id": "chip", "label": "法人籌碼大提款（≤ -150億 或空單偏重）", "ok": s4, "w": 20, "now": f"法人 {tw_tot:+.1f}億" + (f"｜期貨{oi_net:,}" if oi_net is not None else "")},
        {"id": "osc", "label": "日K動能轉弱（MACD翻黑或KD死叉）", "ok": s5, "w": 15, "now": f"KD({k_val}/{d_val})"},
    ]
    bear_score = sum(x["w"] for x in bear_checks if x["ok"])
    bear_cnt = sum(1 for x in bear_checks if x["ok"])

    in_bear_zone = rg_key in ("CRASH_ALERT", "BEAR_DEFENSE")
    if in_bear_zone:
        if bull_score >= 65 or bull_cnt >= 4:
            sig, lbl_t, lv, cls = "BULL_REVERSAL", "🚀 大盤空翻多反轉確認", "ok", "b-up"
            adv = f"大盤已滿足 {bull_cnt}/5 項翻多條件（{bull_score}分），空頭慣性正式扭轉！可分批回補「資金連入×雙流×反轉」領漲股，防守點看 {min(m5, m240):,.0f}。"
        elif bull_score >= 40 or bull_cnt >= 2:
            sig, lbl_t, lv, cls = "BULL_PREP", "🌱 大盤築底翻多醞釀中", "warn", "b-amber"
            adv = f"已亮起 {bull_cnt}/5 項右側翻多訊號（{bull_score}分），尚未全面確認前維持輕倉試單，待重返 {max(m20, m240):,.0f} 且法人轉買再放大部位。"
        else:
            sig, lbl_t, lv, cls = "BEAR_REVERSAL", "🚨 大盤空頭慣性未改・嚴防續跌", "danger", "b-down"
            adv = f"目前空頭壓力高達 {bear_score} 分（{bear_cnt}/5項偏空），切忌左側接刀；等待站回 5MA ({m5:,.0f}) 並翻揚且站月線廣度突破 15%。"
    else:
        if bear_score >= 65 or bear_cnt >= 4:
            sig, lbl_t, lv, cls = "BEAR_REVERSAL", "🚨 大盤多翻空反轉警報", "danger", "b-down"
            adv = f"高檔已觸發 {bear_cnt}/5 項翻空警示（{bear_score}分）！立即將總倉位降至防禦水位，破 60分K 20MA 或 3% 停損標的果斷獲利了結。"
        elif bear_score >= 40 or bear_cnt >= 2:
            sig, lbl_t, lv, cls = "BEAR_PREP", "⚠️ 大盤高檔轉弱警戒", "warn", "b-amber"
            adv = f"出現 {bear_cnt}/5 項轉弱徵兆（{bear_score}分），勿再盲目追高；嚴守月線 {m20:,.0f} 防守線，汰弱留強。"
        else:
            sig, lbl_t, lv, cls = "TREND_HOLD", "✅ 多頭趨勢延續・尚無反轉警報", "ok", "b-cyan"
            adv = f"大盤多頭結構穩固（翻空警訊僅 {bear_cnt}/5 項），可依位階倉位上限抱牢強勢股，月線 {m20:,.0f} 為主要波段防守線。"

    return {
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "regimeKey": rg_key,
        "signal": sig,
        "label": lbl_t,
        "level": lv,
        "badgeCls": cls,
        "bullTurnScore": bull_score,
        "bullTurnCount": bull_cnt,
        "bearTurnScore": bear_score,
        "bearTurnCount": bear_cnt,
        "confirmLine": round(max(m20, m240) if in_bear_zone else m20, 1),
        "warnLine": round(min(m20, m240) if not in_bear_zone else m240, 1),
        "actionAdvice": adv,
        "bullChecks": bull_checks,
        "bearChecks": bear_checks,
    }


def build_hot_stocks_analysis(stocks, total_turnover_yi, trade_dt, ts_now):
    """
    V21.9.2 全市場熱門股多維度分析引擎
    涵蓋：成交金額吸金王(億)、爆量量比異動、法人搶籌核心、誘多出貨避雷與資金集中度體檢。
    """
    eq = [s for s in stocks if s.get("tp") == "股票" and s.get("ind") != "ETF" and s.get("lots", 0) >= 300]
    if not eq:
        eq = [s for s in stocks if s.get("ind") != "ETF"]

    enriched = []
    for s in eq:
        t_yi = round((s["price"] * s["lots"] * 1000.0) / 1e8, 2)
        i_yi = round((s["il"] * s["price"] * 1000.0) / 1e8, 2)
        vr = float(s.get("vr") or 1.0)
        chg = float(s.get("chg") or 0.0)
        v21 = float(s.get("v21") or 50.0)
        bias20 = float(s.get("bias20") or 0.0)
        zd = int(s.get("zhu_dir", 1 if s.get("zhu") else 0))
        bd = int(s.get("b60_dir", 1 if s.get("b60") else 0))
        rv = s.get("rv") if isinstance(s.get("rv"), dict) else None

        # 綜合熱度分數（成交金額45% + 量比爆發25% + 振幅動能15% + 法人影響力15%）
        hot_sc = round(
            math.log1p(max(t_yi, 0.0) * 8.0) * 14.0
            + min(vr, 8.0) * 4.2
            + min(abs(chg), 10.0) * 1.9
            + min(abs(i_yi), 25.0) * 1.25,
            1,
        )

        # 熱門股多空體檢定位標籤
        if rv and rv.get("lv") == 2:
            h_tag, h_cls = "🔄 熱門反轉買點", "b-purple"
            h_note = f"熱門焦點觸發股價反轉買入({rv.get('sc')}分)，防守 {s['sl']}"
        elif zd == 1 and bd == 1 and s["il"] >= 0 and bias20 <= 6.5:
            h_tag, h_cls = "🚀 熱門雙流領漲", "b-up"
            h_note = f"雙流多頭＋法人偏多，回測均線可順勢追蹤（停損 {s['sl']}）"
        elif chg >= 2.0 and s["il"] > 0 and i_yi >= 0.8:
            h_tag, h_cls = "🔥 爆量法人真主流", "b-up"
            h_note = f"量價齊揚獲法人買超 {i_yi:+.1f}億，主流吸金核心"
        elif chg >= 2.0 and (s["il"] < -300 or i_yi <= -1.5):
            h_tag, h_cls = "⚠️ 拉高法人出貨", "b-amber"
            h_note = f"股價上漲但法人反手賣超 {i_yi:+.1f}億，慎防當沖／隔日沖倒貨"
        elif chg <= -2.5 and (s["il"] < 0 or vr >= 1.5):
            h_tag, h_cls = "🚨 爆量下殺重災", "b-down"
            h_note = f"帶量重挫 {chg:+.2f}%、法人 {i_yi:+.1f}億，嚴禁左手接刀"
        elif chg < 0 and s["il"] > 0 and i_yi >= 1.0:
            h_tag, h_cls = "💎 壓盤法人低接", "b-cyan"
            h_note = f"震盪收黑但法人逆勢吸籌 {i_yi:+.1f}億，觀察止跌翻紅訊號"
        elif bias20 >= 8.0:
            h_tag, h_cls = "🌡️ 熱門乖離過熱", "b-amber"
            h_note = f"距月線乖離 +{bias20:.1f}% 偏高，靜待拉回不追市價"
        else:
            h_tag, h_cls = "⚡ 當沖換手焦點", "b-muted"
            h_note = f"成交 {t_yi:.1f}億（量比 {vr:.2f}x），多空分歧觀望方向"

        enriched.append({
            "c": s["code"], "n": s["name"], "m": s["mkt"], "i": s["ind"],
            "p": s["price"], "ch": chg, "v": s["lots"], "vr": round(vr, 2),
            "tYi": t_yi, "il": s["il"], "iYi": i_yi, "fl": s["fl"], "tl": s["tl"],
            "rs": s["rs_rk"], "s": v21, "sl": s["sl"], "b": s["b60s"],
            "z": s["zhu"], "zd": zd, "bd": bd, "rv": rv,
            "hotScore": hot_sc, "hotTag": h_tag, "hotCls": h_cls, "hotNote": h_note,
        })

    top20 = sorted(enriched, key=lambda x: x["hotScore"], reverse=True)[:20]
    by_turn = [x["c"] for x in sorted(enriched, key=lambda x: x["tYi"], reverse=True)[:15]]
    by_spike = [x["c"] for x in sorted([x for x in enriched if x["tYi"] >= 1.0], key=lambda x: (x["vr"], x["tYi"]), reverse=True)[:15]]
    by_insti = [x["c"] for x in sorted(enriched, key=lambda x: x["iYi"], reverse=True)[:15]]

    top20_turn = round(sum(x["tYi"] for x in top20), 1)
    top20_share = round(top20_turn / max(total_turnover_yi, 1.0) * 100.0, 1)
    top20_insti = round(sum(x["iYi"] for x in top20), 1)
    up_cnt = sum(1 for x in top20 if x["ch"] > 0)
    dn_cnt = sum(1 for x in top20 if x["ch"] < 0)
    bull_main_cnt = sum(1 for x in top20 if x["hotTag"] in ("🔥 爆量法人真主流", "🚀 熱門雙流領漲", "🔄 熱門反轉買點"))
    trap_cnt = sum(1 for x in top20 if x["hotTag"] in ("⚠️ 拉高法人出貨", "🚨 爆量下殺重災"))
    ind_cnt = {}
    for x in top20:
        ind_cnt[x["i"]] = ind_cnt.get(x["i"], 0) + 1
    top_inds = [{"ind": k, "cnt": v} for k, v in sorted(ind_cnt.items(), key=lambda z: z[1], reverse=True)[:3]]

    return {
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "summary": {
            "top20TurnoverYi": top20_turn,
            "top20SharePct": top20_share,
            "top20InstiYi": top20_insti,
            "upCnt": up_cnt,
            "downCnt": dn_cnt,
            "bullMainCnt": bull_main_cnt,
            "trapCnt": trap_cnt,
            "topIndustries": top_inds,
        },
        "top20": top20,
        "byTurnover": by_turn,
        "byVolumeSpike": by_spike,
        "byInsti": by_insti,
    }


def build_stock_inflow_analysis(stocks, daily_cache_mem, ph, trade_dt, ts_now):
    """
    V21.9.3 全市場個股資金流入深度分析引擎
    計算每檔個股：估計成交額(億)、當日量價淨資金流(億)、近5日累計量價淨流入(億)、
    連續量價流入天數(pvStk)、三大法人買賣超金額(億/外資/投信)、法人成交佔比(%)與法人連買天數(iStk)。
    """
    insti_hist = ph.get("_stock_insti_hist")
    if not isinstance(insti_hist, dict):
        insti_hist = {}
    prev_dts = sorted(d for d in insti_hist.keys() if re.match(r"^\d{4}-\d{2}-\d{2}$", d) and d < trade_dt)

    def _streak(vals):
        if not vals or abs(vals[-1]) < 1e-6:
            return 0
        pos = vals[-1] > 0
        cnt = 0
        for v in reversed(vals):
            if (pos and v > 0) or ((not pos) and v < 0):
                cnt += 1
            else:
                break
        return cnt if pos else -cnt

    today_insti_snap = {}
    enriched = []

    for s in stocks:
        c = s["code"]
        px = float(s.get("price") or 0.0)
        lots = int(s.get("lots") or 0)
        chg = float(s.get("chg") or 0.0)
        vr = float(s.get("vr") or 1.0)
        il = float(s.get("il") or 0.0)
        fl = float(s.get("fl") or 0.0)
        tl = float(s.get("tl") or 0.0)

        t_yi = round((px * lots * 1000.0) / 1e8, 2)
        pv_yi = round((1.0 if chg > 0 else (-1.0 if chg < 0 else 0.0)) * t_yi, 2)
        i_yi = round((il * px * 1000.0) / 1e8, 2)
        f_yi = round((fl * px * 1000.0) / 1e8, 2)
        tr_yi = round((tl * px * 1000.0) / 1e8, 2)
        i_ratio = round((i_yi / max(t_yi, 0.01)) * 100.0, 1) if t_yi >= 0.05 else 0.0

        # 由 daily_cache_mem 計算近 10 日個股量價淨資金流與連續流入天數
        bars = daily_cache_mem.get(c) or []
        pv_series = []
        if len(bars) >= 2:
            tail = bars[-11:]
            for k in range(1, len(tail)):
                b, pb = tail[k], tail[k - 1]
                val_yi = (float(b["c"]) * float(b["v"]) * 1000.0) / 1e8
                diff = float(b["c"]) - float(pb["c"])
                sgn = 1.0 if diff > 0 else (-1.0 if diff < 0 else 0.0)
                pv_series.append(round(sgn * val_yi, 2))
            if tail[-1]["t"][:10] == trade_dt and pv_series:
                pv_series[-1] = pv_yi
            else:
                pv_series.append(pv_yi)
        else:
            pv_series = [pv_yi]

        pv5_yi = round(sum(pv_series[-5:]), 2)
        pv_stk = _streak(pv_series)

        # 法人連買/連賣天數（由滾動歷史紀錄累積）
        if abs(i_yi) >= 0.25:
            today_insti_snap[c] = i_yi
        i_series = [float((insti_hist.get(d) or {}).get(c, 0.0)) for d in prev_dts[-9:]] + [i_yi]
        i_stk = _streak(i_series)

        # 綜合個股資金流入評分 (0~100)
        raw_sc = (
            math.log1p(max(pv_yi, 0.0) * 6.0) * 10.5
            + math.log1p(max(i_yi, 0.0) * 10.0) * 12.0
            + math.log1p(max(pv5_yi, 0.0) * 3.0) * 6.5
            + max(0, min(pv_stk, 5)) * 4.2
            + max(0, min(i_stk, 5)) * 4.5
            + (8.0 if (fl > 0 and tl > 0) else 0.0)
            + (min(max(i_ratio, 0.0), 35.0) * 0.35)
            + (min(max(vr - 1.0, 0.0), 4.0) * 2.5 if chg > 0 else 0.0)
        )
        if i_yi < -1.0:
            raw_sc -= min(22.0, abs(i_yi) * 2.0)
        if chg < -2.0 and i_yi <= 0:
            raw_sc *= 0.4
        inflow_sc = round(max(0.0, min(100.0, raw_sc)), 1)

        # 資金流入定性標籤
        if pv_yi > 0 and i_yi >= 1.0 and (pv_stk >= 2 or i_stk >= 2 or (fl > 0 and tl > 0)):
            ftag, fcls = "🔥 雙金連日強流", "b-up"
            fnote = f"量價淨流入 +{pv_yi:.1f}億（連{max(pv_stk,1)}日）且法人大買 +{i_yi:.1f}億（佔成交 {i_ratio:.0f}%）"
        elif pv_yi > 0 and i_yi >= 0.5:
            ftag, fcls = "💰 價量法人雙流入", "b-up"
            fnote = f"收紅帶量 +{pv_yi:.1f}億、法人同步買超 +{i_yi:.1f}億，真金白銀推進"
        elif i_yi >= 0.8 and chg <= 0:
            ftag, fcls = "💎 壓盤法人低接", "b-cyan"
            fnote = f"股價震盪壓回但法人逆勢掃貨 +{i_yi:.1f}億（外{f_yi:+.1f}/投{tr_yi:+.1f}億）"
        elif pv_stk >= 3 and pv5_yi >= 2.0:
            ftag, fcls = "📅 連日價量吸金", "b-purple"
            fnote = f"連續 {pv_stk} 日收紅量價淨流入，近5日累計 +{pv5_yi:.1f}億"
        elif i_yi >= 0.3 and i_ratio >= 12.0:
            ftag, fcls = "🏦 法人鎖籌吸納", "b-cyan"
            fnote = f"法人買超佔今日成交 {i_ratio:.1f}%（+{i_yi:.1f}億），籌碼高度集中"
        elif pv_yi >= 3.0 and i_yi <= -1.0:
            ftag, fcls = "⚠️ 拉價法人調節", "b-amber"
            fnote = f"價量湧入 +{pv_yi:.1f}億但法人趁勢賣超 {i_yi:+.1f}億，慎防短線隔日沖"
        else:
            ftag, fcls = "⚡ 短線資金換手", "b-muted"
            fnote = f"成交 {t_yi:.1f}億（量比 {vr:.2f}x），法人 {i_yi:+.1f}億"

        # 寫回個股字典，供 web_stocks、三刀流240MA 交叉確認與前端即時引擎使用
        s["t_yi"] = t_yi
        s["pv_yi"] = pv_yi
        s["pv5_yi"] = pv5_yi
        s["pv_stk"] = pv_stk
        s["i_yi"] = i_yi
        s["i_ratio"] = i_ratio
        s["i_stk"] = i_stk
        s["inflow_sc"] = inflow_sc
        s["inflow_tag"] = ftag

        if s.get("tp") == "股票" and s.get("ind") != "ETF" and lots >= 300 and (pv_yi > 0 or i_yi > 0.3 or pv_stk >= 2):
            enriched.append({
                "c": c, "n": s["name"], "m": s["mkt"], "i": s["ind"],
                "p": px, "ch": chg, "v": lots, "vr": round(vr, 2),
                "tYi": t_yi, "pvYi": pv_yi, "pv5Yi": pv5_yi, "pvStk": pv_stk,
                "il": il, "iYi": i_yi, "fYi": f_yi, "trYi": tr_yi,
                "fl": fl, "tl": tl, "iRatio": i_ratio, "iStk": i_stk,
                "rs": s["rs_rk"], "s": s["v21"], "sl": s["sl"],
                "b": s["b60s"], "b240x": s.get("b240x"),
                "inflowScore": inflow_sc, "inflowTag": ftag, "inflowCls": fcls, "inflowNote": fnote,
            })

    # 儲存近 15 日個股法人歷史供後續累積連買天數
    insti_hist[trade_dt] = today_insti_snap
    keep_dts = sorted(d for d in insti_hist.keys() if re.match(r"^\d{4}-\d{2}-\d{2}$", d))[-15:]
    ph["_stock_insti_hist"] = {d: insti_hist[d] for d in keep_dts}

    top25 = sorted(enriched, key=lambda x: (x["inflowScore"], x["iYi"], x["pvYi"]), reverse=True)[:25]
    by_insti = [x["c"] for x in sorted([x for x in enriched if x["iYi"] > 0], key=lambda x: x["iYi"], reverse=True)[:15]]
    by_consec = [x["c"] for x in sorted([x for x in enriched if x["pvStk"] >= 2 or x["iStk"] >= 2], key=lambda x: (max(x["pvStk"], x["iStk"]), x["pv5Yi"], x["iYi"]), reverse=True)[:15]]
    by_ratio = [x["c"] for x in sorted([x for x in enriched if x["iYi"] >= 0.4 and x["tYi"] >= 1.0], key=lambda x: (x["iRatio"], x["iYi"]), reverse=True)[:15]]

    top20 = top25[:20]
    dual_in_cnt = sum(1 for x in enriched if x["pvYi"] > 0 and x["iYi"] >= 0.5)
    consec_cnt = sum(1 for x in enriched if x["pvStk"] >= 3 or x["iStk"] >= 3)

    return {
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "summary": {
            "qualifiedCnt": len(enriched),
            "dualInflowCnt": dual_in_cnt,
            "consecInflowCnt": consec_cnt,
            "top20TurnYi": round(sum(x["tYi"] for x in top20), 1),
            "top20InstiYi": round(sum(x["iYi"] for x in top20), 1),
            "top20Pv5Yi": round(sum(x["pv5Yi"] for x in top20), 1),
        },
        "top25": top25,
        "byInstiYi": by_insti,
        "byConsec": by_consec,
        "byRatio": by_ratio,
    }


def build_blade240_breakout_analysis(stocks, trade_dt, ts_now):
    """
    V21.9.3 三刀流剛突破 240MA 起漲分析引擎
    鎖定全市場「60分K 均線三刀流（20/60/240MA）剛突破 240MA 大紫生命線」及「貼近 240MA 蓄勢」個股，
    並交叉比對「個股資金流入」做雙重真突破驗證。
    """
    items = []
    for s in stocks:
        if s.get("tp") != "股票" or s.get("ind") == "ETF" or s.get("lots", 0) < 300:
            continue
        bx = s.get("b240x")
        if not isinstance(bx, dict) or int(bx.get("st") or 0) <= 0:
            continue

        st = int(bx["st"])
        ago = bx.get("ago")
        m240 = float(bx.get("m240") or 0.0)
        b240 = float(bx.get("b240") or 0.0)
        is_proxy = bool(bx.get("px"))

        t_yi = float(s.get("t_yi") or 0.0)
        i_yi = float(s.get("i_yi") or 0.0)
        pv_yi = float(s.get("pv_yi") or 0.0)
        pv_stk = int(s.get("pv_stk") or 0)
        inflow_sc = float(s.get("inflow_sc") or 0.0)
        vr = float(s.get("vr") or 1.0)
        il = float(s.get("il") or 0.0)

        has_inflow = bool((i_yi >= 0.3 or il > 100) or (pv_yi >= 1.5 and il >= 0) or inflow_sc >= 45.0)

        if st == 3:
            stage_lbl = "⚔️ 三刀多頭・剛破240MA"
            stage_cls = "b-up"
        elif st == 2:
            stage_lbl = "⚡ 剛破60K 240MA・蓄勢" if not is_proxy else "⚡ 剛破等效240MA・蓄勢"
            stage_cls = "b-purple"
        else:
            stage_lbl = "🔍 貼近240MA・待突破"
            stage_cls = "b-cyan"

        # 突破起漲綜合評分 (0~100)
        brk_sc = (
            (40.0 if st == 3 else (28.0 if st == 2 else 16.0))
            + (12.0 if not is_proxy else 4.0)
            + (14.0 if has_inflow else 0.0)
            + (8.0 if (s.get("fl", 0) > 0 and s.get("tl", 0) > 0) else (4.0 if il > 0 else 0.0))
            + (min(max(vr - 0.8, 0.0), 3.0) * 4.5)
            + (8.0 if (0.0 <= b240 <= 3.5) else (4.0 if b240 <= 6.0 else 0.0))
            + (6.0 if s.get("zhu") else 0.0)
        )
        brk_sc = round(min(100.0, max(0.0, brk_sc)), 1)

        ago_txt = (
            f"近 {ago} 根60K剛破" if (ago and not is_proxy)
            else (f"近 {ago} 日剛破(等效)" if (ago and is_proxy)
                  else ("低乖離三刀初成" if st == 3 else "逼近240MA壓力"))
        )
        px = float(s["price"])
        buy_lo = round(max(m240, px * 0.985), 2) if (st >= 2 and m240 > 0) else round(px * 0.985, 2)
        buy_hi = round(px * 1.015, 2)
        if buy_lo > buy_hi:
            buy_lo = round(px * 0.985, 2)

        reasons = []
        if st == 3:
            reasons.append("60分K 20>60>240MA 三刀多頭翻揚")
        elif st == 2:
            reasons.append(f"剛由下往上站上240MA ({m240:.2f})")
        else:
            reasons.append(f"距240MA僅 {b240:+.2f}% 蓄勢挑戰")
        if has_inflow:
            reasons.append(f"資金流入確認(法人{i_yi:+.1f}億/量價{pv_yi:+.1f}億)")
        if vr >= 1.3:
            reasons.append(f"帶量突破({vr:.2f}x)")
        if s.get("zhu"):
            reasons.append("朱家泓日K同步多頭")

        items.append({
            "c": s["code"], "n": s["name"], "m": s["mkt"], "i": s["ind"],
            "p": px, "ch": s["chg"], "v": s["lots"], "vr": round(vr, 2),
            "rs": s["rs_rk"], "s": s["v21"], "sl": s["sl"],
            "m240": m240, "b240": b240, "bm": s.get("bm"), "b": s["b60s"],
            "st": st, "ago": ago, "agoTxt": ago_txt, "isProxy": is_proxy,
            "stageLbl": stage_lbl, "stageCls": stage_cls,
            "tYi": t_yi, "iYi": i_yi, "il": il, "pvStk": pv_stk,
            "hasInflow": has_inflow, "brkScore": brk_sc,
            "buyLow": buy_lo, "buyHigh": buy_hi, "reasons": reasons[:4],
        })

    items.sort(key=lambda x: (1 if x["hasInflow"] else 0, x["st"], x["brkScore"], x["s"]), reverse=True)
    trio_cnt = sum(1 for x in items if x["st"] == 3)
    cross_cnt = sum(1 for x in items if x["st"] == 2)
    near_cnt = sum(1 for x in items if x["st"] == 1)
    dual_inflow_cnt = sum(1 for x in items if x["st"] >= 2 and x["hasInflow"])

    return {
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "summary": {
            "total": len(items),
            "trioFreshCnt": trio_cnt,
            "justCrossCnt": cross_cnt,
            "nearWatchCnt": near_cnt,
            "inflowDual240Cnt": dual_inflow_cnt,
        },
        "list": items[:40],
    }


# ==================== V21.9.11 MOCHA SPOT-FIRST DAY-TRADING 45-STOCK POOL AUTO-SCREENING -> TOP 20 & OPEN-5M ====================
MOCHA_POOL_45 = [
    {"c": "2330", "n": "台積電",     "tk": "2330.TW",  "fc": "QFF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "2454", "n": "聯發科",     "tk": "2454.TW",  "fc": "PUF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "3443", "n": "創意",       "tk": "3443.TW",  "fc": "RWF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "3661", "n": "世芯-KY",    "tk": "3661.TW",  "fc": "UOF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "3105", "n": "穩懋",       "tk": "3105.TWO", "fc": "QIF", "ft": "小型", "grp": "關鍵元件",     "mini20": True},
    {"c": "2383", "n": "台光電",     "tk": "2383.TW",  "fc": "SFF", "ft": "小型", "grp": "PCB材料",      "mini20": True},
    {"c": "2308", "n": "台達電",     "tk": "2308.TW",  "fc": "RVF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "2368", "n": "金像電",     "tk": "2368.TW",  "fc": "VGF", "ft": "小型", "grp": "PCB材料",      "mini20": True},
    {"c": "2345", "n": "智邦",       "tk": "2345.TW",  "fc": "SEF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "3653", "n": "健策",       "tk": "3653.TW",  "fc": "RGF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "4958", "n": "臻鼎-KY",    "tk": "4958.TW",  "fc": "VVF", "ft": "小型", "grp": "PCB材料",      "mini20": True},
    {"c": "3711", "n": "日月光投控", "tk": "3711.TW",  "fc": "VPF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "2327", "n": "國巨*",      "tk": "2327.TW",  "fc": "QEF", "ft": "小型", "grp": "關鍵元件",     "mini20": True},
    {"c": "3017", "n": "奇鋐",       "tk": "3017.TW",  "fc": "UHF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "2059", "n": "川湖",       "tk": "2059.TW",  "fc": "SVF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "6223", "n": "旺矽",       "tk": "6223.TWO", "fc": "UWF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "3529", "n": "力旺",       "tk": "3529.TWO", "fc": "RSF", "ft": "小型", "grp": "半導體IP",     "mini20": True},
    {"c": "3008", "n": "大立光",     "tk": "3008.TW",  "fc": "OLF", "ft": "小型", "grp": "關鍵元件",     "mini20": True},
    {"c": "8299", "n": "群聯",       "tk": "8299.TWO", "fc": "QNF", "ft": "小型", "grp": "關鍵元件",     "mini20": True},
    {"c": "6669", "n": "緯穎",       "tk": "6669.TW",  "fc": "PWF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": True},
    {"c": "2317", "n": "鴻海",       "tk": "2317.TW",  "fc": "DHF", "ft": "標準", "grp": "AI伺服器權值", "mini20": False},
    {"c": "2382", "n": "廣達",       "tk": "2382.TW",  "fc": "DKF", "ft": "標準", "grp": "AI伺服器權值", "mini20": False},
    {"c": "2357", "n": "華碩",       "tk": "2357.TW",  "fc": "QRF", "ft": "小型", "grp": "AI伺服器權值", "mini20": False},
    {"c": "3034", "n": "聯詠",       "tk": "3034.TW",  "fc": "QHF", "ft": "小型", "grp": "半導體IP",     "mini20": False},
    {"c": "2379", "n": "瑞昱",       "tk": "2379.TW",  "fc": "QGF", "ft": "小型", "grp": "半導體IP",     "mini20": False},
    {"c": "3324", "n": "雙鴻",       "tk": "3324.TWO", "fc": "ULF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": False},
    {"c": "3533", "n": "嘉澤",       "tk": "3533.TW",  "fc": "RFF", "ft": "小型", "grp": "AI伺服器散熱", "mini20": False},
    {"c": "5269", "n": "祥碩",       "tk": "5269.TW",  "fc": "PNF", "ft": "小型", "grp": "半導體IP",     "mini20": False},
    {"c": "5274", "n": "信驊",       "tk": "5274.TWO", "fc": "QAF", "ft": "小型", "grp": "半導體IP",     "mini20": False},
    {"c": "1519", "n": "華城",       "tk": "1519.TW",  "fc": "VNF", "ft": "小型", "grp": "重電能源",     "mini20": False},
    {"c": "1513", "n": "中興電",     "tk": "1513.TW",  "fc": "SDF", "ft": "標準", "grp": "重電能源",     "mini20": False},
    {"c": "8046", "n": "南電",       "tk": "8046.TW",  "fc": "QSF", "ft": "小型", "grp": "PCB材料",      "mini20": False},
    {"c": "3037", "n": "欣興",       "tk": "3037.TW",  "fc": "IRF", "ft": "標準", "grp": "PCB材料",      "mini20": False},
    {"c": "3035", "n": "智原",       "tk": "3035.TW",  "fc": "IPF", "ft": "標準", "grp": "半導體IP",     "mini20": False},
    {"c": "3293", "n": "鈊象",       "tk": "3293.TWO", "fc": "PYF", "ft": "小型", "grp": "高價趨勢",     "mini20": False},
    {"c": "6472", "n": "保瑞",       "tk": "6472.TW",  "fc": "UQF", "ft": "小型", "grp": "高價趨勢",     "mini20": False},
    {"c": "2303", "n": "聯電",       "tk": "2303.TW",  "fc": "CCF", "ft": "標準", "grp": "半導體權值",   "mini20": False},
    {"c": "2301", "n": "光寶科",     "tk": "2301.TW",  "fc": "FQF", "ft": "標準", "grp": "AI伺服器權值", "mini20": False},
    {"c": "2408", "n": "南亞科",     "tk": "2408.TW",  "fc": "CYF", "ft": "標準", "grp": "記憶體族群",   "mini20": False},
    {"c": "2344", "n": "華邦電",     "tk": "2344.TW",  "fc": "FZF", "ft": "標準", "grp": "記憶體族群",   "mini20": False},
    {"c": "2337", "n": "旺宏",       "tk": "2337.TW",  "fc": "DIF", "ft": "標準", "grp": "記憶體族群",   "mini20": False},
    {"c": "2603", "n": "長榮",       "tk": "2603.TW",  "fc": "CZF", "ft": "標準", "grp": "航運熱門",     "mini20": False},
    {"c": "2609", "n": "陽明",       "tk": "2609.TW",  "fc": "DAF", "ft": "標準", "grp": "航運熱門",     "mini20": False},
    {"c": "2610", "n": "華航",       "tk": "2610.TW",  "fc": "DBF", "ft": "標準", "grp": "航運熱門",     "mini20": False},
    {"c": "1590", "n": "亞德客-KY",  "tk": "1590.TW",  "fc": "EPF", "ft": "標準", "grp": "高價趨勢",     "mini20": False},
]
MOCHA_MINI100_20 = [x for x in MOCHA_POOL_45 if x["mini20"]]


def _tw_tick(p):
    if p < 10: return 0.01
    if p < 50: return 0.05
    if p < 100: return 0.1
    if p < 500: return 0.5
    if p < 1000: return 1.0
    return 5.0


def run_mocha_daytrade_backtest(stocks, daily_cache_mem, trade_dt, ts_now):
    """V21.9.11 摩卡當沖現股專精版（Spot-First）× 45 檔股期標的海選 → 現股勝率最高 TOP 20"""
    SPOT_COST = 0.2355
    SPOT_BE_RAW = 0.2855
    smap = {s["code"]: s for s in stocks}

    tx_5m_raw = yf_ohlcv("^TWII", "60d", "5m")
    tx_by_day = {}
    for r in tx_5m_raw:
        d = r[0][:10]
        tx_by_day.setdefault(d, []).append({"t": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]})

    def _is_choppy(dbars):
        if len(dbars) < 3: return True
        f3 = dbars[:3]
        lw = sum(1 for b in f3 if (b["h"] - b["l"]) > 0 and abs(b["c"] - b["o"]) / (b["h"] - b["l"]) < 0.38)
        span = max(max(b["h"] for b in f3) - min(b["l"] for b in f3), 1e-6)
        return lw >= 2 and abs(f3[2]["c"] - f3[0]["o"]) / span < 0.28

    def _sum_tr(trs):
        n = len(trs)
        if n == 0:
            return {"trades": 0, "rawWinRate": 0.0, "spotWinRate": 0.0,
                    "realWinRate": 0.0, "beRate": 0.0, "lossRate": 0.0,
                    "avgRawRet": 0.0, "avgSpotRet": 0.0, "spotPF": 0.0}
        rr = [x["rawRet"] for x in trs]
        sr = [x["spotRet"] for x in trs]
        rw = sum(1 for x in trs if x.get("reason") != "BE" and x["spotRet"] >= 0.20)
        be = sum(1 for x in trs if not (x.get("reason") != "BE" and x["spotRet"] >= 0.20) and x["spotRet"] >= 0.0)
        ls = n - rw - be
        gw = sum(v for v in sr if v > 0)
        gl = abs(sum(v for v in sr if v <= 0))
        spf = round(min(9.99, gw / gl), 2) if gl > 1e-6 else (9.99 if gw > 0 else 0.0)
        return {
            "trades": n,
            "rawWinRate": round(sum(1 for v in rr if v > 0) / n * 100.0, 1),
            "spotWinRate": round(sum(1 for v in sr if v > 0) / n * 100.0, 1),
            "realWinRate": round(rw / n * 100.0, 1),
            "beRate": round(be / n * 100.0, 1),
            "lossRate": round(ls / n * 100.0, 1),
            "avgRawRet": round(sum(rr) / n, 3),
            "avgSpotRet": round(sum(sr) / n, 3),
            "spotPF": spf,
        }

    def _classify_tier(sf):
        if sf["trades"] < 3: return "LOW"
        if sf["spotPF"] >= 1.25 and sf["spotWinRate"] >= 50.0 and sf["realWinRate"] >= 30.0: return "A"
        if sf["spotPF"] >= 1.00 and sf["spotWinRate"] >= 42.0: return "B"
        return "C"

    def _win_rank_score(sf, spot_be_ticks=2):
        n = sf["trades"]
        if n == 0: return -999.0
        rel = 1.0 if n >= 4 else (0.65 if n == 3 else (0.35 if n == 2 else 0.15))
        tb = 4.0 if spot_be_ticks <= 1 else (1.5 if spot_be_ticks == 2 else -4.0)
        base = sf["spotWinRate"] * 0.45 + sf["realWinRate"] * 0.35 + min(sf["spotPF"], 4.0) * 9.5 + max(-0.5, min(sf["avgSpotRet"], 0.8)) * 20.0 + min(n, 14) * 0.5 + tb
        if sf["spotPF"] < 1.0: base -= 25.0
        return round(base * rel, 2)

    def _exit(dbars, idx, side, epx, sl, tp, cutoff, use_be=True, be_trig_r=0.80, be_min_pct=0.68):
        xpx, rsn = epx, "TIME"
        cur_sl = sl
        risk = abs(epx - sl)
        be_armed = False
        trig_dist = max(risk * be_trig_r, epx * (be_min_pct / 100.0))
        be_px = epx * (1.0 + SPOT_BE_RAW / 100.0) if side == 1 else epx * (1.0 - SPOT_BE_RAW / 100.0)
        for j in range(idx + 1, len(dbars)):
            b = dbars[j]
            hhmm = b["t"][11:16]
            if side == 1:
                if b["l"] <= cur_sl: xpx, rsn = cur_sl, ("BE" if be_armed else "SL"); break
                if tp is not None and b["h"] >= tp: xpx, rsn = tp, "TP"; break
                if use_be and (not be_armed) and risk > 0 and b["h"] >= epx + trig_dist:
                    be_armed = True
                    if be_px > cur_sl: cur_sl = be_px
            else:
                if b["h"] >= cur_sl: xpx, rsn = cur_sl, ("BE" if be_armed else "SL"); break
                if tp is not None and b["l"] <= tp: xpx, rsn = tp, "TP"; break
                if use_be and (not be_armed) and risk > 0 and b["l"] <= epx - trig_dist:
                    be_armed = True
                    if be_px < cur_sl: cur_sl = be_px
            xpx = b["c"]
            if hhmm >= cutoff: rsn = "CUTOFF"; break
        raw = ((xpx - epx) / epx * 100.0) if side == 1 else ((epx - xpx) / epx * 100.0)
        return {"rawRet": round(raw, 4), "spotRet": round(raw - SPOT_COST, 4), "reason": rsn}

    def _sim_one(it):
        raw5 = yf_ohlcv(it["tk"], "60d", "5m")
        if len(raw5) < 40:
            return it, [], [], 0, "", "", 0.0
        by_day = {}
        for r in raw5:
            d = r[0][:10]
            if trade_dt and d > trade_dt: continue
            by_day.setdefault(d, []).append({"t": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]})
        days = sorted(by_day.keys())
        if len(days) < 3:
            return it, [], [], 0, "", "", 0.0

        prev_info = {}
        db_mem = daily_cache_mem.get(it["c"]) or []
        for k in range(1, len(db_mem)):
            prev_info[db_mem[k]["t"][:10]] = {"pc": float(db_mem[k - 1]["c"]), "pv": float(db_mem[k - 1]["v"]) * 1000.0, "pv0": 0.0}
        for k in range(1, len(days)):
            d = days[k]
            pb = by_day[days[k - 1]]
            pv_5m = sum(x["v"] for x in pb)
            pv0 = pb[0]["v"] if pb else 0.0
            if d not in prev_info:
                prev_info[d] = {"pc": pb[-1]["c"], "pv": pv_5m, "pv0": pv0}
            else:
                prev_info[d]["pv0"] = pv0
                if prev_info[d]["pv"] <= 0: prev_info[d]["pv"] = pv_5m

        ft, ut = [], []
        for d in days:
            dbars = by_day[d]
            if len(dbars) < 12 or d not in prev_info or prev_info[d]["pc"] <= 0:
                continue
            pc, pv, pv0 = prev_info[d]["pc"], prev_info[d]["pv"], prev_info[d]["pv0"]
            choppy = _is_choppy(dbars)
            txb = tx_by_day.get(d) or []
            tx_dir = {}
            if txb:
                tx0 = txb[0]["o"]
                tcpv, tcv = 0.0, 0.0
                for tb in txb:
                    tv = max(tb["v"], 1.0)
                    tcpv += ((tb["h"] + tb["l"] + tb["c"]) / 3.0) * tv
                    tcv += tv
                    tvw = tcpv / tcv
                    hm_t = tb["t"][11:16]
                    tx_dir[hm_t] = 1 if (tb["c"] >= tx0 and tb["c"] >= tvw) else (-1 if tb["c"] < tvw else 0)

            cpv, cv, vwap, cl = 0.0, 0.0, [], []
            for b in dbars:
                v = max(b["v"], 1.0)
                cpv += ((b["h"] + b["l"] + b["c"]) / 3.0) * v
                cv += v
                vwap.append(cpv / cv)
                cl.append(b["c"])

            # S1: 開盤跳空法（現股精準版）
            b0 = dbars[0]
            gp = (b0["o"] / pc - 1.0) * 100.0
            r0 = max(b0["h"] - b0["l"], 1e-6)
            p0 = (b0["c"] - b0["l"]) / r0
            body0 = abs(b0["c"] - b0["o"]) / r0
            upw0 = (b0["h"] - max(b0["o"], b0["c"])) / r0
            vr0 = (b0["v"] / pv) if pv > 0 else 0.0
            vr0_open = (b0["v"] / pv0) if pv0 > 0 else 0.0
            if 1.2 <= gp <= 4.5 and b0["c"] > b0["o"] and p0 >= 0.58 and body0 >= 0.40 and upw0 <= 0.30 and (vr0 >= 0.04 or vr0_open >= 1.30) and b0["c"] >= vwap[0]:
                tk = _tw_tick(b0["c"])
                body_mid = (b0["o"] + b0["c"]) / 2.0
                raw_sl = max(b0["o"] - tk, min(body_mid, b0["c"] - tk * 3.0))
                rk = max(b0["c"] - raw_sl, b0["c"] * 0.0060)
                sl = b0["c"] - rk
                if rk / b0["c"] <= 0.022:
                    tp = b0["c"] + max(rk * 1.55, b0["c"] * 0.0095)
                    tr_u = _exit(dbars, 0, 1, b0["c"], sl, tp, "13:20", use_be=False); tr_u["code"], tr_u["strategy"], tr_u["side"] = it["c"], "S1_開盤跳空法", 1; ut.append(tr_u)
                    if tx_dir.get(b0["t"][11:16], 1) >= 0:
                        tr_f = _exit(dbars, 0, 1, b0["c"], sl, tp, "10:45", use_be=True, be_trig_r=0.85, be_min_pct=0.70); tr_f["code"], tr_f["strategy"], tr_f["side"] = it["c"], "S1_開盤跳空法", 1; ft.append(tr_f)

            boss_hi = max(b["h"] for b in dbars[:3])
            t2, t3, t4, t5, t2u, t3u, t4u, t5u = False, False, False, False, False, False, False, False
            for i in range(3, len(dbars) - 2):
                b = dbars[i]
                hm = b["t"][11:16]
                gold = (hm <= "10:15")
                pb_win = ("09:20" <= hm <= "10:30")
                td = tx_dir.get(hm, 0)
                av3 = sum(dbars[k]["v"] for k in range(max(0, i - 3), i)) / max(1, min(3, i))
                vrb = (b["v"] / av3) if av3 > 0 else 1.0
                tk = _tw_tick(b["c"])
                rng_b = max(b["h"] - b["l"], 1e-6)
                body_pct = abs(b["c"] - b["o"]) / rng_b
                up_wick = (b["h"] - max(b["o"], b["c"])) / rng_b
                dn_wick = (min(b["o"], b["c"]) - b["l"]) / rng_b
                chg_now = (b["c"] / pc - 1.0) * 100.0
                vw_bias = (b["c"] / vwap[i] - 1.0) * 100.0
                m5_now = sum(cl[max(0, i - 4):i + 1]) / min(5, i + 1)

                # S2: 強攻魔王線突破（現股拉寬波段版）
                if b["c"] > vwap[i] and b["c"] > boss_hi and dbars[i - 1]["c"] <= boss_hi and b["c"] > b["o"] and vrb >= 1.6:
                    raw_sl = min(b["l"], boss_hi) - tk
                    rk = max(b["c"] - raw_sl, b["c"] * 0.0065)
                    sl = b["c"] - rk
                    tp = b["c"] + max(rk * 1.75, b["c"] * 0.0115)
                    if not t2u:
                        tr = _exit(dbars, i, 1, b["c"], sl, tp, "13:20", use_be=False); tr["code"], tr["strategy"], tr["side"] = it["c"], "S2_強攻魔王線突破", 1; ut.append(tr); t2u = True
                    if (not t2) and gold and (not choppy) and td >= 0 and vwap[i] >= vwap[i - 1] and body_pct >= 0.45 and up_wick <= 0.30 and (0.5 <= chg_now <= 5.5) and vw_bias <= 2.0 and (rk / b["c"]) <= 0.016:
                        tr = _exit(dbars, i, 1, b["c"], sl, tp, "11:15", use_be=True, be_trig_r=0.95, be_min_pct=0.85); tr["code"], tr["strategy"], tr["side"] = it["c"], "S2_強攻魔王線突破", 1; ft.append(tr); t2 = True

                # S3: 力竭破均價放空（現股當沖先賣後買王牌）
                lh = (i >= 5 and max(x["h"] for x in dbars[i - 2:i + 1]) < max(x["h"] for x in dbars[:i - 2]))
                if chg_now < 7.0 and lh and dbars[i - 1]["c"] >= vwap[i - 1] and b["c"] < vwap[i] and b["c"] < b["o"] and vrb >= 1.5:
                    raw_sl = max(b["h"], vwap[i] + tk * 2.0) + tk
                    rk = max(raw_sl - b["c"], b["c"] * 0.0065)
                    sl = b["c"] + rk
                    tp = b["c"] - max(rk * 1.60, b["c"] * 0.0105)
                    if not t3u:
                        tr = _exit(dbars, i, -1, b["c"], sl, tp, "13:20", use_be=False); tr["code"], tr["strategy"], tr["side"] = it["c"], "S3_力竭破均價放空", -1; ut.append(tr); t3u = True
                    if (not t3) and gold and (not choppy) and td <= 0 and b["c"] < m5_now and body_pct >= 0.40 and dn_wick <= 0.30 and (rk / b["c"]) <= 0.015:
                        tr = _exit(dbars, i, -1, b["c"], sl, tp, "11:15", use_be=True, be_trig_r=0.80, be_min_pct=0.70); tr["code"], tr["strategy"], tr["side"] = it["c"], "S3_力竭破均價放空", -1; ft.append(tr); t3 = True

                # S4: 招牌箱型突破（現股高勝率版）
                if i >= 6:
                    bb = dbars[i - 5:i]
                    bh, bl = max(x["h"] for x in bb), min(x["l"] for x in bb)
                    bw = (bh - bl) / max(bl, 1e-6) * 100.0
                    m5p = sum(cl[i - 5:i]) / 5.0
                    m20 = sum(cl[max(0, i - 19):i + 1]) / min(20, i + 1)
                    v_pre = sum(x["v"] for x in bb[:3]) / 3.0
                    v_late = sum(x["v"] for x in bb[3:]) / 2.0
                    vol_contract = (v_late <= v_pre * 1.15)
                    if 0.30 <= bw <= 1.8 and b["c"] > bh and b["c"] > b["o"] and vrb >= 1.6 and m5_now > m5p and m5_now > m20:
                        raw_sl = min(b["l"], bh - tk) - tk
                        rk = max(b["c"] - raw_sl, b["c"] * 0.0060)
                        sl = b["c"] - rk
                        tp = b["c"] + max(rk * 1.55, b["c"] * 0.0100)
                        if not t4u:
                            tr = _exit(dbars, i, 1, b["c"], sl, tp, "13:20", use_be=False); tr["code"], tr["strategy"], tr["side"] = it["c"], "S4_招牌箱型突破", 1; ut.append(tr); t4u = True
                        if (not t4) and gold and (not choppy) and td >= 0 and b["c"] > vwap[i] and vwap[i] >= vwap[i - 1] and bl >= vwap[i] * 0.992 and body_pct >= 0.45 and up_wick <= 0.28 and vol_contract and 0.2 <= chg_now <= 5.5 and vw_bias <= 1.8 and (rk / b["c"]) <= 0.014:
                            tr = _exit(dbars, i, 1, b["c"], sl, tp, "11:15", use_be=True, be_trig_r=0.80, be_min_pct=0.68); tr["code"], tr["strategy"], tr["side"] = it["c"], "S4_招牌箱型突破", 1; ft.append(tr); t4 = True

                # S5: 🆕 強勢拉回均價線(VWAP)承接做多（現股免追高・免券源王牌）
                if i >= 5 and vwap[i] > vwap[i - 2] and (0.8 <= chg_now <= 5.5):
                    min_l2 = min(b["l"], dbars[i - 1]["l"])
                    touched_vw = (vwap[i] * 0.992 <= min_l2 <= vwap[i] * 1.004)
                    prior_pull = (dbars[i - 1]["c"] < dbars[i - 2]["c"] or dbars[i - 1]["c"] <= vwap[i - 1] * 1.003)
                    reclaim_go = (b["c"] > vwap[i] and b["c"] > b["o"] and b["c"] > dbars[i - 1]["h"] and body_pct >= 0.40 and up_wick <= 0.32)
                    if touched_vw and prior_pull and reclaim_go and vw_bias <= 1.5:
                        raw_sl = min(b["l"], dbars[i - 1]["l"], vwap[i] - tk) - tk
                        rk = max(b["c"] - raw_sl, b["c"] * 0.0055)
                        sl = b["c"] - rk
                        tp = b["c"] + max(rk * 1.65, b["c"] * 0.0105)
                        if not t5u:
                            tr = _exit(dbars, i, 1, b["c"], sl, tp, "13:20", use_be=False); tr["code"], tr["strategy"], tr["side"] = it["c"], "S5_回踩均價承接多", 1; ut.append(tr); t5u = True
                        if (not t5) and pb_win and (not choppy) and td >= 0 and (rk / b["c"]) <= 0.0135:
                            tr = _exit(dbars, i, 1, b["c"], sl, tp, "11:15", use_be=True, be_trig_r=0.80, be_min_pct=0.68); tr["code"], tr["strategy"], tr["side"] = it["c"], "S5_回踩均價承接多", 1; ft.append(tr); t5 = True

        return it, ft, ut, len(days), days[0], days[-1], by_day[days[-1]][-1]["c"]

    all_f, all_u, per_stock = [], [], []
    ws, we, max_days = "9999-99-99", "0000-00-00", 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        for f in as_completed([ex.submit(_sim_one, it) for it in MOCHA_POOL_45]):
            it, ft, ut, nd, ds, de, lpx = f.result()
            if nd == 0: continue
            all_f.extend(ft); all_u.extend(ut)
            if ds < ws: ws = ds
            if de > we: we = de
            max_days = max(max_days, nd)
            st_ref = smap.get(it["c"]) or {}
            px = float(st_ref.get("price") or lpx or 1.0)
            tk = _tw_tick(px)
            tk_pct = tk / px * 100.0
            sbt = math.ceil(SPOT_COST / tk_pct)
            sf = _sum_tr(ft)
            per_stock.append({
                "c": it["c"], "n": it["n"], "fc": it["fc"], "ft": it.get("ft", "小型"), "grp": it["grp"],
                "lastPx": round(px, 2), "tick": tk,
                "spotBeTicks": sbt,
                "days": nd,
                "tier": _classify_tier(sf),
                "winRankScore": _win_rank_score(sf, sbt),
                "filtered": sf,
                "unfiltered": _sum_tr(ut),
            })

    per_stock.sort(key=lambda x: (x["winRankScore"], x["filtered"]["spotPF"], x["filtered"]["spotWinRate"]), reverse=True)
    top20 = per_stock[:20]
    top20_codes = [x["c"] for x in top20]
    top20_set = set(top20_codes)
    by_strat = []
    for sn in ("S1_開盤跳空法", "S2_強攻魔王線突破", "S3_力竭破均價放空", "S4_招牌箱型突破", "S5_回踩均價承接多"):
        by_strat.append({
            "strategy": sn,
            "filtered": _sum_tr([x for x in all_f if x["strategy"] == sn]),
            "unfiltered": _sum_tr([x for x in all_u if x["strategy"] == sn]),
        })
    ov_f, ov_u = _sum_tr(all_f), _sum_tr(all_u)
    ov_top20 = _sum_tr([x for x in all_f if x.get("code") in top20_set])
    ov_long = _sum_tr([x for x in all_f if x.get("side", 1) == 1])
    ov_core = _sum_tr([x for x in all_f if x["strategy"] in ("S3_力竭破均價放空", "S4_招牌箱型突破", "S5_回踩均價承接多")])
    compact_trades = [
        {"c": x["code"], "st": x["strategy"][:2], "sd": x.get("side", 1), "r": x["rawRet"], "sp": x["spotRet"], "rsn": x["reason"]}
        for x in all_f
    ]

    return {
        "calibrated": len(per_stock) > 0,
        "version": "V21.9.11-SpotFirst",
        "tradeMode": "SPOT_ONLY",
        "poolMode": "pool45",
        "tradeDate": trade_dt,
        "syncedAt": ts_now,
        "windowStart": ws if ws != "9999-99-99" else trade_dt,
        "windowEnd": we if we != "0000-00-00" else trade_dt,
        "tradingDays": max_days,
        "poolSize": len(per_stock),
        "sampleSize": len(top20),
        "top20Codes": top20_codes,
        "spotCostPct": SPOT_COST,
        "spotBeRawPct": SPOT_BE_RAW,
        "overallFiltered": ov_f,
        "overallUnfiltered": ov_u,
        "overallTop20": ov_top20,
        "overallLong": ov_long,
        "overallCore": ov_core,
        "filterLift": {
            "tradesAvoided": max(0, ov_u["trades"] - ov_f["trades"]),
            "spotWinRateDelta": round(ov_f["spotWinRate"] - ov_u["spotWinRate"], 1),
            "spotPfDelta": round(ov_f["spotPF"] - ov_u["spotPF"], 2),
        },
        "byStrategy": by_strat,
        "perStock": top20,
        "allPoolStocks": per_stock,
        "trades": compact_trades,
    }

def lbl(sc):
    if sc >= 90: return ("極強勢", "優先觀察突破")
    if sc >= 85: return ("強勢", "主升段候選")
    if sc >= 80: return ("偏強", "等待進場訊號")
    if sc >= 70: return ("中性偏多", "持續觀察")
    if sc >= 60: return ("中性", "暫不追價")
    if sc >= 50: return ("偏弱", "注意風險")
    return ("弱勢", "優先避開")


def pct_rank(items, kin, kout, scale=99.0):
    v = [(i, x[kin]) for i, x in enumerate(items) if x.get(kin) is not None]
    if not v:
        for x in items:
            x[kout] = round(scale * 0.5, 1)
        return
    v.sort(key=lambda z: z[1])
    n = len(v)
    for ri, (oi, _) in enumerate(v):
        items[oi][kout] = round((ri + 1) / n * scale, 1)
    for x in items:
        if kout not in x:
            x[kout] = round(scale * 0.5, 1)


def main():
    t0 = time.time()
    MACRO = load_macro()
    log("==================================================")
    log("🚀 V21.9.0 GitHub Actions 雲端全自動盤後更新引擎啟動！")
    log(f"🕒 台灣時間：{NOW_TW.strftime('%Y-%m-%d %H:%M:%S')}")
    log("==================================================")

    # 讀取歷史紀錄檔（含 TAIFEX 備援）
    hf = os.path.join(DATA_DIR, "v21_hist.json")
    ph = {}
    if os.path.exists(hf):
        try:
            with open(hf, "r", encoding="utf-8") as f:
                ph = json.load(f)
        except Exception:
            ph = {}

    log("📡 [1/6] 抓取美股、美債10Y、匯率、加權與櫃買指數（官方 OHLCV 校準）...")
    idx_meta = {
        "DJI": ("道瓊工業", "^DJI"), "SP500": ("標普500", "^GSPC"), "NASDAQ": ("那斯達克", "^IXIC"),
        "SOX": ("費城半導體", "^SOX"), "NVDA": ("輝達 NVDA", "NVDA"), "TSM": ("台積電 ADR", "TSM"),
        "US10Y": ("美債10Y", "^TNX"), "DXY": ("美元指數", "DX-Y.NYB"), "USDTWD": ("美元兌台幣", "TWD=X"),
        "TAIEX": ("加權指數", "^TWII"), "OTC": ("櫃買指數", "^TWOII")
    }
    gsum, gfr = {}, {}
    for k, (lb, sym) in idx_meta.items():
        dec = 3 if k in ("USDTWD", "US10Y") else 2
        if k in ("TAIEX", "OTC"):
            rw = yf_ohlcv(sym, "3y", "1d")
            if len(rw) >= 2:
                gfr[k] = rw
                c, p = rw[-1][4], rw[-2][4]
                chg = (c - p) / p * 100.0 if p > 0 else 0.0
                gsum[k] = {"lb": lb, "sym": sym, "dt": rw[-1][0][:10], "c": round(c, dec), "chg": round(chg, 2)}
        else:
            gq = yf_global_quote(sym, dec=dec)
            if gq:
                gsum[k] = {"lb": lb, "sym": sym, "dt": gq["dt"], "c": gq["c"], "chg": gq["chg"]}
            else:
                rw = yf_ohlcv(sym, "1mo", "1d")
                if len(rw) >= 2:
                    c, p = rw[-1][4], rw[-2][4]
                    chg = (c - p) / p * 100.0 if p > 0 else 0.0
                    gsum[k] = {"lb": lb, "sym": sym, "dt": rw[-1][0][:10], "c": round(c, dec), "chg": round(chg, 2)}

    trade_dt = patch_official_indices(gsum, gfr)
    log(f"  📅 官方基準交易日：{trade_dt}")

    # 早上 06:00 美股極速重算模式（若既有資料已為最新台股收盤日且為 V21.9.0，約 20 秒完成）
    if try_fast_us_morning_refresh(MACRO, gsum, trade_dt, t0):
        return

    log("  📐 抓取加權指數 (^TWII) 與櫃買指數 (^TWOII) 真實 60分K 計算 MA240...")
    tx_60m = fetch_index_60m("^TWII", max_dt=trade_dt, daily_fallback_rows=gfr.get("TAIEX"))
    otc_60m = fetch_index_60m("^TWOII", max_dt=trade_dt, daily_fallback_rows=gfr.get("OTC"))
    if tx_60m:
        log(f"    ✅ 加權 60分K MA240：{tx_60m['m240']:,.2f}（乖離 {tx_60m['b240']:+.2f}%｜20MA {tx_60m['m20']:,.1f} / 60MA {tx_60m['m60']:,.1f}｜{tx_60m['status']}）")
    if otc_60m:
        log(f"    ✅ 櫃買 60分K MA240：{otc_60m['m240']:,.2f}（乖離 {otc_60m['b240']:+.2f}%｜20MA {otc_60m['m20']:,.1f} / 60MA {otc_60m['m60']:,.1f}｜{otc_60m['status']}）")

    log("🏛️ [2/6] 抓取 TWSE / TPEx / MOPS / TAIFEX 官方籌碼、融資與個股最新 OHLCV...")
    secs, seen = [], set()
    official_q = {}
    pe_m, rev_m, inst_m, marg_m = {}, {}, {}, {}
    m_inst = {"twse": {}, "tpex": {}}
    br = {"up": 0, "down": 0, "flat": 0, "lu": 0, "ld": 0}

    twse_official_dt = None
    mi_all = get_json("https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?type=ALLBUT0999&response=json", 15)
    if isinstance(mi_all, dict) and mi_all.get("stat") == "OK":
        twse_official_dt = parse_roc_date(mi_all.get("date"))
        for tb in mi_all.get("tables") or []:
            fields = tb.get("fields") or []
            if "證券代號" in fields and "收盤價" in fields:
                ix_c, ix_n = fields.index("證券代號"), fields.index("證券名稱")
                ix_v, ix_o = fields.index("成交股數"), fields.index("開盤價")
                ix_h, ix_l, ix_cl = fields.index("最高價"), fields.index("最低價"), fields.index("收盤價")
                ix_dir = fields.index("漲跌(+/-)") if "漲跌(+/-)" in fields else -1
                ix_chg = fields.index("漲跌價差") if "漲跌價差" in fields else -1
                for row in tb.get("data") or []:
                    if len(row) <= ix_cl:
                        continue
                    code, name = str(row[ix_c]).strip(), str(row[ix_n]).strip()
                    if code.isdigit() and (len(code) == 4 or (code.startswith("00") and len(code) in (4, 5, 6))) and code not in seen:
                        seen.add(code)
                        cl = sf(row[ix_cl])
                        op, hi, lo = sf(row[ix_o], cl), sf(row[ix_h], cl), sf(row[ix_l], cl)
                        vol = sf(row[ix_v], 0.0)
                        ch = sf(row[ix_chg], 0.0) if ix_chg >= 0 else 0.0
                        if ix_dir >= 0 and "-" in str(row[ix_dir]) and ch > 0:
                            ch = -ch
                        if cl and cl > 0:
                            official_q[code] = ((twse_official_dt or trade_dt, op, hi, lo, cl, vol), bool(twse_official_dt))
                            pc = cl - ch
                            pt = (ch / pc * 100.0) if pc > 0 else 0.0
                            if ch > 0: br["up"] += 1
                            elif ch < 0: br["down"] += 1
                            else: br["flat"] += 1
                            if pt >= 9.5: br["lu"] += 1
                            elif pt <= -9.5: br["ld"] += 1
                        secs.append({"code": code, "name": name, "mkt": "上市", "tp": "ETF" if code.startswith("00") else "股票", "tk": f"{code}.TW"})

    for url, mkt, ck, nk, opk, hik, lok, pk, chk, vk, suf in [
        ("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", "上市", "Code", "Name", "OpeningPrice", "HighestPrice", "LowestPrice", "ClosingPrice", "Change", "TradeVolume", ".TW"),
        ("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_quotes", "上櫃", "SecuritiesCompanyCode", "CompanyName", "Open", "High", "Low", "Close", "Change", "TradingShares", ".TWO"),
    ]:
        arr = get_json(url, 15)
        if isinstance(arr, list):
            for it in arr:
                code, name = str(it.get(ck, "")).strip(), str(it.get(nk, "")).strip()
                if code.isdigit() and (len(code) == 4 or (code.startswith("00") and len(code) in (4, 5, 6))) and code not in seen:
                    seen.add(code)
                    c, ch = sf(it.get(pk)), sf(it.get(chk), 0.0)
                    op, hi, lo = sf(it.get(opk), c), sf(it.get(hik), c), sf(it.get(lok), c)
                    vol = sf(it.get(vk), 0.0)
                    raw_dt = parse_roc_date(pick_val(it, ["Date", "日期"]))
                    if c and c > 0:
                        official_q[code] = ((raw_dt or trade_dt, op, hi, lo, c, vol), bool(raw_dt))
                        pc = c - ch
                        pt = (ch / pc * 100.0) if pc > 0 else 0.0
                        if ch > 0: br["up"] += 1
                        elif ch < 0: br["down"] += 1
                        else: br["flat"] += 1
                        if pt >= 9.5: br["lu"] += 1
                        elif pt <= -9.5: br["ld"] += 1
                    secs.append({"code": code, "name": name, "mkt": mkt, "tp": "ETF" if code.startswith("00") else "股票", "tk": f"{code}{suf}"})

    for url, ck, pk in [("https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL", "Code", "PEratio"), ("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_peratio_analysis", "SecuritiesCompanyCode", "PriceEarningRatio")]:
        arr = get_json(url, 15)
        if isinstance(arr, list):
            for it in arr:
                c = str(it.get(ck, "")).strip()
                if c: pe_m[c] = sf(it.get(pk))

    for url in ("https://openapi.twse.com.tw/v1/opendata/t187ap05_L", "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"):
        arr = get_json(url, 15)
        if isinstance(arr, list):
            for it in arr:
                c = str(it.get("公司代號", "")).strip()
                if c: rev_m[c] = {"ind": str(it.get("產業別", "其他")).strip() or "其他", "yoy": sf(it.get("營業收入-去年同月增減(%)"))}

    arr_tw_m = get_json("https://openapi.twse.com.tw/v1/exchangeReport/MI_MARGN", 15)
    if isinstance(arr_tw_m, list):
        for it in arr_tw_m:
            c = str(it.get("股票代號", "")).strip()
            if c in seen:
                d_m = parse_margin_delta(it)
                if d_m is not None and abs(d_m) < 500000:
                    marg_m[c] = round(d_m, 0)

    tpex_marg = fetch_tpex_margin_balance(seen)
    if tpex_marg:
        marg_m.update(tpex_marg)
        ph["_last_tpex_margin"] = tpex_marg
        log(f"  🏦 上櫃個股融資明細成功補齊：{len(tpex_marg)} 檔")
    elif isinstance(ph.get("_last_tpex_margin"), dict) and ph["_last_tpex_margin"]:
        for kc, kv in ph["_last_tpex_margin"].items():
            if kc in seen and kc not in marg_m:
                marg_m[kc] = kv

    for dlt in range(6):
        ds = (NOW_TW - timedelta(days=dlt)).strftime("%Y%m%d")
        bfi = get_json(f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?type=day&dayDate={ds}&response=json", 10)
        if isinstance(bfi, dict) and bfi.get("stat") == "OK" and bfi.get("data"):
            ti = {"dt": f"{ds[:4]}-{ds[4:6]}-{ds[6:8]}"}
            for row in bfi["data"]:
                lb, yi = str(row[0]), round(sf(row[3], 0.0) / 1e8, 2)
                if "外資及陸資(不含" in lb: ti["f"] = yi
                elif "投信" in lb: ti["t"] = yi
                elif "合計" in lb: ti["tot"] = yi
            m_inst["twse"] = ti
            t86 = get_json(f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ds}&selectType=ALLBUT0999&response=json", 12)
            if isinstance(t86, dict) and t86.get("stat") == "OK" and t86.get("data"):
                fs = t86.get("fields", [])
                ixf = next((i for i, x in enumerate(fs) if "外陸資買賣超股數" in x), 4)
                ixt = next((i for i, x in enumerate(fs) if "投信買賣超股數" in x), 10)
                ixtot = next((i for i, x in enumerate(fs) if "三大法人買賣超股數" in x), -1)
                for row in t86["data"]:
                    c = str(row[0]).strip()
                    if len(row) > max(ixf, ixt):
                        inst_m[c] = {"f": round(sf(row[ixf], 0.0) / 1000.0, 1), "t": round(sf(row[ixt], 0.0) / 1000.0, 1), "tot": round(sf(row[ixtot], 0.0) / 1000.0, 1)}
            break

    tpex_sum = fetch_tpex_3insti_summary()
    if tpex_sum:
        m_inst["tpex"] = tpex_sum
        ph["_last_tpex_inst"] = tpex_sum
        log(f"  🏛️ 上櫃三大法人彙總：{tpex_sum.get('tot')} 億（外資 {tpex_sum.get('f')}／投信 {tpex_sum.get('t')}，基準日 {tpex_sum.get('dt')}）")

    tpex_daily = fetch_tpex_3insti_daily()
    if tpex_daily:
        inst_m.update(tpex_daily)
        log(f"  🏛️ 上櫃個股法人明細成功補齊：{len(tpex_daily)} 檔")

    tx_oi = fetch_taifex_foreign_tx()
    tx_oi_cached = False
    if tx_oi:
        ph["_last_taifex"] = tx_oi
        log(f"  📈 期交所外資大台淨未平倉：{tx_oi.get('net'):+,} 口（基準日 {tx_oi.get('dt')}）")
    elif isinstance(ph.get("_last_taifex"), dict) and ph["_last_taifex"].get("net") is not None:
        tx_oi = ph["_last_taifex"]
        tx_oi_cached = True

    if MAX_STOCKS:
        secs = secs[:MAX_STOCKS]
    log(f"  ✅ 標的 {len(secs)} 檔｜官方即時收盤 {len(official_q)} 檔｜法人 {len(inst_m)} 檔｜融資 {len(marg_m)} 檔")

    tx_rw = gfr.get("TAIEX", [])
    tx_ret = {20: 0.0, 60: 0.0, 120: 0.0}
    if len(tx_rw) >= 125:
        tc = [r[4] for r in tx_rw]
        for n in (20, 60, 120):
            tx_ret[n] = (tc[-1] / tc[-1 - n] - 1.0) * 100.0

    log(f"📥 [3/6] 雲端高速抓取 {len(secs)} 檔日K並強制校準官方收盤（{trade_dt}）...")
    daily_cache_mem = {}

    def w_day(sec):
        c, tk = sec["code"], sec["tk"]
        off_entry = official_q.get(c)
        off_bar, has_exp_dt = off_entry if off_entry else (None, False)
        rw = yf_ohlcv(tk, HISTORY_RANGE, "1d")
        if rw and trade_dt:
            # 封鎖盤中未結算 K 棒污染，確保 2,140 檔與官方基準日 trade_dt 100% 對齊
            rw = [r for r in rw if r[0][:10] <= trade_dt]
        if off_bar and rw:
            rw = upsert_daily_bar(rw, off_bar, explicit_date=has_exp_dt)
        tc_ = calc_tech(rw, tx_ret)
        if not tc_:
            return None, None
        ri, ii = rev_m.get(c, {}), inst_m.get(c, {})
        item = {
            "code": c, "name": sec["name"], "mkt": sec["mkt"], "tp": sec["tp"], "tk": tk,
            "ind": ri.get("ind", "ETF" if sec["tp"] == "ETF" else "其他"), "pe": pe_m.get(c), "yoy": ri.get("yoy"),
            "fl": ii.get("f", 0.0), "tl": ii.get("t", 0.0), "il": ii.get("tot", 0.0), "mc": marg_m.get(c, 0.0), **tc_
        }
        tail = [{"t": r[0][:10], "o": round(r[1], 2), "h": round(r[2], 2), "l": round(r[3], 2), "c": round(r[4], 2), "v": int(r[5] // 1000)} for r in rw[-160:]]
        # 計算該檔個股近 2 年逐日廣度與朱家泓多空標記（供大盤 2 年位階回測交叉參考）
        br_marks = None
        if len(rw) >= 65:
            rcl = [r[4] for r in rw]
            rm5, rm10, rm20, rm60 = sma(rcl, 5), sma(rcl, 10), sma(rcl, 20), sma(rcl, 60)
            br_marks = []
            for j in range(60, len(rw)):
                cj, m5j, m10j, m20j, m60j = rcl[j], rm5[j], rm10[j], rm20[j], rm60[j]
                m20p = rm20[j - 4]
                if None in (m5j, m10j, m20j, m60j, m20p) or cj <= 0:
                    continue
                br_marks.append((
                    rw[j][0][:10],
                    1 if cj > m20j else 0,
                    1 if cj > m60j else 0,
                    1 if cj > rcl[j - 1] else 0,
                    1 if (cj > m5j > m10j > m20j and m20j > m20p) else 0,
                    1 if (cj < m5j < m10j < m20j and m20j < m20p) else 0,
                ))
        return item, (c, tail), br_marks

    stocks, done, tot_n = [], 0, len(secs)
    breadth_hist = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        for f in as_completed([ex.submit(w_day, s) for s in secs]):
            done += 1
            res_w = f.result()
            if not res_w or not res_w[0]:
                continue
            item, bar_pair, br_marks = res_w
            stocks.append(item)
            if bar_pair:
                daily_cache_mem[bar_pair[0]] = bar_pair[1]
            if br_marks:
                for (dt_b, a20, a60, up_f, zb_f, zs_f) in br_marks:
                    slot = breadth_hist.get(dt_b)
                    if slot is None:
                        breadth_hist[dt_b] = {"tot": 1, "abv20": a20, "abv60": a60, "up": up_f, "zb": zb_f, "zs": zs_f}
                    else:
                        slot["tot"] += 1
                        slot["abv20"] += a20
                        slot["abv60"] += a60
                        slot["up"] += up_f
                        slot["zb"] += zb_f
                        slot["zs"] += zs_f
            if done % 250 == 0 or done == tot_n:
                log(f"  ⏳ 進度：{done}/{tot_n} ({done / max(tot_n, 1) * 100:.0f}%)｜有效 {len(stocks)} 檔")

    if len(stocks) < 50:
        log("❌ 有效個股不足 50 檔，中止本次寫入以保護既有資料")
        sys.exit(1)

    aligned_cnt = sum(1 for s in stocks if s["dt"] == trade_dt)
    sync_rate = round(aligned_cnt / max(len(stocks), 1) * 100.0, 1)
    log(f"  ✅ 日期同步檢核：{aligned_cnt}/{len(stocks)} 檔 ({sync_rate}%) 與大盤基準日 {trade_dt} 一致！")

    if not m_inst["tpex"]:
        est_f = sum(s["fl"] * s["price"] / 1e5 for s in stocks if s["mkt"] == "上櫃")
        est_t = sum(s["tl"] * s["price"] / 1e5 for s in stocks if s["mkt"] == "上櫃")
        est_tot = sum(s["il"] * s["price"] / 1e5 for s in stocks if s["mkt"] == "上櫃")
        if abs(est_tot) > 0.1 or abs(est_f) > 0.1:
            m_inst["tpex"] = {"f": round(est_f, 2), "t": round(est_t, 2), "tot": round(est_tot, 2), "est": True}
        elif isinstance(ph.get("_last_tpex_inst"), dict) and ph["_last_tpex_inst"].get("tot") is not None:
            m_inst["tpex"] = {**ph["_last_tpex_inst"], "cached": True}

    log(f"🧮 [4/6] 計算全市場 RS 百分位與 V21 五構面評分...")
    pct_rank(stocks, "rs_raw", "rs_rk", 99.0)
    for s in stocks:
        s["rs_sc"] = round(s["rs_rk"] / 99.0 * 7.0, 2)

    ms, mn = {}, {}
    ndc = MACRO["ndc_score"]
    s01 = 3.8 if ndc >= 32 else (3.0 if ndc >= 23 else (2.0 if ndc >= 17 else 1.0))
    if MACRO["ndc_trend"] == "轉弱":
        s01 = max(1.0, s01 - 1.0)
    ms["01"], mn["01"] = (4, round(s01, 1)), f"燈號{ndc}分({MACRO['ndc_signal']}),領先{MACRO['ndc_trend']}"
    s02 = 2.7 if (MACRO["pmi"] >= 55 and MACRO["pmi_new"] >= 55) else (2.2 if MACRO["pmi"] >= 50 else 1.0)
    if MACRO["pmi_elec"] < 55:
        s02 = round(max(1.0, s02 - 0.2), 1)
    ms["02"], mn["02"] = (3, s02), f"PMI {MACRO['pmi']}%,新訂單{MACRO['pmi_new']}%(電子{MACRO['pmi_elec']}%)"
    u10 = gsum.get("US10Y", {}).get("c", 4.5)
    ms["03"], mn["03"] = (4, 3.5 if u10 < 3.8 else (2.5 if u10 < 4.5 else 1.5)), f"Fed {MACRO['fed_rate']}%,美債10Y {u10}%"
    us_impact = analyze_us_market_impact(gsum, trade_dt)
    log(f"  🇺🇸 美股連動分析（{us_impact['sessionLabel']}｜美股日 {us_impact['usDate']}）：{us_impact['headline']}（宏觀調整 {us_impact['scoreDelta']:+.1f} 分）")
    twd, dxy = gsum.get("USDTWD", {}).get("c", 32.0), gsum.get("DXY", {}).get("c", 103.0)
    s04_base = 3.5 if twd < 31.2 else (2.5 if twd < 32.5 else 1.5)
    s04_adj = round(max(0.5, min(4.0, s04_base + us_impact["scoreDelta"])), 1)
    ms["04"], mn["04"] = (4, s04_adj), f"DXY {dxy},台幣 {twd},美股連動{us_impact['impulsePct']:+.2f}%(費半{us_impact['soxChg']:+.2f}%/TSM{us_impact['tsmChg']:+.2f}%)"
    txc, txch = gsum.get("TAIEX", {}).get("c", 0.0), gsum.get("TAIEX", {}).get("chg", 0.0)
    otc_c, otch = gsum.get("OTC", {}).get("c"), gsum.get("OTC", {}).get("chg", 0.0)
    ma_f, s05, tx_ma240 = [], 3.0, 0
    if len(tx_rw) >= 240:
        tcl = [r[4] for r in tx_rw]
        tx_ma240 = round(sum(tcl[-240:]) / 240.0)
        for p in (20, 60, 120, 240):
            mv = sum(tcl[-p:]) / p
            if txc > mv:
                ma_f.append(f"站上{p}MA({mv:,.0f})")
        s05 = 1.5 + len(ma_f) * 0.9 + (0.9 if (otch > 0 or txch > 0) and br["up"] > br["down"] else 0.0)
    otc_disp = f"{otc_c:,.2f}({otch:+.2f}%)" if otc_c is not None else "待更新"
    ms["05"], mn["05"] = (6, round(min(6.0, s05), 1)), f"加權{txc:,.1f}({txch:+.2f}%),櫃買{otc_disp},漲{br['up']}/跌{br['down']}/漲停{br['lu']}"

    twi, oti = m_inst["twse"], m_inst["tpex"]
    tyi = twi.get("tot", 0.0) + oti.get("tot", 0.0)
    fyi, tryi = twi.get("f", 0.0), twi.get("t", 0.0)
    otc_tag = "(估)" if oti.get("est") else (f"(延續{oti.get('dt')})" if oti.get("cached") else "")
    ms["06"], mn["06"] = (7, 6.2 if (fyi > 50 and tryi > 10) else (4.8 if tyi > 0 else (2.5 if tyi > -300 else 1.5))), f"上市{twi.get('tot', 'N/A')}億(外{fyi}/投{tryi}),上櫃{oti.get('tot', 'N/A')}億{otc_tag}"
    noi = tx_oi.get("net")
    if noi is None:
        ms["07"], mn["07"] = (5, 2.5), "TAIFEX尚未更新"
    else:
        c_tag = f"（延續 {tx_oi.get('dt')}）" if tx_oi_cached else f"（{tx_oi.get('dt')}）"
        ms["07"], mn["07"] = (5, 4.5 if noi > 0 else (3.5 if noi > -20000 else (2.5 if noi > -45000 else 1.5))), f"外資台指期淨未平倉{noi:,}口{c_tag}"
    tmc = sum(marg_m.values())
    ms["08"], mn["08"] = (5, 4.2 if (txch > 0 and tmc < 0) else (3.2 if abs(tmc) < 50000 else 2.2)), f"全市場個股融資淨變動{tmc:+,.0f}張"
    bb_cnt = sum(1 for s in stocks if s["fl"] > 0 and s["tl"] > 0)
    ms["09"], mn["09"] = (6, round(min(6.0, 2.5 + min(bb_cnt / 80.0, 2.5) + (1.0 if br["lu"] >= 25 else 0.3)), 1)), f"土洋同買{bb_cnt}檔,漲停{br['lu']}檔(法人集中度代估)"

    ib = {}
    for s in stocks:
        if s["tp"] == "股票":
            ib.setdefault(s["ind"], []).append(s)
    ist = [{"ind": k, "n": len(v), "achg": sum(x["chg"] for x in v) / len(v), "ars": sum(x["rs_rk"] for x in v) / len(v), "il": sum(x["il"] for x in v)} for k, v in ib.items() if len(v) >= 3]
    pct_rank(ist, "achg", "cr", 1.0)
    pct_rank(ist, "ars", "rr", 1.0)
    ind_sc = {x["ind"]: round((x["cr"] * 0.5 + x["rr"] * 0.5) * 7.0, 2) for x in ist}
    st_ind = sum(1 for x in ist if x["achg"] > 1.0)
    ms["10"], mn["10"] = (7, round(min(7.0, 3.0 + st_ind * 0.35), 1)), f"{st_ind}個產業平均漲逾1%"

    txt = calc_tech(tx_rw, {20: 0, 60: 0, 120: 0}) if len(tx_rw) >= 65 else None
    # V21.9.0 廣度與站上20MA：全市場 100% 全部標的逐檔實算（零抽樣、不剔除任何有效標的）
    total_all = len(stocks)
    eq_stocks = [s for s in stocks if s.get("tp") != "ETF"] or stocks
    abv20_all_cnt = sum(1 for s in stocks if s["price"] > s["ma20"])
    abv20_eq_cnt = sum(1 for s in eq_stocks if s["price"] > s["ma20"])
    p20 = round(abv20_all_cnt / max(total_all, 1) * 100.0, 1)
    p20_eq = round(abv20_eq_cnt / max(len(eq_stocks), 1) * 100.0, 1)
    up_all = sum(1 for s in stocks if s["chg"] > 0)
    down_all = sum(1 for s in stocks if s["chg"] < 0)
    flat_all = total_all - up_all - down_all
    lu_all = sum(1 for s in stocks if s["chg"] >= 9.5)
    ld_all = sum(1 for s in stocks if s["chg"] <= -9.5)
    zcnt = sum(1 for s in stocks if s["zhu"])
    zbear_cnt = sum(1 for s in stocks if s.get("zhu_bear"))
    # 強制對齊當日 breadth_hist[trade_dt] 確保大盤位階、轉折三燈號、KPI 與指標 11 100% 同源零誤差
    _bh_today = breadth_hist.get(trade_dt) or {}
    abv60_all_cnt = int(_bh_today.get("abv60", 0))
    p60 = round(abv60_all_cnt / max(int(_bh_today.get("tot", total_all)), 1) * 100.0, 1) if _bh_today else 0.0
    breadth_hist[trade_dt] = {
        "tot": total_all,
        "abv20": abv20_all_cnt,
        "abv60": abv60_all_cnt,
        "up": up_all,
        "zb": zcnt,
        "zs": zbear_cnt,
    }
    ms["11"], mn["11"] = (7, round(min(7.0, max(1.5, p20 / 100.0 * 7.0)), 1)), f"全市場站上20MA比例{p20}%({abv20_all_cnt}/{total_all}檔實算)"
    ms["12"], mn["12"] = (7, round(txt["ma_sc"], 1) if txt else 3.5), f"{', '.join(ma_f) if ma_f else '均線偏空'}"
    ms["13"], mn["13"] = (4, round(txt["macd_sc"], 1) if txt else 2.0), "MACD偏多" if (txt and txt["macd_sc"] >= 3) else "MACD待轉強"
    ms["14"], mn["14"] = (3, round(txt["kd_sc"], 1) if txt else 1.5), (f"KD({txt['k']}/{txt['d']}),RSI={txt['rsi']}" if txt else "中性")
    ms["15"], mn["15"] = (3, round(txt["bb_sc"], 1) if txt else 1.5), (f"帶寬{txt['bbw']}%,ATR={txt['atr']:.0f}" if txt else "中性")
    ms["16"], mn["16"] = (5, round(txt["v_sc"], 1) if txt else 2.5), (f"量比{txt['vr']}x" if txt else "中性")
    ms["17"], mn["17"] = (4, round(txt["gap_sc"], 1) if txt else 2.0), (txt["gap_t"] if txt else "無缺口")
    ms["18"], mn["18"] = (5, round(min(5.0, (txt["pat_sc"] if txt else 2.0) + (1.0 if zcnt >= 120 else 0.0)), 1)), f"朱家泓日K多頭{zcnt}檔"
    yv = [s["yoy"] for s in stocks if s.get("yoy") is not None]
    yp = round(sum(1 for x in yv if x > 0) / max(len(yv), 1) * 100.0, 1) if yv else 55.0
    ms["19"], mn["19"] = (7, round(min(7.0, max(2.5, yp / 100.0 * 7.5)), 1)), f"月營收YoY正成長占比{yp}%"
    ms["20"], mn["20"] = (4, round(txt["r_sc"], 1) if txt else 2.0), (f"年化波動{txt['avol']}%,MDD {txt['mdd']}%" if txt else "中性")
    mkt_tot = round(sum(v[1] for v in ms.values()), 1)

    macro_15 = round(sum(ms[k][1] for k in ("01", "02", "03", "04")), 1)
    chip_base = ms["05"][1] + ms["07"][1]

    for r in stocks:
        s6 = 6.8 if (r["fl"] > 0 and r["tl"] > 0 and r["il"] >= 500) else (5.8 if (r["fl"] > 0 and r["tl"] > 0) else (5.2 if r["il"] > 300 else (4.2 if r["il"] > 0 else (1.2 if r["il"] < -500 else 3.0))))
        s8 = 4.5 if (r["chg"] > 0 and r["mc"] < 0) else (1.2 if (r["chg"] < -1 and r["mc"] > 200) else 3.0)
        ir = r["il"] / max(r["lots"], 1) * 100.0
        s9 = 5.5 if ir >= 15 else (4.5 if ir >= 5 else (3.0 if ir >= 0 else 1.5))
        s10 = ind_sc.get(r["ind"], 3.5)
        s19 = 3.0
        if r.get("yoy") is not None:
            s19 += 2.2 if r["yoy"] >= 30 else (1.4 if r["yoy"] >= 10 else (0.6 if r["yoy"] > 0 else (-1.2 if r["yoy"] < -15 else 0.0)))
        if r.get("pe") is not None and 0 < r["pe"] <= 25:
            s19 += 1.5
        elif r.get("pe") is not None and 25 < r["pe"] <= 45:
            s19 += 0.8
        s19 = max(0.5, min(7.0, s19))

        p_chip = round(min(36.0, chip_base + s6 + s8 + s9 + s10), 1)
        p_tech = round(min(24.0, r["rs_sc"] + r["ma_sc"] + r["macd_sc"] + r["kd_sc"] + r["bb_sc"]), 1)
        p_mom = round(min(21.0, r["v_sc"] + r["gap_sc"] + r["pat_sc"] + s19), 1)
        p_risk = round(min(4.0, r["r_sc"]), 1)
        r["p5"] = [macro_15, p_chip, p_tech, p_mom, p_risk]
        r["v21"] = round(min(100.0, max(0.0, sum(r["p5"]))), 1)
        r["b60"] = False
        r["b60s"] = "未掃描"
        r["bm"] = None

    liq = [s for s in stocks if s["lots"] >= MIN_VOL_LOTS and s["tp"] == "股票"]
    if len(liq) < 10:
        liq = [s for s in stocks if s["tp"] == "股票"]
    for s in stocks:
        s["b60_bear"], s["b60_dir"], s["b60_sl"], s["b60_bias"] = False, 0, s.get("m20sl", 0.0), s.get("bias20", 0.0)
        s["m240_60"], s["b240_60"] = None, None
    core_codes = {"2330", "2317", "2454", "2308", "2303", "2382", "3711", "2412", "2597", "2610", "2618", "1303", "2881", "2882", "6614", "3023"}
    bull_pool = sorted(liq, key=lambda x: (x["v21"], x["rs_rk"]), reverse=True)[:TOP_60M_LIMIT]
    rs_pool = sorted(liq, key=lambda x: (x["rs_rk"], x["v21"]), reverse=True)[:20]
    core_pool = [x for x in stocks if x["code"] in core_codes]
    bear_pool = sorted([x for x in liq if x.get("zhu_bear")], key=lambda x: (x["lots"], -x["v21"]), reverse=True)[:20]
    fresh240_pool = sorted([x for x in liq if x.get("fresh240_px") or x.get("near240_px")], key=lambda x: (1 if x.get("fresh240_px") else 0, x["vr"], x["il"], x["v21"]), reverse=True)[:30]
    pool = list({s["code"]: s for s in bull_pool + rs_pool + core_pool + bear_pool + fresh240_pool}.values())

    log(f"⚔️ [5/6] 雙向驗證 {len(pool)} 檔多空＋RS20＋權值候選股 60分K 均線三刀流(20/60/240MA)...")
    k60_cache_mem = {}
    k60_state_mem = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        fm = {ex.submit(check_60m, s["tk"], trade_dt): s for s in pool}
        for f in as_completed(fm):
            s = fm[f]
            res = f.result()
            if res:
                k60_state_mem[s["code"]] = res
                s["b60_dir"] = res.get("dir", 0)
                s["b60_sl"] = res.get("slope20", 0.0)
                s["b60_bias"] = res.get("bias20", s.get("bias20", 0.0))
                s["bm"] = [res["m20"], res["m60"], res["m240"]]
                s["m240_60"] = res["m240"]
                s["b240_60"] = round(((s["price"] / res["m240"]) - 1.0) * 100.0, 2) if res["m240"] > 0 else None
                if res.get("blade240Stage", 0) > 0:
                    s["b240x"] = {
                        "st": res["blade240Stage"],
                        "ago": res.get("crossBarsAgo"),
                        "m240": res["m240"],
                        "b240": s["b240_60"],
                        "px": False,
                    }
                if res["ok"]:
                    s["b60"] = True
                    s["b60s"] = f"✅ 三刀多頭({res['m20']}/{res['m60']}/{res['m240']})"
                    s["p5"][3] = round(min(21.0, s["p5"][3] + 1.5), 1)
                    s["v21"] = round(min(100.0, sum(s["p5"])), 1)
                elif res.get("bear_ok"):
                    s["b60_bear"] = True
                    s["b60s"] = f"🔻 三刀空頭({res['m20']}/{res['m60']}/{res['m240']})"
                else:
                    s["b60s"] = "⚠️ 整理待轉"
                if res.get("bars"):
                    k60_cache_mem[s["code"]] = res["bars"]

    log("🧪 執行 V21.7.1 雙流共振全市場 2,000 檔多空獨立窗口回測（含大盤 20MA 順逆風對照組）...")
    dual_bt = run_dual_backtest_2000(stocks, daily_cache_mem, k60_state_mem, trade_dt, tx_rw=tx_rw, mkt_tot=mkt_tot)
    _smap = {s["code"]: s for s in stocks}
    for code, res in k60_state_mem.items():
        st = _smap.get(code)
        if not st or st.get("b60s") != "未掃描":
            continue
        st["b60_dir"] = res.get("dir", 0)
        st["b60_sl"] = res.get("slope20", 0.0)
        st["b60_bias"] = res.get("bias20", st.get("bias20", 0.0))
        st["bm"] = [res["m20"], res["m60"], res["m240"]]
        st["m240_60"] = res["m240"]
        st["b240_60"] = round(((st["price"] / res["m240"]) - 1.0) * 100.0, 2) if res["m240"] > 0 else None
        if res.get("blade240Stage", 0) > 0:
            st["b240x"] = {
                "st": res["blade240Stage"],
                "ago": res.get("crossBarsAgo"),
                "m240": res["m240"],
                "b240": st["b240_60"],
                "px": False,
            }
        if res.get("ok"):
            st["b60"] = True
            st["b60s"] = f"✅ 三刀多頭({res['m20']}/{res['m60']}/{res['m240']})"
        elif res.get("bear_ok"):
            st["b60_bear"] = True
            st["b60s"] = f"🔻 三刀空頭({res['m20']}/{res['m60']}/{res['m240']})"
        else:
            st["b60s"] = "⚠️ 整理待轉"
        if res.get("bars") and code not in k60_cache_mem:
            k60_cache_mem[code] = res["bars"]
    log(f"🏆 全市場 {dual_bt['sampleSize']} 檔近 3 個月回測完成（真實60分K {dual_bt['real60mCount']} 檔＋等效代理 {dual_bt['proxyCount']} 檔）！看漲最佳：乖離≤+{dual_bt['bestBull']['biasMax']}% / 量比≥{dual_bt['bestBull']['vrMin']}x（勝率{dual_bt['bestBull']['winRate']}%、PF {dual_bt['bestBull']['pf']}）｜看跌最佳：負乖離≥{dual_bt['bestBear']['biasMax']}% / 量比≥{dual_bt['bestBear']['vrMin']}x（勝率{dual_bt['bestBear']['winRate']}%、PF {dual_bt['bestBear']['pf']}）")
    for _st in stocks:
        if _st.get("b240x") is None and _st.get("m53") and _st.get("b53") is not None:
            if _st.get("fresh240_px"):
                _st["b240x"] = {
                    "st": 3 if _st.get("zhu") else 2,
                    "ago": _st.get("cross_days_px"),
                    "m240": _st["m53"],
                    "b240": _st["b53"],
                    "px": True,
                }
            elif _st.get("near240_px"):
                _st["b240x"] = {
                    "st": 1,
                    "ago": None,
                    "m240": _st["m53"],
                    "b240": _st["b53"],
                    "px": True,
                }
    log("🧭 執行大盤 2 年位階回測 × 2,000 檔市場廣度與風險警示引擎...")
    taiex_bt = run_taiex_2y_regime_backtest(tx_rw, gfr.get("OTC", []), breadth_hist, dual_bt, mkt_tot, trade_dt, us_impact=us_impact)
    if taiex_bt.get("calibrated"):
        _c_rg = taiex_bt["current"]
        _svb = taiex_bt["strategyVsBuyHold"]
        log(f"  ✅ 大盤 2 年位階回測完成（{taiex_bt['windowStart']} ～ {taiex_bt['windowEnd']}，共 {taiex_bt['tradingDays']} 交易日）｜目前位階：{_c_rg['regimeName']}（風險等級 {_c_rg['riskLevel']}/5，建議倉位 {_c_rg['posCap']}）｜位階控倉 MDD {_svb['v21Regime']['mdd']}% vs 死抱 {_svb['buyHold']['mdd']}%（少扛 {_svb['drawdownSavedPct']}% 回撤）")

    rs20 = sorted(liq, key=lambda x: (x["rs_rk"], x["v21"]), reverse=True)[:20]
    top10 = sorted(liq, key=lambda x: (x["b60"], x["v21"], x["rs_rk"]), reverse=True)[:10]
    bop = [s for s in liq if s["vr"] >= 1.2 or s["gap_sc"] >= 3.0 or s["b60"]]
    top3 = sorted(bop, key=lambda x: (x["v21"], x["vr"], x["rs_rk"]), reverse=True)[:3]
    if len(top3) < 3:
        top3 = top10[:3]
    raw_gaps = [s for s in liq if s["gap_sc"] >= 3.0]
    vol_gaps = [s for s in raw_gaps if s["vr"] >= 0.8]
    gaps = sorted(vol_gaps if len(vol_gaps) >= 5 else raw_gaps, key=lambda x: (x["vr"] >= 1.0, x["v21"], x["vr"]), reverse=True)[:10]

    # 更新 30 日趨勢與回測紀錄
    pds = sorted([d for d in ph if re.match(r"^\d{4}-\d{2}-\d{2}$", d) and d < trade_dt])
    prev_mkt_score = ph[pds[-1]].get("ms", mkt_tot) if pds else mkt_tot
    rev_l, bt_rows = [], []
    ref_dt = pds[-1] if pds else trade_dt
    if pds:
        pr = ph[ref_dt]
        plk = {s["code"]: s["price"] for s in stocks}
        rev_l += [f"- 對照交易日：`{ref_dt}` → `{trade_dt}`（前次大盤 `{pr.get('ms')}` 分）\n", "| 代號名稱 | 前日收盤 | 本日收盤 | 實績報酬 | 停損檢核 |", "| :--- | :---: | :---: | :---: | :--- |"]
        w, tc_ = 0, 0
        for it in pr.get("top3", []):
            cp = plk.get(it["code"])
            if cp:
                rt = round((cp - it["price"]) / it["price"] * 100.0, 2)
                sl_lbl = "⚠️破停損" if cp <= it["sl"] else "✅守穩"
                tc_ += 1
                w += 1 if rt > 0 else 0
                rev_l.append(f"| {it['code']} {it['name']} | {it['price']} | {cp} | {rt:+.2f}% | {sl_lbl} |")
                bt_rows.append({"code": it["code"], "name": it["name"], "prev": it["price"], "curr": cp, "ret": rt, "sl": sl_lbl})
        if tc_:
            rev_l.append(f"\n- 前日 TOP3 勝率：`{w}/{tc_}` ({w / tc_ * 100:.0f}%)")
    else:
        rev_l.append(f"- 交易日 `{trade_dt}` 建檔完成，次一交易日盤後自動回測 TOP3 實績勝率。")

    ts_now = NOW_TW.strftime("%Y-%m-%d %H:%M")
    log("💰 執行 V21.9.0 台股版塊資金流出流入深度分析、連續流向偵測與各版塊 10 檔核心個股彙整...")
    sector_analysis = build_sector_flow_analysis(stocks, daily_cache_mem, ph, trade_dt, ts_now)
    mkt_trend_rev = build_market_trend_reversal(tx_rw, tx_60m, otc_60m, taiex_bt, m_inst, tx_oi, p20, up_all, down_all, lu_all, trade_dt, ts_now)
    hot_stocks_analysis = build_hot_stocks_analysis(stocks, sector_analysis.get("totalTurnoverYi", 1.0), trade_dt, ts_now)
    stock_inflow_analysis = build_stock_inflow_analysis(stocks, daily_cache_mem, ph, trade_dt, ts_now)
    blade240_analysis = build_blade240_breakout_analysis(stocks, trade_dt, ts_now)
    log("⚡ 執行摩卡當沖精華 × 期交所 Mini100 精選 20 檔真實 5 分 K 回測...")
    mocha_bt = run_mocha_daytrade_backtest(stocks, daily_cache_mem, trade_dt, ts_now)
    if mocha_bt.get("calibrated"):
        _mf = mocha_bt["overallFiltered"]
        _mt20 = mocha_bt.get("overallTop20") or _mf
        log(f"  ⚡ 摩卡 V21.9.11 純現股海選完成（{mocha_bt['windowStart']}～{mocha_bt['windowEnd']}，海選 {mocha_bt.get('poolSize', 45)} 檔 → TOP {mocha_bt['sampleSize']} 檔）｜TOP20 現股淨勝率 {_mt20['spotWinRate']}% (實贏 {_mt20.get('realWinRate',0)}%)｜現股 PF {_mt20['spotPF']}｜全池現股勝率 {_mf['spotWinRate']}%")
    log(f"  💸 個股資金流入分析完成：雙金流入 {stock_inflow_analysis['summary']['dualInflowCnt']} 檔｜連日流入 {stock_inflow_analysis['summary']['consecInflowCnt']} 檔（Top20法人 {stock_inflow_analysis['summary']['top20InstiYi']:+.1f}億）")
    log(f"  ⚔️ 三刀流剛突破240MA分析完成：共 {blade240_analysis['summary']['total']} 檔（三刀多頭初成 {blade240_analysis['summary']['trioFreshCnt']}｜剛破240MA {blade240_analysis['summary']['justCrossCnt']}｜吸金×剛破240MA {blade240_analysis['summary']['inflowDual240Cnt']} 檔）")
    log(f"  🧭 大盤趨勢反轉提醒：{mkt_trend_rev['label']}（空翻多 {mkt_trend_rev['bullTurnScore']}分 / 多翻空 {mkt_trend_rev['bearTurnScore']}分）")
    log(f"  🔥 熱門股分析完成：Top20 佔大盤成交 {hot_stocks_analysis['summary']['top20SharePct']}%（真主流 {hot_stocks_analysis['summary']['bullMainCnt']} 檔 / 警戒背離 {hot_stocks_analysis['summary']['trapCnt']} 檔）")
    if sector_analysis.get("inflowSectors") and sector_analysis.get("outflowSectors"):
        _in0 = sector_analysis["inflowSectors"][0]
        _out0 = sector_analysis["outflowSectors"][0]
        log(f"  ✅ 版塊流向完成（總成交 {sector_analysis['totalTurnoverYi']} 億）｜最大流入：{_in0['ind']}（淨流 {_in0['pvYi']:+.1f}億/法人 {_in0['iYi']:+.1f}億/連{_in0['priceStreak']:+d}日）｜最大流出：{_out0['ind']}（淨流 {_out0['pvYi']:+.1f}億/法人 {_out0['iYi']:+.1f}億/連{_out0['priceStreak']:+d}日）｜提醒 {len(sector_analysis['streakAlerts'])} 則")

    ph[trade_dt] = {
        "ms": mkt_tot, "taiex": txc, "above20ma": p20,
        "top3": [{"code": r["code"], "name": r["name"], "price": r["price"], "sl": r["sl"], "v21": r["v21"]} for r in top3]
    }
    with open(hf, "w", encoding="utf-8") as f:
        json.dump(ph, f, ensure_ascii=False, indent=2)

    hist_dates = sorted([d for d in ph if re.match(r"^\d{4}-\d{2}-\d{2}$", d)])[-60:]
    history_series = [{"dt": d, "ms": ph[d].get("ms", 50.0), "taiex": ph[d].get("taiex", 0.0), "above20ma": ph[d].get("above20ma", 0.0)} for d in hist_dates]

    log("📝 [6/6] 正在輸出 V21.9.0 JSON、大盤+個股真實 K 線包與 17 節戰情報告...")
    st_m, act_m = lbl(mkt_tot)
    ts_now = NOW_TW.strftime("%Y-%m-%d %H:%M")
    pos_v21 = "70%～85%" if mkt_tot >= 80 else ("50%～65%" if mkt_tot >= 65 else "30%～45%")
    pos_rg = taiex_bt.get("current", {}).get("posCap") if taiex_bt.get("calibrated") else None
    pos, pos_tightened = pick_conservative_pos(pos_v21, pos_rg)
    pos_note = f"{pos}（依 {taiex_bt['current']['regimeName']} 風控上限覆核）" if pos_tightened else pos

    ind_grps = {
        "01": ("宏觀經濟", "景氣循環"), "02": ("宏觀經濟", "PMI"), "03": ("宏觀經濟", "Fed利率"), "04": ("宏觀經濟", "匯率與美股連動"),
        "05": ("市場籌碼", "大盤與櫃買"), "06": ("市場籌碼", "三大法人"), "07": ("市場籌碼", "台指期外資"),
        "08": ("市場籌碼", "融資融券"), "09": ("市場籌碼", "主力分點(集中度)"), "10": ("市場籌碼", "產業資金流"),
        "11": ("個股技術", "RS相對強弱"), "12": ("個股技術", "均線排列"), "13": ("個股技術", "MACD"),
        "14": ("個股技術", "KD與RSI"), "15": ("個股技術", "布林與波動"), "16": ("主升基本", "成交量價"),
        "17": ("主升基本", "跳空缺口"), "18": ("主升基本", "技術型態三刀流"), "19": ("主升基本", "基本面估值"),
        "20": ("風險管理", "風險控制")
    }
    prev_ind_map = {}
    prev_latest_path = os.path.join(DATA_DIR, "v21_latest.json")
    if os.path.exists(prev_latest_path):
        try:
            old_j = json.load(open(prev_latest_path, "r", encoding="utf-8"))
            if old_j.get("meta", {}).get("taiex", {}).get("date") != trade_dt:
                for it in old_j.get("meta", {}).get("indicators", []):
                    prev_ind_map[it["id"]] = it["sc"]
        except Exception:
            pass

    indicators_list = []
    for k in sorted(ind_grps):
        grp, nm = ind_grps[k]
        w, sc = ms[k]
        indicators_list.append({"id": k, "grp": grp, "name": nm, "w": w, "sc": sc, "prev": prev_ind_map.get(k, sc), "note": mn[k]})

    global_list = []
    for k in ("DJI", "SP500", "NASDAQ", "SOX", "NVDA", "TSM", "US10Y", "DXY", "USDTWD"):
        if k in gsum:
            g = gsum[k]
            global_list.append({"k": k, "name": g["lb"], "sym": g["sym"], "val": g["c"], "chg": g["chg"], "dt": g["dt"]})

    ra = []
    if us_impact["tone"] in ("STRONG_BEAR", "MILD_BEAR"):
        ra.append(f"美股最新收盤（{us_impact['usDate']}）偏空：{us_impact['headline']}；{us_impact['estOpenNote']}")
    elif us_impact["tone"] == "STRONG_BULL":
        ra.append(f"美股最新收盤（{us_impact['usDate']}）強彈：{us_impact['headline']}；留意開高短線獲利賣壓不盲追。")
    if u10 >= 4.5: ra.append(f"美債10Y殖利率 {u10}% 偏高，壓抑高估值 AI 科技股。")
    if (noi or 0) <= -40000: ra.append(f"外資台指期淨空單 {noi:,} 口，留意劇烈震盪。")
    if (twi.get("tot") or 0) <= -300: ra.append(f"上市三大法人單日賣超 {twi.get('tot')} 億（外資 {fyi} 億），留意籌碼調節。")
    if pos_tightened:
        ra.append(f"大盤處於 {taiex_bt['current']['regimeName']}（風險 {taiex_bt['current']['riskLevel']}/5），總倉位上限強制收緊至 {pos}。")
    elif mkt_tot < 60:
        ra.append(f"大盤 V21 僅 {mkt_tot} 分（{st_m}），嚴控總倉位 {pos} 不追高。")
    if not ra: ra.append("系統風險可控，嚴守單筆 3% 停損紀律。")

    twse_tot = twi.get("tot", 0.0)
    twse_dealer_est = round(twse_tot - fyi - tryi, 2) if isinstance(twse_tot, (int, float)) else 0.0

    meta_out = {
        "version": "V21.9.0",
        "sessionLabel": us_impact["sessionLabel"],
        "usAnalysis": us_impact,
        "dualAlert": dual_bt,
        "marketRegime": taiex_bt,
        "sectorAnalysis": sector_analysis,
        "marketTrendReversal": mkt_trend_rev,
        "hotStocks": hot_stocks_analysis,
        "stockInflow": stock_inflow_analysis,
        "blade240Breakout": blade240_analysis,
        "mochaDaytrade": mocha_bt,
        "date": trade_dt,
        "generatedAt": f"{ts_now} ({us_impact['sessionLabel']})",
        "sampleCount": len(stocks),
        "marketScore": mkt_tot,
        "prevScore": prev_mkt_score,
        "marketState": st_m,
        "marketAction": act_m,
        "positionAdvice": pos,
        "taiex": {
            "close": txc, "chg": txch, "date": trade_dt, "ma240": tx_ma240,
            "k60m": ({k: v for k, v in tx_60m.items() if k != "bars"} if tx_60m else None),
        },
        "otc": {
            "close": otc_c or 0.0, "chg": otch, "date": gsum.get("OTC", {}).get("dt", trade_dt),
            "k60m": ({k: v for k, v in otc_60m.items() if k != "bars"} if otc_60m else None),
        },
        "breadth": {
            "up": up_all, "down": down_all, "flat": flat_all,
            "limitUp": lu_all, "limitDown": ld_all,
            "above20ma": p20, "above20Count": abv20_all_cnt,
            "above20Eq": p20_eq, "above20EqCount": abv20_eq_cnt,
            "above60ma": p60, "totalStocks": total_all, "totalAll": total_all,
            "fullMarketScan": True,
            "zhuCount": zcnt, "zhuBearCount": zbear_cnt, "syncedAt": ts_now,
        },
        "instiMarket": {"twseTotal": twse_tot, "twseForeign": fyi, "twseTrust": tryi, "twseDealerEst": twse_dealer_est, "tpexTotal": oti.get("tot"), "marginDelta": round(tmc)},
        "global": global_list,
        "macroStaleWarning": check_macro_stale(MACRO),
        "macroNote": f"{MACRO['note']}｜景氣 {MACRO['ndc_score']} 分（{MACRO['ndc_signal']}）｜PMI {MACRO['pmi']}%｜Fed {MACRO['fed_rate']}%" + (f"｜{check_macro_stale(MACRO)}" if check_macro_stale(MACRO) else ""),
        "indicators": indicators_list,
        "history": history_series,
        "top3": [{"code": r["code"], "name": r["name"], "vr": r["vr"], "margin": round(r["mc"])} for r in top3],
        "top10Codes": [r["code"] for r in top10],
        "top10Margin": {r["code"]: round(r["mc"]) for r in top10},
        "gaps": [{"code": r["code"], "name": r["name"], "vr": r["vr"]} for r in gaps],
        "backtest": {
            "refDate": ref_dt, "prevScore": prev_mkt_score,
            "note": f"GitHub Actions 每日盤後自動對照 {ref_dt} → {trade_dt} 實績（大盤與個股同步率 {sync_rate}%）。",
            "rows": bt_rows
        },
        "warnings": ra,
        "strategy": [
            f"【統一風控總倉位】建議持股上限嚴守 {pos_note}；開盤前 30 分鐘不市價追高。",
            f"【美股最新連動（{us_impact['usDate']}）】{us_impact['headline']} → {us_impact['actionNote']}",
            f"大盤年線 240MA 參考位階約 {tx_ma240:,} 點，站上月線比例 {p20}%。",
            "所有部位嚴守朱家泓 3% 停損與 60分K 20MA（小藍短刀）防守紀律，破線立即減碼退場。"
        ]
    }

    sorted_stocks = sorted(stocks, key=lambda x: x["v21"], reverse=True)
    web_stocks = [{
        "dt": r["dt"], "c": r["code"], "n": r["name"], "m": r["mkt"], "i": r["ind"],
        "p": r["price"], "ch": r["chg"], "v": r["lots"], "vr": r["vr"], "rs": r["rs_rk"], "s": r["v21"],
        "p5": r["p5"], "m20": r["ma20"], "mc": round(r["mc"]),
        "pe": round(r["pe"], 1) if r.get("pe") is not None else None,
        "yoy": round(r["yoy"], 1) if r.get("yoy") is not None else None,
        "z": r["zhu"], "zd": r.get("zhu_dir", 1 if r["zhu"] else 0), "bd": r.get("b60_dir", 1 if r["b60"] else 0), "bsl": r.get("b60_sl", r.get("m20sl", 0.0)), "bb": r.get("b60_bias", r.get("bias20", 0.0)), "b": r["b60s"], "bm": r["bm"], "m240_60": r.get("m240_60"), "b240_60": r.get("b240_60"), "fl": r["fl"], "tl": r["tl"], "il": r["il"],
        "vw": r["vwap"], "sl": r["sl"], "t1": r["t1"], "t2": r["t2"], "g": r["gap_t"],
        "tYi": r.get("t_yi", 0.0), "iYi": r.get("i_yi", 0.0), "pv5": r.get("pv5_yi", 0.0),
        "pvs": r.get("pv_stk", 0), "istk": r.get("i_stk", 0), "isc": r.get("inflow_sc", 0.0),
        **({"rv": r["rv"]} if r.get("rv") else {}),
        **({"b240x": r["b240x"]} if r.get("b240x") else {})
    } for r in sorted_stocks]

    with open(os.path.join(DATA_DIR, "v21_latest.json"), "w", encoding="utf-8") as f:
        json.dump(
            {"meta": meta_out, "stocks": web_stocks, "sourceInfo": f"V21.9.0 自動更新 {trade_dt}（同步率 {sync_rate}%｜含{dual_bt['sampleSize']}檔3月回測）"},
            f, ensure_ascii=False, separators=(",", ":")
        )
    with open(os.path.join(DATA_DIR, "dual_alert_backtest.json"), "w", encoding="utf-8") as f:
        json.dump(dual_bt, f, ensure_ascii=False, indent=2)
    with open(os.path.join(DATA_DIR, "taiex_regime_backtest.json"), "w", encoding="utf-8") as f:
        json.dump(taiex_bt, f, ensure_ascii=False, indent=2)
    with open(os.path.join(DATA_DIR, "sector_flow.json"), "w", encoding="utf-8") as f:
        json.dump(sector_analysis, f, ensure_ascii=False, indent=2)
    with open(os.path.join(DATA_DIR, "mocha_daytrade_backtest.json"), "w", encoding="utf-8") as f:
        json.dump(mocha_bt, f, ensure_ascii=False, indent=2)

    # 2. V21.9.0 kline_bundle.json: Include TAIEX & OTC real daily bars + Top20/Core daily & 60m real bars!
    bundle_codes = set([r["code"] for r in top10] + [r["code"] for r in rs20[:10]] + ["2330", "2317", "2454", "2308", "2303", "2382", "3711", "2412", "2597", "2610", "2618", "1303", "2881", "2882", "6614", "3023"])
    kline_bundle = {"tradeDate": trade_dt, "indices": {}, "indices60m": {}, "daily": {}, "k60m": {}}
    for ik in ("TAIEX", "OTC"):
        if gfr.get(ik):
            kline_bundle["indices"][ik] = [
                {"t": r[0][:10], "o": round(r[1], 2), "h": round(r[2], 2), "l": round(r[3], 2), "c": round(r[4], 2), "v": int(r[5])}
                for r in gfr[ik][-260:]
            ]
    if tx_60m and tx_60m.get("bars"):
        kline_bundle["indices60m"]["TAIEX"] = tx_60m["bars"]
    if otc_60m and otc_60m.get("bars"):
        kline_bundle["indices60m"]["OTC"] = otc_60m["bars"]
    for c in bundle_codes:
        if c in daily_cache_mem:
            kline_bundle["daily"][c] = daily_cache_mem[c]
        if c in k60_cache_mem:
            kline_bundle["k60m"][c] = k60_cache_mem[c]
    with open(os.path.join(DATA_DIR, "kline_bundle.json"), "w", encoding="utf-8") as f:
        json.dump(kline_bundle, f, ensure_ascii=False, separators=(",", ":"))

    # 3. Build 15-item Markdown Report & CSV
    inf = sorted(ist, key=lambda x: (x["achg"], x["il"]), reverse=True)[:6]
    outf = sorted(ist, key=lambda x: (x["achg"], x["il"]))[:6]
    md = [
        f"# 台股二十大指標最終版（V21.9.0 雲端全自動版）每日量化戰情報告（{trade_dt}）",
        f"**行情基準日**：`{trade_dt}`（同步率 `{sync_rate}%`）｜**美股最新基準日**：`{us_impact['usDate']}`（{us_impact['sessionLabel']}）｜**產出時間**：{ts_now}｜**有效樣本**：`{len(stocks)}` 檔｜**大盤 V21 總分**：**`{mkt_tot}/100`（{st_m}／{act_m}）**\n",
        "---", "## 1｜全球經濟與美股"
    ]
    for g in global_list:
        md.append(f"- **{g['name']} (`{g['sym']}`)**：`{g['val']}`（`{g['chg']:+.2f}%`，`{g['dt']}`）")
    md += [
           f"- **🇺🇸→🇹🇼 美股最新收盤連動預判（{us_impact['usDate']}｜{us_impact['sessionLabel']}）**：**{us_impact['headline']}**（已納入指標 04 評分 `{us_impact['scoreDelta']:+.1f}` 分）。{us_impact['estOpenNote']}",
           f"- **開盤應對建議**：{us_impact['actionNote']}",
           f"- **宏觀設定**：{MACRO['note']}；景氣 `{MACRO['ndc_score']}` 分（{MACRO['ndc_signal']}）、PMI `{MACRO['pmi']}%`、Fed `{MACRO['fed_rate']}%`。" + (f" {check_macro_stale(MACRO)}" if check_macro_stale(MACRO) else "") + "\n",
           "## 2｜台股大盤趨勢",
           f"- **加權指數**：`{txc:,.2f}`（`{txch:+.2f}%`，`{trade_dt}`）｜**櫃買指數**：`{otc_disp}`",
           f"- **加權 60分K 三刀流 / MA240**：" + (f"20MA `{tx_60m['m20']:,.1f}`／60MA `{tx_60m['m60']:,.1f}`／**240MA `{tx_60m['m240']:,.1f}`**（乖離 `{tx_60m['b240']:+.2f}%`｜斜率 `{tx_60m['sl240']:+.3f}%`｜{tx_60m['status']}）" if tx_60m else "待更新"),
           f"- **櫃買 60分K 三刀流 / MA240**：" + (f"20MA `{otc_60m['m20']:,.2f}`／60MA `{otc_60m['m60']:,.2f}`／**240MA `{otc_60m['m240']:,.2f}`**（乖離 `{otc_60m['b240']:+.2f}%`｜斜率 `{otc_60m['sl240']:+.3f}%`｜{otc_60m['status']}）" if otc_60m else "待更新"),
           f"- **市場廣度與站上 20MA（全市場 100% 逐檔實算）**：漲 `{up_all}`／跌 `{down_all}`／平 `{flat_all}`／漲停 `{lu_all}` 家｜站上 20MA **`{p20}%`**（**`{abv20_all_cnt}/{total_all}` 檔全市場零抽樣**；不含 ETF `{p20_eq}%`）｜站上 60MA `{p60}%`。\n",
           "## 3｜二十大指標逐項評分（100分制）\n", "| 編號 | 項目 | 權重 | 實得 | 評估依據 |", "| :---: | :--- | :---: | :---: | :--- |"]
    for it in indicators_list:
        md.append(f"| {it['id']} | {it['name']} | {it['w']} | **{it['sc']}** | {it['note']} |")
    md += [f"| **總計** | **V21 綜合評分** | **100** | **{mkt_tot}** | **{st_m} — {act_m}** |\n",
           "## 4｜領先指標與落後指標",
           f"- **領先**：景氣領先「{MACRO['ndc_trend']}」、PMI新訂單 `{MACRO['pmi_new']}%`、費半 `{gsum.get('SOX', {}).get('chg', 0):+.2f}%`、美債10Y `{u10}%`。",
           f"- **落後/同時**：站上20MA占比 `{p20}%`、上市三大法人 `{twi.get('tot', 'N/A')}` 億、全市場融資變動 `{tmc:+,.0f}` 張。\n",
           "## 5｜台股版塊資金流入分析與連續流向提醒\n"]
    md.append("### 🔔 版塊連續流出流入提醒")
    for al in sector_analysis.get("streakAlerts", []):
        md.append(f"- **[{al['tag']}] {al['title']}**：{al['detail']}")
    md += [
        "\n### 🟢 主要資金流入版塊（前 6 大｜含估計成交億、量價淨流億、法人億與連流天數）\n",
        "| 版塊 | 家數 | 成交額(佔比) | 量價淨流(億) | 法人金額(億/張) | 均漲跌 | 連流天數(近5日) | 資金定性 |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |"
    ]
    for r in sector_analysis.get("inflowSectors", []):
        st_s = f"連{r['priceStreak']}日入" if r['priceStreak'] > 0 else (f"連{abs(r['priceStreak'])}日出" if r['priceStreak'] < 0 else "持平")
        dots = "".join("🔴" if d == "+" else ("🟢" if d == "-" else "⚪") for d in r.get("streak5d", []))
        md.append(f"| **{r['ind']}** | {r['cnt']} | {r['tYi']:.1f}億 ({r['tShare']}%) | **{r['pvYi']:+.1f}** | {r['iYi']:+.1f}億 ({r['il']:+,.0f}) | {r['achg']:+.2f}% | {st_s} {dots} | {r['flowTag']} |")
    for r in sector_analysis.get("inflowSectors", [])[:3]:
        md += [
            f"\n#### 🔥 主要流入版塊【{r['ind']}】10 檔主要個股（量價淨流 `{r['pvYi']:+.1f}` 億｜法人 `{r['iYi']:+.1f}` 億）\n",
            "| # | 代號名稱 | 定位 | 收盤 | 漲跌 | 成交額(億) | 法人(張/億) | RS | V21 | 3%停損 |",
            "| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |"
        ]
        for idx_s, st in enumerate(r.get("top10", [])[:10], 1):
            md.append(f"| {idx_s} | **{st['c']} {st['n']}** | {st['role']} | {st['p']} | {st['ch']:+.2f}% | {st['tYi']:.2f} | {st['il']:+,.0f} ({st['iYi']:+.2f}億) | {st['rs']} | **{st['s']}** | {st['sl']} |")

    md += [
        "\n## 6｜台股版塊資金流出分析（前 6 大＋主要流出版塊 10 檔個股）\n",
        "| 版塊 | 家數 | 成交額(佔比) | 量價淨流(億) | 法人金額(億/張) | 均漲跌 | 連流天數(近5日) | 資金定性 |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |"
    ]
    for r in sector_analysis.get("outflowSectors", []):
        st_s = f"連{r['priceStreak']}日入" if r['priceStreak'] > 0 else (f"連{abs(r['priceStreak'])}日出" if r['priceStreak'] < 0 else "持平")
        dots = "".join("🔴" if d == "+" else ("🟢" if d == "-" else "⚪") for d in r.get("streak5d", []))
        md.append(f"| **{r['ind']}** | {r['cnt']} | {r['tYi']:.1f}億 ({r['tShare']}%) | **{r['pvYi']:+.1f}** | {r['iYi']:+.1f}億 ({r['il']:+,.0f}) | {r['achg']:+.2f}% | {st_s} {dots} | {r['flowTag']} |")
    for r in sector_analysis.get("outflowSectors", [])[:3]:
        md += [
            f"\n#### 🧊 主要流出版塊【{r['ind']}】10 檔主要個股（量價淨流 `{r['pvYi']:+.1f}` 億｜法人 `{r['iYi']:+.1f}` 億）\n",
            "| # | 代號名稱 | 定位 | 收盤 | 漲跌 | 成交額(億) | 法人(張/億) | RS | V21 | 3%停損 |",
            "| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |"
        ]
        for idx_s, st in enumerate(r.get("top10", [])[:10], 1):
            md.append(f"| {idx_s} | **{st['c']} {st['n']}** | {st['role']} | {st['p']} | {st['ch']:+.2f}% | {st['tYi']:.2f} | {st['il']:+,.0f} ({st['iYi']:+.2f}億) | {st['rs']} | **{st['s']}** | {st['sl']} |")
    md += ["\n## 7｜強勢股 RS 前 20 名\n", "| 排名 | 代號 | 名稱 | 產業 | 收盤 | 漲跌 | RS百分位 | 60分K MA240 (乖離%) | 張數 | V21 |", "| :---: | :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |"]
    for i, r in enumerate(rs20, 1):
        m240_s = f"{r['m240_60']} ({r['b240_60']:+.1f}%)" if r.get("m240_60") else "—"
        md.append(f"| {i} | {r['code']} | {r['name']} | {r['ind']} | {r['price']} | {r['chg']:+.2f}% | **{r['rs_rk']}** | {m240_s} | {r['lots']:,} | **{r['v21']}** |")
    md += ["\n## 8｜主升段候選股 TOP10\n", "| 排名 | 代號名稱 | 產業 | V21 | 定位 | RS | 朱家泓 | 60分K MA240 (乖離%) | 60分K三刀流(20/60/240MA) |", "| :---: | :--- | :--- | :---: | :--- | :---: | :---: | :---: | :--- |"]
    for i, r in enumerate(top10, 1):
        st, ac = lbl(r["v21"])
        m240_s = f"**{r['m240_60']}** ({r['b240_60']:+.1f}%)" if r.get("m240_60") else "—"
        md.append(f"| {i} | **{r['code']} {r['name']}** | {r['ind']} | **{r['v21']}** | {st}({ac}) | {r['rs_rk']} | {'✅' if r['zhu'] else '—'} | {m240_s} | {r['b60s']} |")
    md += ["\n## 9｜突破機率 TOP3"]
    for i, r in enumerate(top3, 1):
        m240_t = f"｜60分K MA240 `{r['m240_60']}` (`{r['b240_60']:+.1f}%`)" if r.get("m240_60") else ""
        md.append(f"{i}. **{r['code']} {r['name']}** — V21 `{r['v21']}`｜RS `{r['rs_rk']}`｜量比 `{r['vr']}x`｜法人 `{r['il']:+,.0f}` 張{m240_t}｜{r['b60s']}｜{r['gap_t']}")
    md += ["\n## 10｜跳空突破及回補分析\n", "| 代號名稱 | 收盤 | 漲跌 | 量比 | 缺口狀態 | 法人(張) | V21 |", "| :--- | :---: | :---: | :---: | :--- | :---: | :---: |"]
    if not gaps:
        md.append("| 今日無明顯向上突破缺口 | - | - | - | - | - | - |")
    else:
        for r in gaps:
            md.append(f"| {r['code']} {r['name']} | {r['price']} | {r['chg']:+.2f}% | {r['vr']}x | {r['gap_t']} | {r['il']:+,.0f} | {r['v21']} |")
    md += ["\n## 11｜法人籌碼與成本", f"- 上市：`{twi.get('tot', 'N/A')}` 億（外資 `{fyi}`／投信 `{tryi}`）｜上櫃：`{oti.get('tot', 'N/A')}` 億{otc_tag}｜期貨：{mn['07']}。\n", "| 代號名稱 | 外資(張) | 投信(張) | 合計(張) | 融資增減 | 20日成本(VWAP) |", "| :--- | :---: | :---: | :---: | :---: | :---: |"]
    for r in top10:
        md.append(f"| {r['code']} {r['name']} | {r['fl']:+,.0f} | {r['tl']:+,.0f} | {r['il']:+,.0f} | {r['mc']:+,.0f} | {r['vwap']} |")
    md += ["\n## 12｜個股買進與停損價格\n", "| 代號名稱 | 現價 | 建議買進區 | 估算成本 | 停損(3%) | 目標1 | 目標2 | 風報比 | 賣出訊號 |", "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |"]
    for r in top10:
        bl = round(min(r["price"], max(r["ma5"], r["price"] * 0.985)), 2)
        bh = round(r["price"] * 1.015, 2)
        md.append(f"| **{r['code']} {r['name']}** | {r['price']} | {bl}～{bh} | {r['vwap']} | **{r['sl']}** | {r['t1']} | {r['t2']} | {r['rr']}x | 破{r['sl']}或60分K破20MA |")
    md += ["\n## 13｜市場風險警示"] + [f"- {x}" for x in ra]
    md += [
        "\n## 14｜隔日／開盤操作策略",
        f"- **統一建議總倉位**：**{pos_note}**；開盤前 30 分鐘不追高，鎖定突破 TOP3 與主升段 TOP10，回測日均價或 60分K 20MA 承接並嚴守 **3% 停損**。",
        f"- **美股最新連動應對（{us_impact['usDate']}）**：{us_impact['actionNote']}\n",
        "## 15｜模型預測與實際結果檢討",
    ] + rev_l

    bb_b, bb_s = dual_bt["bestBull"], dual_bt["bestBear"]
    md += [
        f"\n## 16｜雙流共振全市場 {dual_bt['sampleSize']:,} 檔近 3 個月回測與最佳多空提醒數值",
        f"- **回測規模**：全市場 **`{dual_bt['sampleSize']:,}` 檔**（近3月曾觸發朱家泓架構 `{dual_bt['triggeredStocks']:,}` 檔｜真實 60分K 驗證 `{dual_bt['real60mCount']:,}` 檔＋等比例 5/13/53MA 代理 `{dual_bt['proxyCount']:,}` 檔）｜區間：`{dual_bt['windowStart']}` ～ `{dual_bt['windowEnd']}`｜共測 **`{dual_bt['gridCombos']}` 組多空網格**｜單股 `{dual_bt['cooldownDays']}` 日反重疊冷卻｜已扣台股成本 `{dual_bt['costPct']}%`。",
        f"- **🚀 看漲雙流共振最佳提醒數值**：乖離率 `0% ～ +{bb_b['biasMax']}%`、量比 `≥ {bb_b['vrMin']}x`、60分K 20MA 斜率 `≥ +{bb_b['slopeMin']}%`、停損 `{bb_b['slPct']}%`（近3月有效不重疊觸發 **`{bb_b['trades']}` 筆** ｜ 勝率 **{bb_b['winRate']}%** ｜ 單筆平均淨報酬 **{bb_b['avgRet']:+.2f}%** ｜ 獲利因子 PF **{bb_b['pf']}**）。",
        f"- **🔻 看跌雙流共振最佳提醒數值**：負乖離 `{bb_s['biasMax']}% ～ 0%`、破線量比 `≥ {bb_s['vrMin']}x`、60分K 20MA 斜率 `≤ {bb_s['slopeMin']}%`、反彈解除線 `{bb_s['slPct']}%`（近3月有效不重疊觸發 **`{bb_s['trades']}` 筆** ｜ 勝率 **{bb_s['winRate']}%** ｜ 單筆平均淨報酬 **{bb_s['avgRet']:+.2f}%** ｜ 獲利因子 PF **{bb_s['pf']}**）。",
        f"- **🛡️ 實戰位階自動判定**：目前大盤 V21 `{mkt_tot}` 分 → 建議啟用 **`{dual_bt['regimePresets'][dual_bt['recommendedRegime']]['name']}`**（多頭期望值檢核：`{dual_bt['bullStatus']}`；若處逆風自動套用 RS ≥ 85 ＋ 法人買超 ＋ 乖離 ≤ +4.5% 嚴選保護）。",
        f"- **📐 多空獨立結算窗口**：多頭 10 日波段（`{dual_bt['bullWindow']['start']}` ～ `{dual_bt['bullWindow']['end']}`）｜空頭 5 日急跌（`{dual_bt['bearWindow']['start']}` ～ `{dual_bt['bearWindow']['end']}`）。",
        f"- **🌤️ 大盤月線（20MA）順風 vs. 逆風看漲對照**：大盤站上 20MA 時做多 **`{dual_bt['bullByMarketRegime']['above20ma']['trades']}` 筆**（勝率 `{dual_bt['bullByMarketRegime']['above20ma']['winRate']}%`｜均報 `{dual_bt['bullByMarketRegime']['above20ma']['avgRet']:+.2f}%`｜PF **`{dual_bt['bullByMarketRegime']['above20ma']['pf']}`**） vs. 大盤跌破 20MA 時做多 **`{dual_bt['bullByMarketRegime']['below20ma']['trades']}` 筆**（勝率 `{dual_bt['bullByMarketRegime']['below20ma']['winRate']}%`｜均報 `{dual_bt['bullByMarketRegime']['below20ma']['avgRet']:+.2f}%`｜PF **`{dual_bt['bullByMarketRegime']['below20ma']['pf']}`**）。",
        "\n| 方向/排名 | 乖離門檻 | 量比門檻 | 20MA斜率 | 停損線 | 有效筆數 | 勝率 | 均淨報酬 | 獲利因子(PF) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for i, r in enumerate((dual_bt.get("bullTop5") or [])[:3], 1):
        md.append(f"| 🚀 看漲 #{i} | ≤+{r['biasMax']}% | ≥{r['vrMin']}x | ≥+{r['slopeMin']}% | {r['slPct']}% | {r['trades']} | **{r['winRate']}%** | {r['avgRet']:+.2f}% | **{r['pf']}** |")
    for i, r in enumerate((dual_bt.get("bearTop5") or [])[:3], 1):
        md.append(f"| 🔻 看跌 #{i} | ≥{r['biasMax']}% | ≥{r['vrMin']}x | ≤{r['slopeMin']}% | {r['slPct']}% | {r['trades']} | **{r['winRate']}%** | {r['avgRet']:+.2f}% | **{r['pf']}** |")
    if taiex_bt.get("calibrated"):
        _cur = taiex_bt["current"]
        _sv = taiex_bt["strategyVsBuyHold"]
        md += [
            f"\n## 17｜大盤 2 年位階回測 × 2,000 檔共振風險警示（{taiex_bt['windowStart']} ～ {taiex_bt['windowEnd']}）",
            f"- **目前大盤位階判定**：**`{_cur['regimeName']}`**（風險等級 **`{_cur['riskLevel']}/5` — {_cur['riskLabel']}**｜建議總倉位上限 **`{_cur['posCap']}`**）。",
            f"- **關鍵均線與 2,000 檔廣度**：收盤 `{_cur['c']:,.1f}`｜20MA `{_cur['m20']:,.0f}`（`{_cur['b20']:+.2f}%`）｜60MA `{_cur['m60']:,.0f}`（`{_cur['b60']:+.2f}%`）｜240MA 年線 `{_cur['m240']:,.0f}`（`{_cur['b240']:+.2f}%`）｜2,000 檔站上月線 **`{_cur['abv20Pct']}%`**。",
            f"- **大盤 60分K MA240 分水嶺**：加權 60分K 240MA " + (f"`{tx_60m['m240']:,.1f}`（`{tx_60m['b240']:+.2f}%`，{tx_60m['status']}）" if tx_60m else "待更新") + "｜櫃買 60分K 240MA " + (f"`{otc_60m['m240']:,.2f}`（`{otc_60m['b240']:+.2f}%`，{otc_60m['status']}）" if otc_60m else "待更新") + "。",
            f"- **2 年動態控倉回測驗證（{taiex_bt['tradingDays']} 交易日）**：V21.9.0 六階控倉總報酬 **`{_sv['v21Regime']['totalRet']:+.2f}%`** / 最大回撤 MDD **`{_sv['v21Regime']['mdd']}%`** / Calmar **`{_sv['v21Regime']['calmar']}`** vs. 大盤滿倉死抱總報酬 `{_sv['buyHold']['totalRet']:+.2f}%` / MDD `{_sv['buyHold']['mdd']}%`（少扛 **`{_sv['drawdownSavedPct']}%`** 跌幅，年化波動降低 **`{_sv['volReducedPct']}%`**）。",
            "\n### 2 年六大位階歷史統計（未來 5日 / 10日 / 20日大盤實測）\n",
            "| 位階燈號 | 建議倉位 | 出現天數(占比) | 未來5日勝率/均報 | 未來10日勝率/均報 | 未來20日勝率/均報 | 20日均回撤/最壞 |",
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
        for rs in taiex_bt.get("regimeStats", []):
            md.append(
                f"| {rs['name']} | {rs['posCap']} | {rs['days']}天 ({rs['pctDays']}%) | "
                f"{rs['win5']}% / {rs['ret5']:+.2f}% | {rs['win10']}% / {rs['ret10']:+.2f}% | "
                f"**{rs['win20']}%** / **{rs['ret20']:+.2f}%** | {rs['avgDd20']:.2f}% / {rs['worstDd20']:.2f}% |"
            )
        _rw = taiex_bt.get("reboundWatch") or {}
        if _rw.get("checks"):
            _st_txt = "✅ 已達標 ≥2 燈・可分批右側回補" if _rw.get("passedCount", 0) >= 2 else "🛡️ 未達標・嚴守現金紀律"
            md += [
                f"\n### 🚦 右側轉折抄底三燈號同步狀態（{_rw.get('passedCount', 0)}/{_rw.get('totalChecks', 3)}｜{_st_txt}｜同步時間 `{_rw.get('syncedAt', ts_now)}`）\n",
                "| 燈號 | 右側確認條件 | 狀態 | 目前即時數值 |",
                "| :---: | :--- | :---: | :--- |",
            ]
            for _i, _ck in enumerate(_rw["checks"], 1):
                md.append(f"| 燈號 {_i} | {_ck['label']} | {'✅ 亮綠燈' if _ck['ok'] else '⬜ 未達標'} | {_ck['now']} |")
        md.append("\n### 今日系統位階風險提醒")
        for al in taiex_bt.get("riskAlerts", []):
            ic = "🚨" if al["level"] == "danger" else ("⚠️" if al["level"] == "warn" else "✅")
            md.append(f"- {ic} **[{al['tag']}] {al['title']}**：{al['detail']}")

    md += [
        f"\n## 18｜大盤趨勢反轉提醒 × 全市場熱門股深度分析（{trade_dt}）",
        f"- **🧭 大盤趨勢反轉判定**：**`{mkt_trend_rev['label']}`**（空翻多訊號 `{mkt_trend_rev['bullTurnScore']}/100`｜多翻空警戒 `{mkt_trend_rev['bearTurnScore']}/100`｜關鍵確認線 `{mkt_trend_rev['confirmLine']:,.1f}`｜防守警戒線 `{mkt_trend_rev['warnLine']:,.1f}`）。",
        f"- **操作指引**：{mkt_trend_rev['actionAdvice']}",
        f"- **🔥 熱門股資金集中度**：Top 20 熱門股合計成交 **`{hot_stocks_analysis['summary']['top20TurnoverYi']:.1f}` 億**（佔全市場 **`{hot_stocks_analysis['summary']['top20SharePct']}%`**），法人淨額 `{hot_stocks_analysis['summary']['top20InstiYi']:+.1f}` 億；真主流 `{hot_stocks_analysis['summary']['bullMainCnt']}` 檔 vs. 誘多／下殺警戒 `{hot_stocks_analysis['summary']['trapCnt']}` 檔。\n",
        "| # | 代號名稱 | 產業 | 熱門定位 | 收盤 | 漲跌 | 成交額(億) | 量比 | 法人(張/億) | V21 | 3%停損 |",
        "| :---: | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for _hi, _hx in enumerate((hot_stocks_analysis.get("top20") or [])[:12], 1):
        md.append(f"| {_hi} | **{_hx['c']} {_hx['n']}** | {_hx['i']} | {_hx['hotTag']} | {_hx['p']} | {_hx['ch']:+.2f}% | **{_hx['tYi']:.1f}** | {_hx['vr']:.2f}x | {_hx['il']:+,.0f} ({_hx['iYi']:+.1f}億) | {_hx['s']} | {_hx['sl']} |")

    md += [
        f"\n## 19｜個股資金流入深度分析 × 三刀流剛突破 240MA 起漲雷達（{trade_dt}）",
        f"- **💸 個股資金流入統計**：全市場符合資金流入條件共 `{stock_inflow_analysis['summary']['qualifiedCnt']}` 檔（價量×法人雙流入 `{stock_inflow_analysis['summary']['dualInflowCnt']}` 檔｜連 3 日以上流入 `{stock_inflow_analysis['summary']['consecInflowCnt']}` 檔｜Top 20 法人合計買超 **`{stock_inflow_analysis['summary']['top20InstiYi']:+.1f}` 億**）。\n",
        "### 💸 個股資金流入 TOP 12（量價淨流入 × 法人買超金額 × 連續天數）\n",
        "| # | 代號名稱 | 產業 | 資金定性 | 收盤(漲跌%) | 成交額(億) | 量價淨流(近5日) | 法人(億/佔比%) | 連流天數 | V21 |",
        "| :---: | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for _si_i, _si_x in enumerate((stock_inflow_analysis.get("top25") or [])[:12], 1):
        md.append(
            f"| {_si_i} | **{_si_x['c']} {_si_x['n']}** | {_si_x['i']} | {_si_x['inflowTag']} | {_si_x['p']} ({_si_x['ch']:+.2f}%) | "
            f"{_si_x['tYi']:.1f} | **{_si_x['pvYi']:+.1f}億** (5日{_si_x['pv5Yi']:+.1f}) | **{_si_x['iYi']:+.1f}億** ({_si_x['iRatio']:.0f}%) | 價{_si_x['pvStk']}日/法{_si_x['iStk']}日 | {_si_x['s']} |"
        )
    md += [
        f"\n### ⚔️ 三刀流剛突破 240MA 起漲分析（共 `{blade240_analysis['summary']['total']}` 檔｜三刀初成 `{blade240_analysis['summary']['trioFreshCnt']}`｜剛破240MA `{blade240_analysis['summary']['justCrossCnt']}`｜吸金共振 `{blade240_analysis['summary']['inflowDual240Cnt']}` 檔）\n",
        "| # | 代號名稱 | 突破階段 | 距今突破 | 60K 240MA (乖離%) | 現價(漲跌%) | 資金流入(法人億) | 量比 | 建議買區 | 3%停損 |",
        "| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for _bi, _bx in enumerate((blade240_analysis.get("list") or [])[:15], 1):
        _inf_tag = f"✅ {_bx['iYi']:+.1f}億" if _bx["hasInflow"] else f"觀察 {_bx['iYi']:+.1f}億"
        md.append(
            f"| {_bi} | **{_bx['c']} {_bx['n']}** | {_bx['stageLbl']} | {_bx['agoTxt']} | **{_bx['m240']}** ({_bx['b240']:+.2f}%) | "
            f"{_bx['p']} ({_bx['ch']:+.2f}%) | {_inf_tag} | {_bx['vr']:.2f}x | {_bx['buyLow']}～{_bx['buyHigh']} | **{_bx['sl']}** |"
        )

    if mocha_bt.get("calibrated"):
        _mf, _mu, _fl = mocha_bt["overallFiltered"], mocha_bt["overallUnfiltered"], mocha_bt["filterLift"]
        _mt20 = mocha_bt.get("overallTop20") or _mf
        _mlong = mocha_bt.get("overallLong") or _mf
        _m_sec = [
            f"\n## 20｜⚡ 摩卡當沖 V21.9.11 純現股專精版 × 45 檔股期標的海選 → 現股勝率最高 TOP 20（{mocha_bt['windowStart']} ～ {mocha_bt['windowEnd']}）",
            f"- **🏆 現股勝率最高 TOP 20 組（純現股扣 0.2355% 稅費｜真保本鎖 +0.2855%）**：`{_mt20['trades']}` 筆｜**現股淨勝率 `{_mt20['spotWinRate']}%`**（實贏 `{_mt20.get('realWinRate',0)}%`／現股保本 `{_mt20.get('beRate',0)}%`／虧損 `{_mt20.get('lossRate',0)}%`）｜現股均淨報 **`{_mt20['avgSpotRet']:+.3f}%`**｜現股 PF **`{_mt20['spotPF']}`**。",
            f"- **📊 全 45 檔股期標的池**：`{_mf['trades']}` 筆｜現股淨勝率 **`{_mf['spotWinRate']}%`**（實贏 `{_mf.get('realWinRate',0)}%`／保本 `{_mf.get('beRate',0)}%`／虧損 `{_mf.get('lossRate',0)}%`）｜現股均淨報 `{_mf['avgSpotRet']:+.3f}%`｜現股 PF **`{_mf['spotPF']}`**。",
            f"- **🚀 現股純做多免借券組（S1+S2+S4+S5）**：`{_mlong['trades']}` 筆｜現股淨勝率 `{_mlong['spotWinRate']}%`｜均淨報 `{_mlong['avgSpotRet']:+.3f}%`｜PF **`{_mlong['spotPF']}`**。",
            f"- **濾網避雷實證**：共避開 **`{_fl['tradesAvoided']}` 筆**雜訊單（現股勝率 `{_fl['spotWinRateDelta']:+.1f}%`／現股 PF `{_fl['spotPfDelta']:+.2f}`）。\n",
            "| 純現股戰法 | 筆數 | 原始勝率 | 現股淨勝率 | 實贏% | 現股保本% | 虧損% | 現股均淨報 | 現股 PF |",
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
        for _st in mocha_bt.get("byStrategy", []):
            _sf = _st["filtered"]
            _m_sec.append(f"| **{_st['strategy']}** | {_sf['trades']} | {_sf['rawWinRate']}% | **{_sf['spotWinRate']}%** | {_sf.get('realWinRate',0)}% | {_sf.get('beRate',0)}% | {_sf.get('lossRate',0)}% | **{_sf['avgSpotRet']:+.3f}%** | **{_sf['spotPF']}** |")
        _m_sec += [
            "\n| # | 體質 | 代號名稱 | 股期標的 | 族群 | 現股回本 | 筆數 | 現股勝率 | 實贏/保本/虧損 | 現股均淨報 | 現股 PF |",
            "| :---: | :---: | :--- | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
        for _mi, _mr in enumerate(mocha_bt.get("perStock", []), 1):
            _sf = _mr["filtered"]
            _tl = "⚠️樣本<3" if _mr.get("tier") == "LOW" else f"{_mr.get('tier','B')}級"
            _m_sec.append(f"| {_mi} | {_tl} | **{_mr['c']} {_mr['n']}** | `{_mr['fc']}` | {_mr['grp']} | {_mr['spotBeTicks']}跳 | {_sf['trades']} | **{_sf['spotWinRate']}%** | {_sf.get('realWinRate',0)}%/{_sf.get('beRate',0)}%/{_sf.get('lossRate',0)}% | {_sf['avgSpotRet']:+.3f}% | **{_sf['spotPF']}** |")
        md += _m_sec
        with open(os.path.join(DATA_DIR, "摩卡當沖20檔回測準確率報告.md"), "w", encoding="utf-8") as _mf_out:
            _mf_out.write("# ⚡ 摩卡當沖 V21.9.11 現股專精版 × TOP 20 報告\n" + "\n".join(_m_sec))

    with open(os.path.join(DATA_DIR, "V21_最新每日報告.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(md))

    flds = ["dt", "code", "name", "mkt", "ind", "price", "chg", "lots", "vr", "rs_rk", "v21", "pe", "yoy", "ma20", "zhu", "m240_60", "b240_60", "b60s", "fl", "tl", "il", "mc", "vwap", "sl", "t1", "t2", "gap_t"]
    with open(os.path.join(DATA_DIR, "V21_全市場評分_最新.csv"), "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=flds, extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted_stocks)

    send_push_notifications(meta_out, web_stocks)
    log(f"🎉 V21.9.0 雲端全自動更新完成！（耗時 {time.time() - t0:.1f} 秒｜{len(stocks)} 檔｜基準日 {trade_dt}｜大盤 V21 {mkt_tot}）")


if __name__ == "__main__":
    main()
