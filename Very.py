#!/usr/bin/env python3
"""
Veritasium AI — Headless Auto-Trader (single file)
===================================================
Data + execution : cTrader Open API (demo)
Decision gate    : Mistral AI (mistral-small-latest, JSON mode)
Engine           : Quant + VolRegime + OrderFlow + VolumeProfile + VWAP + SMC + mTP
Behavior         : opens, manages, closes positions with reason. Headless.

First run: DRY_RUN=1 (default).  Watch logs/trades.jsonl for 24h.
Then:      DRY_RUN=0 python3 veritasium_auto.py
"""

import os, sys, time, ssl, socket, struct, json, math, logging, hashlib
import urllib.request, signal
from dataclasses import dataclass
from typing import Optional, Dict, Any, List
from pathlib import Path

try:
    from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import ProtoMessage, ProtoHeartbeatEvent
    from ctrader_open_api.messages.OpenApiMessages_pb2 import (
        ProtoOAApplicationAuthReq, ProtoOAApplicationAuthRes,
        ProtoOAAccountAuthReq, ProtoOAAccountAuthRes,
        ProtoOASymbolsListReq, ProtoOASymbolsListRes,
        ProtoOASymbolByIdReq, ProtoOASymbolByIdRes,
        ProtoOAGetTrendbarsReq, ProtoOAGetTrendbarsRes,
        ProtoOASubscribeSpotsReq, ProtoOASpotEvent,
        ProtoOANewOrderReq, ProtoOAClosePositionReq,
        ProtoOAAmendPositionSLTPReq,
        ProtoOAExecutionEvent, ProtoOAErrorRes,
        ProtoOAReconcileReq, ProtoOAReconcileRes,
        ProtoOATraderReq, ProtoOATraderRes,
    )
    from ctrader_open_api.messages.OpenApiModelMessages_pb2 import (
        ProtoOAOrderType, ProtoOATradeSide, ProtoOATrendbarPeriod,
        ProtoOAPositionStatus,
    )
except ImportError:
    print("ERROR: pip install ctrader-open-api"); sys.exit(1)

# ─────────────────────────────────────────────────────────────
# CREDENTIALS  (defaults — override via env vars)
# ⚠️ ROTATE ALL OF THESE at openapi.ctrader.com + platform.mistral.ai
# ─────────────────────────────────────────────────────────────
CLIENT_ID     = os.getenv("CTRADER_CLIENT_ID",     "51317_DKjunB5nk3oJMkiYtzSH0H8AjZDYFe0JjrSP1kjk7bJeFfCY8t")
CLIENT_SECRET = os.getenv("CTRADER_CLIENT_SECRET", "ZGxykuyDcmFnYFIpGjtxQYLMGsZXYAfTEAKnH6OMXW48u7Ymnx")
ACCESS_TOKEN  = os.getenv("CTRADER_ACCESS_TOKEN",  "7DPpbaoWIfP6bcSwrAECy2ernCTAxmhwXmKYjn0hsdw")
ACCOUNT_ID    = int(os.getenv("CTRADER_ACCOUNT_ID", "49698319"))
HOST          = os.getenv("CTRADER_HOST", "demo.ctraderapi.com")
PORT          = int(os.getenv("CTRADER_PORT", "5035"))

MISTRAL_API_KEY  = os.getenv("MISTRAL_API_KEY",  "C7naHhhwwtNmShCTHAYb6FroqQdo4wm6")
MISTRAL_MODEL    = os.getenv("MISTRAL_MODEL",    "mistral-small-latest")
MISTRAL_TIMEOUT  = float(os.getenv("MISTRAL_TIMEOUT", "15.0"))
MISTRAL_REQUIRED = os.getenv("MISTRAL_REQUIRED", "1") == "1"
MISTRAL_MIN_CONF = float(os.getenv("MISTRAL_MIN_CONF", "0.65"))

# ─────────────────────────────────────────────────────────────
# STRATEGY CONFIG
# ─────────────────────────────────────────────────────────────
SYMBOL_MAP = {
    "GOLD": "XAUUSD", "XAU/USD": "XAUUSD", "XAUUSD": "XAUUSD",
    "SILVER": "XAGUSD", "XAG/USD": "XAGUSD", "XAGUSD": "XAGUSD",
    "EURUSD": "EURUSD", "EUR/USD": "EURUSD",
    "GBPUSD": "GBPUSD", "GBP/USD": "GBPUSD",
    "BTCUSD": "BTCUSD", "BTC/USD": "BTCUSD",
}
SYMBOL = SYMBOL_MAP.get(os.getenv("SYMBOL", "XAUUSD").upper(), os.getenv("SYMBOL", "XAUUSD").upper())

DRY_RUN    = os.getenv("DRY_RUN", "1") == "1"
ALLOW_LIVE = os.getenv("ALLOW_LIVE", "0") == "1"

RISK_PCT           = float(os.getenv("RISK_PCT", "0.5"))
MAX_DAILY_LOSS_PCT = float(os.getenv("MAX_DAILY_LOSS_PCT", "3.0"))
MAX_POSITIONS      = int(os.getenv("MAX_POSITIONS", "1"))
MIN_CONFIDENCE     = float(os.getenv("MIN_CONF", "65"))
MIN_TF_AGREEMENT   = int(os.getenv("MIN_TF_AGREEMENT", "2"))
MAX_SPREAD_POINTS  = float(os.getenv("MAX_SPREAD_POINTS", "50"))

SL_ATR_MULT     = float(os.getenv("SL_ATR_MULT", "1.5"))
TP_ATR_MIN_MULT = float(os.getenv("TP_ATR_MIN_MULT", "3.0"))
TP_ATR_MAX_MULT = float(os.getenv("TP_ATR_MAX_MULT", "6.0"))

BE_ATR_TRIGGER    = float(os.getenv("BE_ATR_TRIGGER", "1.0"))
TRAIL_ATR_TRIGGER = float(os.getenv("TRAIL_ATR_TRIGGER", "1.5"))
TRAIL_ATR_DIST    = float(os.getenv("TRAIL_ATR_DIST", "1.2"))
TIME_STOP_BARS    = int(os.getenv("TIME_STOP_BARS", "90"))

CLOSE_ON_REVERSE_CONF = float(os.getenv("CLOSE_ON_REVERSE_CONF", "70"))

BAR_COUNT          = int(os.getenv("BAR_COUNT", "200"))
ORDER_LABEL_PREFIX = "VAI_"
MISTRAL_DEDUPE_S   = int(os.getenv("MISTRAL_DEDUPE_S", "300"))

DEFAULT_LOT_SIZE = {
    "XAUUSD": 100.0, "XAGUSD": 5000.0,
    "EURUSD": 100000.0, "GBPUSD": 100000.0,
    "BTCUSD": 1.0,
}

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("VAI")

LOG_DIR = Path(os.getenv("LOG_DIR", "logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)
DECISION_LOG = LOG_DIR / "decisions.jsonl"
TRADES_LOG   = LOG_DIR / "trades.jsonl"

# ─────────────────────────────────────────────────────────────
# MATH
# ─────────────────────────────────────────────────────────────
def avg(a): return sum(a)/len(a) if a else 0.0
def std(a):
    if not a: return 0.0
    m = avg(a)
    return math.sqrt(avg([(x-m)**2 for x in a]))
def clamp(v, lo, hi): return max(lo, min(hi, v))

def ema_series(arr, p):
    if not arr: return []
    k = 2/(p+1); out = [arr[0]]
    for i in range(1, len(arr)): out.append(arr[i]*k + out[-1]*(1-k))
    return out

def linreg_slope(arr):
    n = len(arr)
    if n < 3: return 0.0
    sx = sum(range(n)); sy = sum(arr)
    sxy = sum(i*arr[i] for i in range(n)); sxx = sum(i*i for i in range(n))
    d = (n*sxx - sx*sx) or 1
    return (n*sxy - sx*sy) / d

# ─────────────────────────────────────────────────────────────
# 1. QUANT
# ─────────────────────────────────────────────────────────────
def compute_quant(closes, highs, lows):
    n = len(closes); cp = closes[-1]
    g = l = 0.0
    for i in range(n - min(14, n-1), n):
        d = closes[i] - closes[i-1]
        if d >= 0: g += d
        else: l -= d
    rsi = 100.0 if l == 0 else 100 - 100/(1 + g/l)

    e12 = ema_series(closes, 12); e26 = ema_series(closes, 26)
    macd = [e12[i]-e26[i] for i in range(n)]
    sig = ema_series(macd, 9)
    hist = [macd[i]-sig[i] for i in range(n)]
    slope = linreg_slope(hist[-10:])
    if hist[-1] > 0:
        st = "BULL_ACCEL" if slope > 0 else "BULL_WEAKENING"
    else:
        st = "BEAR_ACCEL" if slope < 0 else "BEAR_WEAKENING"

    w = closes[-20:]; m = avg(w); s = std(w) or 1e-9
    z = (cp - m) / s
    bb_u, bb_l = m + 2*s, m - 2*s
    bb_w = (bb_u - bb_l) / (m or 1e-9)

    sh = max(highs[-50:]) if len(highs) >= 50 else max(highs)
    sl = min(lows[-50:]) if len(lows) >= 50 else min(lows)
    fr = (sh - sl) or 1e-9
    fib = {"sh": sh, "sl": sl, "eq50": sl+fr*0.5,
           "ote_lo": sl+fr*0.62, "ote_hi": sl+fr*0.79,
           "ext_up_1272": sh+fr*0.272, "ext_up_1618": sh+fr*0.618,
           "ext_dn_1272": sl-fr*0.272, "ext_dn_1618": sl-fr*0.618}

    trs = pdm = mdm = 0.0
    for i in range(n - min(14, n-1), n):
        up = highs[i] - highs[i-1]; dn = lows[i-1] - lows[i]
        if up > dn and up > 0: pdm += up
        if dn > up and dn > 0: mdm += dn
        trs += max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1]))
    pdi = 100*pdm/(trs or 1e-9); mdi = 100*mdm/(trs or 1e-9)
    adx = clamp(100*abs(pdi-mdi)/((pdi+mdi) or 1e-9), 0, 100)

    return {"rsi": rsi, "macd_hist": hist[-1], "macd_slope": slope, "macd_state": st,
            "z": z, "bb_u": bb_u, "bb_l": bb_l, "bb_w": bb_w, "fib": fib,
            "adx": adx, "pdi": pdi, "mdi": mdi,
            "dmi_bias": "BULL" if pdi > mdi else "BEAR"}

# ─────────────────────────────────────────────────────────────
# 2. VOLATILITY REGIME
# ─────────────────────────────────────────────────────────────
def compute_vol_regime(highs, lows, closes):
    n = len(closes)
    trs = [max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1]))
           for i in range(1, n)]
    atr14 = [avg(trs[i-14:i]) for i in range(14, len(trs))] if len(trs) > 14 else [avg(trs)]
    cur = atr14[-1]
    cp = closes[-1]
    atr_pct = (cur / (cp or 1e-9)) * 100

    start = max(0, n - 100)
    ps = []
    for i in range(start, n):
        tr = max(highs[i]-lows[i],
                 abs(highs[i]-closes[i-1]) if i > 0 else 0,
                 abs(lows[i]-closes[i-1]) if i > 0 else 0)
        ps.append((tr / (closes[i] or 1e-9)) * 100)
    rank = sum(1 for v in ps if v <= atr_pct) / (len(ps) or 1)
    if rank <= 0.10:   label = "EXTREME_LOW"
    elif rank <= 0.30: label = "LOW"
    elif rank >= 0.90: label = "EXTREME_HIGH"
    elif rank >= 0.70: label = "HIGH"
    else:              label = "NORMAL"
    return {"atr": cur, "atr_pct": atr_pct, "rank": rank*100, "label": label}

# ─────────────────────────────────────────────────────────────
# 3. ORDER FLOW
# ─────────────────────────────────────────────────────────────
def compute_order_flow(opens, highs, lows, closes, volumes):
    n = len(closes)
    synth = sum(volumes[-50:]) <= 0
    cvd = [0.0]
    for i in range(n):
        rng = (highs[i] - lows[i]) or 1e-9
        clv = ((closes[i]-lows[i]) - (highs[i]-closes[i])) / rng
        vol = (rng / (closes[i] or 1e-9)) * 1e6 if synth else volumes[i]
        cvd.append(cvd[-1] + clv*vol)
    cvd_slope = linreg_slope(cvd[-10:])
    p_slope = linreg_slope(closes[-10:])
    if p_slope > 0 and cvd_slope < 0:   div = "BEARISH_CVD_DIV"
    elif p_slope < 0 and cvd_slope > 0: div = "BULLISH_CVD_DIV"
    else:                                div = "NONE"

    avg_v = avg(volumes[-30:]) or 1
    lv = volumes[-1] or avg_v
    body = abs(closes[-1] - opens[-1])
    rng = (highs[-1] - lows[-1]) or 1e-9
    avg_r = avg([highs[i]-lows[i] for i in range(max(0, n-20), n)]) or 1e-9
    wyck = "NONE"
    if lv > avg_v*1.6 and body < rng*0.35: wyck = "ABSORPTION"
    if lv > avg_v*2.2 and rng > avg_r*1.8:
        tw = highs[-1] - max(opens[-1], closes[-1])
        bw = min(opens[-1], closes[-1]) - lows[-1]
        if tw > rng*0.4 or bw > rng*0.4: wyck = "EXHAUSTION"
    return {"cvd": cvd[-1], "cvd_slope": cvd_slope,
            "delta_div": div, "wyckoff": wyck, "synthetic": synth}

# ─────────────────────────────────────────────────────────────
# 4. VOLUME PROFILE
# ─────────────────────────────────────────────────────────────
def compute_volume_profile(highs, lows, closes, volumes):
    n = len(closes)
    lb = min(120, n)
    c = closes[-lb:]; h = highs[-lb:]; l = lows[-lb:]; v = volumes[-lb:]
    synth = sum(v) <= 0
    mn, mx = min(l), max(h)
    rng = (mx - mn) or 1e-9
    bins = 24; bs = rng/bins
    prof = [0.0]*bins
    for i in range(lb):
        tp = (h[i]+l[i]+c[i])/3
        idx = clamp(int((tp-mn)/bs), 0, bins-1)
        prof[idx] += (h[i]-l[i]) if synth else v[i]
    tot = sum(prof) or 1
    poc_i = prof.index(max(prof))
    poc = mn + (poc_i + 0.5)*bs
    va = prof[poc_i]; up = dn = poc_i
    while va < tot*0.7 and (up < bins-1 or dn > 0):
        uv = prof[up+1] if up < bins-1 else -1
        dv = prof[dn-1] if dn > 0 else -1
        if uv >= dv: up += 1; va += uv
        else: dn -= 1; va += dv
    vah = mn + (up+1)*bs
    val = mn + dn*bs

    avg_bin = tot/bins
    lvn = (poc, float("inf"))
    voids, imb = [], []
    for i in range(bins):
        p = mn + (i+0.5)*bs
        if prof[i] < lvn[1]: lvn = (p, prof[i])
        if prof[i] < avg_bin*0.35: voids.append(p)
        if prof[i] > avg_bin*2.0: imb.append(p)

    naked = None
    if n > 140:
        old = closes[-140:-40]
        omn, omx = min(old), max(old)
        ob = 16; os_ = ((omx-omn) or 1e-9)/ob
        op = [0]*ob
        for p in old: op[clamp(int((p-omn)/os_), 0, ob-1)] += 1
        opoc = omn + (op.index(max(op)) + 0.5)*os_
        if opoc > max(highs[-40:]) or opoc < min(lows[-40:]): naked = opoc

    fvgs = []
    for i in range(max(2, n-40), n-2):
        if lows[i+1] > highs[i-1]: fvgs.append({"type":"UP","b":highs[i-1],"t":lows[i+1]})
        if highs[i+1] < lows[i-1]: fvgs.append({"type":"DOWN","b":lows[i+1],"t":highs[i-1]})
    bpr = None
    for i in range(len(fvgs)):
        for j in range(i+1, len(fvgs)):
            if fvgs[i]["type"] != fvgs[j]["type"]:
                bt = min(fvgs[i]["t"], fvgs[j]["t"]); bb = max(fvgs[i]["b"], fvgs[j]["b"])
                if bt > bb: bpr = {"top": bt, "bottom": bb, "mid": (bt+bb)/2}
    return {"poc": poc, "vah": vah, "val": val,
            "voids": voids[-3:], "imbalances": imb[-3:],
            "naked": naked, "bpr": bpr}

# ─────────────────────────────────────────────────────────────
# 5. VWAP
# ─────────────────────────────────────────────────────────────
def compute_vwap(highs, lows, closes, volumes):
    n = len(closes); lb = min(50, n)
    synth = sum(volumes[-lb:]) <= 0
    pv = v = 0.0; tps = []
    for i in range(n-lb, n):
        tp = (highs[i]+lows[i]+closes[i])/3
        tps.append(tp)
        vv = 1 if synth else volumes[i]
        pv += tp*vv; v += vv
    vwap = pv/(v or 1)
    sigma = math.sqrt(avg([(tp-vwap)**2 for tp in tps])) or 1e-9

    start = max(0, n-100)
    max_h = max(highs[start:]); min_l = min(lows[start:])
    ih = len(highs) - 1 - highs[::-1].index(max_h)
    il = len(lows) - 1 - lows[::-1].index(min_l)
    anchor_idx = max(ih, il)
    apv = av = 0.0
    for i in range(anchor_idx, n):
        tp = (highs[i]+lows[i]+closes[i])/3
        vv = 1 if synth else volumes[i]
        apv += tp*vv; av += vv
    anchored = apv/(av or 1)
    return {"vwap": vwap, "u1": vwap+sigma, "l1": vwap-sigma,
            "u2": vwap+2*sigma, "l2": vwap-2*sigma, "sigma": sigma,
            "anchored": anchored,
            "anchor_type": "SWING_HIGH" if ih > il else "SWING_LOW"}

# ─────────────────────────────────────────────────────────────
# 6. SMC
# ─────────────────────────────────────────────────────────────
def compute_smc(opens, highs, lows, closes, atr):
    n = len(closes); cp = closes[-1]
    shs, sls = [], []
    for i in range(3, n-3):
        if all(highs[i] > highs[i-j] for j in (1,2,3)) and all(highs[i] > highs[i+j] for j in (1,2,3)):
            shs.append((i, highs[i]))
        if all(lows[i] < lows[i-j] for j in (1,2,3)) and all(lows[i] < lows[i+j] for j in (1,2,3)):
            sls.append((i, lows[i]))
    ph = shs[-1][1] if shs else max(highs[-20:])
    pl = sls[-1][1] if sls else min(lows[-20:])

    sweep = "NONE"
    if highs[-1] > ph and closes[-1] < ph: sweep = "BEARISH_SWEEP"
    if lows[-1] < pl and closes[-1] > pl:  sweep = "BULLISH_SWEEP"

    h20 = max(highs[-22:-2]) if n > 22 else max(highs)
    l20 = min(lows[-22:-2]) if n > 22 else min(lows)
    turtle = "NONE"
    if highs[-1] > h20 and closes[-1] < h20: turtle = "BEAR_TURTLE_SOUP"
    if lows[-1] < l20 and closes[-1] > l20:  turtle = "BULL_TURTLE_SOUP"

    disp = "NONE"; fvg = None
    for i in range(max(1, n-25), n-1):
        body = abs(closes[i] - opens[i])
        if atr and body > atr*1.4:
            disp = "BULL_DISPLACEMENT" if closes[i] > opens[i] else "BEAR_DISPLACEMENT"
        if i >= 1 and lows[i+1] > highs[i-1]:
            fvg = {"type": "BULL_FVG", "bottom": highs[i-1], "top": lows[i+1],
                   "ce": (highs[i-1]+lows[i+1])/2}
        if i >= 1 and highs[i+1] < lows[i-1]:
            fvg = {"type": "BEAR_FVG", "bottom": lows[i+1], "top": highs[i-1],
                   "ce": (lows[i+1]+highs[i-1])/2}

    ob = None
    for i in range(max(1, n-40), n-2):
        body = abs(closes[i] - opens[i])
        if atr and body > atr*1.2:
            ib = closes[i] < opens[i] and closes[i+1] > opens[i]
            is_ = closes[i] > opens[i] and closes[i+1] < opens[i]
            if ib or is_:
                top = max(opens[i], closes[i]); bot = min(opens[i], closes[i])
                ob = {"type": "BULL_OB" if ib else "BEAR_OB",
                      "top": top, "bottom": bot, "mt": (top+bot)/2}

    ind = None
    if len(sls) >= 2 and disp == "BULL_DISPLACEMENT": ind = sls[-2][1]
    elif len(shs) >= 2 and disp == "BEAR_DISPLACEMENT": ind = shs[-2][1]

    rh, rl = max(highs[-30:]), min(lows[-30:])
    dr = (rh - rl) or 1e-9
    eq50 = rl + dr*0.5
    return {
        "prev_h": ph, "prev_l": pl,
        "sweep": sweep, "turtle": turtle,
        "sfp": "BEARISH_SFP" if sweep == "BEARISH_SWEEP" else ("BULLISH_SFP" if sweep == "BULLISH_SWEEP" else "NONE"),
        "displacement": disp, "fvg": fvg, "ob": ob, "inducement": ind,
        "ote_buy": (rl+dr*0.62, rl+dr*0.79),
        "ote_sell": (rl+dr*0.21, rl+dr*0.38),
        "pd_zone": "PREMIUM" if cp > eq50 else "DISCOUNT",
        "eq50": eq50, "rng_h": rh, "rng_l": rl,
        "qm": "NONE", "amd": "MANIPULATION" if sweep != "NONE" else "ACCUMULATION",
        "breaker": None,
    }

# ─────────────────────────────────────────────────────────────
# MACRO (fallback from ATR percentile — no VIX fetch)
# ─────────────────────────────────────────────────────────────
def compute_macro(vix_val, atr_pct_rank):
    if vix_val and vix_val > 0:
        if vix_val < 14: r = "LOW_VOL_COMPLACENCY"
        elif vix_val < 20: r = "NORMAL"
        elif vix_val < 28: r = "ELEVATED_RISK"
        else: r = "PANIC_HIGH_VOL"
        return {"vix": vix_val, "regime": r, "source": "LIVE_VIX"}
    if atr_pct_rank <= 20: r = "LOW_VOL_COMPLACENCY"
    elif atr_pct_rank <= 55: r = "NORMAL"
    elif atr_pct_rank <= 80: r = "ELEVATED_RISK"
    else: r = "PANIC_HIGH_VOL"
    return {"vix": None, "regime": r, "source": "ATR_PROXY"}

# ─────────────────────────────────────────────────────────────
# INDICATOR PACK
# ─────────────────────────────────────────────────────────────
def compute_indicators(ohlcv):
    o, h, l, c, v = ohlcv["o"], ohlcv["h"], ohlcv["l"], ohlcv["c"], ohlcv["v"]
    n = len(c)
    if n < 60: return None
    cp = c[-1]
    q = compute_quant(c, h, l)
    vr = compute_vol_regime(h, l, c)
    of = compute_order_flow(o, h, l, c, v)
    vp = compute_volume_profile(h, l, c, v)
    vw = compute_vwap(h, l, c, v)
    smc = compute_smc(o, h, l, c, vr["atr"])

    momentum = (c[-1] - c[-6]) / (c[-6] or 1e-9)
    bos = None
    sh15 = max(h[-18:-4]); sl15 = min(l[-18:-4])
    if cp > sh15*1.0005: bos = "BOS_HIGH"
    if cp < sl15*0.9995: bos = "BOS_LOW"

    choch = None
    pt = c[-11] - c[-21]; rt = c[-1] - c[-11]
    if pt > 0 and rt < 0: choch = "CHOCH_DOWN"
    if pt < 0 and rt > 0: choch = "CHOCH_UP"

    div = None
    if of["delta_div"] != "NONE": div = of["delta_div"]
    else:
        p_t = c[-1] - c[-8]
        rsi_prev = compute_quant(c[:-4], h[:-4], l[:-4])["rsi"] if n > 30 else q["rsi"]
        if p_t > 0 and q["rsi"] < rsi_prev - 3: div = "BEAR_DIV"
        if p_t < 0 and q["rsi"] > rsi_prev + 3: div = "BULL_DIV"

    hi30, lo30 = max(h[-30:]), min(l[-30:])
    rng30 = (hi30 - lo30) / (lo30 or 1e-9)
    if q["adx"] > 25:
        regime = "TRENDING_HIGH_VOL" if rng30 > 0.02 else "TRENDING_LOW_VOL"
    else:
        regime = "RANGING_HIGH_VOL" if vr["label"] in ("HIGH","EXTREME_HIGH") else "RANGING_LOW_VOL"

    h_utc = time.gmtime().tm_hour
    session = "ASIAN" if h_utc < 8 else ("LONDON" if h_utc < 16 else "NY")

    return {"cp": cp, "atr": vr["atr"], "atr_pct": vr["atr_pct"],
            "vol_regime": vr, "quant": q, "order_flow": of,
            "vp": vp, "vwap": vw, "smc": smc,
            "ph20": max(h[-20:]), "pl20": min(l[-20:]),
            "ph50": max(h[-50:]), "pl50": min(l[-50:]),
            "momentum": momentum, "bos": bos, "choch": choch,
            "divergence": div, "regime": regime, "session": session}

def generate_signal(ind):
    buy = sell = 0.0; reasons = []
    q = ind["quant"]; of = ind["order_flow"]; vw = ind["vwap"]; smc = ind["smc"]

    if q["rsi"] < 30: buy += 0.25; reasons.append("RSI oversold")
    if q["rsi"] > 70: sell += 0.25; reasons.append("RSI overbought")
    if q["macd_state"] == "BULL_ACCEL": buy += 0.2
    if q["macd_state"] == "BEAR_ACCEL": sell += 0.2
    if q["z"] < -1.8: buy += 0.2; reasons.append("Z<-1.8")
    if q["z"] > 1.8:  sell += 0.2; reasons.append("Z>+1.8")
    if q["adx"] > 25:
        if q["dmi_bias"] == "BULL": buy += 0.2
        else: sell += 0.2
    if of["cvd_slope"] > 0: buy += 0.2
    if of["cvd_slope"] < 0: sell += 0.2
    if of["delta_div"] == "BULLISH_CVD_DIV": buy += 0.3; reasons.append("Bullish CVD div")
    if of["delta_div"] == "BEARISH_CVD_DIV": sell += 0.3; reasons.append("Bearish CVD div")
    if ind["cp"] > vw["anchored"] and ind["cp"] > vw["vwap"]: buy += 0.15
    if ind["cp"] < vw["anchored"] and ind["cp"] < vw["vwap"]: sell += 0.15
    if ind["cp"] <= vw["l2"]: buy += 0.2; reasons.append("Below VWAP -2σ")
    if ind["cp"] >= vw["u2"]: sell += 0.2; reasons.append("Above VWAP +2σ")
    if smc["sweep"] == "BULLISH_SWEEP" or smc["turtle"] == "BULL_TURTLE_SOUP":
        buy += 0.35
        reasons.append(smc["turtle"] if smc["turtle"] != "NONE" else "Bull sweep")
    if smc["sweep"] == "BEARISH_SWEEP" or smc["turtle"] == "BEAR_TURTLE_SOUP":
        sell += 0.35
        reasons.append(smc["turtle"] if smc["turtle"] != "NONE" else "Bear sweep")
    if smc["displacement"] == "BULL_DISPLACEMENT": buy += 0.25; reasons.append("Bull disp")
    if smc["displacement"] == "BEAR_DISPLACEMENT": sell += 0.25; reasons.append("Bear disp")
    if ind["bos"] == "BOS_HIGH": buy += 0.2
    if ind["bos"] == "BOS_LOW": sell += 0.2
    if ind["choch"] == "CHOCH_UP": buy += 0.2
    if ind["choch"] == "CHOCH_DOWN": sell += 0.2
    if ind["divergence"] in ("BULL_DIV","BULLISH_CVD_DIV"): buy += 0.25
    if ind["divergence"] in ("BEAR_DIV","BEARISH_CVD_DIV"): sell += 0.25

    if buy + sell == 0:
        return {"signal": "HOLD", "confidence": 50.0, "reasons": reasons}
    conf = clamp(50 + abs(buy-sell)*38, 52, 94)
    return {"signal": "BUY" if buy > sell else "SELL", "confidence": conf, "reasons": reasons}

def build_mtp(ind, direction):
    if direction not in ("UP","DOWN"): return None
    cp = ind["cp"]; atr = ind["atr"] or (cp*0.002)
    cands = []

    def add(price, typ, weight, note):
        if not price or not math.isfinite(price): return
        d = (price-cp) if direction == "UP" else (cp-price)
        if d <= atr*0.45: return
        cands.append({"price": price, "type": typ, "dist": d,
                      "atr_mult": round(d/atr, 2), "weight": weight, "note": note})

    vp = ind["vp"]; q = ind["quant"]; vw = ind["vwap"]; smc = ind["smc"]
    if direction == "UP":
        add(vp["vah"], "VP_VAH", 3, "VAH")
        add(vp["poc"] if vp["poc"] > cp else None, "VP_POC", 2.5, "POC")
        add(vp["naked"], "NAKED_POC", 3.5, "Naked POC")
        if vp["bpr"]: add(vp["bpr"]["top"], "BPR_TOP", 2.5, "BPR top")
        add(q["fib"]["ext_up_1272"], "FIB_1272", 3, "Fib 1.272")
        add(q["fib"]["ext_up_1618"], "FIB_1618", 4, "Fib 1.618")
        add(vw["u2"], "VWAP+2σ", 2.8, "VWAP +2σ")
        add(q["bb_u"], "BB_UPPER", 2.2, "BB upper")
        add(ind["ph20"], "H20", 2.5, "20-bar high")
        add(ind["ph50"], "H50", 3.2, "50-bar high")
        if smc["fvg"] and smc["fvg"]["type"] == "BEAR_FVG": add(smc["fvg"]["ce"], "FVG_CE", 2.5, "Bear FVG CE")
        if smc["ob"] and smc["ob"]["type"] == "BEAR_OB": add(smc["ob"]["mt"], "OB_MT", 2.8, "Bear OB MT")
    else:
        add(vp["val"], "VP_VAL", 3, "VAL")
        add(vp["poc"] if vp["poc"] < cp else None, "VP_POC", 2.5, "POC")
        add(vp["naked"], "NAKED_POC", 3.5, "Naked POC")
        if vp["bpr"]: add(vp["bpr"]["bottom"], "BPR_BOT", 2.5, "BPR bot")
        add(q["fib"]["ext_dn_1272"], "FIB_1272", 3, "Fib 1.272 dn")
        add(q["fib"]["ext_dn_1618"], "FIB_1618", 4, "Fib 1.618 dn")
        add(vw["l2"], "VWAP-2σ", 2.8, "VWAP -2σ")
        add(q["bb_l"], "BB_LOWER", 2.2, "BB lower")
        add(ind["pl20"], "L20", 2.5, "20-bar low")
        add(ind["pl50"], "L50", 3.2, "50-bar low")
        if smc["fvg"] and smc["fvg"]["type"] == "BULL_FVG": add(smc["fvg"]["ce"], "FVG_CE", 2.5, "Bull FVG CE")
        if smc["ob"] and smc["ob"]["type"] == "BULL_OB": add(smc["ob"]["mt"], "OB_MT", 2.8, "Bull OB MT")

    for v in vp["voids"]: add(v, "LVN_VOID", 2.6, "Void")
    if smc["inducement"]: add(smc["inducement"], "INDUCEMENT", 2.2, "Inducement")

    if not cands: return None
    cands.sort(key=lambda c: c["weight"] + min(c["atr_mult"], 4)*0.6, reverse=True)
    by_dist = sorted(cands, key=lambda c: c["atr_mult"], reverse=True)
    return {"primary": cands[0],
            "tp1": next((c for c in by_dist if 0.8 <= c["atr_mult"] <= 1.8), cands[-1]),
            "tp3": next((c for c in by_dist if c["atr_mult"] >= 2.2), by_dist[0]),
            "all": cands[:5]}

def run_single_tf(ohlcv):
    if not ohlcv or len(ohlcv["c"]) < 60: return None
    ind = compute_indicators(ohlcv)
    if not ind: return None
    sig = generate_signal(ind)
    if sig["signal"] == "BUY":   d = "UP"
    elif sig["signal"] == "SELL": d = "DOWN"
    elif ind["smc"]["sweep"] == "BULLISH_SWEEP": d = "UP"
    elif ind["smc"]["sweep"] == "BEARISH_SWEEP": d = "DOWN"
    else: d = "NONE"
    ind["signal"] = sig
    ind["direction"] = d
    ind["mtp"] = build_mtp(ind, d)
    return ind

def aggregate_tfs(tf_results, symbol, macro):
    if not tf_results: return None
    weights = {"M1": 0.20, "M15": 0.35, "H1": 0.45}
    bw = sw = tw = 0.0; bc = sc = 0; states = []
    all_t = []; htf = None
    for tf, r in tf_results.items():
        if not r: continue
        w = weights.get(tf, 0.3); tw += w
        states.append(f"{tf}:{r['regime']}")
        s = r["signal"]["signal"]
        if s == "BUY":  bw += w*(r["signal"]["confidence"]/100); bc += 1
        if s == "SELL": sw += w*(r["signal"]["confidence"]/100); sc += 1
        if r["mtp"]:
            for c in r["mtp"]["all"]: all_t.append({**c, "tf": tf})
            if tf == "H1": htf = r["mtp"]
    if tw == 0: return None
    cons = "BUY" if bw > sw else ("SELL" if sw > bw else "HOLD")
    d = "UP" if cons == "BUY" else ("DOWN" if cons == "SELL" else "NONE")
    conf = clamp(50 + abs(bw-sw)/tw*55, 50, 95)

    all_t.sort(key=lambda c: c["weight"], reverse=True)
    cl = []
    for t in all_t:
        hit = next((c for c in cl if abs(c["price"]-t["price"])/t["price"] < 0.0018), None)
        if hit:
            hit["hits"] += 1; hit["weight"] += t["weight"]*0.7
            hit["tfs"].add(t["tf"]); hit["notes"].append(f"{t['tf']}:{t['type']}")
        else:
            cl.append({**t, "hits": 1, "tfs": {t["tf"]}, "notes": [f"{t['tf']}:{t['type']}"]})
    cl.sort(key=lambda c: c["hits"]*2 + c["weight"] + c["atr_mult"]*0.5, reverse=True)
    best = cl[0] if cl else (htf["primary"] if htf else None)
    return {"symbol": symbol, "consensus": cons, "direction": d,
            "confidence": conf, "buy_tfs": bc, "sell_tfs": sc,
            "states": " | ".join(states), "macro": macro,
            "best_target": best, "tf_details": tf_results}

# ─────────────────────────────────────────────────────────────
# cTRADER WIRE
# ─────────────────────────────────────────────────────────────
def send(sock, msg):
    env = ProtoMessage()
    env.payloadType = msg.payloadType
    env.payload = msg.SerializeToString()
    raw = env.SerializeToString()
    sock.sendall(struct.pack(">I", len(raw)) + raw)

def recv(sock, timeout=1.0):
    sock.settimeout(timeout)
    try:
        hdr = b""
        while len(hdr) < 4:
            c = sock.recv(4 - len(hdr))
            if not c: raise ConnectionResetError()
            hdr += c
        n = struct.unpack(">I", hdr)[0]
        body = b""
        while len(body) < n:
            c = sock.recv(n - len(body))
            if not c: raise ConnectionResetError()
            body += c
        env = ProtoMessage()
        env.ParseFromString(body)
        return env.payloadType, env.payload
    except socket.timeout:
        return None, None

def wait_for(sock, target, timeout=20.0):
    dl = time.time() + timeout
    while time.time() < dl:
        t, pl = recv(sock, 1.0)
        if t is None: continue
        if t == ProtoHeartbeatEvent().payloadType:
            send(sock, ProtoHeartbeatEvent()); continue
        if t == ProtoOAErrorRes().payloadType:
            e = ProtoOAErrorRes(); e.ParseFromString(pl)
            raise RuntimeError(f"cTrader {e.errorCode}: {e.description}")
        if t == target: return pl
    raise TimeoutError(f"wait_for {target}")

# ─────────────────────────────────────────────────────────────
# MISTRAL
# ─────────────────────────────────────────────────────────────
_M_CACHE: Dict[str, Any] = {}

def _http_post(url, headers, body, timeout):
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

MISTRAL_SYS = """You are Veritasium, an institutional trading risk officer.
Input: pre-computed indicator telemetry across 1m/15m/1h. Do NOT recompute.
Output: STRICT JSON only, no fences.

Schema:
{
  "approve": bool,
  "side": "BUY"|"SELL"|"HOLD",
  "confidence": 0.0-1.0,
  "sl_atr_mult": 0.8-2.5,
  "tp_atr_mult": 1.5-6.0,
  "close_position": bool,
  "close_reason": "short text if close_position else empty",
  "rationale": "<=2 sentences",
  "warnings": ["..."]
}

Entry rules:
- Never change side vs consensus.
- VETO if: delta divergence opposes side, EXTREME_HIGH/LOW vol with no
  sweep/turtle, ADX<20 with no displacement, VIX PANIC_HIGH_VOL, conf<0.65,
  buy/sell split with no majority.
- RR must be >= 1.2 (tp_atr_mult / sl_atr_mult).

Exit rules (MODE=exit):
- You receive an open position + fresh telemetry.
- close_position=true when any of these is true:
  * engine consensus flipped to opposite side with conf >= 0.60
  * liquidity sweep against position on M15/H1 (bear sweep for BUY, bull for SELL)
  * CVD delta divergence opposes the position side
  * vol_regime flips to EXTREME_HIGH with no favorable SMC confirmation
  * PD zone flips against position (BUY in PREMIUM, SELL in DISCOUNT) AND
    displacement on opposite side confirmed
- Give close_reason in <=15 words.
"""

def mistral_call(packet, mode="entry"):
    if not MISTRAL_API_KEY:
        raise RuntimeError("MISTRAL_API_KEY missing")
    body = {
        "model": MISTRAL_MODEL,
        "messages": [
            {"role": "system", "content": MISTRAL_SYS + f"\nMODE={mode}"},
            {"role": "user", "content": json.dumps(packet, separators=(",", ":"))},
        ],
        "temperature": 0.1, "max_tokens": 350,
        "response_format": {"type": "json_object"},
    }
    headers = {"Content-Type": "application/json",
               "Authorization": f"Bearer {MISTRAL_API_KEY}"}
    t0 = time.time()
    r = _http_post("https://api.mistral.ai/v1/chat/completions",
                   headers, body, MISTRAL_TIMEOUT)
    content = r["choices"][0]["message"]["content"]
    ms = round((time.time() - t0)*1000, 1)
    try:
        d = json.loads(content)
    except json.JSONDecodeError:
        import re as _re
        m = _re.search(r"\{.*\}", content, _re.S)
        d = json.loads(m.group(0)) if m else {}
    return d, ms

def _compact_tfs(tf_details):
    out = []
    for tf, r in tf_details.items():
        if not r: continue
        q = r["quant"]; vr = r["vol_regime"]; of = r["order_flow"]
        vp = r["vp"]; vw = r["vwap"]; smc = r["smc"]
        out.append({"tf": tf, "signal": r["signal"]["signal"],
                    "conf": round(r["signal"]["confidence"], 1),
                    "reasons": r["signal"]["reasons"][:5],
                    "rsi": round(q["rsi"], 1), "macd": q["macd_state"],
                    "z": round(q["z"], 2), "adx": round(q["adx"], 1),
                    "dmi": q["dmi_bias"],
                    "atr_pct": round(vr["atr_pct"], 3),
                    "vol_rank": round(vr["rank"], 1), "vol_regime": vr["label"],
                    "cvd_slope": round(of["cvd_slope"], 1), "delta_div": of["delta_div"],
                    "wyckoff": of["wyckoff"],
                    "poc": round(vp["poc"], 5), "vah": round(vp["vah"], 5),
                    "val": round(vp["val"], 5),
                    "vwap": round(vw["vwap"], 5), "vwap_u2": round(vw["u2"], 5),
                    "vwap_l2": round(vw["l2"], 5),
                    "sweep": smc["sweep"], "turtle": smc["turtle"],
                    "disp": smc["displacement"],
                    "fvg_ce": round(smc["fvg"]["ce"], 5) if smc["fvg"] else None,
                    "ob_mt": round(smc["ob"]["mt"], 5) if smc["ob"] else None,
                    "pd": smc["pd_zone"]})
    return out

def _sanitize_entry(d, cons_side):
    side = str(d.get("side", "HOLD")).upper()
    if side not in ("BUY","SELL","HOLD"): side = "HOLD"
    if side != "HOLD" and side != cons_side:
        log.warning(f"⚠️ side {side} ≠ {cons_side}, overriding")
        side = cons_side
    sl = max(0.8, min(2.5, float(d.get("sl_atr_mult", 1.5))))
    tp = max(1.5, min(6.0, float(d.get("tp_atr_mult", 3.0))))
    if tp < sl*1.2: tp = round(sl*1.2, 2)
    return {"approve": bool(d.get("approve", False)), "side": side,
            "confidence": max(0.0, min(1.0, float(d.get("confidence", 0.0)))),
            "sl_atr_mult": sl, "tp_atr_mult": tp,
            "close_position": bool(d.get("close_position", False)),
            "close_reason": str(d.get("close_reason", ""))[:200],
            "rationale": str(d.get("rationale", ""))[:400],
            "warnings": [str(w)[:200] for w in (d.get("warnings") or [])][:5]}

def mistral_decide_entry(symbol, agg, account, market):
    cons = agg["consensus"]
    if cons == "HOLD":
        return {"approve": False, "side": "HOLD", "confidence": 0.0,
                "sl_atr_mult": 1.5, "tp_atr_mult": 3.0,
                "close_position": False, "close_reason": "",
                "rationale": "Consensus HOLD", "warnings": ["CONSENSUS_HOLD"],
                "source": "prefilter"}
    bt = agg.get("best_target")
    packet = {
        "mode": "entry", "symbol": symbol,
        "consensus": {"side": cons, "confidence": round(agg["confidence"], 1),
                      "buy_tfs": agg["buy_tfs"], "sell_tfs": agg["sell_tfs"]},
        "account": account, "market": market, "macro": agg["macro"],
        "best_target": ({"price": round(bt["price"], 5), "type": bt["type"],
                         "atr_mult": bt["atr_mult"], "note": bt["note"]}
                        if bt else None),
        "timeframes": _compact_tfs(agg["tf_details"]),
    }
    h = hashlib.sha256(json.dumps(packet, sort_keys=True).encode()).hexdigest()[:16]
    if h in _M_CACHE and time.time() - _M_CACHE[h][0] < MISTRAL_DEDUPE_S:
        cached = dict(_M_CACHE[h][1]); cached["source"] = "mistral_cache"
        log.info(f"♻️ Mistral cache hit ({h})")
        return cached
    try:
        d, ms = mistral_call(packet, "entry")
        d = _sanitize_entry(d, cons)
        d["source"] = "mistral"; d["latency_ms"] = ms
        _M_CACHE[h] = (time.time(), dict(d))
        _log(DECISION_LOG, {"ts": time.time(), "hash": h, "packet": packet, "decision": d})
        log.info(f"🧠 Mistral entry: approve={d['approve']} side={d['side']} "
                 f"conf={d['confidence']:.2f} SL={d['sl_atr_mult']}× "
                 f"TP={d['tp_atr_mult']}× ({ms}ms)")
        return d
    except Exception as e:
        log.error(f"❌ Mistral entry error: {e}")
        if MISTRAL_REQUIRED: return None
        return {"approve": True, "side": cons,
                "confidence": agg["confidence"]/100,
                "sl_atr_mult": 1.5, "tp_atr_mult": 3.0,
                "close_position": False, "close_reason": "",
                "rationale": "Fallback (Mistral unavailable)",
                "warnings": ["MISTRAL_FALLBACK"], "source": "fallback"}

def mistral_decide_exit(symbol, agg, position, account, market):
    packet = {"mode": "exit", "symbol": symbol, "position": position,
              "consensus": {"side": agg["consensus"] if agg else "HOLD",
                            "confidence": round(agg["confidence"], 1) if agg else 0,
                            "buy_tfs": agg["buy_tfs"] if agg else 0,
                            "sell_tfs": agg["sell_tfs"] if agg else 0},
              "account": account, "market": market,
              "timeframes": _compact_tfs(agg["tf_details"]) if agg else []}
    try:
        d, ms = mistral_call(packet, "exit")
        log.info(f"🧠 Mistral exit: close={d.get('close_position')} "
                 f"reason={(d.get('close_reason') or '')[:80]} ({ms}ms)")
        _log(DECISION_LOG, {"ts": time.time(), "mode": "exit",
                            "packet": packet, "decision": d})
        return d
    except Exception as e:
        log.warning(f"❌ Mistral exit error: {e}")
        return {"close_position": False, "close_reason": ""}

def _log(path, rec):
    try:
        with open(path, "a") as f: f.write(json.dumps(rec) + "\n")
    except Exception: pass

# ─────────────────────────────────────────────────────────────
# POSITION
# ─────────────────────────────────────────────────────────────
@dataclass
class Position:
    pid: int
    symbol_id: int
    side: str
    volume: int
    entry: float
    sl: Optional[float]
    tp: Optional[float]
    atr_at_entry: float
    open_time: float
    bars_held: int = 0
    be_moved: bool = False
    last_exit_check: float = 0.0

# ─────────────────────────────────────────────────────────────
# TRADER
# ─────────────────────────────────────────────────────────────
class Trader:
    def __init__(self):
        if not all([CLIENT_ID, CLIENT_SECRET, ACCESS_TOKEN, ACCOUNT_ID]):
            log.error("Missing cTrader credentials."); sys.exit(1)
        self.sock: Optional[socket.socket] = None
        self.symbol_id: Optional[int] = None
        self.symbol_meta: Dict[str, Any] = {}
        self.positions: Dict[int, Position] = {}
        self.pending: Optional[Dict] = None
        self.bid: Optional[float] = None
        self.ask: Optional[float] = None
        self.last_hb = 0.0
        self.last_eval_minute = -1
        self.balance = 0.0
        self.daily_start_balance = 0.0
        self.daily_start_date = ""
        self.kill_switch = False
        self._shutdown = False
        signal.signal(signal.SIGINT, self._on_sig)
        signal.signal(signal.SIGTERM, self._on_sig)

    def _on_sig(self, *_):
        log.info("👋 Signal received — shutting down.")
        self._shutdown = True

    # ─── CONNECT ───
    def connect(self):
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(
            socket.create_connection((HOST, PORT), timeout=30),
            server_hostname=HOST)
        self.sock.settimeout(5.0)

        req = ProtoOAApplicationAuthReq()
        req.clientId = CLIENT_ID; req.clientSecret = CLIENT_SECRET
        send(self.sock, req)
        wait_for(self.sock, ProtoOAApplicationAuthRes().payloadType)

        req = ProtoOAAccountAuthReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.accessToken = ACCESS_TOKEN
        send(self.sock, req)
        wait_for(self.sock, ProtoOAAccountAuthRes().payloadType)
        log.info("✅ Authenticated")

        req = ProtoOATraderReq(); req.ctidTraderAccountId = ACCOUNT_ID
        send(self.sock, req)
        res = ProtoOATraderRes()
        res.ParseFromString(wait_for(self.sock, ProtoOATraderRes().payloadType))
        tr = res.trader
        is_live = getattr(tr, "isLive", False)
        self.balance = tr.balance / 100.0
        self.daily_start_balance = self.balance
        self.daily_start_date = time.strftime("%Y-%m-%d")
        log.info(f"💰 balance=${self.balance:.2f} isLive={is_live}")

        if is_live and not ALLOW_LIVE:
            log.error("🚨 LIVE ACCOUNT — aborting."); self.sock.close(); sys.exit(1)
        if is_live:
            log.warning("⚠️ ALLOW_LIVE=1 — trading LIVE.")

        self._resolve_symbol()
        if not self.symbol_id:
            log.error(f"❌ Symbol {SYMBOL} not found."); sys.exit(1)

        req = ProtoOASubscribeSpotsReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.symbolId.append(self.symbol_id)
        send(self.sock, req)

        self._reconcile()

    def _resolve_symbol(self):
        req = ProtoOASymbolsListReq(); req.ctidTraderAccountId = ACCOUNT_ID
        send(self.sock, req)
        res = ProtoOASymbolsListRes()
        res.ParseFromString(wait_for(self.sock, ProtoOASymbolsListRes().payloadType))
        variants = {SYMBOL, SYMBOL.replace("USD", "/USD"), SYMBOL.upper()}
        for s in res.symbol:
            if s.enabled and s.symbolName.upper() in variants:
                self.symbol_id = s.symbolId
                self._get_symbol_meta(s.symbolId)
                log.info(f"📈 {s.symbolName} id={s.symbolId} "
                         f"digits={self.symbol_meta['digits']} "
                         f"minVol={self.symbol_meta['min_vol']} "
                         f"stepVol={self.symbol_meta['step_vol']} "
                         f"lotSize_oz={self.symbol_meta['lot_size_oz']}")
                return

    def _get_symbol_meta(self, sid):
        req = ProtoOASymbolByIdReq(); req.ctidTraderAccountId = ACCOUNT_ID
        req.symbolId.append(sid)
        send(self.sock, req)
        res = ProtoOASymbolByIdRes()
        res.ParseFromString(wait_for(self.sock, ProtoOASymbolByIdRes().payloadType))
        full = next(s for s in res.symbol if s.symbolId == sid)
        raw_lot = getattr(full, "lotSize", 0) or 0
        lot_oz = raw_lot / 100.0 if raw_lot > 0 else DEFAULT_LOT_SIZE.get(SYMBOL, 100.0)
        if lot_oz <= 0 or lot_oz > 10_000_000:
            lot_oz = DEFAULT_LOT_SIZE.get(SYMBOL, 100.0)
        self.symbol_meta = {
            "symbol_id": sid,
            "digits": getattr(full, "digits", 2) or 2,
            "min_vol": getattr(full, "minVolume", 100) or 100,
            "step_vol": getattr(full, "stepVolume", 100) or 100,
            "max_vol": getattr(full, "maxVolume", 10_000_000) or 10_000_000,
            "lot_size_oz": lot_oz,
            "raw_lot_size": raw_lot,
        }

    def _reconcile(self):
        req = ProtoOAReconcileReq(); req.ctidTraderAccountId = ACCOUNT_ID
        send(self.sock, req)
        res = ProtoOAReconcileRes()
        res.ParseFromString(wait_for(self.sock, ProtoOAReconcileRes().payloadType))
        self.positions.clear()
        for p in res.position:
            if (p.positionStatus == ProtoOAPositionStatus.POSITION_STATUS_OPEN
                    and p.tradeData.symbolId == self.symbol_id):
                self.positions[p.positionId] = Position(
                    pid=p.positionId, symbol_id=p.tradeData.symbolId,
                    side="BUY" if p.tradeData.tradeSide == ProtoOATradeSide.BUY else "SELL",
                    volume=p.tradeData.volume, entry=p.price,
                    sl=p.stopLoss if p.HasField("stopLoss") else None,
                    tp=p.takeProfit if p.HasField("takeProfit") else None,
                    atr_at_entry=0.0, open_time=time.time())
        log.info(f"🔍 Reconciled: {len(self.positions)} open positions")

    def fetch_bars(self, tf_enum, count):
        req = ProtoOAGetTrendbarsReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.symbolId = self.symbol_id
        req.period = tf_enum
        req.count = count
        now_ms = int(time.time()*1000)
        tf_min = {ProtoOATrendbarPeriod.M1: 1, ProtoOATrendbarPeriod.M5: 5,
                  ProtoOATrendbarPeriod.M15: 15, ProtoOATrendbarPeriod.M30: 30,
                  ProtoOATrendbarPeriod.H1: 60, ProtoOATrendbarPeriod.H4: 240,
                  ProtoOATrendbarPeriod.D1: 1440}[tf_enum]
        req.fromTimestamp = now_ms - count*tf_min*60_000
        req.toTimestamp = now_ms
        send(self.sock, req)
        res = ProtoOAGetTrendbarsRes()
        res.ParseFromString(wait_for(self.sock, ProtoOAGetTrendbarsRes().payloadType))
        o, h, l, c, v = [], [], [], [], []
        for b in res.trendbar:
            o.append((b.low + b.deltaOpen) / 100000.0)
            h.append((b.low + b.deltaHigh) / 100000.0)
            l.append(b.low / 100000.0)
            c.append((b.low + b.deltaClose) / 100000.0)
            v.append(float(b.volume))
        return {"o": o, "h": h, "l": l, "c": c, "v": v}

    def get_multi_tf(self):
        out = {}
        for name, enum in (("M1", ProtoOATrendbarPeriod.M1),
                           ("M15", ProtoOATrendbarPeriod.M15),
                           ("H1", ProtoOATrendbarPeriod.H1)):
            try:
                out[name] = self.fetch_bars(enum, BAR_COUNT)
                time.sleep(0.15)
            except Exception as e:
                log.warning(f"bars {name}: {e}"); out[name] = None
        return out

    def calc_volume(self, sl_dist, risk_usd):
        meta = self.symbol_meta
        lot_oz = meta["lot_size_oz"]
        raw = risk_usd * 10000.0 / (lot_oz * sl_dist) if sl_dist > 0 else 0
        step = meta["step_vol"]
        vol = int(raw // step) * step
        vol = max(meta["min_vol"], min(meta["max_vol"], vol))
        expected_risk = (vol/10000.0) * lot_oz * sl_dist
        log.info(f"📐 vol={vol} (~{vol/10000:.2f} lot) "
                 f"SL={sl_dist:.5f} risk≈${expected_risk:.2f}")
        return vol

    def market_order(self, side, vol, sl, tp, label):
        req = ProtoOANewOrderReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.symbolId = self.symbol_id
        req.orderType = ProtoOAOrderType.MARKET
        req.volume = vol
        req.tradeSide = ProtoOATradeSide.BUY if side == "BUY" else ProtoOATradeSide.SELL
        req.stopLoss = float(sl); req.takeProfit = float(tp)
        req.label = label
        send(self.sock, req)
        self.pending = {"label": label, "side": side, "vol": vol,
                        "sl": sl, "tp": tp, "ts": time.time()}

    def close_position(self, pid, vol, reason, detail=""):
        if pid not in self.positions: return
        pos = self.positions[pid]
        log.info(f"🔴 CLOSE {pid} reason={reason} detail={detail[:200]}")
        _log(TRADES_LOG, {"ts": time.time(), "event": "CLOSE_REQ",
                          "pid": pid, "side": pos.side, "vol": vol,
                          "reason": reason, "detail": detail})
        if DRY_RUN:
            log.info(f"🧪 [DRY RUN] close {pid}")
            del self.positions[pid]; return
        req = ProtoOAClosePositionReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.positionId = pid; req.volume = vol
        send(self.sock, req)

    def amend_sltp(self, pid, sl, tp):
        req = ProtoOAAmendPositionSLTPReq()
        req.ctidTraderAccountId = ACCOUNT_ID
        req.positionId = pid
        if sl is not None: req.stopLoss = float(sl)
        if tp is not None: req.takeProfit = float(tp)
        send(self.sock, req)

    def _on_spot(self, ev):
        if ev.symbolId != self.symbol_id: return
        if ev.HasField("bid"): self.bid = ev.bid / 100000.0
        if ev.HasField("ask"): self.ask = ev.ask / 100000.0

    def _on_execution(self, ev):
        if ev.errorCode:
            log.error(f"❌ reject code={ev.errorCode}")
            self.pending = None
            _log(TRADES_LOG, {"ts": time.time(), "event": "REJECT",
                              "code": ev.errorCode})
            return
        if ev.HasField("position"):
            pos = ev.position; pid = pos.positionId
            st = pos.positionStatus
            side = "BUY" if pos.tradeData.tradeSide == ProtoOATradeSide.BUY else "SELL"
            vol = pos.tradeData.volume
            if st == ProtoOAPositionStatus.POSITION_STATUS_OPEN:
                if pid not in self.positions:
                    atr = self._safe_atr()
                    self.positions[pid] = Position(
                        pid=pid, symbol_id=pos.tradeData.symbolId,
                        side=side, volume=vol, entry=pos.price,
                        sl=pos.stopLoss if pos.HasField("stopLoss") else None,
                        tp=pos.takeProfit if pos.HasField("takeProfit") else None,
                        atr_at_entry=atr, open_time=time.time())
                    log.info(f"✅ FILLED {pid} {side} {vol} @ {pos.price:.5f}")
                    _log(TRADES_LOG, {"ts": time.time(), "event": "FILLED",
                                      "pid": pid, "side": side, "vol": vol,
                                      "entry": pos.price,
                                      "sl": self.positions[pid].sl,
                                      "tp": self.positions[pid].tp})
                    self.pending = None
            elif st == ProtoOAPositionStatus.POSITION_STATUS_CLOSED:
                if pid in self.positions:
                    p = self.positions[pid]
                    log.info(f"🔴 CLOSED {pid} (broker-side)")
                    _log(TRADES_LOG, {"ts": time.time(), "event": "CLOSED",
                                      "pid": pid, "entry": p.entry, "side": p.side})
                    del self.positions[pid]

    def _safe_atr(self):
        try:
            h1 = self.fetch_bars(ProtoOATrendbarPeriod.H1, 30)
            if h1 and len(h1["c"]) > 14:
                trs = [max(h1["h"][i]-h1["l"][i],
                           abs(h1["h"][i]-h1["c"][i-1]),
                           abs(h1["l"][i]-h1["c"][i-1]))
                       for i in range(1, len(h1["c"]))]
                return avg(trs[-14:])
        except Exception: pass
        return 0.0

    def _daily_check(self):
        today = time.strftime("%Y-%m-%d")
        if today != self.daily_start_date:
            self.daily_start_date = today
            self.daily_start_balance = self.balance
        pnl = (self.balance - self.daily_start_balance) / max(self.daily_start_balance, 1) * 100
        if pnl < -MAX_DAILY_LOSS_PCT and not self.kill_switch:
            log.error(f"🛑 DAILY LOSS {pnl:.2f}% < -{MAX_DAILY_LOSS_PCT}% — KILL")
            self.kill_switch = True
        return pnl

    def _evaluate_and_trade(self):
        if self.kill_switch:
            log.warning("🛑 kill switch"); return
        daily_pnl = self._daily_check()
        if len(self.positions) >= MAX_POSITIONS:
            log.info(f"⏸️ max positions ({len(self.positions)})"); return

        raw = self.get_multi_tf()
        results = {}
        for tf, ohlcv in raw.items():
            if ohlcv and len(ohlcv["c"]) >= 60:
                r = run_single_tf(ohlcv)
                if r: results[tf] = r
        if not results: log.warning("⚠️ no TF data"); return

        h1_rank = results.get("H1",{}).get("vol_regime",{}).get("rank",50) if results.get("H1") else 50
        macro = compute_macro(None, h1_rank)
        agg = aggregate_tfs(results, SYMBOL, macro)
        if not agg: log.warning("⚠️ agg failed"); return
        h1_atr = results.get("H1",{}).get("atr",0)

        log.info(f"📊 {SYMBOL} | {agg['consensus']} {agg['confidence']:.0f}% "
                 f"(B:{agg['buy_tfs']}/S:{agg['sell_tfs']}) "
                 f"ATR={h1_atr:.5f} | {agg['states']}")

        if agg["consensus"] == "HOLD": log.info("⏸️ HOLD"); return
        if agg["confidence"] < MIN_CONFIDENCE:
            log.info(f"⏸️ conf {agg['confidence']:.0f}<{MIN_CONFIDENCE}"); return
        agree = agg["buy_tfs"] if agg["consensus"]=="BUY" else agg["sell_tfs"]
        if agree < MIN_TF_AGREEMENT:
            log.info(f"⏸️ agree {agree}<{MIN_TF_AGREEMENT}"); return
        if not self.bid or not self.ask: log.info("⏸️ no price"); return

        spread = self.ask - self.bid
        if spread > MAX_SPREAD_POINTS/10000.0:
            log.info(f"⏸️ spread {spread:.5f}"); return

        account = {"balance": round(self.balance, 2),
                   "open_positions": len(self.positions),
                   "daily_pnl_pct": round(daily_pnl, 2)}
        market = {"bid": round(self.bid, 5), "ask": round(self.ask, 5),
                  "spread": round(spread, 5), "atr_h1": round(h1_atr, 5)}
        dec = mistral_decide_entry(SYMBOL, agg, account, market)
        if dec is None: log.warning("🛑 Mistral unavailable"); return
        if not dec["approve"]:
            log.info(f"🛑 VETO: {dec['rationale'][:100]}"); return
        if dec["side"] != agg["consensus"]:
            log.warning("⚠️ side mismatch"); return
        if dec["confidence"] < MISTRAL_MIN_CONF:
            log.info(f"⏸️ Mistral conf {dec['confidence']:.2f}<{MISTRAL_MIN_CONF}"); return

        side = dec["side"]
        cp = self.ask if side == "BUY" else self.bid
        atr = h1_atr or (cp*0.002)
        if atr <= 0: log.warning("⏸️ ATR 0"); return

        sl_dist = dec["sl_atr_mult"] * atr
        tp_dist = dec["tp_atr_mult"] * atr
        bt = agg.get("best_target")
        if bt:
            d = (bt["price"]-cp) if side=="BUY" else (cp-bt["price"])
            if TP_ATR_MIN_MULT*atr <= d <= TP_ATR_MAX_MULT*atr:
                tp_dist = d
                log.info(f"🎯 TP→mTP {bt['type']} @{bt['price']:.5f}")

        if side == "BUY":
            sl, tp = cp - sl_dist, cp + tp_dist
        else:
            sl, tp = cp + sl_dist, cp - tp_dist

        if side=="BUY" and not (sl<cp<tp): log.warning("invalid SL/TP"); return
        if side=="SELL" and not (sl>cp>tp): log.warning("invalid SL/TP"); return

        risk_usd = self.balance * RISK_PCT / 100.0
        vol = self.calc_volume(sl_dist, risk_usd)
        if vol <= 0: log.warning("vol=0"); return

        rr = tp_dist/sl_dist if sl_dist else 0
        log.info(f"🎯 {side} conf={dec['confidence']:.2f} vol={vol} "
                 f"SL={sl:.5f} TP={tp:.5f} RR={rr:.2f} "
                 f"| {dec['rationale'][:100]}")
        if DRY_RUN:
            log.info(f"🧪 [DRY] would place {side} {vol} @ {cp:.5f}"); return

        label = f"{ORDER_LABEL_PREFIX}{side[0]}_{int(time.time())}"
        self.market_order(side, vol, sl, tp, label)

    def _manage_positions(self):
        if not self.positions or not self.bid or not self.ask: return
        for pid, pos in list(self.positions.items()):
            cur = self.bid if pos.side == "BUY" else self.ask
            atr = pos.atr_at_entry or self._safe_atr()
            if atr <= 0: continue
            pos.atr_at_entry = atr
            pd = (cur - pos.entry) if pos.side == "BUY" else (pos.entry - cur)
            pa = pd / atr

            if not pos.be_moved and pa >= BE_ATR_TRIGGER:
                nsl = pos.entry + (0.1*atr if pos.side=="BUY" else -0.1*atr)
                if ((pos.side=="BUY" and (pos.sl is None or nsl>pos.sl)) or
                    (pos.side=="SELL" and (pos.sl is None or nsl<pos.sl))):
                    log.info(f"🔒 BE {pid}: SL {pos.sl}→{nsl:.5f}")
                    if not DRY_RUN: self.amend_sltp(pid, nsl, pos.tp)
                    pos.sl = nsl; pos.be_moved = True

            if pos.be_moved and pa >= TRAIL_ATR_TRIGGER:
                trail = cur - TRAIL_ATR_DIST*atr if pos.side=="BUY" else cur + TRAIL_ATR_DIST*atr
                if ((pos.side=="BUY" and trail > (pos.sl or 0)+0.1*atr) or
                    (pos.side=="SELL" and trail < (pos.sl or 1e18)-0.1*atr)):
                    log.info(f"📈 TRAIL {pid}: SL {pos.sl}→{trail:.5f}")
                    if not DRY_RUN: self.amend_sltp(pid, trail, pos.tp)
                    pos.sl = trail

            if pos.bars_held >= TIME_STOP_BARS and pa < 0.5:
                self.close_position(pid, pos.volume, "TIME_STOP",
                                    f"{pos.bars_held} bars, progress {pa:.2f}×ATR")

    def _check_exits(self, agg):
        """Rule-based exits + Mistral exit review, once per M1 bar."""
        if not self.positions: return
        for pid, pos in list(self.positions.items()):
            # 1. Engine flip
            if agg and agg["consensus"] != "HOLD":
                opp = (pos.side=="BUY" and agg["consensus"]=="SELL") or \
                      (pos.side=="SELL" and agg["consensus"]=="BUY")
                if opp and agg["confidence"] >= CLOSE_ON_REVERSE_CONF:
                    self.close_position(pid, pos.volume, "REVERSE_SIGNAL",
                                        f"flipped to {agg['consensus']} {agg['confidence']:.0f}%")
                    continue

            # 2. Liquidity sweep against position (M15 or H1)
            if agg:
                m15 = agg["tf_details"].get("M15")
                h1  = agg["tf_details"].get("H1")
                for tf_name, r in (("M15", m15), ("H1", h1)):
                    if not r: continue
                    sw = r["smc"]["sweep"]; ts = r["smc"]["turtle"]
                    if pos.side == "BUY" and (sw == "BEARISH_SWEEP" or ts == "BEAR_TURTLE_SOUP"):
                        self.close_position(pid, pos.volume, "LIQUIDITY_AGAINST",
                                            f"{tf_name} {sw or ts}")
                        break
                    if pos.side == "SELL" and (sw == "BULLISH_SWEEP" or ts == "BULL_TURTLE_SOUP"):
                        self.close_position(pid, pos.volume, "LIQUIDITY_AGAINST",
                                            f"{tf_name} {sw or ts}")
                        break
                if pid not in self.positions: continue

            # 3. CVD divergence against position
            if agg:
                for tf_name in ("M15","H1"):
                    r = agg["tf_details"].get(tf_name)
                    if not r: continue
                    dd = r["order_flow"]["delta_div"]
                    if pos.side == "BUY" and dd == "BEARISH_CVD_DIV":
                        self.close_position(pid, pos.volume, "CVD_AGAINST",
                                            f"{tf_name} bearish CVD div")
                        break
                    if pos.side == "SELL" and dd == "BULLISH_CVD_DIV":
                        self.close_position(pid, pos.volume, "CVD_AGAINST",
                                            f"{tf_name} bullish CVD div")
                        break
                if pid not in self.positions: continue

            # 4. EXTREME_HIGH vol with no favorable confirmation
            if agg:
                h1 = agg["tf_details"].get("H1")
                if h1 and h1["vol_regime"]["label"] == "EXTREME_HIGH":
                    favorable = (pos.side=="BUY" and (h1["smc"]["sweep"]=="BULLISH_SWEEP"
                                                       or h1["smc"]["displacement"]=="BULL_DISPLACEMENT")) or \
                                (pos.side=="SELL" and (h1["smc"]["sweep"]=="BEARISH_SWEEP"
                                                        or h1["smc"]["displacement"]=="BEAR_DISPLACEMENT"))
                    if not favorable:
                        self.close_position(pid, pos.volume, "EXTREME_VOL",
                                            "H1 EXTREME_HIGH no favorable SMC")
                        continue

            # 5. Mistral exit review — throttled (max 1 per 2 minutes per position)
            now = time.time()
            if now - pos.last_exit_check > 120 and not DRY_RUN:
                pos.last_exit_check = now
                account = {"balance": round(self.balance, 2),
                           "open_positions": len(self.positions),
                           "daily_pnl_pct": round(self._daily_check(), 2)}
                market = {"bid": round(self.bid or 0, 5),
                          "ask": round(self.ask or 0, 5),
                          "atr_h1": round(pos.atr_at_entry, 5)}
                pos_dict = {"pid": pid, "side": pos.side, "volume": pos.volume,
                            "entry": pos.entry, "sl": pos.sl, "tp": pos.tp,
                            "bars_held": pos.bars_held, "be_moved": pos.be_moved}
                d = mistral_decide_exit(SYMBOL, agg, pos_dict, account, market)
                if d.get("close_position"):
                    self.close_position(pid, pos.volume, "MISTRAL_CLOSE",
                                        d.get("close_reason", "")[:200])

    def run(self):
        log.info(f"🚀 Veritasium auto-trader | SYMBOL={SYMBOL} "
                 f"| DRY_RUN={DRY_RUN} | risk={RISK_PCT}% | "
                 f"MISTRAL={'on' if MISTRAL_API_KEY else 'off'}")
        log.warning("⚠️ Credentials are hardcoded from a public chat. "
                    "ROTATE them at openapi.ctrader.com + platform.mistral.ai "
                    "after first successful test.")

        while not self._shutdown:
            try:
                self.connect()
                log.info("🎯 Bot live")
                while not self._shutdown:
                    t0 = time.time()
                    while time.time() - t0 < 1.0:
                        t, pl = recv(self.sock, 0.2)
                        if t is None: continue
                        if t == ProtoHeartbeatEvent().payloadType:
                            send(self.sock, ProtoHeartbeatEvent())
                        elif t == ProtoOASpotEvent().payloadType:
                            ev = ProtoOASpotEvent(); ev.ParseFromString(pl)
                            self._on_spot(ev)
                        elif t == ProtoOAExecutionEvent().payloadType:
                            ev = ProtoOAExecutionEvent(); ev.ParseFromString(pl)
                            self._on_execution(ev)
                        elif t == ProtoOAErrorRes().payloadType:
                            e = ProtoOAErrorRes(); e.ParseFromString(pl)
                            log.error(f"cTrader {e.errorCode}: {e.description}")

                    now = time.time()
                    if now - self.last_hb > 4:
                        send(self.sock, ProtoHeartbeatEvent()); self.last_hb = now

                    self._manage_positions()

                    bucket = int(now // 60)
                    if bucket != self.last_eval_minute and self.bid:
                        self.last_eval_minute = bucket
                        for p in self.positions.values(): p.bars_held += 1

                        # Fetch full data once per M1
                        try:
                            raw = self.get_multi_tf()
                            results = {}
                            for tf, ohlcv in raw.items():
                                if ohlcv and len(ohlcv["c"]) >= 60:
                                    r = run_single_tf(ohlcv)
                                    if r: results[tf] = r
                            if results:
                                h1_rank = results.get("H1",{}).get("vol_regime",{}).get("rank",50) if results.get("H1") else 50
                                macro = compute_macro(None, h1_rank)
                                agg = aggregate_tfs(results, SYMBOL, macro)
                                if agg:
                                    self._check_exits(agg)
                            # Then evaluate for new entry (uses same raw)
                            if not self.kill_switch and len(self.positions) < MAX_POSITIONS:
                                # Reuse the results we just computed
                                pass
                        except Exception as e:
                            log.error(f"eval loop err: {e}")

                        # Entry check (separate — re-fetches to be safe on timing)
                        try:
                            self._evaluate_and_trade()
                        except Exception as e:
                            log.error(f"entry err: {e}")

            except (ConnectionResetError, OSError) as e:
                log.warning(f"🔌 Connection lost: {e} — reconnecting in 5s")
                time.sleep(5)
            except Exception as e:
                log.exception(f"❌ unexpected: {e}")
                time.sleep(5)

        log.info("👋 Shutdown complete")
        try: self.sock and self.sock.close()
        except Exception: pass

if __name__ == "__main__":
    try:
        Trader().run()
    except KeyboardInterrupt:
        log.info("stopped")
