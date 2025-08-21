# eth_realtime_triggers.py
# pip install websockets requests pandas numpy
import asyncio, json, time, requests, pandas as pd, numpy as np, websockets
from dataclasses import dataclass, field
from typing import Optional, Deque, Dict, Any, Tuple
from collections import deque
from math import isnan

from config import ConfigManager, Settings

# ─────────────────────────────────────────────────────────
# State
# ─────────────────────────────────────────────────────────
@dataclass
class TriggerState:
    last_price: Optional[float] = None
    last_rsi: Optional[float] = None

    # alert cooldown timestamps (ใช้กันสแปมแจ้งเตือน)
    last_alert: dict = field(default_factory=lambda: {
        "mode": 0, "srflip": 0, "range": 0, "setup": 0,
        "rsi_hi": 0, "rsi_lo": 0
    })

    # primary TF rolling ohlcv
    p_close: Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    p_high:  Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    p_low:   Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    p_vol:   Deque[float] = field(default_factory=lambda: deque(maxlen=2000))

    # higher TF rolling ohlcv
    h_close: Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    h_high:  Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    h_low:   Deque[float] = field(default_factory=lambda: deque(maxlen=2000))
    h_vol:   Deque[float] = field(default_factory=lambda: deque(maxlen=2000))

    # SR Flip pending state
    pending_flip: Optional[float] = None
    pending_side: Optional[str]   = None   # 'long'|'short'
    pending_index: Optional[int]  = None   # bar index when flip detected
    bar_index: int = 0

# ─────────────────────────────────────────────────────────
# Utils
# ─────────────────────────────────────────────────────────
def tg_notify(text: str, settings: Settings):
    if not getattr(settings, "TG_TOKEN", None) or not getattr(settings, "TG_CHAT", None):
        print(text); return
    url = f"https://api.telegram.org/bot{settings.TG_TOKEN}/sendMessage"
    try:
        requests.post(url, json={"chat_id": settings.TG_CHAT, "text": text}, timeout=10)
    except Exception as e:
        print("Telegram error:", e)

def ema(series: pd.Series, length: int):
    return series.ewm(alpha=2/(length+1), adjust=False).mean()

def rsi(series: pd.Series, length=14):
    delta = series.diff()
    up, down = delta.clip(lower=0), -delta.clip(upper=0)
    roll_up = up.ewm(alpha=1/length, adjust=False).mean()
    roll_down = down.ewm(alpha=1/length, adjust=False).mean()
    rs = roll_up / roll_down.replace(0, np.nan)
    return 100 - (100 / (1 + rs))

def true_range(h: pd.Series, l: pd.Series, c: pd.Series):
    prev_close = c.shift(1)
    tr = pd.concat([
        h - l,
        (h - prev_close).abs(),
        (l - prev_close).abs()
    ], axis=1).max(axis=1)
    return tr

def atr(h: pd.Series, l: pd.Series, c: pd.Series, length=14):
    return true_range(h, l, c).ewm(alpha=1/length, adjust=False).mean()

def adx(h: pd.Series, l: pd.Series, c: pd.Series, length=14):
    up_move = h.diff()
    down_move = -l.diff()
    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    tr = true_range(h, l, c)
    atr_val = tr.ewm(alpha=1/length, adjust=False).mean()
    plus_di = pd.Series(plus_dm).ewm(alpha=1/length, adjust=False).mean() / atr_val * 100
    minus_di = pd.Series(minus_dm).ewm(alpha=1/length, adjust=False).mean() / atr_val * 100
    dx = (abs(plus_di - minus_di) / (plus_di + minus_di).replace(0, np.nan)) * 100
    return dx.ewm(alpha=1/length, adjust=False).mean()

def load_klines(symbol: str, interval: str, limit=500):
    url = f"https://api.binance.com/api/v3/klines?symbol={symbol.upper()}&interval={interval}&limit={limit}"
    kl = requests.get(url, timeout=10).json()
    o = [float(k[1]) for k in kl]
    h = [float(k[2]) for k in kl]
    l = [float(k[3]) for k in kl]
    c = [float(k[4]) for k in kl]
    v = [float(k[5]) for k in kl]
    return o, h, l, c, v

def pct(x): return f"{x*100:.2f}%"

# ─────────────────────────────────────────────────────────
# Indicator pack (Primary TF)
# ─────────────────────────────────────────────────────────
def compute_indicators_primary(state: TriggerState, p_ema_fast, p_ema_slow, rsi_len, vol_avg_len, atr_len, adx_len) -> Dict[str, Any]:
    need = max(p_ema_slow, vol_avg_len, atr_len, adx_len, rsi_len) + 5
    if len(state.p_close) < need:
        return {}
    close = pd.Series(state.p_close)
    high  = pd.Series(state.p_high)
    low   = pd.Series(state.p_low)
    vol   = pd.Series(state.p_vol)

    ema_fast = ema(close, p_ema_fast)
    ema_slow = ema(close, p_ema_slow)
    rsi14    = rsi(close, rsi_len)
    vol_avg  = vol.rolling(vol_avg_len).mean()
    atr14    = atr(high, low, close, atr_len)
    adx14    = adx(high, low, close, adx_len)

    out = {
        "ema_fast": float(ema_fast.iloc[-1]),
        "ema_slow": float(ema_slow.iloc[-1]),
        "rsi": float(rsi14.iloc[-1]),
        "vol": float(vol.iloc[-1]),
        "vol_avg": float(vol_avg.iloc[-1]),
        "atr": float(atr14.iloc[-1]),
        "adx": float(adx14.iloc[-1]),
        "price": float(close.iloc[-1]),
        "ema_distance_pct": float(abs(ema_fast.iloc[-1]-ema_slow.iloc[-1]) / close.iloc[-1]),
        "range_high": float(high.tail(80).max()),
        "range_low": float(low.tail(80).min()),
    }
    return out

# ─────────────────────────────────────────────────────────
# Indicator pack (Higher TF)
# ─────────────────────────────────────────────────────────
def compute_indicators_higher(state: TriggerState, h_ema_ref=200) -> Dict[str, Any]:
    if len(state.h_close) < h_ema_ref + 5:
        return {}
    close = pd.Series(state.h_close)
    ema200 = ema(close, h_ema_ref)
    return {
        "higher_price": float(close.iloc[-1]),
        "higher_ema200": float(ema200.iloc[-1]),
    }

# ─────────────────────────────────────────────────────────
# Swing points & SR Flip detection
# ─────────────────────────────────────────────────────────
def mark_swings(high: pd.Series, low: pd.Series, lookback=5) -> Tuple[pd.Series, pd.Series]:
    n = len(high)
    swing_hi = pd.Series(False, index=high.index)
    swing_lo = pd.Series(False, index=low.index)
    half = lookback // 2
    for i in range(half, n-half):
        if high.iloc[i] == max(high.iloc[i-half:i+half+1]):
            swing_hi.iloc[i] = True
        if low.iloc[i] == min(low.iloc[i-half:i+half+1]):
            swing_lo.iloc[i] = True
    return swing_hi, swing_lo

def detect_breakout_with_volume(state: TriggerState, vol_avg_len: int, lookback_swing: int, trend_side: str) -> Tuple[Optional[float], Optional[str]]:
    """Return (flip_level, side) when a breakout confirmed by volume occurs; otherwise (None, None)."""
    if len(state.p_close) < max(vol_avg_len, 200):
        return None, None
    close = pd.Series(state.p_close)
    high  = pd.Series(state.p_high)
    low   = pd.Series(state.p_low)
    vol   = pd.Series(state.p_vol)
    vol_avg = vol.rolling(vol_avg_len).mean()

    swing_hi, swing_lo = mark_swings(high, low, lookback_swing)
    window = max(0, len(close)-120)
    last_hi = high[window:][swing_hi[window:]].tail(1)
    last_lo = low[window:][swing_lo[window:]].tail(1)

    price = close.iloc[-1]
    v_ok = vol.iloc[-1] > (vol_avg.iloc[-1] if not isnan(vol_avg.iloc[-1]) else 0)

    if trend_side == "long" and len(last_hi) == 1:
        lvl = float(last_hi.values[-1])
        if price > lvl and v_ok:
            return lvl, "long"

    if trend_side == "short" and len(last_lo) == 1:
        lvl = float(last_lo.values[-1])
        if price < lvl and v_ok:
            return lvl, "short"

    return None, None

def is_retest_ok(price: float, flip_level: float, ret_tol: float, side: str) -> bool:
    if side == "long":
        # แตะระดับและยืนเหนือได้
        return (price >= flip_level) and (price <= flip_level*(1+ret_tol))
    else:
        return (price <= flip_level) and (price >= flip_level*(1-ret_tol))

# ─────────────────────────────────────────────────────────
# Mode detection (SIDEWAY / TREND)
# ─────────────────────────────────────────────────────────
def detect_mode(p: Dict[str, Any], cfg: Settings) -> str:
    adx_th_side = getattr(cfg, "SIDEWAY_ADX_THRESHOLD", 20)
    ema_dist_th = getattr(cfg, "SIDEWAY_EMA_DISTANCE", 0.02)
    atr_cut_pct = getattr(cfg, "SIDEWAY_ATR_THRESHOLD_PCT", 0.01)  # สัดส่วน ATR/Price

    in_range = p["range_low"] <= p["price"] <= p["range_high"]
    atr_pct = (p["atr"] / p["price"]) if p["price"] else 0.0

    score = 0
    if p["adx"] < adx_th_side: score += 1
    if p["ema_distance_pct"] < ema_dist_th: score += 1
    if atr_pct < atr_cut_pct: score += 1
    if in_range: score += 1

    return "SIDEWAY" if score >= 2 else "TREND"

# ─────────────────────────────────────────────────────────
# Main websocket loop
# ─────────────────────────────────────────────────────────
async def run_triggers(cfg: ConfigManager, state: TriggerState, stop_event: asyncio.Event):
    stream_key = None
    backoff = 1

    # defaults (ถ้าไม่มีใน config.yaml)
    defval = lambda name, val: getattr(cfg.get(), name, val)
    P_EMA_FAST   = defval("EMA_FAST", 50)
    P_EMA_SLOW   = defval("EMA_SLOW", 200)
    RSI_LEN      = defval("RSI_PERIOD", 14)
    VOL_AVG_LEN  = defval("VOL_MA_PERIOD", 20)
    ATR_LEN      = defval("ATR_PERIOD", 14)
    ADX_LEN      = defval("ADX_PERIOD", 14)
    LOOKBACK_SW  = defval("LOOKBACK_SWING", 5)
    RET_TOL      = defval("SR_RETEST_TOLERANCE", 0.0015)  # ±0.15%
    MAX_HOLD_BAR = defval("TIME_EXIT_BARS", 120)
    RR_TREND     = defval("RR_TREND", 1.5)
    RR_TREND_MAX = defval("RR_TREND_STRONG", 2.0)
    RR_SIDEWAY   = defval("RR_SIDEWAY", 1.0)
    HIGHER_INT   = defval("HIGHER_TF", "4h")
    NOTIFY_CD    = defval("NOTIFY_COOLDOWN_SEC", 180)  # คูลดาวน์แจ้งเตือน (แทน DEBOUNCE เดิม)

    # preload higher TF (via REST, refresh periodically)
    higher_last_refresh = 0

    while not stop_event.is_set():
        settings = cfg.get()
        new_key = f"{settings.SYMBOL}:{settings.INTERVAL}"
        if new_key != stream_key:
            stream_key = new_key
            try:
                # primary TF preload
                o,h,l,c,v = load_klines(settings.SYMBOL, settings.INTERVAL, 500)
                state.p_close.clear(); state.p_high.clear(); state.p_low.clear(); state.p_vol.clear()
                for i in range(len(c)):
                    state.p_close.append(c[i]); state.p_high.append(h[i]); state.p_low.append(l[i]); state.p_vol.append(v[i])
                # higher TF preload
                ho,hh,hl,hc,hv = load_klines(settings.SYMBOL, HIGHER_INT, 400)
                state.h_close.clear(); state.h_high.clear(); state.h_low.clear(); state.h_vol.clear()
                for i in range(len(hc)):
                    state.h_close.append(hc[i]); state.h_high.append(hh[i]); state.h_low.append(hl[i]); state.h_vol.append(hv[i])
                tg_notify(f"✅ {settings.SYMBOL.upper()} started (Primary {settings.INTERVAL}, Higher {HIGHER_INT})", settings)
            except Exception as e:
                print("Initial load error:", e)

        stream = f"wss://stream.binance.com:9443/ws/{settings.SYMBOL.lower()}@kline_{settings.INTERVAL}"

        try:
            async with websockets.connect(stream, ping_interval=20, ping_timeout=20) as ws:
                backoff = 1
                while not stop_event.is_set():
                    # refresh higher TF ทุก 90 วินาที
                    if time.time() - higher_last_refresh > 90:
                        try:
                            _,hh,hl,hc,hv = load_klines(settings.SYMBOL, HIGHER_INT, 400)
                            state.h_close.clear(); state.h_high.clear(); state.h_low.clear(); state.h_vol.clear()
                            for i in range(len(hc)):
                                state.h_close.append(hc[i]); state.h_high.append(hh[i]); state.h_low.append(hl[i]); state.h_vol.append(hv[i])
                            higher_last_refresh = time.time()
                        except Exception as e:
                            print("Higher TF refresh error:", e)

                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=60)
                    except asyncio.TimeoutError:
                        await ws.ping()
                        continue

                    k = json.loads(msg).get("k", {})
                    price = float(k.get("c", 0.0))
                    high  = float(k.get("h", 0.0))
                    low   = float(k.get("l", 0.0))
                    vol   = float(k.get("v", 0.0))
                    is_closed = k.get("x", False)

                    state.last_price = price

                    # on close: push bar to primary buffers
                    if is_closed:
                        state.p_close.append(price)
                        state.p_high.append(high)
                        state.p_low.append(low)
                        state.p_vol.append(vol)
                        state.bar_index += 1

                    # live indicators
                    p_inds = compute_indicators_primary(state, P_EMA_FAST, P_EMA_SLOW, RSI_LEN, VOL_AVG_LEN, ATR_LEN, ADX_LEN)
                    h_inds = compute_indicators_higher(state, 200)
                    if not p_inds or not h_inds:
                        continue

                    # อ่าน config สดทุกทิก (รองรับการแก้ไขไฟล์ config runtime)
                    settings = cfg.get()
                    if f"{settings.SYMBOL}:{settings.INTERVAL}" != stream_key:
                        print("Symbol/Interval changed -> reconnecting...")
                        break

                    now = time.time()

                    # RSI Alerts (optional quality‑of‑life)
                    if len(state.p_close) >= RSI_LEN:
                        state.last_rsi = p_inds["rsi"]
                        if state.last_rsi >= 70 and now - state.last_alert["rsi_hi"] > NOTIFY_CD:
                            tg_notify(f"🔴 RSI>70 @ {price:.2f} | RSI {state.last_rsi:.1f}", settings)
                            state.last_alert["rsi_hi"] = now
                        if state.last_rsi <= 30 and now - state.last_alert["rsi_lo"] > NOTIFY_CD:
                            tg_notify(f"🟢 RSI<30 @ {price:.2f} | RSI {state.last_rsi:.1f}", settings)
                            state.last_alert["rsi_lo"] = now

                    # ─────────────────────────────────────────
                    # Multi‑Timeframe Confirm
                    # ─────────────────────────────────────────
                    higher_trend  = "BULL" if h_inds["higher_price"] > h_inds["higher_ema200"] else "BEAR"
                    primary_trend = "BULL" if p_inds["ema_fast"] > p_inds["ema_slow"] else "BEAR"
                    if higher_trend != primary_trend:
                        # clear pending flip if regime conflict
                        state.pending_flip = None; state.pending_side = None; state.pending_index = None
                        continue

                    # ─────────────────────────────────────────
                    # Mode detection (SIDEWAY / TREND)
                    # ─────────────────────────────────────────
                    mode = detect_mode(p_inds, settings)
                    if now - state.last_alert["mode"] > NOTIFY_CD:
                        tg_notify(
                            f"ℹ️ MODE: {mode} | ADX {p_inds['adx']:.1f} | EMAΔ {pct(p_inds['ema_distance_pct'])} | ATR% {(p_inds['atr']/p_inds['price'])*100:.2f}%",
                            settings
                        )
                        state.last_alert["mode"] = now

                    # ─────────────────────────────────────────
                    # SIDEWAY MODE: Range trading (RR=1:1)
                    # ─────────────────────────────────────────
                    if mode == "SIDEWAY":
                        RH, RL = p_inds["range_high"], p_inds["range_low"]
                        # เข้าชิดกรอบ + RSI กลับทิศ
                        rsi_ok_long  = (38 <= p_inds["rsi"] <= 55) and (price <= RL*(1+RET_TOL))
                        rsi_ok_short = (45 <= p_inds["rsi"] <= 62) and (price >= RH*(1-RET_TOL))

                        if rsi_ok_long and now - state.last_alert["range"] > NOTIFY_CD:
                            sl = RL - p_inds["atr"]
                            tp = price + p_inds["atr"]
                            tg_notify(
                                f"🧊 SIDEWAY LONG idea @ {price:.2f}\n"
                                f"Range RL {RL:.2f} / RH {RH:.2f}\n"
                                f"RSI {p_inds['rsi']:.1f} | ATR {p_inds['atr']:.2f}\n"
                                f"RR 1:1 | SL {sl:.2f} | TP {tp:.2f}", settings
                            )
                            state.last_alert["range"] = now

                        if rsi_ok_short and now - state.last_alert["range"] > NOTIFY_CD:
                            sl = RH + p_inds["atr"]
                            tp = price - p_inds["atr"]
                            tg_notify(
                                f"🧊 SIDEWAY SHORT idea @ {price:.2f}\n"
                                f"Range RL {RL:.2f} / RH {RH:.2f}\n"
                                f"RSI {p_inds['rsi']:.1f} | ATR {p_inds['atr']:.2f}\n"
                                f"RR 1:1 | SL {sl:.2f} | TP {tp:.2f}", settings
                            )
                            state.last_alert["range"] = now

                        # clear SR pending while sideway
                        state.pending_flip = None; state.pending_side = None; state.pending_index = None
                        continue

                    # ─────────────────────────────────────────────────────
                    # TREND MODE: SR Flip → Retest ±tol + RSI(40–60) + Vol
                    # ─────────────────────────────────────────────────────
                    trend_side = "long" if primary_trend == "BULL" else "short"

                    # 1) Detect breakout with volume
                    flip_level, side = detect_breakout_with_volume(
                        state, VOL_AVG_LEN, LOOKBACK_SW, trend_side
                    )
                    if flip_level is not None and side == trend_side:
                        state.pending_flip = flip_level
                        state.pending_side = side
                        state.pending_index = state.bar_index
                        if now - state.last_alert["srflip"] > NOTIFY_CD:
                            tg_notify(f"📌 SR Flip detected ({side.upper()}) at {flip_level:.2f} (waiting retest ±{RET_TOL*100:.2f}%)", settings)
                            state.last_alert["srflip"] = now

                    # 2) Wait retest + RSI(40–60) + Volume>Avg
                    if state.pending_flip is not None and state.pending_side is not None:
                        # timeout pending after 40 bars
                        if state.bar_index - (state.pending_index or state.bar_index) > 40:
                            state.pending_flip = None; state.pending_side = None; state.pending_index = None
                        else:
                            rsi_ok = 40 <= p_inds["rsi"] <= 60
                            vol_ok = p_inds["vol"] > (p_inds["vol_avg"] if not isnan(p_inds["vol_avg"]) else 0)
                            ret_ok = is_retest_ok(price, state.pending_flip, RET_TOL, state.pending_side)

                            if rsi_ok and vol_ok and ret_ok:
                                # Adaptive RR (trend)
                                rr = RR_TREND
                                # heuristic: ถ้าเทรนด์แรง (ADX & Vol) ให้บูสต์ RR
                                adx_strong = getattr(cfg.get(), "ADX_STRONG", 25)
                                if p_inds["adx"] > adx_strong and (p_inds["vol"] > 1.2 * p_inds["vol_avg"]):
                                    rr = min(RR_TREND_MAX, RR_TREND + 0.3)

                                if state.pending_side == "long":
                                    sl = price - p_inds["atr"]
                                    tp = price + rr * p_inds["atr"]
                                    text = (
                                        f"✅ TREND LONG setup @ {price:.2f}\n"
                                        f"Flip {state.pending_flip:.2f} | EMA {int(P_EMA_FAST)}/{int(P_EMA_SLOW)} OK | RSI {p_inds['rsi']:.1f}\n"
                                        f"Vol>Avg | ADX {p_inds['adx']:.1f}\n"
                                        f"RR {rr:.2f} | SL {sl:.2f} | TP {tp:.2f} | TimeExit {MAX_HOLD_BAR} bars"
                                    )
                                else:
                                    sl = price + p_inds["atr"]
                                    tp = price - rr * p_inds["atr"]
                                    text = (
                                        f"✅ TREND SHORT setup @ {price:.2f}\n"
                                        f"Flip {state.pending_flip:.2f} | EMA {int(P_EMA_FAST)}/{int(P_EMA_SLOW)} OK | RSI {p_inds['rsi']:.1f}\n"
                                        f"Vol>Avg | ADX {p_inds['adx']:.1f}\n"
                                        f"RR {rr:.2f} | SL {sl:.2f} | TP {tp:.2f} | TimeExit {MAX_HOLD_BAR} bars"
                                    )

                                if now - state.last_alert["setup"] > NOTIFY_CD:
                                    tg_notify(text, settings)
                                    state.last_alert["setup"] = now

                                # clear pending after signal produced
                                state.pending_flip = None; state.pending_side = None; state.pending_index = None

        except Exception as e:
            print("WebSocket error:", e)
            await asyncio.sleep(min(backoff, 30))
            backoff = min(backoff * 2, 30)

# ─────────────────────────────────────────────────────────
# CLI entry
# ─────────────────────────────────────────────────────────
if __name__ == "__main__":
    from config import ConfigManager
    import signal

    cfg = ConfigManager(path="config.yaml")
    state = TriggerState()
    stop_event = asyncio.Event()

    loop = asyncio.get_event_loop()
    def _stop(*_): stop_event.set()

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, _stop)
        except NotImplementedError:
            pass

    loop.run_until_complete(run_triggers(cfg, state, stop_event))
