"""
╔══════════════════════════════════════════════════════════╗
║   CRYPTO ALERT BOT v3 — Supertrend + RSI + Volume       ║
║   Faster signals, fewer false alerts than EMA            ║
║   Telegram Commands: /status  /test  /help               ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio
import json
import logging
import os
import requests
import websockets
from collections import deque
from datetime import datetime

# ─────────────────────────────────────────────────────────
#  ⚙️  CONFIG
#  Reads from environment variables (Railway/Render/cloud)
#  OR falls back to the values below for local running
# ─────────────────────────────────────────────────────────
TELEGRAM_TOKEN  = os.environ.get("TELEGRAM_TOKEN", "YOUR_NEW_BOT_TOKEN_HERE")
CHAT_ID         = os.environ.get("CHAT_ID",         "1433859896")

WATCHLIST = [
    ("DOGEUSDT", "1h"),    # 1h = fewer but stronger signals
    ("XRPUSDT",  "1h"),
    ("ADAUSDT",  "1h"),
]

# Supertrend settings
ST_PERIOD       = 10      # ATR period
ST_MULTIPLIER   = 3.0     # band multiplier (higher = fewer signals)

# RSI settings
RSI_PERIOD      = 14      # standard RSI period
RSI_BULL_MIN    = 45      # RSI must be above this for LONG
RSI_BULL_MAX    = 72      # RSI must be below this for LONG (not overbought)
RSI_BEAR_MIN    = 28      # RSI must be above this for SHORT (not oversold)
RSI_BEAR_MAX    = 55      # RSI must be below this for SHORT

# Volume settings
VOL_MA_PERIOD   = 5       # compare current vol against last N candles

# Bot behaviour
CANDLE_BUF      = 250     # candles to keep in memory
COOLDOWN_MIN    = 60      # minutes between same signal on same pair
STATUS_EVERY_HR = 2       # auto status update interval (0 = off)

# ─────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("SupertrendBot")

pair_state: dict = {}   # shared live state for /status command


# ═══════════════════════════════════════════════════════
#  INDICATORS
# ═══════════════════════════════════════════════════════

def calc_atr(highs, lows, closes, period):
    """Wilder's smoothed ATR"""
    if len(closes) < period + 1:
        return None
    trs = [
        max(highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


def calc_supertrend(highs, lows, closes, period=10, multiplier=3.0):
    """
    Returns: (current_direction, flipped, supertrend_value)
      current_direction: 1 = bullish (green), -1 = bearish (red)
      flipped: True if direction changed on the LATEST candle
      supertrend_value: current line value
    """
    min_len = period + 5
    if len(closes) < min_len:
        return None, False, None

    # Build ATR series
    trs = [
        max(highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]

    atr_vals = []
    atr = sum(trs[:period]) / period
    atr_vals.append(atr)
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
        atr_vals.append(atr)

    # atr_vals[0] corresponds to closes[period]
    start = period
    up_bands, dn_bands, directions, st_vals = [], [], [], []

    for i, atr in enumerate(atr_vals):
        idx  = start + i
        hl2  = (highs[idx] + lows[idx]) / 2
        raw_up = hl2 + multiplier * atr
        raw_dn = hl2 - multiplier * atr

        if i == 0:
            up_bands.append(raw_up)
            dn_bands.append(raw_dn)
            d = 1 if closes[idx] > hl2 else -1
            directions.append(d)
            st_vals.append(raw_dn if d == 1 else raw_up)
        else:
            prev_up = up_bands[-1]
            prev_dn = dn_bands[-1]
            prev_cl = closes[idx - 1]

            # Bands only tighten (never widen once set)
            final_up = raw_up if (raw_up < prev_up or prev_cl > prev_up) else prev_up
            final_dn = raw_dn if (raw_dn > prev_dn or prev_cl < prev_dn) else prev_dn

            up_bands.append(final_up)
            dn_bands.append(final_dn)

            prev_d = directions[-1]
            if prev_d == 1:       # was bullish
                if closes[idx] < final_dn:
                    d, st = -1, final_up
                else:
                    d, st = 1, final_dn
            else:                  # was bearish
                if closes[idx] > final_up:
                    d, st = 1, final_dn
                else:
                    d, st = -1, final_up

            directions.append(d)
            st_vals.append(st)

    current_dir = directions[-1]
    prev_dir    = directions[-2] if len(directions) > 1 else current_dir
    flipped     = current_dir != prev_dir

    return current_dir, flipped, st_vals[-1]


def calc_rsi(closes, period=14):
    if len(closes) < period + 1:
        return None
    recent = closes[-(period + 1):]
    gains = losses = 0.0
    for i in range(1, len(recent)):
        d = recent[i] - recent[i - 1]
        if d > 0: gains  += d
        else:     losses += abs(d)
    ag, al = gains / period, losses / period
    if al == 0:
        return 100.0
    return 100 - 100 / (1 + ag / al)


def calc_vol_ma(volumes, period=5):
    """Compare current candle against previous N (exclude self)"""
    if len(volumes) < period + 1:
        return None
    return sum(volumes[-(period + 1):-1]) / period


# ═══════════════════════════════════════════════════════
#  SIGNAL LOGIC
# ═══════════════════════════════════════════════════════

def check_signal(highs, lows, closes, volumes):
    result = {
        "type": None, "score": 0, "conditions": {},
        "price": 0, "rsi": None, "st_value": None,
        "st_dir": None, "st_flipped": False,
    }

    if len(closes) < ST_PERIOD + 10:
        return result

    st_dir, st_flipped, st_value = calc_supertrend(
        highs, lows, closes, ST_PERIOD, ST_MULTIPLIER
    )
    rsi    = calc_rsi(closes, RSI_PERIOD)
    vol_ma = calc_vol_ma(volumes, VOL_MA_PERIOD)

    if None in (st_dir, rsi, vol_ma):
        return result

    price    = closes[-1]
    last_vol = volumes[-1]
    vol_ok   = last_vol > vol_ma

    result.update({
        "price": price, "rsi": rsi,
        "st_value": st_value, "st_dir": st_dir, "st_flipped": st_flipped,
        "vol_ma": vol_ma, "last_vol": last_vol,
    })

    # ── LONG conditions ──────────────────────────────────
    lc = {
        "supertrend_green": st_dir == 1,          # ST flipped/is green
        "price_above_st":   price > st_value,     # price above the line
        "rsi_ok":           RSI_BULL_MIN <= rsi <= RSI_BULL_MAX,
        "vol_spike":        vol_ok,
    }

    # ── SHORT conditions ─────────────────────────────────
    sc = {
        "supertrend_red":   st_dir == -1,
        "price_below_st":   price < st_value,
        "rsi_ok":           RSI_BEAR_MIN <= rsi <= RSI_BEAR_MAX,
        "vol_spike":        vol_ok,
    }

    ls = sum(lc.values())
    ss = sum(sc.values())

    if ls == 4:
        result["type"] = "LONG";             result["score"] = ls; result["conditions"] = lc
    elif ss == 4:
        result["type"] = "SHORT";            result["score"] = ss; result["conditions"] = sc
    elif ls == 3:
        result["type"] = "LONG_DEVELOPING";  result["score"] = ls; result["conditions"] = lc
    elif ss == 3:
        result["type"] = "SHORT_DEVELOPING"; result["score"] = ss; result["conditions"] = sc
    else:
        result["score"]      = max(ls, ss)
        result["conditions"] = lc if ls >= ss else sc

    return result


# ═══════════════════════════════════════════════════════
#  TELEGRAM
# ═══════════════════════════════════════════════════════

def send_telegram(text, silent=False):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    try:
        r = requests.post(url, json={
            "chat_id": CHAT_ID, "text": text,
            "parse_mode": "HTML", "disable_notification": silent,
        }, timeout=10)
        if r.status_code != 200:
            log.warning(f"Telegram {r.status_code}: {r.text[:150]}")
            return False
        return True
    except Exception as e:
        log.error(f"Telegram error: {e}")
        return False


def get_updates(offset=0):
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 5}, timeout=10,
        )
        return r.json().get("result", [])
    except:
        return []


def tick(v): return "✅" if v else "❌"


def build_confirmed_alert(symbol, interval, sig):
    t     = sig["type"]
    p     = sig["price"]
    rsi   = sig["rsi"]
    st    = sig["st_value"]
    c     = sig["conditions"]
    ts    = datetime.now().strftime("%H:%M:%S")
    flip  = "🔄 Supertrend just flipped!" if sig["st_flipped"] else "Supertrend confirmed"

    if t == "LONG":
        sl, tp1, tp2 = p * 0.97, p * 1.045, p * 1.07
        emoji, label = "🟢", "BUY / LONG"
        cond_lines = (
            f"{tick(c['supertrend_green'])}  Supertrend is GREEN (bullish)\n"
            f"{tick(c['price_above_st'])}  Price above Supertrend line ({st:.6f})\n"
            f"{tick(c['rsi_ok'])}  RSI {rsi:.1f} in bull zone ({RSI_BULL_MIN}–{RSI_BULL_MAX})\n"
            f"{tick(c['vol_spike'])}  Volume spike confirmed"
        )
        levels = (
            f"├ Stop Loss:     <b>{sl:.6f}</b>  (−3%)\n"
            f"├ Take Profit 1: <b>{tp1:.6f}</b> (+4.5%)\n"
            f"└ Take Profit 2: <b>{tp2:.6f}</b> (+7%)"
        )
    else:
        sl, tp1, tp2 = p * 1.03, p * 0.955, p * 0.93
        emoji, label = "🔴", "SELL / SHORT"
        cond_lines = (
            f"{tick(c['supertrend_red'])}  Supertrend is RED (bearish)\n"
            f"{tick(c['price_below_st'])}  Price below Supertrend line ({st:.6f})\n"
            f"{tick(c['rsi_ok'])}  RSI {rsi:.1f} in bear zone ({RSI_BEAR_MIN}–{RSI_BEAR_MAX})\n"
            f"{tick(c['vol_spike'])}  Volume spike confirmed"
        )
        levels = (
            f"├ Stop Loss:     <b>{sl:.6f}</b>  (+3%)\n"
            f"├ Take Profit 1: <b>{tp1:.6f}</b> (−4.5%)\n"
            f"└ Take Profit 2: <b>{tp2:.6f}</b> (−7%)"
        )

    return (
        f"{emoji}{emoji} <b>{label} — {symbol}</b> {emoji}{emoji}\n\n"
        f"⏱ {interval}  🕐 {ts}\n"
        f"💰 Price: <b>{p:.6f}</b>\n"
        f"📡 {flip}\n\n"
        f"<b>Indicators</b>\n"
        f"Supertrend({ST_PERIOD},{ST_MULTIPLIER}): {st:.6f}\n"
        f"RSI({RSI_PERIOD}): {rsi:.1f}\n\n"
        f"<b>Conditions (4/4)</b>\n{cond_lines}\n\n"
        f"<b>Trade Levels</b>\n"
        f"├ Entry: <b>{p:.6f}</b>\n"
        f"{levels}\n\n"
        f"💡 $30 account, $5 trade at 5x = $25 position\n"
        f"   Max loss per trade: ~$0.75\n"
        f"⚠️ <i>Not financial advice. Always use stop losses.</i>"
    )


def build_developing_alert(symbol, interval, sig):
    direction = "LONG" if "LONG" in sig["type"] else "SHORT"
    c   = sig["conditions"]
    ts  = datetime.now().strftime("%H:%M:%S")
    cond_lines = "\n".join(
        f"{tick(v)}  {k.replace('_', ' ').title()}"
        for k, v in c.items()
    )
    return (
        f"🟡 <b>Setup Developing — {symbol} ({direction})</b>\n\n"
        f"3/4 conditions met — get ready!\n"
        f"🕐 {ts}  |  Price: <b>{sig['price']:.6f}</b>  |  RSI: {sig['rsi']:.1f}\n\n"
        f"<b>Conditions</b>\n{cond_lines}\n\n"
        f"<i>Wait for 4/4 ✅ before entering. Watch closely.</i>"
    )


def build_status_message():
    if not pair_state:
        return "⏳ No data yet — waiting for candles."
    lines = ["📊 <b>Live Readings — Supertrend Bot</b>\n"]
    for symbol, s in pair_state.items():
        sig = s.get("last_signal", {})
        p   = sig.get("price", 0)
        rsi = sig.get("rsi") or 0
        st  = sig.get("st_value") or 0
        d   = sig.get("st_dir")
        sc  = sig.get("score", 0)
        st_label = "🟢 GREEN" if d == 1 else "🔴 RED" if d == -1 else "—"
        sig_type = sig.get("type") or "watching"
        c = sig.get("conditions", {})
        cond_str = "  ".join(f"{tick(v)}" for v in c.values())
        lines.append(
            f"<b>{symbol}</b>\n"
            f"  Price: {p:.6f}  RSI: {rsi:.1f}\n"
            f"  Supertrend: {st:.6f} ({st_label})\n"
            f"  Conditions: {cond_str}  ({sc}/4)\n"
            f"  Signal: <b>{sig_type}</b>\n"
        )
    lines.append(f"🕐 {datetime.now().strftime('%H:%M:%S')}")
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════
#  COMMAND LISTENER
# ═══════════════════════════════════════════════════════

async def command_listener():
    offset = 0
    log.info("Command listener ready (/status /test /help)")
    while True:
        try:
            for u in get_updates(offset):
                offset = u["update_id"] + 1
                msg = u.get("message", {}).get("text", "").strip().lower()
                if not msg:
                    continue
                log.info(f"Command: {msg}")
                if "/test" in msg:
                    send_telegram(f"✅ Supertrend Bot alive!\n🕐 {datetime.now().strftime('%H:%M:%S')}")
                elif "/status" in msg:
                    send_telegram(build_status_message())
                elif "/help" in msg:
                    send_telegram(
                        "🤖 <b>Supertrend Bot Commands</b>\n\n"
                        "/status — live readings for all pairs\n"
                        "/test   — confirm bot is running\n"
                        "/help   — this message\n\n"
                        f"<b>Strategy:</b> Supertrend({ST_PERIOD},{ST_MULTIPLIER}) + RSI({RSI_PERIOD}) + Volume\n"
                        f"<b>Pairs:</b> {', '.join(s for s,_ in WATCHLIST)}\n"
                        f"<b>Timeframe:</b> {WATCHLIST[0][1]}"
                    )
        except Exception as e:
            log.warning(f"Command listener: {e}")
        await asyncio.sleep(3)


async def periodic_status():
    if STATUS_EVERY_HR == 0:
        return
    await asyncio.sleep(STATUS_EVERY_HR * 3600)
    while True:
        send_telegram("🔄 <b>Scheduled Update</b>\n\n" + build_status_message(), silent=True)
        await asyncio.sleep(STATUS_EVERY_HR * 3600)


# ═══════════════════════════════════════════════════════
#  FETCH HISTORY
# ═══════════════════════════════════════════════════════

def fetch_history(symbol, interval, limit=250):
    try:
        r = requests.get(
            "https://api.binance.com/api/v3/klines",
            params={"symbol": symbol, "interval": interval, "limit": limit},
            timeout=15,
        )
        data = r.json()
        if not isinstance(data, list):
            raise ValueError(str(data))
        return [{
            "time":   k[0],
            "open":   float(k[1]),
            "high":   float(k[2]),
            "low":    float(k[3]),
            "close":  float(k[4]),
            "volume": float(k[5]),
        } for k in data]
    except Exception as e:
        log.error(f"History fetch {symbol}: {e}")
        return []


# ═══════════════════════════════════════════════════════
#  PAIR MONITOR
# ═══════════════════════════════════════════════════════

async def monitor_pair(symbol, interval):
    log.info(f"Loading history: {symbol} / {interval}")
    history = fetch_history(symbol, interval, CANDLE_BUF)
    if not history:
        send_telegram(f"⚠️ Could not load {symbol}. Check the symbol name.")
        return

    highs   = deque([c["high"]   for c in history], maxlen=CANDLE_BUF)
    lows    = deque([c["low"]    for c in history], maxlen=CANDLE_BUF)
    closes  = deque([c["close"]  for c in history], maxlen=CANDLE_BUF)
    volumes = deque([c["volume"] for c in history], maxlen=CANDLE_BUF)

    log.info(f"{symbol}: {len(history)} candles loaded")

    last_alert = {}   # "LONG"/"SHORT" -> datetime
    ws_url = f"wss://stream.binance.com:9443/ws/{symbol.lower()}@kline_{interval}"

    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=30) as ws:
                log.info(f"WS live: {symbol}")
                async for raw in ws:
                    k         = json.loads(raw).get("k", {})
                    is_closed = k.get("x", False)
                    lh = float(k.get("h", 0))
                    ll = float(k.get("l", 0))
                    lc = float(k.get("c", 0))
                    lv = float(k.get("v", 0))

                    # Live signal check (for /status)
                    th = list(highs)  + [lh]
                    tl = list(lows)   + [ll]
                    tc = list(closes) + [lc]
                    tv = list(volumes)
                    sig = check_signal(th, tl, tc, tv)
                    pair_state[symbol] = {"last_signal": sig, "candle_count": len(closes)}

                    if not is_closed:
                        continue    # only alert on confirmed closed candles

                    highs.append(lh)
                    lows.append(ll)
                    closes.append(lc)
                    volumes.append(lv)

                    sig = check_signal(list(highs), list(lows), list(closes), list(volumes))
                    pair_state[symbol] = {"last_signal": sig, "candle_count": len(closes)}

                    c        = sig.get("conditions", {})
                    st_arrow = "🟢" if sig.get("st_dir") == 1 else "🔴"
                    log.info(
                        f"{symbol} | {lc:.6f} | RSI={sig.get('rsi', 0):.1f} | "
                        f"ST={st_arrow} {sig.get('st_value', 0):.6f} | "
                        f"flip={'YES' if sig.get('st_flipped') else 'no'} | "
                        f"vol={tick(c.get('vol_spike'))} | "
                        f"→ {sig.get('type') or 'none'} ({sig.get('score',0)}/4)"
                    )

                    sig_type = sig.get("type")
                    if not sig_type:
                        continue

                    base = "LONG" if "LONG" in sig_type else "SHORT"
                    last = last_alert.get(base)
                    if last and (datetime.now() - last).total_seconds() / 60 < COOLDOWN_MIN:
                        log.info(f"Cool-down: {symbol} {base}")
                        continue

                    text = (
                        build_confirmed_alert(symbol, interval, sig)
                        if "DEVELOPING" not in sig_type
                        else build_developing_alert(symbol, interval, sig)
                    )

                    if send_telegram(text):
                        last_alert[base] = datetime.now()
                        log.info(f"✅ Alert sent: {symbol} {sig_type} @ {lc:.6f}")

        except websockets.exceptions.ConnectionClosed as e:
            log.warning(f"{symbol} WS closed ({e.code}). Reconnect in 5s...")
            await asyncio.sleep(5)
        except Exception as e:
            log.error(f"{symbol} error: {e}. Retry in 10s...")
            await asyncio.sleep(10)


# ═══════════════════════════════════════════════════════
#  STARTUP DIAGNOSTICS
# ═══════════════════════════════════════════════════════

def run_startup_check():
    log.info("Running startup diagnostics...")

    ok = send_telegram(
        "🚀 <b>Supertrend Alert Bot Started!</b>\n\n"
        f"Strategy: Supertrend({ST_PERIOD},{ST_MULTIPLIER}) + RSI({RSI_PERIOD}) + Volume\n"
        f"Watching: <b>{', '.join(s for s,_ in WATCHLIST)}</b>\n"
        f"Timeframe: <b>{WATCHLIST[0][1]}</b>\n\n"
        "🟡 Alert at 3/4 conditions (developing)\n"
        "🟢🔴 Alert at 4/4 conditions (confirmed)\n\n"
        "Commands: /status  /test  /help"
    )
    if not ok:
        log.error("❌ TELEGRAM FAILED — check TELEGRAM_TOKEN and CHAT_ID")
        log.error("   Send /start to your bot on Telegram first!")
        return False

    log.info("✅ Telegram connected")

    for symbol, interval in WATCHLIST:
        history = fetch_history(symbol, interval, CANDLE_BUF)
        if not history:
            send_telegram(f"⚠️ Cannot fetch {symbol} — check symbol name")
            continue

        highs   = [c["high"]   for c in history]
        lows    = [c["low"]    for c in history]
        closes  = [c["close"]  for c in history]
        volumes = [c["volume"] for c in history]

        sig = check_signal(highs, lows, closes, volumes)
        c   = sig.get("conditions", {})
        st_dir = "🟢 GREEN" if sig.get("st_dir") == 1 else "🔴 RED"

        send_telegram(
            f"📊 <b>{symbol} — Startup Snapshot</b>\n\n"
            f"Price:  {sig.get('price', 0):.6f}\n"
            f"RSI({RSI_PERIOD}): {sig.get('rsi', 0):.1f}\n"
            f"Supertrend: {sig.get('st_value', 0):.6f} ({st_dir})\n\n"
            f"<b>Conditions now:</b>\n"
            + "\n".join(f"{tick(v)}  {k.replace('_',' ').title()}" for k, v in c.items()) +
            f"\n\nSignal: <b>{sig.get('type') or 'None — watching'}</b> "
            f"({sig.get('score', 0)}/4 conditions met)\n"
            f"⏳ Now monitoring live..."
        )
        log.info(f"✅ {symbol} ready — {sig.get('score', 0)}/4 conditions met")

    return True


# ═══════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════

async def main():
    if not run_startup_check():
        log.error("Fix config errors and restart.")
        return

    await asyncio.gather(
        *[monitor_pair(sym, intv) for sym, intv in WATCHLIST],
        command_listener(),
        periodic_status(),
    )


if __name__ == "__main__":
    asyncio.run(main())