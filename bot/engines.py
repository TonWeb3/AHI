import math
from typing import Dict, Any

# ─────────────────────────────────────────────────────────────────────────────
#  Latency-arb entry engine.
#
#  Backtest verdict: the model has NO predictive edge over the trivial "is spot
#  already above the 15m open?" baseline — that signal is fully priced by the
#  market. The only edge left is LATENCY: act on a Binance spot move before
#  Polymarket's thin book reprices.
#
#  The decision is purely a fast zero-drift continuous-time fair probability
#  (from Binance spot + short EWMA vol) vs the market's implied price, gated by
#  a live Binance spot impulse so we only trade genuine fresh latency gaps.
#  RSI and Heiken-Ashi survive only as veto filters.
# ─────────────────────────────────────────────────────────────────────────────

EXHAUSTION_BARS = 6       # a Heiken-Ashi streak this long is over-extended → veto chasing it
IMPULSE_LOOKBACK_S = 8.0  # seconds for fresh Binance spot impulse confirmation
IMPULSE_VOL_MULT = 0.25   # require spot move >= 0.25σ over IMPULSE_LOOKBACK_S
IMPULSE_MIN_BPS = 0.00005 # 0.5 bps floor so micro bid-ask ticks don't pass as impulses
MIN_ENTRY_PRICE_EV = 0.15 # block dead <=10c tokens on Regular EV (backtest: 0% WR)
LATE_CUTOFF_5M_S = 30.0   # block new Regular EV entries in final 30s of 5m window
LATE_CUTOFF_15M_S = 45.0  # block new Regular EV entries in final 45s of 15m window


def _no_ev(reason: str) -> Dict[str, Any]:
    return {"action": "NO_TRADE", "side": None, "phase": "EV", "strength": "EV", "reason": reason}


def decide_ev(inputs: Dict[str, Any]) -> Dict[str, Any]:
    """EV gate: fair probability (Binance) vs market ask price (Polymarket).

    EV_side = p_side - ask_price_side. A positive EV beyond `evThreshold` means the
    book is underpricing the side our fast feed already favours — the latency edge.
    RSI / Heiken-Ashi are veto filters only; they do NOT distort the probability.
    Position sizing (percent/fixed of balance) is handled by the caller.
    """
    p_up = inputs.get("mcProbUp")
    price_up = inputs.get("priceUp")     # ask (buy) price for the UP share, 0..1
    price_down = inputs.get("priceDown") # ask (buy) price for the DOWN share, 0..1

    if p_up is None:
        return _no_ev("missing_model_data")
    if price_up is None or price_down is None:
        return _no_ev("missing_prices")

    p_down = 1.0 - p_up
    ev_up = p_up - price_up
    ev_down = p_down - price_down

    max_odds_enabled = bool(inputs.get("maxOddsEnabled", False))
    max_odds_cents = float(inputs.get("maxOddsCents", 25.0) or 25.0)
    max_odds = max_odds_cents / 100.0

    if max_odds_enabled:
        up_allowed = price_up <= max_odds
        down_allowed = price_down <= max_odds
        if not up_allowed and not down_allowed:
            return _no_ev(f"odds_above_cap_{max_odds_cents:g}c (up:{price_up:.2f}, down:{price_down:.2f})")
        if up_allowed and not down_allowed:
            side = "UP"
        elif down_allowed and not up_allowed:
            side = "DOWN"
        else:
            side = "UP" if ev_up >= ev_down else "DOWN"
    else:
        side = "UP" if ev_up >= ev_down else "DOWN"

    p = p_up if side == "UP" else p_down
    price = price_up if side == "UP" else price_down
    ev = ev_up if side == "UP" else ev_down

    min_prob = inputs.get("minProb", 0.55)
    ev_threshold = inputs.get("evThreshold", 0.04)

    # ── VETO filters — never chase a stretched move or trade into RSI extremes ──
    if side == "UP" and inputs.get("haExhaustedGreen"):
        return _no_ev("ha_exhausted_up")
    if side == "DOWN" and inputs.get("haExhaustedRed"):
        return _no_ev("ha_exhausted_down")

    rsi = inputs.get("rsi")
    if rsi is not None:
        if side == "UP" and rsi > 70:
            return _no_ev("rsi_overbought")
        if side == "DOWN" and rsi < 30:
            return _no_ev("rsi_oversold")

    # ── GATES ──
    min_entry_price = inputs.get("minEntryPrice", MIN_ENTRY_PRICE_EV)
    if min_entry_price is not None and price < float(min_entry_price):
        return _no_ev(f"price_{price:.3f}_below_{float(min_entry_price):.2f}")
    time_left_s = inputs.get("timeLeftSec")
    min_time_left_s = inputs.get("minTimeLeftSec")
    if time_left_s is not None and min_time_left_s is not None and float(time_left_s) <= float(min_time_left_s):
        return _no_ev(f"late_window_{float(time_left_s):.1f}s_le_{float(min_time_left_s):.0f}s")
    if inputs.get("adxFilterEnabled"):
        adx_min = float(inputs.get("adxMin", 20.0) or 20.0)
        adx_val = inputs.get("adx5m")
        if adx_val is not None and float(adx_val) < adx_min:
            return _no_ev(f"adx5m_{float(adx_val):.1f}_below_{adx_min:g}")
    if p < min_prob:
        return _no_ev(f"prob_{p:.2f}_below_{min_prob:.2f}")
    if ev < ev_threshold:
        return _no_ev(f"ev_{ev:.3f}_below_{ev_threshold:.3f}")

    # ── Binance Impulse Gate (real latency dislocation required) ──
    impulse = inputs.get("impulse")
    if impulse is None:
        return _no_ev("no_binance_impulse")
    spot_px = inputs.get("spotPrice")
    sigma_s = inputs.get("sigmaPerSqrtS")
    min_move = 0.0
    if spot_px and spot_px > 0:
        min_move = float(spot_px) * IMPULSE_MIN_BPS
        if sigma_s and sigma_s > 0:
            vol_move = IMPULSE_VOL_MULT * float(spot_px) * float(sigma_s) * math.sqrt(IMPULSE_LOOKBACK_S)
            if vol_move > min_move:
                min_move = vol_move
    if side == "UP" and impulse < min_move:
        return _no_ev(f"no_up_impulse ({impulse:+.2f} < +{min_move:.2f})")
    if side == "DOWN" and impulse > -min_move:
        return _no_ev(f"no_down_impulse ({impulse:+.2f} > -{min_move:.2f})")

    strength = "HIGH_CONVICTION" if p >= 0.70 else "STRONG"
    return {
        "action": "ENTER", "side": side, "phase": "EV", "strength": strength,
        "prob": p, "price": price, "ev": ev, "reason": "ev_enter"
    }


# ── Underdog Reversal Engine (Strategies A + D + C) ───────────────────────────
from bot.underdog import calc_z_dist, decide as decide_underdog_reversal
