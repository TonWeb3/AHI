import pandas as pd
import numpy as np
import math
import time
from ta.momentum import RSIIndicator
from typing import List, Optional, Dict


def compute_rsi(closes: List[float], period: int) -> Optional[float]:
    """RSI(period). Used as a veto: don't buy UP into >70 / DOWN into <30."""
    if not closes or len(closes) < period:
        return None
    series = pd.Series(closes)
    rsi = RSIIndicator(close=series, window=period).rsi()
    if rsi.empty:
        return None
    val = rsi.iloc[-1]
    return float(val) if not pd.isna(val) else None


def compute_heiken_ashi(candles: List[Dict]) -> List[Dict]:
    """Heiken-Ashi candles. Used (via count_consecutive) for the exhaustion veto."""
    if not candles:
        return []

    ha = []
    for i in range(len(candles)):
        c = candles[i]
        ha_close = (c["open"] + c["high"] + c["low"] + c["close"]) / 4

        if i > 0:
            prev = ha[i - 1]
            ha_open = (prev["open"] + prev["close"]) / 2
        else:
            ha_open = (c["open"] + c["close"]) / 2

        ha_high = max(c["high"], ha_open, ha_close)
        ha_low = min(c["low"], ha_open, ha_close)

        ha.append({
            "open": ha_open,
            "high": ha_high,
            "low": ha_low,
            "close": ha_close,
            "isGreen": ha_close >= ha_open,
            "body": abs(ha_close - ha_open)
        })
    return ha


def count_consecutive(ha_candles: List[Dict]) -> Dict:
    """Length of the current same-colour Heiken-Ashi streak (>=6 = exhausted)."""
    if not ha_candles or len(ha_candles) < 2:
        return {"color": None, "count": None}

    last = ha_candles[-1]
    target = "green" if last["isGreen"] else "red"

    count = 0
    for i in range(len(ha_candles) - 1, -1, -1):
        c = ha_candles[i]
        color = "green" if c["isGreen"] else "red"
        if color != target:
            break
        count += 1

    return {"color": target, "count": count}


def realized_drift_vol(candles: List[Dict], lookback: int = 300):
    """(mean, std) of per-candle log returns. Returns (None, None) if there isn't enough data."""
    closes = [c["close"] for c in candles[-lookback:] if c.get("close")]
    if len(closes) < 20:
        return None, None
    arr = np.asarray(closes, dtype=float)
    rets = np.diff(np.log(arr))
    rets = rets[np.isfinite(rets)]
    if len(rets) < 10:
        return None, None
    return float(np.mean(rets)), float(np.std(rets))


def ewma_vol_per_sqrt_s(candles: List[Dict], span: int = 30, bar_seconds: float = 60.0) -> Optional[float]:
    """Short-horizon RiskMetrics EWMA volatility scaled to per-sqrt-second.
    Uses zero-mean squared log returns so recent volatility regime changes are
    captured quickly without multi-hour stale vol lag."""
    if not candles or bar_seconds <= 0:
        return None
    max_bars = max(120, int(span) * 4)
    closes = [float(c["close"]) for c in candles[-max_bars:] if c.get("close") and float(c["close"]) > 0]
    if len(closes) < 12:
        return None
    arr = np.asarray(closes, dtype=float)
    rets = np.diff(np.log(arr))
    rets = rets[np.isfinite(rets)]
    if len(rets) < 10:
        return None
    alpha = 2.0 / (max(2, int(span)) + 1.0)
    lam = 1.0 - alpha
    init_n = min(10, len(rets))
    var = float(np.mean(rets[:init_n] ** 2))
    for r in rets[init_n:]:
        var = lam * var + alpha * float(r * r)
    if var <= 0.0:
        return None
    return float(math.sqrt(var) / math.sqrt(float(bar_seconds)))


def regime_vol_drift_per_s(candles_5m: List[Dict], long_lookback: int = 300,
                           short_lookback: int = 12, hot_ratio: float = 1.5):
    """Regime-conditional 300-bar 5m flat std-dev + non-zero drift scaled to per-second.

    Compares a short recent window (`short_lookback` 5m bars) against the long
    baseline (`long_lookback` 5m bars). When recent volatility is running hot
    (`sigma_short > hot_ratio * sigma_long`), switches to `sigma_short` so the
    fair-prob z-score doesn't get overconfident during calm->volatile regime shifts.
    Returns (sigma_per_sqrt_s, drift_per_s, regime_label) or (None, 0.0, 'calm').
    """
    drift_long, sigma_long = realized_drift_vol(candles_5m, lookback=long_lookback)
    if sigma_long is None or sigma_long <= 0.0:
        return None, 0.0, "calm"
    closes_s = [float(c["close"]) for c in candles_5m[-(short_lookback + 1):] if c.get("close") and float(c["close"]) > 0]
    sigma_short = None
    if len(closes_s) >= 6:
        rets_s = np.diff(np.log(np.asarray(closes_s, dtype=float)))
        rets_s = rets_s[np.isfinite(rets_s)]
        if len(rets_s) >= 5:
            sigma_short = float(np.std(rets_s))
    if sigma_short is not None and sigma_short > float(hot_ratio) * sigma_long:
        sigma_eff = sigma_short
        regime = "volatile"
    else:
        sigma_eff = sigma_long
        regime = "calm"
    sigma_per_sqrt_s = float(sigma_eff) / math.sqrt(300.0)
    drift_per_s = float(drift_long or 0.0) / 300.0
    return sigma_per_sqrt_s, drift_per_s, regime


def fair_prob_up(current_price: float, strike: float, tau_s: float,
                 sigma_per_sqrt_s: Optional[float],
                 drift_per_s: float = 0.0) -> float:
    """Continuous-time GBM probability that price closes ABOVE `strike`
    after `tau_s` remaining seconds:
        mu = (drift_per_s - 0.5 * sigma^2) * tau_s   (when drift_per_s != 0)
        z = (ln(spot / strike) + mu) / (sigma * sqrt(tau_s))
        P(S_T > K) = Phi(z) = 0.5 * erfc(-z / sqrt(2))
    Returns 0..1.
    """
    if not current_price or not strike or current_price <= 0 or strike <= 0:
        return 0.5
    tau = max(float(tau_s), 0.5)
    if sigma_per_sqrt_s is None or sigma_per_sqrt_s <= 0:
        return 1.0 if current_price > strike else (0.5 if current_price == strike else 0.0)
    sig = float(sigma_per_sqrt_s)
    sd = sig * math.sqrt(tau)
    if sd <= 0:
        return 1.0 if current_price > strike else (0.5 if current_price == strike else 0.0)
    mu = ((float(drift_per_s) - 0.5 * sig * sig) * tau) if drift_per_s else 0.0
    z = (math.log(current_price / strike) + mu) / sd
    prob = 0.5 * math.erfc(-z / math.sqrt(2.0))
    return float(min(1.0, max(0.0, prob)))


class BasisTracker:
    """Tracks the smoothed live spread (binance_spot - chainlink_live) via a
    time-weighted EMA so fast Binance ticks can be mapped onto Chainlink's exact
    price scale and compared directly against Polymarket's TWAP strike_open."""

    def __init__(self, halflife_s: float = 30.0, max_age_s: float = 120.0):
        self.halflife_s = float(halflife_s)
        self.max_age_s = float(max_age_s)
        self.value: Optional[float] = None
        self.last_ts: float = 0.0

    def reset(self) -> None:
        self.value = None
        self.last_ts = 0.0

    def ready(self, now: Optional[float] = None) -> bool:
        if self.value is None:
            return False
        t = time.time() if now is None else float(now)
        return (t - self.last_ts) <= self.max_age_s

    def update(self, binance_spot: Optional[float], chainlink_live: Optional[float],
               now: Optional[float] = None) -> Optional[float]:
        if not binance_spot or not chainlink_live or binance_spot <= 0 or chainlink_live <= 0:
            return self.value
        raw = float(binance_spot) - float(chainlink_live)
        # Guard against mismatched symbol / corrupt feed spikes (> 2% spread)
        if abs(raw) > 0.02 * float(chainlink_live):
            return self.value
        t = time.time() if now is None else float(now)
        if self.value is None or (t - self.last_ts) > self.max_age_s:
            self.value = raw
        else:
            dt = max(0.0, t - self.last_ts)
            if dt > 0.0:
                alpha = 1.0 - math.exp(-math.log(2.0) * dt / self.halflife_s)
                self.value = (1.0 - alpha) * self.value + alpha * raw
        self.last_ts = t
        return self.value

    def adjust(self, binance_spot: Optional[float], now: Optional[float] = None) -> Optional[float]:
        if not binance_spot or binance_spot <= 0:
            return binance_spot
        if self.ready(now):
            adj = float(binance_spot) - float(self.value)
            return adj if adj > 0 else float(binance_spot)
        return float(binance_spot)


def compute_adx(candles: List[Dict], period: int = 14) -> Optional[float]:
    """Wilder's smoothed ADX(period) from OHLC candle dicts (e.g. 5m klines)."""
    if not candles or len(candles) < (2 * period + 1):
        return None
    h = [c.get("high") for c in candles]
    l = [c.get("low") for c in candles]
    c = [c.get("close") for c in candles]
    if any(x is None for x in h) or any(x is None for x in l) or any(x is None for x in c):
        return None
    n = len(c)
    tr = [0.0] * n
    pdm = [0.0] * n
    mdm = [0.0] * n
    for i in range(1, n):
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
        up = h[i] - h[i - 1]
        dn = l[i - 1] - l[i]
        pdm[i] = up if (up > dn and up > 0.0) else 0.0
        mdm[i] = dn if (dn > up and dn > 0.0) else 0.0
    atr = sum(tr[1 : period + 1])
    sp = sum(pdm[1 : period + 1])
    sm = sum(mdm[1 : period + 1])
    dx_list: List[float] = []
    adx_val: Optional[float] = None
    for i in range(period, n):
        if i > period:
            atr = atr - atr / period + tr[i]
            sp = sp - sp / period + pdm[i]
            sm = sm - sm / period + mdm[i]
        pdi = (100.0 * sp / atr) if atr > 0.0 else 0.0
        mdi = (100.0 * sm / atr) if atr > 0.0 else 0.0
        denom = pdi + mdi
        dx = (100.0 * abs(pdi - mdi) / denom) if denom > 0.0 else 0.0
        dx_list.append(dx)
        if len(dx_list) == period:
            adx_val = sum(dx_list) / period
        elif len(dx_list) > period and adx_val is not None:
            adx_val = (adx_val * (period - 1) + dx) / period
    return adx_val
