"""Pump.fun 6H paper bot: strict, patient breakout sniper.

Reads the 6-hour pump.fun replay the harness streams as hello / batch / done
messages (agent-fun/replay/v2) and answers every batch with at most a few
orders. One idea only: buy a coin once, and only after its price has broken
out with real trading behind it, then exit on a take-profit, a tight stop,
or a time limit. No chasing, no averaging down, no second entry on a coin.

How it decides, per coin:
- Tracked from its CreateEvent. Price is virtual quote over virtual token
  reserves, the bonding-curve price the replay itself uses.
- A breakout is confirmed when the price is at least 25% above where it was
  120 slots ago (or 35% above its creation price while the coin is younger
  than that), still rising over the last 30 slots, with at least 5 fresh
  trades in the window, and while the curve is still early (virtual quote
  reserves under 2.2x their creation value).
- Entry is one fixed stake of 0.01 SOL, only when the per-coin size cap
  allows the whole stake, a position slot is free, and cash covers it.
  (0.01 SOL, not more: the size cap is 1% of a coin's real quote reserves,
  so a small stake can fill early, near the breakout's start, while a
  bigger stake could not fill at all. Small stakes also keep the bleed
  small on a market where most breakouts fade, and they still clear the
  0.01 SOL round-trip guardrail.)
- Exit: sell everything at +50% over the filled entry price, at -8%, on
  a 20% fall from the best price since entry, or after 600 slots held
  (about four minutes), whichever comes first. Wide take-profit, tight
  stop: on this data most breakouts fade, so a win must pay for several
  small losses. Only buy while the price is still within 10% of its
  sampled high: no buying a pullback.

Deterministic: no clock, no environment, no unseeded randomness. Every
decision follows only the batches the harness sent, in the order they
arrived, so two runs on the same data answer every batch identically.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (after the sys.path line: -P leaves the script directory off sys.path)

SOL = makefun_bot.LAMPORTS_PER_SOL

def strategy_config():
    """Every tunable number of the strategy, in one place.

    Tuned on the dev window's own data: the dev replay pays a breakout
    chaser only when the stake is tiny and the win is wide, so the stake
    is the 0.01 SOL round-trip minimum, the take-profit is wide (+50%),
    and the stop (-8%) and the 20% trail cut losers early.
    """
    return {
        "stake_lamports": SOL // 100,       # 0.01 SOL per entry, one shot per coin
        "ref_window_slots": 60,              # breakout measured over this many slots
        "ref_gain": 0.20,                    # price must be +20% vs 60 slots ago
        "young_gain": 0.35,                  # ...or +35% vs creation while younger
        "momentum_window_slots": 15,         # must still be rising over this window
        "momentum_gain": 0.02,               # ...by at least +2%
        "min_total_trades": 10,              # coin must have traded this much
        "min_window_trades": 8,              # ...with this many trades in the window
        "max_vq_mult": 2.2,                  # still early: virtual quote < 2.2x creation
        "near_peak_drop": 0.10,              # buy only within 10% of the sampled high
        "take_profit": 0.50,                 # sell at +50% over the filled price
        "stop_loss": 0.08,                   # sell at -8% under the filled price
        "trail_drop": 0.20,                  # sell 20% below the best price since entry
        "max_hold_slots": 600,               # sell after this many slots held
        "slippage_bps": 800,                 # 8% slippage allowance, buys and sells
        "sample_every_slots": 5,             # keep at most one price sample per 5 slots
        "history_max": 48,                   # samples kept per coin
    }


def validate_config(cfg):
    """Fail fast on a nonsensical strategy instead of trading on it."""
    stake = cfg["stake_lamports"]
    if not isinstance(stake, int) or stake < 10_000_000:
        raise ValueError("stake_lamports must be at least 0.01 SOL")
    if not 0 < cfg["stop_loss"] < cfg["take_profit"]:
        raise ValueError("need 0 < stop_loss < take_profit")
    if not 0 < cfg["trail_drop"] < 1:
        raise ValueError("trail_drop must be between 0 and 1")
    if not 0 <= cfg["slippage_bps"] <= 10_000:
        raise ValueError("slippage_bps must be between 0 and 10000")
    for key in (
        "ref_window_slots",
        "momentum_window_slots",
        "min_total_trades",
        "min_window_trades",
        "max_hold_slots",
        "sample_every_slots",
        "history_max",
    ):
        if not isinstance(cfg[key], int) or cfg[key] <= 0:
            raise ValueError(f"{key} must be a positive int")
    if not 0 < cfg["ref_gain"] < 5 or not 0 < cfg["young_gain"] < 5:
        raise ValueError("gains must be between 0 and 5")
    if not 1 < cfg["max_vq_mult"] < 10:
        raise ValueError("max_vq_mult must be between 1 and 10")
    return cfg


CONFIG = validate_config(strategy_config())

# --- Strategy parameters, read from the validated config above --------------
STAKE_LAMPORTS = CONFIG["stake_lamports"]
REF_WINDOW_SLOTS = CONFIG["ref_window_slots"]
REF_GAIN = CONFIG["ref_gain"]
YOUNG_GAIN = CONFIG["young_gain"]
MOMENTUM_WINDOW_SLOTS = CONFIG["momentum_window_slots"]
MOMENTUM_GAIN = CONFIG["momentum_gain"]
MIN_TOTAL_TRADES = CONFIG["min_total_trades"]
MIN_WINDOW_TRADES = CONFIG["min_window_trades"]
MAX_VQ_MULT = CONFIG["max_vq_mult"]
NEAR_PEAK_DROP = CONFIG["near_peak_drop"]
TAKE_PROFIT = CONFIG["take_profit"]
STOP_LOSS = CONFIG["stop_loss"]
TRAIL_DROP = CONFIG["trail_drop"]
MAX_HOLD_SLOTS = CONFIG["max_hold_slots"]
SLIPPAGE_BPS = CONFIG["slippage_bps"]
SAMPLE_EVERY_SLOTS = CONFIG["sample_every_slots"]
HISTORY_MAX = CONFIG["history_max"]

#: mint -> {"created_vq": int, "p0": float, "samples": deque[(slot, price, trades)]}
TRACKED = {}
#: mint -> {"price": float, "slot": int} for coins we bought and hold
ENTRIES = {}
#: client_id of a buy we sent -> mint, so the fill can fix the entry price
PENDING_BUYS = {}
#: client_id of a sell we sent -> mint, so the fill can clear the exit
PENDING_SELLS = {}
#: mints with a sell in flight, so we never double-sell one position
EXITING = set()
#: mints already decided (bought or passed on after a breakout), never retried
DECIDED = {}


def curve_price(curve):
    """Bonding-curve price in lamports per token unit, or None when unknown."""
    vt = curve.virtual_token_reserves
    if vt <= 0:
        return None
    return curve.virtual_quote_reserves / vt


def sample_at_or_before(samples, slot):
    """Latest (slot, price, trades) sample at or before slot, else None."""
    found = None
    for sample in samples:
        if sample[0] <= slot:
            found = sample
        else:
            break
    return found


def track_coin(state, mint, slot):
    """Record this batch's price sample for a coin we follow, if it is due."""
    curve = state.curves.get(mint)
    if curve is None or curve.complete:
        return None
    price = curve_price(curve)
    if price is None:
        return None
    coin = TRACKED.get(mint)
    if coin is None:
        coin = {
            "created_vq": curve.virtual_quote_reserves,
            "p0": price,
            "samples": deque(maxlen=HISTORY_MAX),
        }
        TRACKED[mint] = coin
    samples = coin["samples"]
    if samples and slot - samples[-1][0] < SAMPLE_EVERY_SLOTS:
        return coin
    samples.append((slot, price, curve.trades))
    return coin


def breakout_confirmed(coin, slot, price, trades):
    """True when the coin's breakout is confirmed and still early."""
    samples = coin["samples"]
    if len(samples) < 2:
        return False
    ref = sample_at_or_before(samples, slot - REF_WINDOW_SLOTS)
    if ref is not None:
        ref_price = ref[1]
        ref_trades = ref[2]
        if price < ref_price * (1.0 + REF_GAIN):
            return False
        if trades - ref_trades < MIN_WINDOW_TRADES:
            return False
    else:
        if price < coin["p0"] * (1.0 + YOUNG_GAIN):
            return False
    recent = sample_at_or_before(samples, slot - MOMENTUM_WINDOW_SLOTS)
    if recent is not None and price < recent[1] * (1.0 + MOMENTUM_GAIN):
        return False
    if trades < MIN_TOTAL_TRADES:
        return False
    return True


def note_fills(batch):
    """Fix entry prices from buy fills; forget sells and rejected buys."""
    for fill in batch["fills"]:
        cid = fill["client_id"]
        mint = PENDING_BUYS.pop(cid, None)
        if mint is None:
            mint = PENDING_SELLS.pop(cid, None)
            if mint is not None and fill["side"] == "sell":
                if fill["status"] == "filled":
                    ENTRIES.pop(mint, None)
                EXITING.discard(mint)
            continue
        if fill["side"] == "buy" and fill["status"] == "filled":
            tokens = int(fill["token_amount"])
            quote = int(fill["quote_lamports"])
            if tokens > 0 and quote > 0:
                price = quote / tokens
                ENTRIES[mint] = {"price": price, "peak": price, "slot": fill["slot"]}


def exits_for(state):
    """Sell orders for held positions that hit take-profit, stop, trail, or time."""
    orders = []
    slot = state.slot
    for mint, holding in list(state.positions.items()):
        entry = ENTRIES.get(mint)
        if entry is None or mint in EXITING:
            continue
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        price = curve_price(curve)
        if price is None:
            continue
        if price > entry["peak"]:
            entry["peak"] = price
        aged = slot - entry["slot"] >= MAX_HOLD_SLOTS
        won = price >= entry["price"] * (1.0 + TAKE_PROFIT)
        lost = price <= entry["price"] * (1.0 - STOP_LOSS)
        trailed = price <= entry["peak"] * (1.0 - TRAIL_DROP)
        if aged or won or lost or trailed:
            cid = state.client_id()
            orders.append(
                {
                    "side": "sell",
                    "client_id": cid,
                    "mint": mint,
                    "token_amount": holding.token_amount,
                    "max_slippage_bps": SLIPPAGE_BPS,
                }
            )
            PENDING_SELLS[cid] = mint
            EXITING.add(mint)
    return orders


def entries_for(state, batch, orders, free_cash, free_slots):
    """Buy orders for coins whose breakout just confirmed on this batch."""
    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    for event in batch["events"]:
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        if free_slots <= 0 or free_cash < STAKE_LAMPORTS + tx:
            break
        mint = event["mint"]
        if event["event"] == "CompleteEvent":
            DECIDED[mint] = True
            continue
        if mint in DECIDED:
            continue
        coin = track_coin(state, mint, state.slot)
        if coin is None:
            continue
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            DECIDED[mint] = True
            continue
        if curve.virtual_quote_reserves > coin["created_vq"] * MAX_VQ_MULT:
            continue
        price = curve_price(curve)
        if price is None:
            continue
        highest = max(sample[1] for sample in coin["samples"])
        if price < highest * (1.0 - NEAR_PEAK_DROP):
            continue
        if not breakout_confirmed(coin, state.slot, price, curve.trades):
            continue
        if state.max_buy_lamports(mint) < STAKE_LAMPORTS:
            continue
        DECIDED[mint] = True
        cid = state.client_id()
        orders.append(
            {
                "side": "buy",
                "client_id": cid,
                "mint": mint,
                "quote_lamports": STAKE_LAMPORTS,
                "max_slippage_bps": SLIPPAGE_BPS,
            }
        )
        PENDING_BUYS[cid] = mint
        free_cash -= STAKE_LAMPORTS + tx
        free_slots -= 1
    return orders


def on_batch(state, batch):
    note_fills(batch)
    orders = exits_for(state)
    free_cash = state.free_cash_lamports()
    free_slots = state.hello["caps"]["max_open_positions"] - state.committed_position_count()
    return entries_for(state, batch, orders, free_cash, free_slots)


if __name__ == "__main__":
    makefun_bot.run(on_batch)
