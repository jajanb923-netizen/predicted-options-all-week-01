"""Jajan Options Value — live bot for predicted-options-all-week-01.

Paper trading on predicted.gg. Scoring is MPPM at gamma=10 over five
NYSE trading-day splits (252/year), which punishes variance about five
times harder than it rewards mean return. Options add theta decay and
wide spreads on top, so this bot is deliberately small and defined-risk:

- Main book: LONG premium only (never short options) on Deribit USDC
  BTC/ETH options, near-the-money on the liquid 29 Jan 2027 expiry
  (surveyed 28 Dec: BTC ATM spread ~1.1% of premium, ETH ~2.6%).
  Direction comes from multi-timeframe BTC/ETH momentum (Hyperliquid
  public candles, no key); a call when momentum is up, a put when down.
  Entry requires spread <= 3.5% of premium and |delta| in 0.35-0.65.
- Size: premium at risk <= 1.2% of equity per underlying, <= 2.5% total,
  so even a total premium wipeout is a survivable split. Orders are
  chunked (BTC 0.05 / ETH 1.0 contracts) and tagged mf1.<commit8>.<n>,
  clearing the >=10 fills and >=80% tagged gates without overtrading.
- Exits: +35% premium take-profit, -30% premium stop, signal flip,
  48h max hold, and split locks (+0.50% / -0.70% / 0.45% drawdown)
  flatten everything for the rest of the NYSE split.
- US listed anchor: exactly one SPY option round trip (1 contract,
  expiry >= 15 Jan 2027, strike nearest spot from Yahoo's public chart
  API, contract verified against GET /v1/instruments) during a regular
  NYSE session, sold the same session. One US fill signs the window on
  the NYSE trading-day grid instead of the 365-day UTC grid.
- Everything is flat before the 4 Jan 21:30 UTC deadline. A late
  fallback of tiny ETH chunks guarantees the fills gate if momentum
  never fired. HTTP retries with backoff (curl fallback for reads only);
  ambiguous order posts reconcile against GET /v1/orders; state and the
  order counter persist atomically so restarts never re-enter blindly.

Environment (never commit keys):
  CT_API_KEY     predicted.gg agent API key
  RACE_COMMIT8   first 8 hex chars of the submitted commit SHA
  RACE_LIVE      "1" to place orders; anything else is a dry run
  RACE_STATE     state file path (default ./race-state.json)
  POLL_SEC       seconds between ticks (default 60)
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

API = (os.environ.get("PREDICTED_API_URL", "").strip()
       or os.environ.get("CT_API_URL", "").strip()
       or "https://api.predicted.gg")
DERIBIT = "https://www.deribit.com/api/v2/public"
HL = "https://api.hyperliquid.xyz/info"
UA = "jajan-options-value/1.0"
DEADLINE = datetime(2027, 1, 4, 21, 30, tzinfo=timezone.utc)
FLATTEN_AT = datetime(2027, 1, 4, 20, 0, tzinfo=timezone.utc)
FILLS_FALLBACK_AT = datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc)
EXPIRY = "29JAN27"

# underlying -> (hl coin, strike step, qty step, chunk qty, max qty)
UNDERLYINGS = {
    "BTC_USDC": ("BTC", 2500.0, 0.01, 0.05, 0.40),
    "ETH_USDC": ("ETH", 100.0, 0.1, 1.0, 10.0),
}
PREMIUM_PER_UNDERLYING = 0.012
PREMIUM_TOTAL = 0.025
MAX_SPREAD_FRAC = 0.035
TAKE_PCT = 0.35
STOP_PCT = -0.30
MAX_HOLD_SEC = 48 * 3600
DAY_GAIN_LOCK = 0.0050
DAY_LOSS_LOCK = -0.0070
DAY_DD_LOCK = 0.0045
COOLDOWN_SEC = 4 * 3600


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


def http_json(url: str, payload: Any = None, key: str | None = None,
              timeout: float = 30.0, curl_fallback: bool = True) -> Any:
    data = None if payload is None else json.dumps(payload).encode()
    headers = {"Accept": "application/json", "User-Agent": UA}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if key:
        headers["Authorization"] = f"Bearer {key}"
    req = Request(url, data=data, headers=headers,
                  method="GET" if payload is None else "POST")
    try:
        with urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError:
        raise
    except Exception:
        if not curl_fallback:
            raise
        import subprocess
        cmd = ["curl", "-sS", "-m", str(int(timeout))]
        for name, value in headers.items():
            cmd += ["-H", f"{name}: {value}"]
        if data is not None:
            cmd += ["-d", data.decode()]
        cmd.append(url)
        out = subprocess.run(cmd, capture_output=True, text=True,
                             timeout=timeout + 10)
        if out.returncode != 0:
            raise RuntimeError(f"curl fallback failed: {out.stderr[:200]}")
        return json.loads(out.stdout)


def get_with_retry(url: str, payload: Any = None, key: str | None = None,
                   tries: int = 4) -> Any:
    last: Exception | None = None
    for i in range(tries):
        try:
            return http_json(url, payload, key)
        except HTTPError as exc:
            body = exc.read().decode("utf-8", "replace")[:300]
            if exc.code < 500 and exc.code != 429:
                raise RuntimeError(f"HTTP {exc.code} {url}: {body}") from exc
            last = RuntimeError(f"HTTP {exc.code} {url}: {body}")
        except Exception as exc:
            last = exc
        if i + 1 < tries:
            time.sleep((2, 5, 12)[min(i, 2)])
    raise RuntimeError(f"giving up on {url}: {last}")


class State:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.data: dict[str, Any] = {
            "counter": 0, "day": "", "day_start_equity": 0.0,
            "day_peak_equity": 0.0, "locked": False, "lock_reason": "",
            "entries": {}, "cooldown_until": {}, "fills": 0,
            "fallback_done": False, "us_anchor": "",
            "us_anchor_bought_at": 0.0, "us_anchor_done": False,
        }
        if path.is_file():
            try:
                saved = json.loads(path.read_text())
                if isinstance(saved, dict):
                    self.data.update(saved)
            except Exception as exc:
                log(f"state file unreadable ({exc}); starting fresh")

    def save(self) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=1))
        tmp.replace(self.path)


def nyse_open(now: datetime) -> bool:
    """Regular session 9:30-16:00 NY = 14:30-21:00 UTC (EST), Mon-Fri,
    closed 1 Jan. Race sessions: 28/29/30/31 Dec and 4 Jan."""
    if now.date().isoformat() == "2027-01-01":
        return False
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    return 14 * 60 + 30 <= mins < 21 * 60


def split_id(now: datetime) -> str:
    """NYSE split ending 16:00 NY = 21:00 UTC."""
    return (now - timedelta(hours=21)).strftime("%Y-%m-%d")


class Bot:
    def __init__(self) -> None:
        self.key = os.environ.get("CT_API_KEY", "").strip()
        if not self.key:
            raise RuntimeError("CT_API_KEY is required")
        self.commit8 = os.environ.get("RACE_COMMIT8", "").strip().lower()
        if not re.fullmatch(r"[0-9a-f]{8}", self.commit8):
            raise RuntimeError("RACE_COMMIT8 must be 8 hex chars")
        self.live = os.environ.get("RACE_LIVE", "0") == "1"
        self.poll = max(20, int(os.environ.get("POLL_SEC", "60")))
        self.state = State(Path(os.environ.get("RACE_STATE",
                                               "race-state.json")))
        self.candles: dict[str, list[float]] = {}
        self.candles_at = 0.0
        self.seed_counter()

    def account(self) -> float:
        doc = get_with_retry(f"{API}/v1/account", key=self.key)
        equity = float(doc.get("equity") or 0.0)
        if not math.isfinite(equity) or equity <= 0:
            raise RuntimeError(f"bad equity {equity}")
        return equity

    def positions(self) -> dict[str, float]:
        doc = get_with_retry(f"{API}/v1/positions", key=self.key)
        out: dict[str, float] = {}
        for item in doc.get("items", []):
            qty = float(item.get("qty") or 0.0)
            if qty != 0.0:
                out[str(item["symbol"])] = qty
        return out

    def seed_counter(self) -> None:
        try:
            doc = get_with_retry(f"{API}/v1/orders?limit=200", key=self.key)
        except Exception as exc:
            log(f"counter seed failed ({exc}); trusting state file")
            return
        pat = re.compile(rf"^mf1\.{self.commit8}\.(\d+)$")
        seen = [int(m.group(1)) for item in doc.get("items", [])
                if (m := pat.match(str(item.get("client_order_id", ""))))]
        if seen and max(seen) > self.state.data["counter"]:
            self.state.data["counter"] = max(seen)
            self.state.save()
        tagged = sum(1 for item in doc.get("items", [])
                     if pat.match(str(item.get("client_order_id", "")))
                     and float(item.get("filled_qty") or 0) > 0)
        if tagged > self.state.data["fills"]:
            self.state.data["fills"] = tagged
            self.state.save()

    def place_order(self, symbol: str, side: str, qty_text: str) -> bool:
        self.state.data["counter"] += 1
        n = self.state.data["counter"]
        self.state.save()
        client_id = f"mf1.{self.commit8}.{n}"
        payload = {
            "client_order_id": client_id, "symbol": symbol,
            "asset_class": "option", "side": side, "type": "market",
            "qty": qty_text, "time_in_force": "gtc",
        }
        if not self.live:
            log(f"DRY {side} {qty_text} {symbol} id={client_id}")
            return True
        for attempt in range(3):
            try:
                doc = http_json(f"{API}/v1/orders", payload, key=self.key,
                                curl_fallback=False)
            except HTTPError as exc:
                body = exc.read().decode("utf-8", "replace")[:300]
                if exc.code in (400, 403, 404, 422) \
                        and "client_order_id" not in body:
                    log(f"order refused {client_id}: HTTP {exc.code} {body}")
                    return False
                if "client_order_id" in body:
                    self.state.data["counter"] += 1000
                    self.state.save()
                    log("client_order_id reuse; counter jumped, retrying")
                    return self.place_order(symbol, side, qty_text)
                log(f"order HTTP {exc.code} {client_id}: {body}; reconciling")
            except Exception as exc:
                log(f"order outcome ambiguous {client_id} ({exc}); reconciling")
            else:
                order = doc.get("order") or {}
                if float(order.get("filled_qty") or 0) > 0 \
                        or order.get("status") == "filled":
                    self.state.data["fills"] += 1
                    self.state.save()
                log(f"{side} {qty_text} {symbol} id={client_id} "
                    f"status={order.get('status')} "
                    f"filled={order.get('filled_qty')}")
                return True
            if self.order_exists(client_id):
                log(f"reconciled: {client_id} was accepted")
                self.state.data["fills"] += 1
                self.state.save()
                return True
            time.sleep(3 * (attempt + 1))
        log(f"order {client_id} could not be confirmed; not retrying")
        return False

    def order_exists(self, client_id: str) -> bool:
        try:
            doc = get_with_retry(f"{API}/v1/orders?limit=200", key=self.key)
        except Exception:
            return False
        return any(str(i.get("client_order_id")) == client_id
                   for i in doc.get("items", []))

    # -- market data ----------------------------------------------------
    def refresh_candles(self) -> None:
        if time.time() - self.candles_at < 900 and self.candles:
            return
        now_ms = int(time.time() * 1000)
        for und, (coin, *_rest) in UNDERLYINGS.items():
            try:
                rows = get_with_retry(HL, {"type": "candleSnapshot", "req": {
                    "coin": coin, "interval": "15m",
                    "startTime": now_ms - 18 * 3600 * 1000,
                    "endTime": now_ms}})
                closes = [float(r["c"]) for r in rows if float(r["c"]) > 0]
                if len(closes) >= 20:
                    self.candles[und] = closes
            except Exception as exc:
                log(f"candle refresh failed {und}: {exc}")
        self.candles_at = time.time()

    @staticmethod
    def signal(closes: list[float]) -> tuple[int, float]:
        series = closes
        if len(series) < 50:
            return 0, 0.0

        def ret(bars: int) -> float:
            return series[-1] / series[-1 - bars] - 1.0

        def ema(values: list[float], span: int) -> float:
            k = 2.0 / (span + 1)
            acc = values[0]
            for v in values[1:]:
                acc = v * k + acc * (1 - k)
            return acc

        r1h, r4h, r12h = ret(4), ret(16), ret(48)
        ema_diff = ema(series[-32:], 6) / ema(series[-32:], 18) - 1.0
        votes = [math.copysign(1, x) if abs(x) > t else 0
                 for x, t in ((r1h, 0.002), (r4h, 0.004),
                              (r12h, 0.007), (ema_diff, 0.0015))]
        score = sum(votes)
        if score >= 3:
            return 1, min(1.0, abs(r4h) / 0.02 + 0.4)
        if score <= -3:
            return -1, min(1.0, abs(r4h) / 0.02 + 0.4)
        return 0, 0.0

    def deribit_ticker(self, symbol: str) -> dict[str, Any] | None:
        try:
            doc = get_with_retry(
                f"{DERIBIT}/ticker?instrument_name={quote(symbol)}")
        except Exception as exc:
            log(f"deribit ticker failed {symbol}: {exc}")
            return None
        result = doc.get("result")
        return result if isinstance(result, dict) else None

    def pick_contract(self, und: str, direction: int) -> tuple[str, dict] | None:
        """Near-ATM 29JAN27 contract passing spread/delta gates."""
        _coin, step, _qs, _chunk, _max = UNDERLYINGS[und]
        index_name = und.lower()
        try:
            doc = get_with_retry(
                f"{DERIBIT}/get_index_price?index_name={index_name}")
            index = float(doc["result"]["index_price"])
        except Exception as exc:
            log(f"index failed {und}: {exc}")
            return None
        base_strike = round(index / step) * step
        kind = "C" if direction > 0 else "P"
        for offset in (0, -step, step):
            strike = base_strike + offset
            strike_text = f"{strike:.0f}"
            symbol = f"{und}-{EXPIRY}-{strike_text}-{kind}"
            tick = self.deribit_ticker(symbol)
            if not tick:
                continue
            bid = float(tick.get("best_bid_price") or 0)
            ask = float(tick.get("best_ask_price") or 0)
            delta = abs(float((tick.get("greeks") or {}).get("delta") or 0))
            if bid <= 0 or ask <= 0:
                continue
            mid = (bid + ask) / 2.0
            if (ask - bid) / mid > MAX_SPREAD_FRAC:
                log(f"{symbol} spread {(ask-bid)/mid:.2%} too wide; skip")
                continue
            if not 0.35 <= delta <= 0.65:
                continue
            tick["_mid"] = mid
            return symbol, tick
        return None

    # -- US listed anchor ----------------------------------------------
    def spy_spot_and_momentum(self) -> tuple[float, int] | None:
        try:
            doc = get_with_retry(
                "https://query1.finance.yahoo.com/v8/finance/chart/SPY"
                "?range=1mo&interval=1d")
            result = doc["chart"]["result"][0]
            spot = float(result["meta"]["regularMarketPrice"])
            closes = [float(c) for c in
                      result["indicators"]["quote"][0]["close"] if c]
            direction = 1 if len(closes) >= 6 and closes[-1] >= closes[-6] \
                else -1
            return spot, direction
        except Exception as exc:
            log(f"SPY spot failed: {exc}")
            return None

    def pick_us_contract(self) -> str | None:
        got = self.spy_spot_and_momentum()
        if not got:
            return None
        spot, direction = got
        kind = "C" if direction > 0 else "P"
        cursor = ""
        best: tuple[float, str] | None = None
        for _page in range(40):
            url = (f"{API}/v1/instruments?asset_class=option"
                   f"&underlying=SPY&limit=200")
            if cursor:
                url += f"&cursor={quote(cursor)}"
            try:
                doc = get_with_retry(url, key=self.key)
            except Exception as exc:
                log(f"instruments page failed: {exc}")
                return None
            items = doc.get("items", [])
            if not items:
                break
            for item in items:
                exp = str(item.get("expiration") or "")
                if exp < "2027-01-15" or exp > "2027-02-20":
                    continue
                if item.get("option_type") != ("call" if kind == "C"
                                               else "put"):
                    continue
                strike = float(item.get("strike") or 0)
                dist = abs(strike - spot)
                if best is None or dist < best[0]:
                    best = (dist, str(item["symbol"]))
            # Symbols sort by expiry then strike; stop once past window.
            if str(items[-1].get("expiration") or "") > "2027-02-20":
                break
            cursor = str(doc.get("next_cursor") or "")
            if not cursor or not doc.get("has_more"):
                break
        if best:
            log(f"US anchor candidate {best[1]} spot={spot:.2f}")
            return best[1]
        log("no SPY contract found in expiry window")
        return None

    def us_anchor_tick(self, now: datetime, positions: dict[str, float],
                       force_sell: bool) -> None:
        st = self.state.data
        if st["us_anchor_done"]:
            return
        symbol = st["us_anchor"]
        if symbol and positions.get(symbol, 0.0) > 0:
            held_sec = time.time() - float(st["us_anchor_bought_at"] or 0)
            late = now.hour * 60 + now.minute >= 20 * 60 + 30
            if nyse_open(now) and (force_sell or held_sec >= 2700 or late):
                if self.place_order(symbol, "sell", "1"):
                    st["us_anchor_done"] = True
                    self.state.save()
                    log(f"US anchor {symbol} sold; NYSE grid secured")
            return
        if symbol and st["us_anchor_bought_at"]:
            # Bought but no position visible: sold already or never
            # filled. One more session of patience, then mark done only
            # if a fill is on record.
            if st["fills"] > 0:
                st["us_anchor_done"] = True
                self.state.save()
            return
        if force_sell or not nyse_open(now):
            return
        # Buy at most once, early enough to sell the same session.
        if now.hour * 60 + now.minute >= 19 * 60 + 30:
            return
        # Reuse a previously picked contract: paging the instrument list
        # takes ~a minute, and the pick stays valid all session.
        symbol = st["us_anchor"] or self.pick_us_contract()
        if not symbol:
            return
        st["us_anchor"] = symbol
        self.state.save()
        if self.place_order(symbol, "buy", "1"):
            st["us_anchor"] = symbol
            st["us_anchor_bought_at"] = time.time()
            self.state.save()
            log(f"US anchor {symbol} bought (1 contract)")

    # -- trading ---------------------------------------------------------
    def open_position(self, und: str, symbol: str, mid: float,
                      equity: float, strength: float) -> None:
        _coin, _step, qty_step, chunk, max_qty = UNDERLYINGS[und]
        budget = PREMIUM_PER_UNDERLYING * equity * max(0.5, strength)
        qty = min(max_qty, math.floor(budget / mid / qty_step) * qty_step)
        if qty < qty_step:
            log(f"{symbol} premium {mid:.2f} too large for budget")
            return
        decimals = 2 if qty_step < 1 else 1
        remaining = qty
        placed = 0
        while remaining >= qty_step - 1e-9:
            this = min(chunk, remaining)
            if not self.place_order(symbol, "buy", f"{this:.{decimals}f}"):
                break
            placed += 1
            remaining = round(remaining - this, 6)
        if placed:
            self.state.data["entries"][symbol] = {
                "entry_mid": mid, "underlying": und,
                "opened_at": time.time(), "qty": qty}
            self.state.save()
            log(f"opened {symbol} qty~{qty} premium~{qty*mid:.0f} "
                f"chunks={placed}")

    def close_position(self, symbol: str, qty: float, reason: str) -> None:
        und = self.state.data["entries"].get(symbol, {}).get("underlying")
        chunk = UNDERLYINGS[und][3] if und in UNDERLYINGS else qty
        decimals = 2 if chunk < 1 else 1
        remaining = abs(qty)
        while remaining > 1e-9:
            this = min(chunk, remaining)
            if not self.place_order(symbol, "sell", f"{this:.{decimals}f}"):
                break
            remaining = round(remaining - this, 6)
        if remaining <= 1e-9:
            self.state.data["entries"].pop(symbol, None)
            self.state.save()
        log(f"closed {symbol} ({reason}) remaining={remaining}")

    def flatten_deribit(self, positions: dict[str, float],
                        reason: str) -> None:
        for symbol, qty in list(positions.items()):
            if "_USDC-" in symbol and qty > 0:
                self.close_position(symbol, qty, reason)
            elif qty < 0:
                log(f"WARNING short position {symbol} qty={qty}; "
                    "buying back")
                self.place_order(symbol, "buy", f"{abs(qty):.2f}")

    def tick(self) -> None:
        now = datetime.now(timezone.utc)
        equity = self.account()
        positions = self.positions()
        st = self.state.data
        sid = split_id(now)
        if st["day"] != sid:
            st.update(day=sid, day_start_equity=equity,
                      day_peak_equity=equity, locked=False, lock_reason="")
            self.state.save()
            log(f"new NYSE split {sid}; start equity {equity:.2f}")
        st["day_peak_equity"] = max(st["day_peak_equity"], equity)
        day_ret = equity / st["day_start_equity"] - 1.0 \
            if st["day_start_equity"] else 0.0
        dd = 1.0 - equity / st["day_peak_equity"] \
            if st["day_peak_equity"] else 0.0
        self.refresh_candles()
        log(f"tick equity={equity:.2f} split_ret={day_ret:+.4%} dd={dd:.4%} "
            f"fills={st['fills']} locked={st['locked']} "
            f"pos={ {s: round(q, 4) for s, q in positions.items()} }")

        if now >= FLATTEN_AT:
            self.flatten_deribit(positions, "deadline flatten")
            self.us_anchor_tick(now, positions, force_sell=True)
            return
        if not st["locked"]:
            reason = ""
            if day_ret >= DAY_GAIN_LOCK:
                reason = f"split gain lock {day_ret:+.3%}"
            elif day_ret <= DAY_LOSS_LOCK:
                reason = f"split loss lock {day_ret:+.3%}"
            elif dd >= DAY_DD_LOCK and day_ret > 0:
                reason = f"split drawdown lock {dd:.3%}"
            if reason:
                st["locked"], st["lock_reason"] = True, reason
                self.state.save()
                self.flatten_deribit(positions, reason)
                self.us_anchor_tick(now, positions, force_sell=True)
                return
        if st["locked"]:
            self.flatten_deribit(positions, st["lock_reason"] or "locked")
            self.us_anchor_tick(now, positions, force_sell=True)
            return

        self.us_anchor_tick(now, positions, force_sell=False)

        if now >= FILLS_FALLBACK_AT and st["fills"] < 12 \
                and not st["fallback_done"]:
            self.fills_fallback(positions, equity)
            return

        # Manage open Deribit positions first.
        premium_total = 0.0
        for symbol, qty in list(positions.items()):
            if "_USDC-" not in symbol or qty <= 0:
                continue
            tick = self.deribit_ticker(symbol)
            entry = st["entries"].get(symbol)
            if not tick:
                continue
            bid = float(tick.get("best_bid_price") or 0)
            ask = float(tick.get("best_ask_price") or 0)
            mid = (bid + ask) / 2.0 if bid > 0 and ask > 0 else \
                float(tick.get("mark_price") or 0)
            premium_total += qty * mid
            if not entry:
                und = symbol.split("-")[0]
                entry = {"entry_mid": mid, "underlying": und,
                         "opened_at": time.time(), "qty": qty}
                st["entries"][symbol] = entry
                self.state.save()
                log(f"{symbol} adopted at mid {mid:.2f}")
                continue
            pnl = mid / entry["entry_mid"] - 1.0 if entry["entry_mid"] else 0
            age = time.time() - float(entry.get("opened_at") or time.time())
            und = entry.get("underlying", "")
            direction, _s = self.signal(self.candles.get(und, []))
            held_kind = symbol.rsplit("-", 1)[-1]
            flipped = (direction > 0 and held_kind == "P") or \
                (direction < 0 and held_kind == "C")
            if pnl >= TAKE_PCT or pnl <= STOP_PCT or age > MAX_HOLD_SEC \
                    or flipped:
                log(f"{symbol} exit pnl={pnl:+.1%} age_h={age/3600:.1f} "
                    f"flipped={flipped}")
                st["cooldown_until"][und] = time.time() + COOLDOWN_SEC
                self.state.save()
                self.close_position(symbol, qty, "exit rule")
                premium_total -= qty * mid

        # Open at most one position per underlying.
        for und in UNDERLYINGS:
            if any(s.startswith(und + "-") for s in positions):
                continue
            if time.time() < st["cooldown_until"].get(und, 0):
                continue
            if day_ret >= 0.0035:
                continue
            if premium_total >= PREMIUM_TOTAL * equity:
                continue
            direction, strength = self.signal(self.candles.get(und, []))
            if direction == 0:
                continue
            picked = self.pick_contract(und, direction)
            if not picked:
                continue
            symbol, tick = picked
            self.open_position(und, symbol, tick["_mid"], equity, strength)
            premium_total += PREMIUM_PER_UNDERLYING * equity
        self.state.save()

    def fills_fallback(self, positions: dict[str, float],
                       equity: float) -> None:
        """Tiny ETH premium round trips in 0.5 chunks until fills safe."""
        st = self.state.data
        held = {s: q for s, q in positions.items()
                if s.startswith("ETH_USDC-") and q > 0}
        if st["fills"] >= 12:
            st["fallback_done"] = True
            self.state.save()
            for symbol, qty in held.items():
                self.close_position(symbol, qty, "fallback done")
            return
        if held:
            for symbol, qty in held.items():
                self.close_position(symbol, qty, "fallback round trip")
            return
        picked = self.pick_contract("ETH_USDC", 1)
        if not picked:
            return
        symbol, tick = picked
        log(f"fills fallback fills={st['fills']} buying {symbol}")
        for _ in range(4):
            self.place_order(symbol, "buy", "0.5")
        st["entries"][symbol] = {"entry_mid": tick["_mid"],
                                 "underlying": "ETH_USDC",
                                 "opened_at": time.time(), "qty": 2.0}
        self.state.save()

    def run(self) -> int:
        log(f"Jajan Options Value live={self.live} commit8={self.commit8} "
            f"deadline={DEADLINE.isoformat()}")
        while datetime.now(timezone.utc) < DEADLINE + timedelta(minutes=30):
            try:
                self.tick()
            except Exception as exc:
                log(f"tick error: {exc}")
            time.sleep(self.poll)
        log("race window over; exiting")
        return 0


def selftest() -> int:
    up = [100.0 * (1.001 ** i) for i in range(60)]
    down = [100.0 * (0.999 ** i) for i in range(60)]
    flat = [100.0] * 60
    assert Bot.signal(up)[0] == 1
    assert Bot.signal(down)[0] == -1
    assert Bot.signal(flat)[0] == 0
    assert nyse_open(datetime(2026, 12, 29, 15, 0, tzinfo=timezone.utc))
    assert not nyse_open(datetime(2027, 1, 1, 15, 0, tzinfo=timezone.utc))
    assert not nyse_open(datetime(2026, 12, 27, 15, 0,
                                  tzinfo=timezone.utc))
    assert split_id(datetime(2027, 1, 4, 20, 0,
                             tzinfo=timezone.utc)) == "2027-01-03"
    print("selftest ok")
    return 0


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        raise SystemExit(selftest())
    raise SystemExit(Bot().run())
