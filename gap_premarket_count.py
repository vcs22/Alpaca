#!/usr/bin/env python3
"""Gap + premarket-volume historical count (stage 1, free Alpaca route).

Counts, over the past N years, stock-days meeting:
  - premarket gap >= +3% vs prior close, measured at 09:25 ET
    (蝦餃 definition: 09:25 NBBO midpoint; this script uses the last
    minute close before 09:25 as proxy until free historical NBBO
    availability is verified, and also records the 09:30 variant), and
  - premarket volume (04:00-09:25 ET) >= 10% of the prior 20-day average
    daily volume, with a 5% sensitivity output alongside.

Results are broken down by liquidity tier (20-day average dollar volume
>$1B / >500M / >200M, from universe_count.py output): stock-days, trading
days with at least one candidate, and the median/distribution of daily
candidate counts. Gap-down days are counted separately.

Method: daily bars prefilter candidate stock-days (broad net: open gap
or intraday high reaching the threshold), then 1-minute SIP bars are
pulled only for candidates' premarket windows. Thresholds are parameters
because 蝦餃 has not confirmed them yet; defaults are the agreed starting
point, not frozen spec.

Free-tier notes:
- Alpaca Basic historical SIP minute bars go back to 2016; the latest
  15 minutes are excluded on the free plan (irrelevant for history).
- Credentials are read from environment variables only
  (ALPACA_API_KEY_ID / ALPACA_API_SECRET_KEY). Never paste them into
  chat or commit them.
- Whether Alpaca daily-bar volume includes extended-hours trades must
  be confirmed and stated with the results; it affects the 20-day
  average-volume denominator.

Usage (direct, key pair on this machine):
    ALPACA_API_KEY_ID=... ALPACA_API_SECRET_KEY=... \
        python3 gap_premarket_count.py --universe universe_count.csv

Usage (proxy, key pair stays in the proxy's secrets; see worker.js):
    ALPACA_PROXY_HOST=alpaca-proxy.<account>.workers.dev \
        python3 gap_premarket_count.py --universe universe_count.csv
    In Muse the single proxy token comes from the Secure Vault
    custom connector `custom.alpaca-proxy` as a surrogate; it is never
    read from chat, a file, or (except for local manual testing with
    ALPACA_PROXY_TOKEN) an environment variable.

Offline logic check (synthetic data, no network):
    python3 gap_premarket_count.py --mock
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import date, datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
DATA_BASE = "https://data.alpaca.markets"
TIERS = [(1_000_000_000, ">1000M"), (500_000_000, ">500M"),
         (200_000_000, ">200M")]


def tier_of(avg_dollar_volume: float) -> str | None:
    for threshold, label in TIERS:
        if avg_dollar_volume > threshold:
            return label
    return None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Authenticated requests must never follow a redirect to another host."""

    def redirect_request(self, *args, **kwargs):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)
_HOST_RE = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?"
                      r"(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$")


class AlpacaClient:
    """Direct mode (key pair) or proxy mode (single bearer token).

    Proxy mode talks only to https://<proxy_host> with the same two
    read-only data paths; the proxy (worker.js) holds the Alpaca key
    pair and enforces the allowlist server-side.
    """

    def __init__(self, key_id: str | None = None, secret: str | None = None,
                 min_interval_s: float = 0.35, feed: str = "sip",
                 proxy_host: str | None = None):
        if proxy_host:
            host = proxy_host.strip().lower()
            if not _HOST_RE.match(host):
                raise ValueError(
                    "ALPACA_PROXY_HOST must be a bare hostname, "
                    "e.g. alpaca-proxy.<account>.workers.dev")
            self.proxy_host = host
            self.base = f"https://{host}"
        elif key_id and secret:
            self.proxy_host = None
            self.base = DATA_BASE
        else:
            raise ValueError("need proxy_host or key_id+secret")
        self.key_id = key_id
        self.secret = secret
        self.feed = feed
        self.adjustment = "split"
        self.min_interval_s = min_interval_s
        self._last_call = 0.0

    def _make_request(self, url: str) -> urllib.request.Request:
        if not self.proxy_host:
            return urllib.request.Request(url, headers={
                "APCA-API-KEY-ID": self.key_id,
                "APCA-API-SECRET-KEY": self.secret,
            })
        req = urllib.request.Request(url, headers={
            "accept": "application/json",
        })
        # Local manual testing only; in Muse the token is a Secure
        # Vault surrogate and never appears in the environment.
        token = os.environ.get("ALPACA_PROXY_TOKEN")
        if token:
            req.add_header("Authorization", f"Bearer {token}")
            return req
        sys.path.insert(
            0, "/opt/muse/skills/custom-connector-setup/bin")
        from dynamic_credentials import add_surrogate_to_request
        add_surrogate_to_request(req, "custom.alpaca-proxy",
                                 allowed_hosts=[self.proxy_host])
        return req

    def bars(self, symbols: list[str], timeframe: str,
             start: str, end: str) -> dict[str, list[dict]]:
        """All bars for symbols in [start, end], following pagination."""
        out: dict[str, list[dict]] = defaultdict(list)
        page_token = None
        while True:
            wait = self.min_interval_s - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            params = {
                "symbols": ",".join(symbols),
                "timeframe": timeframe,
                "start": start,
                "end": end,
                "adjustment": "split",
                "feed": self.feed,
                "limit": 10000,
            }
            if page_token:
                params["page_token"] = page_token
            url = f"{self.base}/v2/stocks/bars?" + urllib.parse.urlencode(params)
            req = self._make_request(url)
            # Retry transient failures (429 / 5xx) with backoff so a
            # multi-year run does not die on one rate-limit response.
            for attempt in range(6):
                self._last_call = time.monotonic()
                try:
                    with _OPENER.open(req, timeout=60) as resp:
                        payload = json.loads(resp.read().decode("utf-8"))
                    break
                except urllib.error.HTTPError as exc:
                    if exc.code != 429 and exc.code < 500:
                        raise
                    if attempt == 5:
                        raise
                    delay = min(60, 2 ** attempt * 2)
                    print(f"  HTTP {exc.code}, retrying in {delay}s",
                          file=sys.stderr)
                    time.sleep(delay)
            for symbol, rows in (payload.get("bars") or {}).items():
                out[symbol].extend(rows)
            page_token = payload.get("next_page_token")
            if not page_token:
                return dict(out)


    def quotes(self, symbols: list[str], start: str, end: str):
        """Historical NBBO quotes, explicit feed (蝦餃 SIP reminder)."""
        out: dict[str, list[dict]] = defaultdict(list)
        page_token = None
        while True:
            wait = self.min_interval_s - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            params = {"symbols": ",".join(symbols), "start": start,
                      "end": end, "feed": self.feed, "limit": 10000}
            if page_token:
                params["page_token"] = page_token
            url = f"{self.base}/v2/stocks/quotes?" + \
                urllib.parse.urlencode(params)
            req = self._make_request(url)
            for attempt in range(6):
                self._last_call = time.monotonic()
                try:
                    with _OPENER.open(req, timeout=60) as resp:
                        payload = json.loads(resp.read().decode("utf-8"))
                    break
                except urllib.error.HTTPError as exc:
                    if exc.code != 429 and exc.code < 500:
                        raise
                    if attempt == 5:
                        raise
                    time.sleep(min(60, 2 ** attempt * 2))
            for symbol, rows in (payload.get("quotes") or {}).items():
                out[symbol].extend(rows)
            page_token = payload.get("next_page_token")
            if not page_token:
                return dict(out)


def load_universe(path: str) -> dict[str, dict]:
    universe = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            avg = float(row["avg_dollar_volume_20d"])
            tier = tier_of(avg)
            if tier:
                universe[row["ticker"]] = {
                    "type": row.get("type", ""),
                    "avg_dollar_volume_20d": avg,
                    "tier": tier,
                }
    return universe


def find_candidates(daily, prefilter_threshold, all_days=False):
    """Broad-net candidate stock-days from daily bars.

    A day is a candidate if the open gapped by the prefilter threshold or
    the high reached it. The prefilter threshold defaults below the
    formal gap threshold so a premarket gap that faded before the open
    is not missed; the precise premarket gap is measured later from
    minute bars and the formal threshold applied there. Also yields
    gap-down candidates symmetrically. Each candidate carries the prior
    close and prior-20-day average volume (excluding the day itself).
    """
    candidates = []
    for symbol, rows in daily.items():
        rows = sorted(rows, key=lambda r: r["t"])
        volumes = [r["v"] for r in rows]
        for i in range(20, len(rows)):
            prev_close = rows[i - 1]["c"]
            if not prev_close:
                continue
            avg_vol_20 = sum(volumes[i - 20:i]) / 20
            median_vol_20 = statistics.median(volumes[i - 20:i])
            open_gap = rows[i]["o"] / prev_close - 1
            high_gap = rows[i]["h"] / prev_close - 1
            low_gap = rows[i]["l"] / prev_close - 1
            day = rows[i]["t"][:10]
            # Both directions independently (a day can gap up
            # premarket and still print a low intraday low).
            # Volume-assisted inclusion: a faded premarket gap with
            # heavy total volume is kept even if open/high missed
            # the price prefilter. Residual漏 quantified by an
            # --prefilter-all-days validation run on a subset.
            vol_ratio = rows[i]["v"] / avg_vol_20 if avg_vol_20 else 0
            up = (all_days or open_gap >= prefilter_threshold
                  or high_gap >= prefilter_threshold
                  or (vol_ratio >= 1.0 and open_gap > 0))
            down = (all_days or open_gap <= -prefilter_threshold
                    or low_gap <= -prefilter_threshold
                    or (vol_ratio >= 1.0 and open_gap < 0))
            for direction, keep in (("up", up), ("down", down)):
                if keep:
                    candidates.append({
                        "symbol": symbol, "date": day,
                        "direction": direction,
                        "prev_close": prev_close,
                        "avg_vol_20": avg_vol_20,
                        "median_vol_20": median_vol_20})
    return candidates


def measure_premarket(client: AlpacaClient, candidates: list[dict],
                      cache_path: str = "gap_premarket_cache.json",
                      use_nbbo: bool = False):
    """Attach premarket volume and last premarket price to candidates.

    Primary measurement follows 蝦餃's definition: minute bars in
    [04:00, 09:25) ET, gap from the last close before 09:25 (proxy for
    the 09:25 NBBO midpoint). The [04:00, 09:30) variant is recorded
    alongside as sensitivity. Timestamps are filtered explicitly rather
    than trusting the API's end bound. Measurements
    are cached per (date, symbol) so an interrupted multi-year run can
    resume without re-pulling finished days.
    """
    cache: dict[str, dict] = {}
    if os.path.exists(cache_path):
        try:
            with open(cache_path, encoding="utf-8") as fh:
                cache = json.load(fh)
        except (json.JSONDecodeError, OSError) as exc:
            print(f"Cache unreadable ({exc}); starting fresh.",
                  file=sys.stderr)
            cache = {}
    by_date: dict[str, list[dict]] = defaultdict(list)
    for cand in candidates:
        by_date[cand["date"]].append(cand)
    for day, group in sorted(by_date.items()):
        d = date.fromisoformat(day)
        window_start = datetime.combine(d, dtime(4, 0), ET)
        window_end = datetime.combine(d, dtime(9, 30), ET)
        primary_end = datetime.combine(d, dtime(9, 25), ET)
        todo = [c for c in group
                if "premarket_volume_0930" not in
                cache.get(f"{client.feed}|{getattr(client, "adjustment", "split")}|v2|{day}|{c['symbol']}", {})
                or (use_nbbo and cache.get(
                    f"{client.feed}|{getattr(client, "adjustment", "split")}|v2|{day}|{c['symbol']}", {}).get(
                    "nbbo_missing_reason", "not-queried")
                    == "not-queried")]
        if todo:
            symbols = sorted({c["symbol"] for c in todo})
            minute = client.bars(symbols, "1Min",
                                 window_start.isoformat(),
                                 window_end.isoformat())
            quotes = {}
            if use_nbbo:
                # 蝦餃 NBBO rule: quote within 60s before 09:25 ET,
                # spread <= 0.1% of price, else missing/proxy only.
                quotes = client.quotes(
                    symbols,
                    (primary_end - timedelta(seconds=60)).isoformat(),
                    primary_end.isoformat())
            for symbol in symbols:
                rows = []
                for row in minute.get(symbol, []):
                    ts = datetime.fromisoformat(
                        row["t"].replace("Z", "+00:00")).astimezone(ET)
                    if window_start <= ts < window_end:
                        rows.append((ts, row))
                rows.sort(key=lambda pair: pair[0])
                primary = [(ts, r) for ts, r in rows if ts < primary_end]
                nbbo_mid, nbbo_reason = None, "not-queried"
                if use_nbbo:
                    valid = []
                    for q in quotes.get(symbol, []):
                        ts = datetime.fromisoformat(
                            q["t"].replace("Z", "+00:00")).astimezone(ET)
                        bid, ask = q.get("bp"), q.get("ap")
                        if (primary_end - timedelta(seconds=60) <= ts
                                < primary_end and bid and ask
                                and ask >= bid):
                            mid = (bid + ask) / 2
                            if (ask - bid) / mid <= 0.001:
                                valid.append((ts, mid))
                    if valid:
                        nbbo_mid = max(valid)[1]
                        nbbo_reason = ""
                    else:
                        nbbo_reason = "no-valid-quote-60s-spread-0.1pct"
                cache[f"{client.feed}|{getattr(client, "adjustment", "split")}|v2|{day}|{symbol}"] = {
                    "nbbo_mid": nbbo_mid,
                    "nbbo_missing_reason": nbbo_reason,
                    "premarket_volume": sum(r["v"] for _, r in primary),
                    "premarket_last": (primary[-1][1]["c"]
                                       if primary else None),
                    "premarket_volume_0930": sum(r["v"] for _, r in rows),
                    "premarket_last_0930": (rows[-1][1]["c"]
                                            if rows else None),
                }
            # Atomic write: temp file + rename, so a crash mid-write
            # cannot corrupt the cache.
            tmp_path = cache_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(cache, fh)
            os.replace(tmp_path, cache_path)
        for cand in group:
            measured = cache[f"{client.feed}|{getattr(client, "adjustment", "split")}|v2|{day}|{cand['symbol']}"]
            cand["premarket_volume"] = measured["premarket_volume"]
            cand["premarket_last"] = measured["premarket_last"]
            cand["premarket_volume_0930"] = measured["premarket_volume_0930"]
            cand["premarket_last_0930"] = measured["premarket_last_0930"]
            cand["nbbo_mid"] = measured.get("nbbo_mid")
            cand["nbbo_missing_reason"] = measured.get(
                "nbbo_missing_reason", "not-queried")
    return candidates


def summarise(candidates, universe, gap_threshold, ratios):
    summary = {}
    for direction in ("up", "down"):
        for ratio in ratios:
            key = f"{direction}_gap>={gap_threshold:.0%}_pmvol>={ratio:.0%}"
            per_tier = {}
            for _, label in TIERS:
                hits = [
                    c for c in candidates
                    if c["direction"] == direction
                    and universe[c["symbol"]]["tier"] == label
                    and c.get("premarket_last")
                    and abs(c["premarket_last"] / c["prev_close"] - 1)
                        >= gap_threshold
                    and (c["premarket_last"] > c["prev_close"])
                        == (direction == "up")
                    and c["premarket_volume"] >= ratio * c["avg_vol_20"]
                ]
                # Higher tiers are subsets; report cumulative tiers too.
                per_tier[label] = hits
            cumulative = {}
            running: list[dict] = []
            for _, label in TIERS:
                running = running + per_tier[label]
                by_day: dict[str, int] = defaultdict(int)
                for hit in running:
                    by_day[hit["date"]] += 1
                daily_counts = sorted(by_day.values())
                by_symbol: dict[str, int] = defaultdict(int)
                for hit in running:
                    by_symbol[hit["symbol"]] += 1
                cumulative[label] = {
                    "stock_days": len(running),
                    "distinct_symbols": len(by_symbol),
                    "max_repeats_one_symbol": max(
                        by_symbol.values(), default=0),
                    "symbols_with_5plus_hits": sum(
                        1 for n in by_symbol.values() if n >= 5),
                    "trading_days_with_candidate": len(by_day),
                    "median_candidates_per_active_day": (
                        statistics.median(daily_counts) if daily_counts else 0
                    ),
                    "max_candidates_in_a_day": max(daily_counts, default=0),
                }
            summary[key] = cumulative
    return summary


def run_mock():
    """Synthetic check of candidate finding + summarising, no network."""
    universe = {
        "AAA": {"type": "CS", "avg_dollar_volume_20d": 2e9, "tier": ">1000M"},
        "BBB": {"type": "CS", "avg_dollar_volume_20d": 3e8, "tier": ">200M"},
    }
    daily = {}
    for symbol in universe:
        rows = []
        for i in range(30):
            rows.append({
                "t": f"2026-11-{i + 1:02d}T05:00:00Z",
                "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.0, "v": 1_000_000,
            })
        # Day 25: gap up 5% open.
        rows[24].update({"o": 105.0, "h": 106.0, "c": 105.0})
        daily[symbol] = rows
    candidates = find_candidates(daily, 0.02)
    for cand in candidates:
        cand["premarket_volume"] = 200_000  # 20% of avg volume
        cand["premarket_last"] = 104.0      # +4% premarket gap
    summary = summarise(candidates, universe, 0.03, [0.10, 0.05])
    print(json.dumps(summary, indent=2))
    assert summary["up_gap>=3%_pmvol>=10%"][">1000M"]["stock_days"] == 1
    assert summary["up_gap>=3%_pmvol>=10%"][">200M"]["stock_days"] == 2

    # Boundary check: primary window is [04:00, 09:25) ET; the 09:25
    # and 09:29 minutes count only in the 09:30 sensitivity variant,
    # and the 09:30 opening minute counts in neither.
    class FakeClient:
        feed = "sip"
        def bars(self, symbols, timeframe, start, end):
            return {symbols[0]: [
                {"t": "2026-11-25T14:24:00Z", "c": 104.0, "v": 100},
                {"t": "2026-11-25T14:25:00Z", "c": 105.0, "v": 50},
                {"t": "2026-11-25T14:29:00Z", "c": 106.0, "v": 25},
                {"t": "2026-11-25T14:30:00Z", "c": 110.0, "v": 999_999},
            ]}

    probe = [{"symbol": "AAA", "date": "2026-11-25", "direction": "up",
              "prev_close": 100.0, "avg_vol_20": 1_000_000}]
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        measured = measure_premarket(
            FakeClient(), probe, cache_path=f"{tmp}/cache.json")
    assert measured[0]["premarket_volume"] == 100, measured
    assert measured[0]["premarket_last"] == 104.0, measured
    assert measured[0]["premarket_volume_0930"] == 175, measured
    assert measured[0]["premarket_last_0930"] == 106.0, measured
    print("mock OK")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--universe", default="universe_count.csv")
    parser.add_argument("--years", type=float, default=3.0)
    parser.add_argument("--gap", type=float, default=0.03,
                        help="premarket gap threshold (default 0.03)")
    parser.add_argument("--prefilter-gap", type=float, default=None,
                        help="daily-bar prefilter threshold; default is "
                             "gap minus 2pp plus volume-assisted inclusion "
                             "not missed")
    parser.add_argument("--ratios", default="0.10,0.05",
                        help="premarket volume ratios to report")
    parser.add_argument("--out", default="gap_premarket_count.json")
    parser.add_argument("--csv", default="gap_premarket_candidates.csv")
    parser.add_argument("--feed", default="sip",
                        help="data feed; main count requires sip")
    parser.add_argument("--allow-non-sip", action="store_true",
                        help="sensitivity only: allow non-SIP feed, "
                             "output marked invalid for main count")
    parser.add_argument("--prefilter-all-days", action="store_true",
                        help="validation mode: measure every stock-day "
                             "to quantify prefilter漏 on a subset")
    parser.add_argument("--nbbo", action="store_true",
                        help="09:25 NBBO midpoint main definition "
                             "(60s quote, spread<=0.1%%); invalid "
                             "quotes go to proxy sensitivity only")
    parser.add_argument("--mock", action="store_true")
    args = parser.parse_args()

    if args.mock:
        run_mock()
        return 0

    proxy_host = os.environ.get("ALPACA_PROXY_HOST")
    key_id = os.environ.get("ALPACA_API_KEY_ID")
    secret = os.environ.get("ALPACA_API_SECRET_KEY")
    if not proxy_host and (not key_id or not secret):
        print("Set ALPACA_PROXY_HOST (proxy mode) or "
              "ALPACA_API_KEY_ID / ALPACA_API_SECRET_KEY (direct mode).",
              file=sys.stderr)
        return 2

    if args.feed != "sip" and not args.allow_non_sip:
        print(f"feed={args.feed} refused for main count: premarket "
              "volume/NBBO require SIP consolidated tape. Use "
              "--allow-non-sip only for labelled sensitivity.",
              file=sys.stderr)
        return 2
    universe = load_universe(args.universe)
    print(f"Universe >$200M: {len(universe)} symbols", file=sys.stderr)
    try:
        client = AlpacaClient(key_id, secret, feed=args.feed,
                              proxy_host=proxy_host)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(f"Data route: {'proxy ' + proxy_host if proxy_host else 'direct'}",
          file=sys.stderr)

    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=int(args.years * 365) + 40)
    daily: dict[str, list[dict]] = {}
    symbols = sorted(universe)
    for i in range(0, len(symbols), 100):
        batch = symbols[i:i + 100]
        daily.update(client.bars(batch, "1Day", start.isoformat(),
                                 end.isoformat()))
        print(f"  daily bars {min(i + 100, len(symbols))}/{len(symbols)}",
              file=sys.stderr)

    prefilter = (args.prefilter_gap if args.prefilter_gap is not None
                 else max(0.0, args.gap - 0.02))
    print(f"Prefilter threshold: {prefilter:.2%} "
          f"(formal gap threshold {args.gap:.2%})", file=sys.stderr)
    candidates = find_candidates(daily, prefilter,
                                 args.prefilter_all_days)
    print(f"Candidate stock-days (broad net): {len(candidates)}",
          file=sys.stderr)
    candidates = measure_premarket(client, candidates,
                                   use_nbbo=args.nbbo)

    ratios = [float(r) for r in args.ratios.split(",")]
    nbbo_coverage = None
    proxy_summary = None
    if args.nbbo:
        valid = sum(1 for c in candidates if c.get("nbbo_mid"))
        hits = [c for c in candidates if c["direction"] == "up"
                and c.get("premarket_last")
                and c["premarket_last"] / c["prev_close"] - 1 >= args.gap
                and c["premarket_volume"] >= 0.10 * c["avg_vol_20"]]
        nbbo_coverage = {
            "prefilter_candidates": round(valid / len(candidates), 4)
            if candidates else 0,
            "proxy_hits_up_gap10pct": round(
                sum(1 for c in hits if c.get("nbbo_mid")) / len(hits), 4)
            if hits else None,
            "proxy_hits_count": len(hits),
        }
        proxy_summary = summarise(candidates, universe, args.gap, ratios)
        for cand in candidates:
            cand["premarket_last"], cand["_proxy_last"] = (
                cand.get("nbbo_mid"), cand["premarket_last"])
        summary = summarise(candidates, universe, args.gap, ratios)
        for cand in candidates:
            cand["premarket_last"] = cand.pop("_proxy_last")
    else:
        summary = summarise(candidates, universe, args.gap, ratios)
    # Sensitivity: 20-day median volume as denominator (蝦餃 request),
    # reported separately, never mixed into the primary count.
    for cand in candidates:
        cand["avg_vol_20"], cand["_mean_vol_20"] = (
            cand["median_vol_20"], cand["avg_vol_20"])
    median_summary = summarise(candidates, universe, args.gap, ratios)
    for cand in candidates:
        cand["avg_vol_20"] = cand.pop("_mean_vol_20")
    # Sensitivity: 09:30 window variant summary (蝦餃 comparison).
    for cand in candidates:
        cand["premarket_last"], cand["_last_0925"] = (
            cand.get("premarket_last_0930"), cand["premarket_last"])
        cand["premarket_volume"], cand["_vol_0925"] = (
            cand.get("premarket_volume_0930") or 0, cand["premarket_volume"])
    summary_0930 = summarise(candidates, universe, args.gap, ratios)
    for cand in candidates:
        cand["premarket_last"] = cand.pop("_last_0925")
        cand["premarket_volume"] = cand.pop("_vol_0925")
    output = {
        "purpose": "gap + premarket volume historical count (stage 1)",
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "gap_threshold": args.gap,
        "prefilter_gap_threshold": prefilter,
        "premarket_volume_ratios": ratios,
        "premarket_window_et": "04:00-09:25 (primary, 蝦餃 definition); "
                               "04:00-09:30 recorded as sensitivity",
        "gap_reference": "last minute close before 09:25 ET vs prior "
                         "close (proxy for 09:25 NBBO midpoint; verify "
                         "free historical NBBO in the validation run)",
        "summary": summary,
        "summary_median_denominator_sensitivity": median_summary,
        "summary_0930_window_sensitivity": summary_0930,
        "feed": args.feed,
        "feed_valid_for_main_count": args.feed == "sip",
        "nbbo_main_definition": args.nbbo,
        "nbbo_coverage": nbbo_coverage,
        "summary_proxy_sensitivity": proxy_summary,
        "sensitivity_price_basis": ("median/0930 sensitivities use "
                                    "proxy last-close, not NBBO"
                                    if args.nbbo else "proxy last-close"),
        "caveats": [
            "Universe tiers come from the current universe_count output; "
            "applying today's liquidity tiers to past years is an "
            "approximation, not point-in-time membership.",
            "Daily-bar prefilter is a broad net; final gap uses the last "
            "minute close before 09:25 ET vs prior close (NBBO midpoint "
            "proxy until free historical quotes are verified).",
            "Earnings/non-earnings catalyst split is not included yet: "
            "no verified free historical earnings calendar; tag manually "
            "on the candidate sample or add a source later.",
            "Candidate counts are a preliminary sample-size estimate, "
            "not a formal backtest; report source, premarket coverage, "
            "missing rate and survivorship bias with results.",
            "Confirm whether Alpaca daily volume includes extended hours; "
            "it affects the 20-day average-volume denominator.",
            "Free Alpaca historical SIP excludes the latest 15 minutes; "
            "no effect on historical counting.",
        ],
    }
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(output, fh, indent=2)
    with open(args.csv, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["date", "symbol", "tier", "direction", "prev_close",
                         "premarket_last", "premarket_gap_pct",
                         "premarket_volume", "avg_vol_20", "median_vol_20",
                         "pmvol_ratio", "premarket_last_0930",
                         "premarket_volume_0930", "nbbo_mid",
                         "nbbo_gap_pct", "nbbo_missing_reason",
                         "gap_basis"])
        for c in sorted(candidates, key=lambda x: (x["date"], x["symbol"])):
            if not c.get("premarket_last"):
                continue
            writer.writerow([
                c["date"], c["symbol"], universe[c["symbol"]]["tier"],
                c["direction"], c["prev_close"], c["premarket_last"],
                round((c["premarket_last"] / c["prev_close"] - 1) * 100, 4),
                c["premarket_volume"], round(c["avg_vol_20"]),
                round(c["median_vol_20"]),
                round(c["premarket_volume"] / c["avg_vol_20"], 6),
                c.get("premarket_last_0930"),
                c.get("premarket_volume_0930"),
                c.get("nbbo_mid"),
                (round((c["nbbo_mid"] / c["prev_close"] - 1) * 100, 4)
                 if c.get("nbbo_mid") else ""),
                c.get("nbbo_missing_reason", "not-queried"),
                "nbbo" if c.get("nbbo_mid") else "proxy",
            ])
    print(json.dumps(summary, indent=2))
    print(f"Wrote {args.out} and {args.csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
