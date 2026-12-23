#!/usr/bin/env python3
"""
measure_persistent.py — measure latency over a KEPT-ALIVE TCP/TLS session.

This is what your trading bot will actually pay per order if it uses
httpx.Client / aiohttp / requests.Session (persistent HTTP/2 or keep-alive).
"""

import time
import statistics
import argparse
import sys
import httpx


VENUES = {
    "binance": "https://api.binance.com/api/v3/time",
    "bybit":   "https://api.bybit.com/v5/market/time",
    "okx":     "https://www.okx.com/api/v5/public/time",
    "bingx":   "https://open-api.bingx.com/openApi/swap/v2/server/time",
    "htx":     "https://api.huobi.pro/v1/common/timestamp",
}


def measure(client, url, rounds, interval):
    rtts = []
    fails = 0
    # warmup — establish connection, TLS session
    try:
        client.get(url, timeout=3.0)
    except Exception as e:
        print(f"    warmup failed: {e}")
        return [], rounds

    for _ in range(rounds):
        try:
            start = time.perf_counter()
            r = client.get(url, timeout=3.0)
            elapsed = (time.perf_counter() - start) * 1000
            rtts.append(elapsed)
        except Exception:
            fails += 1
        time.sleep(interval)
    return rtts, fails


def stats(rtts):
    if not rtts:
        return None
    s = sorted(rtts)
    n = len(s)
    def pct(p):
        return s[min(int(n * p / 100), n - 1)]
    return {
        "n": n, "min": s[0],
        "p50": pct(50), "p90": pct(90), "p99": pct(99),
        "max": s[-1], "mean": statistics.mean(s),
        "std": statistics.stdev(s) if n > 1 else 0,
    }


def fmt(st):
    if not st:
        return "no data"
    return (f"n={st['n']:3d}  p50={st['p50']:6.1f}  p90={st['p90']:6.1f}  "
            f"p99={st['p99']:6.1f}  max={st['max']:6.1f}  "
            f"mean={st['mean']:6.1f}  std={st['std']:5.1f}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=100)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--venues", default="binance,bybit,okx,bingx,htx")
    args = parser.parse_args()

    venues = [v.strip() for v in args.venues.split(",") if v.strip()]
    print(f"Persistent connection latency test, rounds={args.rounds}")
    print()

    # Один httpx.Client на весь прогон → keep-alive pool переиспользует соединения
    with httpx.Client(http2=True, timeout=5.0,
                      headers={"User-Agent": "latency-measure/1.0"}) as client:
        for name in venues:
            if name not in VENUES:
                print(f"Unknown venue: {name}")
                continue
            print(f"=== {name.upper()} ===")
            rtts, fails = measure(client, VENUES[name], args.rounds, args.interval)
            print(f"  {fmt(stats(rtts))}  fails={fails}/{args.rounds}")
            print()


if __name__ == "__main__":
    main()