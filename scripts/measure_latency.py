#!/usr/bin/env python3
"""
measure_latency.py — baseline latency measurement from Moscow to exchange APIs.

Measures ICMP ping, TCP connect, and REST RTT for each venue.
No external dependencies — uses stdlib only.

Usage:
    python3 measure_latency.py --rounds 50 --interval 0.1
    python3 measure_latency.py --venues binance,bybit --rounds 100
    python3 measure_latency.py --skip-ping   # if ICMP is blocked
"""

import argparse
import socket
import subprocess
import time
import statistics
import sys
import re
from urllib.request import urlopen, Request

# ── Venues configuration ──
# host = hostname for ICMP/TCP
# port = 443 for HTTPS
# rest_url = endpoint that returns small JSON fast (time/timestamp/ping)
VENUES = {
    "binance": {
        "host": "api.binance.com",
        "port": 443,
        "rest_url": "https://api.binance.com/api/v3/time",
    },
    "bybit": {
        "host": "api.bybit.com",
        "port": 443,
        "rest_url": "https://api.bybit.com/v5/market/time",
    },
    "okx": {
        "host": "www.okx.com",
        "port": 443,
        "rest_url": "https://www.okx.com/api/v5/public/time",
    },
    "bingx": {
        "host": "open-api.bingx.com",
        "port": 443,
        "rest_url": "https://open-api.bingx.com/openApi/swap/v2/server/time",
    },
    "htx": {
        "host": "api.huobi.pro",
        "port": 443,
        "rest_url": "https://api.huobi.pro/v1/common/timestamp",
    },
    "bitunix": {
        "host": "openapi.bitunix.com",
        "port": 443,
        "rest_url": "https://openapi.bitunix.com/api/swap/v1/time",
    },
}


def icmp_ping(host, count=10, timeout=2):
    """Run system ping and parse RTTs. Works on Linux/macOS."""
    try:
        result = subprocess.run(
            ["ping", "-c", str(count), "-W", str(timeout), host],
            capture_output=True, text=True, timeout=count * timeout + 5
        )
        rtts = []
        for line in result.stdout.splitlines():
            m = re.search(r"time[=<]([\d.]+)\s*ms", line)
            if m:
                rtts.append(float(m.group(1)))
        loss = -1
        m = re.search(r"(\d+)% packet loss", result.stdout)
        if m:
            loss = int(m.group(1))
        return rtts, loss
    except Exception:
        return [], -1


def tcp_connect(host, port, count=50, timeout=2.0):
    """Measure TCP connect time (handshake)."""
    rtts = []
    failures = 0
    for _ in range(count):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            start = time.perf_counter()
            sock.connect((host, port))
            elapsed = (time.perf_counter() - start) * 1000  # ms
            sock.close()
            rtts.append(elapsed)
        except Exception:
            failures += 1
        time.sleep(0.01)
    return rtts, failures


def rest_rtt(url, count=50, timeout=3.0):
    """Measure full REST RTT (request → full response)."""
    rtts = []
    failures = 0
    for _ in range(count):
        try:
            req = Request(url, headers={"User-Agent": "latency-measure/1.0"})
            start = time.perf_counter()
            with urlopen(req, timeout=timeout) as resp:
                resp.read()
            elapsed = (time.perf_counter() - start) * 1000
            rtts.append(elapsed)
        except Exception:
            failures += 1
        time.sleep(0.02)
    return rtts, failures


def stats(rtts):
    if not rtts:
        return None
    s = sorted(rtts)
    n = len(s)
    def pct(p):
        idx = int(n * p / 100)
        return s[min(idx, n - 1)]
    return {
        "n": n,
        "min": s[0],
        "p50": pct(50),
        "p90": pct(90),
        "p99": pct(99),
        "p999": pct(99.9),
        "max": s[-1],
        "mean": statistics.mean(s),
        "std": statistics.stdev(s) if n > 1 else 0,
    }


def fmt(st):
    if not st:
        return "no data"
    return (f"n={st['n']:3d}  "
            f"min={st['min']:6.1f}  "
            f"p50={st['p50']:6.1f}  "
            f"p90={st['p90']:6.1f}  "
            f"p99={st['p99']:6.1f}  "
            f"p99.9={st['p999']:6.1f}  "
            f"max={st['max']:6.1f}  "
            f"mean={st['mean']:6.1f}  std={st['std']:5.1f}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--venues", default="binance,bybit,okx,bingx,htx,bitunix")
    parser.add_argument("--rounds", type=int, default=50)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--skip-ping", action="store_true")
    parser.add_argument("--skip-tcp", action="store_true")
    parser.add_argument("--skip-rest", action="store_true")
    args = parser.parse_args()

    venues = [v.strip() for v in args.venues.split(",") if v.strip()]
    unknown = [v for v in venues if v not in VENUES]
    if unknown:
        print(f"Unknown venues: {unknown}", file=sys.stderr)
        print(f"Available: {list(VENUES.keys())}", file=sys.stderr)
        sys.exit(1)

    print(f"Host: {socket.gethostname()}")
    print(f"Rounds: {args.rounds}, interval: {args.interval}s")
    print(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print()

    for name in venues:
        cfg = VENUES[name]
        print(f"=== {name.upper()} ({cfg['host']}) ===")

        if not args.skip_ping:
            rtts, loss = icmp_ping(cfg["host"], count=10)
            print(f"  ICMP: {fmt(stats(rtts))}  loss={loss}%")

        if not args.skip_tcp:
            rtts, fails = tcp_connect(cfg["host"], cfg["port"], count=args.rounds)
            print(f"  TCP:  {fmt(stats(rtts))}  fails={fails}/{args.rounds}")

        if not args.skip_rest:
            rtts, fails = rest_rtt(cfg["rest_url"], count=args.rounds)
            print(f"  REST: {fmt(stats(rtts))}  fails={fails}/{args.rounds}")

        print()
        time.sleep(args.interval)


if __name__ == "__main__":
    main()