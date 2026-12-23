#!/usr/bin/env python3
"""Comprehensive stress tester for bybit-btc-paper-trader & bybit-btc-backtester."""

import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from pathlib import Path

PAPER_ROOT = Path(__file__).resolve().parent.parent
PAPER_BIN = (
    PAPER_ROOT / "target" / "release" / "paper_bot"
    if (PAPER_ROOT / "target" / "release" / "paper_bot").exists()
    else PAPER_ROOT / "target" / "debug" / "paper_bot"
)
HOME_DIR = os.environ.get("HOME", str(Path.home()))


def run_cmd(cmd, cwd=PAPER_ROOT, env=None, timeout=60):
    return subprocess.run(
        cmd, cwd=str(cwd), env=env, capture_output=True, text=True, timeout=timeout
    )


def http_get(url, timeout=3):
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except Exception as e:
        return None, str(e)


def make_mock_server(port, buy_signal=False, close_signal=False, strat_name="MOCK_STRAT"):
    hits = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path)
            if self.path == "/signal":
                body = json.dumps({
                    "bar_time": 1797838500,
                    "open": 95000.0,
                    "high": 95500.0,
                    "low": 94800.0,
                    "close": 95200.0,
                    "buy_signal": buy_signal,
                    "close_signal": close_signal,
                    "entry_strategy": strat_name,
                    "exit_mode": strat_name,
                }).encode()
                self.send_response(200)
            elif self.path == "/results":
                body = json.dumps({"stages": []}).encode()
                self.send_response(200)
            else:
                body = b"{}"
                self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", port), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, hits


def main():
    results = []

    # 1. Workspace unit & integration tests (includes shared alternative_grid.rs)
    print("[1/6] Running cargo test --workspace ...")
    r = run_cmd(["cargo", "test", "--workspace"], timeout=120)
    ok = r.returncode == 0
    results.append(("cargo test --workspace", ok, f"exit={r.returncode}"))

    # 2. Live standalone_backtester endpoints
    print("[2/6] Checking live standalone_backtester (:8788) ...")
    st_h, _ = http_get("http://127.0.0.1:8788/health")
    st_r, _ = http_get("http://127.0.0.1:8788/results")
    st_s, _ = http_get("http://127.0.0.1:8788/signal")
    ok = st_h == 200 and st_r in (200, 404) and st_s in (200, 404)
    results.append(("live backtester (:8788)", ok, f"health={st_h} results={st_r} signal={st_s}"))

    # 3. Live paper_bot dashboard
    print("[3/6] Checking live paper_bot (:8787) ...")
    st_p, _ = http_get("http://127.0.0.1:8787/")
    results.append(("live paper_bot (:8787)", st_p == 200, f"status={st_p}"))

    # 4. Hot-load buy_signal from mock backtester
    print("[4/6] Stress testing hot-load buy_signal ...")
    srv, hits = make_mock_server(18788, buy_signal=True, strat_name="MOCK_BUY_STRAT")
    with tempfile.TemporaryDirectory() as tmp:
        r = run_cmd(
            [str(PAPER_BIN), "--config-root", tmp, "--once"],
            env={"PATH": "/usr/bin:/bin:/opt/homebrew/bin", "HOME": HOME_DIR, "BACKTESTER_URL": "http://127.0.0.1:18788/results"},
        )
    srv.shutdown()
    ok = r.returncode == 0 and "/signal" in hits and "/results" in hits
    results.append(("hot-load buy_signal", ok, f"exit={r.returncode} hits={len(hits)}"))

    # 5. Hot-load close_signal from mock backtester
    print("[5/6] Stress testing hot-load close_signal ...")
    srv, hits = make_mock_server(18789, close_signal=True, strat_name="MOCK_EXIT_STRAT")
    with tempfile.TemporaryDirectory() as tmp:
        r = run_cmd(
            [str(PAPER_BIN), "--config-root", tmp, "--once"],
            env={"PATH": "/usr/bin:/bin:/opt/homebrew/bin", "HOME": HOME_DIR, "BACKTESTER_URL": "http://127.0.0.1:18789/results"},
        )
    srv.shutdown()
    ok = r.returncode == 0 and "/signal" in hits and "/results" in hits
    results.append(("hot-load close_signal", ok, f"exit={r.returncode} hits={len(hits)}"))

    # 6. Fallback when backtester is unreachable
    print("[6/6] Stress testing backtester-unreachable fallback ...")
    with tempfile.TemporaryDirectory() as tmp:
        r = run_cmd(
            [str(PAPER_BIN), "--config-root", tmp, "--once"],
            env={"PATH": "/usr/bin:/bin:/opt/homebrew/bin", "HOME": HOME_DIR, "BACKTESTER_URL": "http://127.0.0.1:18799/results"},
        )
    results.append(("unreachable backtester fallback", r.returncode == 0, f"exit={r.returncode}"))

    print("\n=== STRESS TEST SUMMARY ===")
    failed = 0
    for name, passed, detail in results:
        tag = "PASS" if passed else "FAIL"
        if not passed:
            failed += 1
        print(f"  [{tag}] {name}: {detail}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
