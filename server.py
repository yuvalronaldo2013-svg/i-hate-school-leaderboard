#!/usr/bin/env python3
"""Leaderboard server for yuval's Godot endless runner.

Stores scores in Postgres when DATABASE_URL is set (Neon free tier —
scores survive Render restarts/redeploys), else local SQLite.

Run:    python3 server.py            # http://127.0.0.1:8765
Render: PORT is injected by Render; HOST defaults to 0.0.0.0 there
        (detected via the RENDER env var Render sets automatically).
Env:    PORT=8765  HOST=127.0.0.1  SCORES_DB=scores.db
        DATABASE_URL=postgresql://...  (optional; enables Postgres)
        GAME_SECRET=<optional>  if set, POST /api/scores must send a
        matching X-Game-Key header. Leave unset until the game client
        sends it, or every submission will be rejected. Note: a secret
        shipped inside an APK can be extracted — this only stops casual
        curl spam, it is not real anti-cheat.

API:
  GET  /                  -> small status page
  GET  /api/health        -> {"ok": true}
  GET  /api/characters    -> the 20 character names
  GET  /api/leaderboard?limit=10
  POST /api/scores        -> {"player": "yuval", "character": "אורי",
                              "distance": 1234, "coins": 56}
  POST /api/heartbeat     -> {"player": "yuval", "character": "אורי",
                              "state": "lobby"|"running"} (v43, every ~20s)
  GET  /api/online        -> players seen in the last 60s (admin panel)
  GET  /api/version       -> latest game version + APK download URL
                             (v47 in-game update check)
"""

import hmac
import json
import os
import sqlite3
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

# Render injects PORT and sets RENDER=true; bind all interfaces there so
# Render's router can reach us. Locally, stay on localhost by default.
HOST = os.environ.get("HOST", "0.0.0.0" if os.environ.get("RENDER") else "127.0.0.1")
PORT = int(os.environ.get("PORT", "8765"))
DB_PATH = os.environ.get(
    "SCORES_DB", str(Path(__file__).resolve().parent / "scores.db")
)

GAME_SECRET = os.environ.get("GAME_SECRET", "")
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# v47 in-game updates: bump these three on EVERY new game build, then
# push to GitHub (Render auto-deploys; if not, Manual Deploy in the
# dashboard). The game shows a download banner in the lobby when
# LATEST_VERSION is higher than the installed build.
LATEST_VERSION = 52
LATEST_APK_URL = "https://muse.ai/files/1554497484410174/1543659951235139/m3mrrblngd8353jomamluv38/I-hate-school-v52.apk"
LATEST_NOTES = "מסך טעינה חדש + תיקון היתקעות ברכבת"

# Plausibility caps (basic anti-cheat). Game speed tops out ~36 m/s, so
# 500 km is ~4 hours of perfect play; coin lines spawn roughly every 2 m
# (x2 with bonuses), so 2 coins/metre + slack is generous for real runs.
MAX_DISTANCE = 500_000
MAX_COINS = 200_000
# POST rate limit per client IP (in-memory; resets on restart, fine here).
RATE_LIMIT_POSTS = 10
RATE_LIMIT_WINDOW = 60.0
_rate_lock = threading.Lock()
_rate_hits = defaultdict(deque)
_write_lock = threading.Lock()
# v43 presence: player name -> {character, state, seen(monotonic)}.
# In-memory only; a restart just means everyone reappears on next beat.
ONLINE_WINDOW = 60.0
_online_lock = threading.Lock()
_online = {}

CHARACTERS = [
    "אורי", "ישי", "יאיר", "גלעד", "בועז", "שחר", "איתן", "עמית",
    "שלמה", "וינגלס", "אוחיון", "מטר", "עידו המלבב", "ענבר", "יובל", "אמיתי", "דודו הגבר", "עומר", "נטע", "חיים",
]


def _is_pg():
    return DATABASE_URL.startswith(("postgres://", "postgresql://"))


class _Conn:
    """Thin wrapper: same ? placeholders + dict rows on SQLite/Postgres."""

    def __init__(self):
        if _is_pg():
            import psycopg
            from psycopg.rows import dict_row
            self._c = psycopg.connect(DATABASE_URL, row_factory=dict_row,
                                      connect_timeout=10)
            self._pg = True
        else:
            self._c = sqlite3.connect(DB_PATH, timeout=10)
            self._c.row_factory = sqlite3.Row
            self._pg = False

    def execute(self, sql, params=()):
        if self._pg:
            sql = sql.replace("?", "%s")
        return self._c.execute(sql, params)

    def insert_score(self, player, character, distance, coins, now):
        if self._pg:
            row = self.execute(
                "INSERT INTO scores (player, character, distance, coins, created_at) "
                "VALUES (?, ?, ?, ?, ?) RETURNING id",
                (player, character, distance, coins, now)).fetchone()
            return row["id"]
        cur = self.execute(
            "INSERT INTO scores (player, character, distance, coins, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (player, character, distance, coins, now))
        return cur.lastrowid

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        try:
            if exc[0] is None:
                self._c.commit()
            else:
                self._c.rollback()
        finally:
            self._c.close()
        return False

    def close(self):
        self._c.close()


def db():
    conn = _Conn()
    id_col = "id BIGSERIAL PRIMARY KEY" if conn._pg else \
        "id INTEGER PRIMARY KEY AUTOINCREMENT"
    conn.execute(
        f"""CREATE TABLE IF NOT EXISTS scores (
               {id_col},
               player TEXT NOT NULL,
               character TEXT NOT NULL,
               distance INTEGER NOT NULL,
               coins INTEGER NOT NULL,
               created_at TEXT NOT NULL
           )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_scores_distance "
        "ON scores (distance DESC, coins DESC)"
    )
    conn._c.commit()
    return conn


class Handler(BaseHTTPRequestHandler):
    server_version = "IHSLeaderboard/1.0"
    sys_version = ""

    def _client_ip(self):
        # Behind Render's router the socket peer is the proxy; the real
        # client is the first X-Forwarded-For hop. Only trust that header
        # on Render — locally it would be trivially spoofable.
        if os.environ.get("RENDER"):
            xff = self.headers.get("X-Forwarded-For", "")
            if xff:
                return xff.split(",")[0].strip()
        return self.client_address[0]

    def _rate_limited(self):
        now = time.monotonic()
        with _rate_lock:
            hits = _rate_hits[self._client_ip()]
            while hits and now - hits[0] > RATE_LIMIT_WINDOW:
                hits.popleft()
            if len(hits) >= RATE_LIMIT_POSTS:
                return True
            hits.append(now)
            # Opportunistic cleanup so the dict cannot grow forever.
            if len(_rate_hits) > 10_000:
                for ip in [k for k, v in _rate_hits.items() if not v]:
                    del _rate_hits[ip]
        return False

    def log_message(self, fmt, *args):  # keep console quiet-ish
        print(f"{self.address_string()} {fmt % args}")

    def _send(self, code, body, content_type="application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Game-Key")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def do_OPTIONS(self):
        self._send(204, b"")

    def do_HEAD(self):
        if urlparse(self.path).path in ("/", "/api/health"):
            self._send(200, b"")
        else:
            self._send(404, b"")

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/":
            self._send(
                200,
                "<!doctype html><meta charset=utf-8>"
                "<title>Endless Runner Server</title>"
                "<h1>🏃 Endless Runner Server</h1>"
                "<p>השרת עובד. נסה <a href='/api/leaderboard'>/api/leaderboard</a></p>",
                "text/html; charset=utf-8",
            )
        elif parsed.path == "/api/health":
            self._json(200, {"ok": True})
        elif parsed.path == "/api/version":
            self._json(200, {"version": LATEST_VERSION,
                             "url": LATEST_APK_URL,
                             "notes": LATEST_NOTES})
        elif parsed.path == "/api/characters":
            self._json(200, {"characters": CHARACTERS})
        elif parsed.path == "/api/leaderboard":
            try:
                limit = int(parse_qs(parsed.query).get("limit", ["10"])[0])
            except ValueError:
                limit = 10
            limit = max(1, min(limit, 100))
            with db() as conn:
                rows = conn.execute(
                    "SELECT player, character, distance, coins, created_at "
                    "FROM scores ORDER BY distance DESC, coins DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            self._json(200, {"leaderboard": [dict(r) for r in rows]})
        elif parsed.path == "/api/online":
            now = time.monotonic()
            with _online_lock:
                stale = [k for k, v in _online.items()
                         if now - v["seen"] > ONLINE_WINDOW]
                for k in stale:
                    del _online[k]
                rows = [
                    {"player": name, "character": v["character"],
                     "state": v["state"],
                     "seconds_ago": int(now - v["seen"])}
                    for name, v in sorted(
                        _online.items(), key=lambda kv: -kv[1]["seen"])
                ]
            self._json(200, {"online": rows, "count": len(rows)})
        else:
            self._json(404, {"error": "not found"})

    def _heartbeat(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length < 0 or length > 1024:
                self._json(413, {"error": "payload too large"})
                return
            payload = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(payload, dict):
                raise ValueError
            raw_player, raw_char = payload["player"], payload["character"]
            if not isinstance(raw_player, str) or not isinstance(raw_char, str):
                raise ValueError
            player = "".join(
                c for c in raw_player.strip() if c.isprintable() and c not in "<>"
            )[:32].strip()
            character = raw_char.strip()
            state = payload.get("state", "lobby")
            if state not in ("lobby", "running"):
                state = "lobby"
        except (ValueError, KeyError, TypeError, json.JSONDecodeError):
            self._json(400, {"error": "expected player, character, state"})
            return
        if not player or character not in CHARACTERS:
            self._json(400, {"error": "unknown player or character"})
            return
        with _online_lock:
            if len(_online) > 500:  # bound memory against name spam
                _online.clear()
            _online[player] = {"character": character, "state": state,
                               "seen": time.monotonic()}
        self._json(200, {"ok": True})

    def do_POST(self):
        if urlparse(self.path).path == "/api/heartbeat":
            self._heartbeat()
            return
        if urlparse(self.path).path != "/api/scores":
            self._json(404, {"error": "not found"})
            return
        if GAME_SECRET and not hmac.compare_digest(
            self.headers.get("X-Game-Key", ""), GAME_SECRET
        ):
            self._json(401, {"error": "bad game key"})
            return
        if self._rate_limited():
            self._json(429, {"error": "too many submissions, slow down"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length < 0 or length > 4096:  # score payload is tiny
                self._json(413, {"error": "payload too large"})
                return
            payload = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(payload, dict):
                raise ValueError
            raw_player, raw_char = payload["player"], payload["character"]
            distance, coins = payload["distance"], payload["coins"]
            if not isinstance(raw_player, str) or not isinstance(raw_char, str):
                raise ValueError
            # bool is a subclass of int — reject it and floats/strings.
            if type(distance) is not int or type(coins) is not int:
                raise ValueError
            # Strip control chars / angle brackets from the display name.
            player = "".join(
                c for c in raw_player.strip() if c.isprintable() and c not in "<>"
            )[:32].strip()
            character = raw_char.strip()
        except (ValueError, KeyError, TypeError, json.JSONDecodeError):
            self._json(400, {"error": "expected player, character, distance, coins"})
            return
        if not player or character not in CHARACTERS:
            self._json(400, {"error": "unknown player or character"})
            return
        if not (0 <= distance <= MAX_DISTANCE and 0 <= coins <= MAX_COINS):
            self._json(400, {"error": "score out of range"})
            return
        if coins > distance * 2 + 500:  # more coins than the track can hold
            self._json(400, {"error": "coins implausible for distance"})
            return
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        with _write_lock, db() as conn:
            # Idempotent retry: the game may re-send after a wake-up
            # timeout. An identical score in the last 10 min returns the
            # existing row instead of double-counting.
            dup = conn.execute(
                "SELECT id FROM scores WHERE player=? AND character=? "
                "AND distance=? AND coins=? AND created_at >= ? "
                "ORDER BY id DESC LIMIT 1",
                (player, character, distance, coins,
                 datetime.fromtimestamp(now_dt.timestamp() - 600,
                                        timezone.utc).isoformat()),
            ).fetchone()
            if dup:
                rank = conn.execute(
                    "SELECT COUNT(*) + 1 AS r FROM scores WHERE distance > ?",
                    (distance,),
                ).fetchone()["r"]
                self._json(200, {"id": dup["id"], "rank": rank, "duplicate": True})
                return
            new_id = conn.insert_score(player, character, distance, coins, now)
            rank = conn.execute(
                "SELECT COUNT(*) + 1 AS r FROM scores WHERE distance > ?",
                (distance,),
            ).fetchone()["r"]
        self._json(201, {"id": new_id, "rank": rank})


if __name__ == "__main__":
    db().close()
    print(f"Endless Runner server on http://{HOST}:{PORT}  "
          f"(db: {'postgres' if _is_pg() else DB_PATH})")
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
