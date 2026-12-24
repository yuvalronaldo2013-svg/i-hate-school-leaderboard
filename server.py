#!/usr/bin/env python3
"""Leaderboard server for yuval's Godot endless runner.

Stores scores in Postgres when DATABASE_URL is set (Neon free tier —
scores survive Render restarts/redeploys), else local SQLite. If the
Postgres connection fails (bad URL, Neon still waking, missing driver)
the server falls back to local SQLite instead of crashing, caches the
failure for a few minutes, then retries Postgres. The server must
always come up, even with a broken DATABASE_URL.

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
  POST /api/1v1/invite    -> {"player","character","target"} creates a
                             pending match, stake=500, expires in 60s
  GET  /api/1v1/invites?player=X -> incoming pending + my outgoing
  POST /api/1v1/accept    -> {"player","id"[,"character"]} target only;
                             start_at = now+5 (synced countdown)
  POST /api/1v1/decline   -> {"player","id"} target only, pending only
  POST /api/1v1/cancel    -> {"player","id"} host only, pending only
  POST /api/1v1/report    -> {"player","id","distance","alive"} every
                             1-2s during the race; first to die loses
  GET  /api/1v1/match?id=&player= -> full match state
  All 1v1 times are epoch seconds; responses carry server_now so the
  client can correct its clock for the countdown. Stake is recorded
  only — there is no server coin ledger, the client settles the 500.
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
LATEST_VERSION = 65
LATEST_APK_URL = "https://drive.usercontent.google.com/download?id=1lfAYuAHU6guLun2zW8jfcrJ9EUHfuy2c&export=download&confirm=t"
LATEST_NOTES = "ינון עם ריז, UI חדש, ריקודים ושירים חדשים"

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

# Postgres failure cache: after a failed connect, serve from SQLite and
# do not retry Postgres until this many seconds pass (Neon wake-ups and
# bad URLs must not stall or crash every request).
PG_RETRY_AFTER = 180.0
PG_CONNECT_ATTEMPTS = 3      # Neon free tier needs a moment to wake
PG_CONNECT_TIMEOUT = 4       # seconds per attempt
_pg_lock = threading.Lock()  # serializes connect attempts (no stampede)
_pg_down_until = 0.0         # monotonic deadline; 0 = not known down
_pg_last_ok = False

# 1v1 matches.
MATCH_STAKE = 500
MATCH_INVITE_TTL = 60.0      # pending invite expires after 60s
MATCH_COUNTDOWN = 5.0        # accept -> start_at = now + 5s
MATCH_NO_REPORT_GRACE = 30.0  # accepted, a side never reported by
                             # start+30s -> the other side wins
MATCH_STALE_REPORT = 20.0    # racing, no report for 20s -> opponent wins
INVITE_LIMIT = 10            # invites per player per minute (only invite
INVITE_LIMIT_WINDOW = 60.0   # is limited; polling/report are not)
_invite_hits = defaultdict(deque)

CHARACTERS = [
    "אורי", "ישי", "יאיר", "גלעד", "בועז", "שחר", "איתן", "עמית",
    "שלמה", "וינגלס", "אוחיון", "מטר", "עידו המלבב", "ענבר", "יובל", "אמיתי", "דודו הגבר", "עומר", "נטע", "חיים",
]


def _is_pg():
    return DATABASE_URL.startswith(("postgres://", "postgresql://"))


def _pg_url():
    """DATABASE_URL normalized for psycopg/Neon (sslmode required)."""
    url = DATABASE_URL
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "sslmode=" not in url:
        url += ("&" if "?" in url else "?") + "sslmode=require"
    return url


def _pg_status():
    if not _is_pg():
        return "sqlite"
    if time.monotonic() < _pg_down_until:
        return "sqlite-fallback"
    return "postgres" if _pg_last_ok else "postgres-unknown"


def _mark_pg_down(reason):
    global _pg_down_until, _pg_last_ok
    with _pg_lock:
        _pg_down_until = time.monotonic() + PG_RETRY_AFTER
        _pg_last_ok = False
    print(f"[db] postgres unavailable ({reason}); "
          f"falling back to sqlite, retry in {int(PG_RETRY_AFTER)}s", flush=True)


# Errors retrying will not fix (bad credentials / bad URL / bad host):
# fail fast to SQLite instead of burning the whole retry budget.
_PG_FATAL_HINTS = (
    "password authentication", "no pg_hba", "does not exist",
    "invalid connection option", "could not translate host name",
    "name or service not known", "nodename nor servname",
    "invalid dsn", "missing \"=\"",
)


def _pg_connect():
    """Try Postgres (with wake-up retries); return a connection or None.

    Never raises: any failure is cached for PG_RETRY_AFTER seconds and
    the caller falls back to SQLite, so the server always comes up.
    """
    global _pg_down_until, _pg_last_ok
    with _pg_lock:
        if time.monotonic() < _pg_down_until:
            return None
        try:
            import psycopg
            from psycopg.rows import dict_row
        except Exception as e:  # driver missing/broken
            _pg_down_until = time.monotonic() + PG_RETRY_AFTER
            _pg_last_ok = False
            print(f"[db] psycopg unavailable ({e}); falling back to sqlite", flush=True)
            return None
        last_err = None
        for attempt in range(PG_CONNECT_ATTEMPTS):
            if attempt:
                time.sleep(float(attempt))  # 1s, 2s — Neon waking up
            try:
                conn = psycopg.connect(
                    _pg_url(), row_factory=dict_row,
                    connect_timeout=PG_CONNECT_TIMEOUT)
                _pg_down_until = 0.0
                _pg_last_ok = True
                return conn
            except Exception as e:
                last_err = e
                if any(h in str(e).lower() for h in _PG_FATAL_HINTS):
                    break
        _pg_down_until = time.monotonic() + PG_RETRY_AFTER
        _pg_last_ok = False
        print(f"[db] postgres connect failed ({last_err}); "
              f"falling back to sqlite, retry in {int(PG_RETRY_AFTER)}s", flush=True)
        return None


class _Conn:
    """Thin wrapper: same ? placeholders + dict rows on SQLite/Postgres.

    Postgres is used only when DATABASE_URL is set AND reachable;
    otherwise transparently SQLite (see _pg_connect).
    """

    def __init__(self, force_sqlite=False):
        self._c = None
        self._pg = False
        if _is_pg() and not force_sqlite:
            self._c = _pg_connect()
            self._pg = self._c is not None
        if self._c is None:
            self._c = sqlite3.connect(DB_PATH, timeout=10)
            self._c.row_factory = sqlite3.Row
            self._pg = False

    def execute(self, sql, params=()):
        if self._pg:
            sql = sql.replace("?", "%s")
        return self._c.execute(sql, params)

    def insert_returning_id(self, sql, params):
        if self._pg:
            row = self.execute(sql + " RETURNING id", params).fetchone()
            return row["id"]
        return self.execute(sql, params).lastrowid

    def insert_score(self, player, character, distance, coins, now):
        return self.insert_returning_id(
            "INSERT INTO scores (player, character, distance, coins, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (player, character, distance, coins, now))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        try:
            if exc[0] is None:
                self._c.commit()
            else:
                self._c.rollback()
        except Exception:
            if self._pg:
                _mark_pg_down("commit/rollback failed")
            if exc[0] is None:
                raise  # caller must know the write may not have landed
        finally:
            try:
                self._c.close()
            except Exception:
                pass
        return False

    def close(self):
        try:
            self._c.close()
        except Exception:
            pass


def _init_tables(conn):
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
    # 1v1 matches. Times are epoch seconds (REAL) for easy timeout math;
    # alive flags are 0/1 ints so SQLite and Postgres behave the same.
    conn.execute(
        f"""CREATE TABLE IF NOT EXISTS matches (
               {id_col},
               host TEXT NOT NULL,
               host_character TEXT NOT NULL,
               guest TEXT NOT NULL,
               guest_character TEXT,
               status TEXT NOT NULL,
               stake INTEGER NOT NULL,
               created_at REAL NOT NULL,
               expires_at REAL NOT NULL,
               start_at REAL,
               host_distance INTEGER NOT NULL DEFAULT 0,
               guest_distance INTEGER NOT NULL DEFAULT 0,
               host_alive INTEGER NOT NULL DEFAULT 1,
               guest_alive INTEGER NOT NULL DEFAULT 1,
               host_last_report REAL,
               guest_last_report REAL,
               winner TEXT,
               end_reason TEXT,
               finished_at REAL
           )"""
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_matches_host ON matches (host, status)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_matches_guest ON matches (guest, status)")
    conn._c.commit()


def db():
    """A ready connection; Postgres if reachable, else SQLite. Never
    raises for a Postgres problem — only if SQLite itself is broken."""
    conn = _Conn()
    try:
        _init_tables(conn)
    except Exception as e:
        if not conn._pg:
            raise
        conn.close()
        _mark_pg_down(f"table init failed: {e}")
        conn = _Conn(force_sqlite=True)
        _init_tables(conn)
    return conn


# ---------------------------------------------------------------- 1v1 --

def _clean_name(raw):
    """Same display-name rules as scores/heartbeat; '' if unusable."""
    if not isinstance(raw, str):
        return ""
    return "".join(
        c for c in raw.strip() if c.isprintable() and c not in "<>"
    )[:32].strip()


def _match_dict(row, viewer=None, now=None):
    now = time.time() if now is None else now
    m = {
        "id": row["id"],
        "status": row["status"],
        "host": row["host"],
        "guest": row["guest"],
        "target": row["guest"],
        "host_character": row["host_character"],
        "guest_character": row["guest_character"],
        "characters": {"host": row["host_character"],
                       "guest": row["guest_character"]},
        "stake": row["stake"],
        "created_at": row["created_at"],
        "expires_at": row["expires_at"],
        "start_at": row["start_at"],
        "server_now": now,
        "host_distance": row["host_distance"],
        "guest_distance": row["guest_distance"],
        "distances": {"host": row["host_distance"],
                      "guest": row["guest_distance"]},
        "host_alive": bool(row["host_alive"]),
        "guest_alive": bool(row["guest_alive"]),
        "alive": {"host": bool(row["host_alive"]),
                  "guest": bool(row["guest_alive"])},
        "winner": row["winner"],
        "end_reason": row["end_reason"],
        "finished_at": row["finished_at"],
    }
    if row["status"] == "accepted" and row["start_at"] is not None:
        m["phase"] = "countdown" if now < row["start_at"] else "running"
        m["starts_in"] = max(0.0, row["start_at"] - now)
    else:
        m["phase"] = row["status"]
        m["starts_in"] = None
    if viewer in (row["host"], row["guest"]):
        me = "host" if viewer == row["host"] else "guest"
        opp = "guest" if me == "host" else "host"
        m["you"] = viewer
        m["your_role"] = me
        m["opponent"] = row[opp]
        m["opponent_character"] = row[opp + "_character"]
        m["your_distance"] = row[me + "_distance"]
        m["opponent_distance"] = row[opp + "_distance"]
        m["your_alive"] = bool(row[me + "_alive"])
        m["opponent_alive"] = bool(row[opp + "_alive"])
        m["you_won"] = None if row["winner"] is None else row["winner"] == viewer
    return m


def _finish_match(conn, row, winner, reason, now):
    conn.execute(
        "UPDATE matches SET status='finished', winner=?, end_reason=?, "
        "finished_at=? WHERE id=?",
        (winner, reason, now, row["id"]))
    row.update(status="finished", winner=winner, end_reason=reason,
               finished_at=now)
    return row


def _apply_match_timeouts(conn, row, now):
    """Lazy timeout transitions; persists and returns the updated row.

    pending  >60s                     -> expired
    accepted, a side never reported
      by start+30s                    -> other side wins (disconnect);
                                         neither reported -> no winner
    racing, a side silent >20s while
      the opponent is reporting       -> opponent wins (disconnect)
    racing, both silent >20s          -> farther distance wins (tie: none)
    """
    if row["status"] == "pending" and now > row["expires_at"]:
        conn.execute("UPDATE matches SET status='expired' WHERE id=?",
                     (row["id"],))
        row["status"] = "expired"
        return row
    if row["status"] != "accepted" or row["start_at"] is None:
        return row
    start = row["start_at"]
    last = {"host": row["host_last_report"],
            "guest": row["guest_last_report"]}
    missing = [s for s in ("host", "guest") if last[s] is None]
    if missing and now >= start + MATCH_NO_REPORT_GRACE:
        if len(missing) == 2:
            return _finish_match(conn, row, None, "both_no_report", now)
        winner_side = "guest" if missing[0] == "host" else "host"
        return _finish_match(conn, row, row[winner_side], "disconnect", now)
    if now > start:
        stale = [s for s in ("host", "guest")
                 if last[s] is not None and now - last[s] > MATCH_STALE_REPORT]
        fresh = [s for s in ("host", "guest")
                 if last[s] is not None and now - last[s] <= MATCH_STALE_REPORT]
        if len(stale) == 1 and fresh:
            return _finish_match(conn, row, row[fresh[0]], "disconnect", now)
        if len(stale) == 2:
            hd, gd = row["host_distance"], row["guest_distance"]
            winner = row["host"] if hd > gd else \
                row["guest"] if gd > hd else None
            return _finish_match(conn, row, winner, "both_disconnect", now)
    return row


def _fetch_match(conn, match_id, now):
    row = conn.execute("SELECT * FROM matches WHERE id=?",
                       (match_id,)).fetchone()
    if row is None:
        return None
    return _apply_match_timeouts(conn, dict(row), now)


def _sweep_player_matches(conn, player, now):
    rows = conn.execute(
        "SELECT * FROM matches WHERE (host=? OR guest=?) "
        "AND status IN ('pending', 'accepted')",
        (player, player)).fetchall()
    for r in rows:
        _apply_match_timeouts(conn, dict(r), now)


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

    def _invite_rate_limited(self, player):
        # Only invite creation is limited (per player, so two phones on
        # one NAT don't block each other); polling/report never are.
        now = time.monotonic()
        with _rate_lock:
            hits = _invite_hits[player]
            while hits and now - hits[0] > INVITE_LIMIT_WINDOW:
                hits.popleft()
            if len(hits) >= INVITE_LIMIT:
                return True
            hits.append(now)
            if len(_invite_hits) > 10_000:
                for k in [k for k, v in _invite_hits.items() if not v]:
                    del _invite_hits[k]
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
        try:
            self._get()
        except Exception as e:  # never drop the connection silently
            print(f"[error] GET {self.path}: {e!r}", flush=True)
            try:
                self._json(500, {"error": "server error"})
            except Exception:
                pass

    def _get(self):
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
            self._json(200, {"ok": True, "db": _pg_status()})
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
        elif parsed.path == "/api/1v1/invites":
            self._match_invites(parse_qs(parsed.query))
        elif parsed.path == "/api/1v1/match":
            self._match_get(parse_qs(parsed.query))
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
            if state not in ("lobby", "running", "1v1"):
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

    # ------------------------------------------------------------ 1v1 --

    def _read_json(self, max_len=4096):
        """Parsed JSON dict body, or None (error response already sent)."""
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if length < 0 or length > max_len:
            self._json(413, {"error": "payload too large"})
            return None
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, json.JSONDecodeError):
            payload = None
        if not isinstance(payload, dict):
            self._json(400, {"error": "expected a JSON object"})
            return None
        return payload

    @staticmethod
    def _match_id(payload):
        mid = payload.get("id")
        return mid if type(mid) is int and mid > 0 else None

    def _match_invite(self):
        payload = self._read_json()
        if payload is None:
            return
        player = _clean_name(payload.get("player"))
        target = _clean_name(payload.get("target"))
        character = payload.get("character")
        character = character.strip() if isinstance(character, str) else ""
        if not player or not target or character not in CHARACTERS:
            self._json(400, {"error": "unknown player, target or character"})
            return
        if player == target:
            self._json(400, {"error": "cannot invite yourself"})
            return
        if self._invite_rate_limited(player):
            self._json(429, {"error": "too many invites, slow down"})
            return
        now = time.time()
        with _write_lock, db() as conn:
            _sweep_player_matches(conn, player, now)
            _sweep_player_matches(conn, target, now)
            # Idempotent retry: same pending invite already exists.
            dup = conn.execute(
                "SELECT * FROM matches WHERE host=? AND guest=? "
                "AND status='pending' ORDER BY id DESC LIMIT 1",
                (player, target)).fetchone()
            if dup:
                self._json(200, _match_dict(dict(dup), player, now))
                return
            busy = conn.execute(
                "SELECT id FROM matches WHERE status='accepted' "
                "AND (host IN (?, ?) OR guest IN (?, ?)) LIMIT 1",
                (player, target, player, target)).fetchone()
            if busy:
                self._json(409, {"error": "a player is already in a match",
                                 "id": busy["id"]})
                return
            # Opportunistic cleanup of day-old finished matches.
            conn.execute(
                "DELETE FROM matches WHERE created_at < ? AND status IN "
                "('finished', 'declined', 'cancelled', 'expired')",
                (now - 86400,))
            new_id = conn.insert_returning_id(
                "INSERT INTO matches (host, host_character, guest, status, "
                "stake, created_at, expires_at) VALUES (?, ?, ?, 'pending', "
                "?, ?, ?)",
                (player, character, target, MATCH_STAKE, now,
                 now + MATCH_INVITE_TTL))
            row = _fetch_match(conn, new_id, now)
        with _online_lock:
            seen = _online.get(target)
            target_online = bool(
                seen and time.monotonic() - seen["seen"] <= ONLINE_WINDOW)
        body = _match_dict(row, player, now)
        body["target_online"] = target_online
        self._json(201, body)

    def _match_invites(self, query):
        player = _clean_name(query.get("player", [""])[0])
        if not player:
            self._json(400, {"error": "expected player"})
            return
        now = time.time()
        with _write_lock, db() as conn:
            _sweep_player_matches(conn, player, now)
            incoming = conn.execute(
                "SELECT * FROM matches WHERE guest=? AND status='pending' "
                "ORDER BY id DESC", (player,)).fetchall()
            outgoing = conn.execute(
                "SELECT * FROM matches WHERE host=? AND created_at >= ? "
                "ORDER BY id DESC LIMIT 10",
                (player, now - 600)).fetchall()
            active = conn.execute(
                "SELECT * FROM matches WHERE status='accepted' "
                "AND (host=? OR guest=?) ORDER BY id DESC LIMIT 1",
                (player, player)).fetchone()
        self._json(200, {
            "invites": [_match_dict(dict(r), player, now) for r in incoming],
            "outgoing": [_match_dict(dict(r), player, now) for r in outgoing],
            "active_match": _match_dict(dict(active), player, now)
            if active else None,
            "server_now": now,
        })

    def _match_get(self, query):
        player = _clean_name(query.get("player", [""])[0])
        try:
            match_id = int(query.get("id", [""])[0])
        except ValueError:
            match_id = 0
        if not player or match_id <= 0:
            self._json(400, {"error": "expected id and player"})
            return
        now = time.time()
        with _write_lock, db() as conn:
            row = _fetch_match(conn, match_id, now)
        if row is None:
            self._json(404, {"error": "match not found"})
            return
        if player not in (row["host"], row["guest"]):
            self._json(403, {"error": "not a player in this match"})
            return
        self._json(200, _match_dict(row, player, now))

    def _match_accept(self):
        payload = self._read_json()
        if payload is None:
            return
        player = _clean_name(payload.get("player"))
        match_id = self._match_id(payload)
        if not player or match_id is None:
            self._json(400, {"error": "expected player and id"})
            return
        character = payload.get("character")
        character = character.strip() if isinstance(character, str) else ""
        if character and character not in CHARACTERS:
            self._json(400, {"error": "unknown character"})
            return
        if not character:  # fall back to the character from presence
            with _online_lock:
                seen = _online.get(player)
                if seen:
                    character = seen["character"]
        now = time.time()
        with _write_lock, db() as conn:
            row = _fetch_match(conn, match_id, now)
            if row is None:
                self._json(404, {"error": "match not found"})
                return
            if player != row["guest"]:
                self._json(403, {"error": "only the invited player can accept"})
                return
            if row["status"] == "accepted":
                # Retry: keep the original start_at (synced countdown).
                self._json(200, _match_dict(row, player, now))
                return
            if row["status"] != "pending":
                self._json(409, {"error": f"match is {row['status']}",
                                 "status": row["status"]})
                return
            start_at = now + MATCH_COUNTDOWN
            conn.execute(
                "UPDATE matches SET status='accepted', start_at=?, "
                "guest_character=? WHERE id=?",
                (start_at, character or None, match_id))
            row.update(status="accepted", start_at=start_at,
                       guest_character=character or None)
        self._json(200, _match_dict(row, player, now))

    def _match_decline_cancel(self, action):
        payload = self._read_json()
        if payload is None:
            return
        player = _clean_name(payload.get("player"))
        match_id = self._match_id(payload)
        if not player or match_id is None:
            self._json(400, {"error": "expected player and id"})
            return
        now = time.time()
        want_status = "declined" if action == "decline" else "cancelled"
        with _write_lock, db() as conn:
            row = _fetch_match(conn, match_id, now)
            if row is None:
                self._json(404, {"error": "match not found"})
                return
            allowed = row["guest"] if action == "decline" else row["host"]
            if player != allowed:
                who = "invited player" if action == "decline" else "host"
                self._json(403, {"error": f"only the {who} can {action}"})
                return
            if row["status"] == want_status:  # idempotent retry
                self._json(200, _match_dict(row, player, now))
                return
            if row["status"] != "pending":
                self._json(409, {"error": f"match is {row['status']}",
                                 "status": row["status"]})
                return
            conn.execute("UPDATE matches SET status=? WHERE id=?",
                         (want_status, match_id))
            row["status"] = want_status
        self._json(200, _match_dict(row, player, now))

    def _match_report(self):
        payload = self._read_json()
        if payload is None:
            return
        player = _clean_name(payload.get("player"))
        match_id = self._match_id(payload)
        distance = payload.get("distance")
        alive = payload.get("alive", True)
        if not player or match_id is None or type(distance) is not int \
                or not isinstance(alive, bool):
            self._json(400, {"error": "expected player, id, distance, alive"})
            return
        if not (0 <= distance <= MAX_DISTANCE):
            self._json(400, {"error": "distance out of range"})
            return
        character = payload.get("character")
        character = character.strip() if isinstance(character, str) else ""
        if character and character not in CHARACTERS:
            self._json(400, {"error": "unknown character"})
            return
        now = time.time()
        with _write_lock, db() as conn:
            row = _fetch_match(conn, match_id, now)
            if row is None:
                self._json(404, {"error": "match not found"})
                return
            if player not in (row["host"], row["guest"]):
                self._json(403, {"error": "not a player in this match"})
                return
            if row["status"] == "finished":
                # Late/duplicate report: hand back the result unchanged.
                self._json(200, _match_dict(row, player, now))
                return
            if row["status"] != "accepted":
                self._json(409, {"error": f"match is {row['status']}",
                                 "status": row["status"]})
                return
            side = "host" if player == row["host"] else "guest"
            opp = "guest" if side == "host" else "host"
            new_distance = max(row[side + "_distance"], distance)
            sets = f"{side}_distance=?, {side}_alive=?, {side}_last_report=?"
            params = [new_distance, 1 if alive else 0, now]
            if character and not row[side + "_character"]:
                sets += f", {side}_character=?"
                params.append(character)
                row[side + "_character"] = character
            conn.execute(f"UPDATE matches SET {sets} WHERE id=?",
                         (*params, match_id))
            row[side + "_distance"] = new_distance
            row[side + "_alive"] = 1 if alive else 0
            row[side + "_last_report"] = now
            if not alive and row[opp + "_alive"]:
                # First to die loses, whatever the distances say.
                _finish_match(conn, row, row[opp], "death", now)
        self._json(200, _match_dict(row, player, now))

    def do_POST(self):
        try:
            self._post()
        except Exception as e:  # never drop the connection silently
            print(f"[error] POST {self.path}: {e!r}", flush=True)
            try:
                self._json(500, {"error": "server error"})
            except Exception:
                pass

    def _post(self):
        path = urlparse(self.path).path
        if path == "/api/heartbeat":
            self._heartbeat()
            return
        if path == "/api/1v1/invite":
            self._match_invite()
            return
        if path == "/api/1v1/accept":
            self._match_accept()
            return
        if path == "/api/1v1/decline":
            self._match_decline_cancel("decline")
            return
        if path == "/api/1v1/cancel":
            self._match_decline_cancel("cancel")
            return
        if path == "/api/1v1/report":
            self._match_report()
            return
        if path != "/api/scores":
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


def _warmup_db():
    # Create tables / wake Neon in the background so the port opens and
    # /api/health answers immediately, even if Postgres is slow or down.
    try:
        db().close()
        print(f"[db] ready ({_pg_status()})", flush=True)
    except Exception as e:  # even SQLite broken: still serve, report 500s
        print(f"[db] warmup failed: {e!r}", flush=True)


if __name__ == "__main__":
    threading.Thread(target=_warmup_db, daemon=True).start()
    print(f"Endless Runner server on http://{HOST}:{PORT}  "
          f"(db: {'postgres w/ sqlite fallback' if _is_pg() else DB_PATH})")
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
