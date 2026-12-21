# I Hate School — Leaderboard Server (Render deploy)

שרת טבלת השיאים של המשחק, מוכן להעלאה ל־Render בחינם.
Zero dependencies — Python standard library only, SQLite storage.

## Files (must sit at the Git repo root)
- `server.py` — the server. Reads `PORT` from the environment (Render
  injects it) and binds `0.0.0.0` when Render's `RENDER` env var is
  present; locally it defaults to `127.0.0.1:8765`.
- `render.yaml` — Render Blueprint: free Web Service, region
  `frankfurt` (closest to Israel), health check `/api/health`,
  start command `python server.py`, Python 3.12.
- `requirements.txt` — intentionally empty (no dependencies).
- `.gitignore` — keeps `scores.db` / `__pycache__` out of Git.

## Deploy — exact browser steps (free, no payment)
Render deploys from a Git repo — there is no direct zip upload.

### 1. GitHub
1. Sign in at github.com (create a free account first if needed —
   email + password + email verification code).
2. Top-right **+ → New repository**.
3. Name: `i-hate-school-leaderboard`. Visibility: **Private** is fine
   (Render can deploy from private repos once connected) or Public.
   Do **not** tick "Add a README" (we upload our own files).
   **Create repository**.
4. On the empty repo page click **uploading an existing file**
   (or **Add file → Upload files**).
5. Unzip `i-hate-school-server-render.zip` locally and drag its
   **contents** in — `server.py`, `render.yaml`, `requirements.txt`,
   `README.md`, `.gitignore` must be at the repo root, **not** inside a
   subfolder. (`.gitignore` is a hidden file; if it won't drag, skip it,
   it is not required for deploy.)
6. **Commit changes** (commit to `main`).

### 2. Render
1. Sign up / sign in at render.com — **Sign in with GitHub** is easiest.
   Free plan needs **no credit card**; if a card is ever asked for,
   stop — something was set to a paid plan.
2. **New → Blueprint**.
3. Connect the GitHub account if prompted (authorize Render; you can
   limit access to only this one repository), then select
   `i-hate-school-leaderboard`.
4. Render reads `render.yaml`. Check before confirming:
   service `i-hate-school-leaderboard`, plan **Free**, region
   **Frankfurt**. Click **Apply / Create**.
5. Wait for the first deploy (build is seconds; first spin-up can take
   ~1 minute). Logs should show `Endless Runner server on http://0.0.0.0:...`.
6. Open the service URL (like
   `https://i-hate-school-leaderboard.onrender.com` — exact name shown
   in the dashboard; it differs if the name was taken) and check:
   - `GET /api/health` → `{"ok": true}`
   - `GET /api/leaderboard` → `{"leaderboard": []}`
7. Send that exact URL back so it can be put into the game
   (`SERVER_URL` in `godot/scripts/main.gd`) and the APK rebuilt.
   Until then the game still points at `http://127.0.0.1:8765` and
   simply plays offline, as designed.

Fallback if Blueprint misbehaves: **New → Web Service** → connect the
same repo → Runtime **Python 3**, Region **Frankfurt**, Instance type
**Free**, Build `pip install -r requirements.txt`,
Start `python server.py`, Health Check Path `/api/health`,
env var `HOST=0.0.0.0`. Create. (Don't create both — one service only;
750 free instance-hours/month are shared per workspace.)

## Connect the game + wake-up ping plan (important)
Free services **spin down after 15 minutes without traffic** and take
**about a minute** to wake on the next request (Render's own figures).
The game currently uses **3.0s** HTTP timeouts (`_setup_leaderboard()`
in `main.gd`), so the first call after idle would always time out.
Plan for the client change (do together with the `SERVER_URL` swap):

1. `const SERVER_URL := "https://<exact-name>.onrender.com"` (https, no
   trailing slash, no port).
2. **Wake ping on lobby open:** a third, fire-and-forget `HTTPRequest`
   (`http_ping`, timeout **75s**) that GETs `/api/health` as soon as the
   lobby/loading screen shows — never blocks gameplay or UI. By the
   time a run ends (minutes later) the server is awake.
3. Raise `http_post.timeout` and `http_get.timeout` from 3.0 to **75.0**
   so a cold start still completes instead of failing silently. These
   are async; a long timeout does not freeze the game.
4. Fetch the leaderboard only after the ping completes (or just let the
   75s timeout cover it), and keep the current silent-failure behaviour
   if truly offline.
5. **Retry-safe submit:** if a score POST times out, re-send it once on
   the next lobby visit. The server de-duplicates an identical
   player+character+distance+coins within 10 minutes (returns
   `200 {"duplicate": true}`), so a retry can't double-count.
6. Optional, not recommended by default: an external pinger every
   10 min would keep it awake (and preserve the DB — see below) but
   burns ~744 of the 750 free instance-hours/month for this one
   service. The lobby ping is the free, intended route.

## API
- `GET /api/health` → `{"ok": true}` (also `HEAD`)
- `GET /api/characters` → the 20 character names
- `GET /api/leaderboard?limit=10` → top scores (limit clamped 1–100)
- `POST /api/scores` `{"player":"yuval","character":"אורי","distance":1234,"coins":56}`
  → `201 {"id": ..., "rank": ...}`

## Anti-cheat basics (what is / isn't covered)
Server-side, already in `server.py`:
- Character must be one of the 20; player name ≤32 chars, control
  chars / `< >` stripped; payload ≤4 KB; strict types (no bool/float/
  string scores).
- Plausibility caps: distance ≤500,000 m (~4 h at max game speed),
  coins ≤200,000 and coins ≤ 2×distance + 500 (more coins than the
  track can hold is rejected).
- Rate limit: 10 score POSTs/minute per client IP → `429`.
- Duplicate-submit de-dup (10 min window, see above).
- Optional `GAME_SECRET` env var: if set in the Render dashboard,
  POSTs must send a matching `X-Game-Key` header. **Do not set it
  until the client sends the header**, or all submissions fail (401).
  Even then it only stops casual curl spam — a secret inside an APK
  can be extracted. Real anti-cheat (signed run tokens, server-side
  replay) is out of scope for a friends leaderboard.

Still trusted: the actual distance/coins numbers within those caps.
Anyone who finds the URL can POST a plausible fake score. Fine for
friends; revisit before any wide public release.

## Honest limitations (free plan)
- **Sleep:** spins down after 15 idle minutes, ~1 minute to wake.
  Handled by the lobby wake-ping plan above.
- **Ephemeral disk — scores WILL reset:** `scores.db` lives on the
  free filesystem, which is wiped on **spin-down** (i.e. after every
  15 idle minutes), redeploy and restart. So the leaderboard is
  effectively "scores since the server last woke up", not permanent.
  Accept that for v1, or later move to an external free Postgres
  (e.g. Neon/Supabase free tier; Render's own free Postgres expires
  after 30 days) — that needs a code change + a `DATABASE_URL`, not
  just a setting. A paid persistent disk is not authorized.
- **750 free instance-hours/month** per workspace — one free service
  like this is fine; don't create duplicates.

## Run locally
```bash
python3 server.py            # http://127.0.0.1:8765
PORT=9000 python3 server.py  # other port
```

<!-- v44 heartbeat online -->
