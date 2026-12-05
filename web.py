import asyncio
import datetime
import json
import logging
import os
import re
import time
from zoneinfo import ZoneInfo

import discord
from aiohttp import web
from discord.ext import commands

import config
from utils import *

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web")
NICK = re.compile(r"^[A-Za-z0-9_]{1,16}$")
CATEGORIES = ("global", "tiers", "subtiers")

# Ranking tylko graczy bez aktywnej Blacklisty (ta sama definicja co is_blacklisted() w bocie).
CLEAN = ("NOT EXISTS (SELECT 1 FROM punishments x WHERE x.guild_id=p.guild_id AND x.active=1 AND (x.until=0 OR x.until>?) "
         "AND (x.uuid=p.uuid OR lower(x.ign)=lower(p.ign)))")


def group_of(mode_key):
    return "tiers" if mode_key in config.MAIN_MODES else "subtiers"


def mode_keys(category):
    keys = [m["key"] for m in config.MODES]
    if category == "tiers":
        return [k for k in keys if k in config.MAIN_MODES]
    if category == "subtiers":
        return [k for k in keys if k not in config.MAIN_MODES]
    return keys


def like_escape(text):
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


COG = web.AppKey("cog", object)


@web.middleware
async def mw(request, handler):
    """Wspólne nagłówki, limit zapytań na IP i czytelne błędy JSON. Dane są publiczne i tylko do odczytu."""
    cog = request.app[COG]
    ip = request.headers.get("CF-Connecting-IP") or (request.transport.get_extra_info("peername") or ("?",))[0]
    t = time.time()
    start, n = cog.hits.get(ip, (t, 0))
    if t - start > 60:
        start, n = t, 0
    cog.hits[ip] = (start, n + 1)
    if len(cog.hits) > 5000:
        cog.hits = {k: v for k, v in cog.hits.items() if t - v[0] <= 60}
    if n + 1 > 240 and request.path != "/api/live":
        return web.json_response({"error": "Za dużo zapytań — spróbuj za chwilę."}, status=429, headers={"Retry-After": "30"})
    try:
        resp = await handler(request)
    except web.HTTPException as ex:
        if request.path.startswith("/api/"):
            return web.json_response({"error": ex.reason}, status=ex.status)
        raise
    except Exception:
        logging.exception("Strona: błąd w %s", request.path)
        return web.json_response({"error": "Błąd serwera."}, status=500)
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    if request.path.startswith("/api/"):
        resp.headers["Access-Control-Allow-Origin"] = "*"           # publiczne dane: strona może stać na innym hostingu niż bot
    return resp


class Web(commands.Cog):
    """Strona internetowa: ranking punktowy (Globalny / Tiers / Subtiers), wyszukiwarka graczy, ostatnie testy i statystyki.
    Korzysta z tej samej bazy co bot, więc wynik testu jest na stronie od razu; zdarzenia na żywo idą przez /api/live (SSE)."""

    def __init__(self, bot):
        self.bot = bot
        self.runner = None
        self.cache = {}
        self.hits = {}
        self.clients = set()
        self.tz = ZoneInfo(config.WEB_TIMEZONE)

    async def cog_load(self):
        if config.WEB_ENABLED:
            await self.start()

    async def cog_unload(self):
        for q in list(self.clients):
            q.put_nowait(None)
        if self.runner:
            await self.runner.cleanup()

    async def start(self):
        app = web.Application(middlewares=[mw])
        app[COG] = self
        app.add_routes([
            web.get("/api/info", self.api_info), web.get("/api/stats", self.api_stats), web.get("/api/ranking", self.api_ranking),
            web.get("/api/search", self.api_search), web.get("/api/player/{nick}", self.api_player), web.get("/api/tests", self.api_tests),
            web.get("/api/live", self.api_live), web.get("/healthz", self.healthz),
            web.get("/", self.page), web.get("/testy", self.page), web.get("/gracz/{nick}", self.page), web.get("/ranking", self.page),
        ])
        self.runner = web.AppRunner(app, access_log=None)
        try:
            await self.runner.setup()
            await web.TCPSite(self.runner, config.WEB_HOST, config.WEB_PORT).start()
            logging.info("Strona internetowa działa na porcie %s", config.WEB_PORT)
        except OSError as ex:                   # zajęty port nie może wywalić bota
            logging.error("Nie udało się uruchomić strony na porcie %s: %s (ustaw WEB_PORT albo WEB_ENABLED=0)", config.WEB_PORT, ex)
            self.runner = None

    # ---------- pomocnicze ----------
    async def gid(self):
        if config.WEB_GUILD_ID:
            return config.WEB_GUILD_ID
        hit = self.cache.get("gid")
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        row = await self.bot.db.one("SELECT guild_id, COUNT(*) c FROM players GROUP BY guild_id ORDER BY c DESC LIMIT 1")
        g = row["guild_id"] if row else (self.bot.guilds[0].id if self.bot.guilds else 0)
        self.cache["gid"] = (time.time(), g)
        return g

    async def cached(self, key, ttl, make):
        hit = self.cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
        val = await make()
        self.cache[key] = (time.time(), val)
        return val

    def mode_info(self, key):
        m = mode_by_key(key) or {}
        return {"key": key, "name": m.get("name", key), "emoji": m.get("emoji", ""), "group": group_of(key)}

    @commands.Cog.listener()
    async def on_tier_result(self, gid, ign, mode, old, new, ts):
        """Wynik testu z bota: czyścimy pamięć podręczną i wysyłamy zdarzenie do otwartych stron (SSE)."""
        self.cache = {k: v for k, v in self.cache.items() if k == "gid"}
        ev = {"type": "result", "ign": ign, "mode": mode, "mode_name": self.mode_info(mode)["name"], "emoji": self.mode_info(mode)["emoji"],
              "old": old, "new": new, "ts": ts}
        for q in list(self.clients):
            if q.qsize() < 50:
                q.put_nowait(ev)

    # ---------- strona ----------
    async def page(self, request):
        path = os.path.join(WEB_DIR, "index.html")
        if not os.path.exists(path):
            raise web.HTTPNotFound(reason="Brak pliku web/index.html")
        resp = web.FileResponse(path)
        resp.headers["Cache-Control"] = "no-cache"
        return resp

    async def healthz(self, request):
        return web.json_response({"ok": True})

    # ---------- API ----------
    async def api_info(self, request):
        g = await self.gid()
        brand = await get_brand(self.bot, g)
        return web.json_response({
            "name": brand["name"], "color": f"#{brand['color']:06X}", "logo": brand["logo"], "banner": brand["banner"],
            "invite": brand["invite"], "website": brand["website"],
            "modes": [self.mode_info(m["key"]) for m in config.MODES], "tiers": config.TIERS,
            "points": config.TIER_POINTS, "rank_titles": [[a, b] for a, b in config.RANK_TITLES],
        }, headers={"Cache-Control": "public, max-age=60"})

    async def api_stats(self, request):
        async def make():
            g, db, t = await self.gid(), self.bot.db, now()
            off = int(datetime.datetime.now(self.tz).utcoffset().total_seconds())
            today_start = ((t + off) // 86400) * 86400 - off
            total = (await db.one("SELECT COUNT(*) c FROM tests WHERE guild_id=?", g))["c"]
            today = (await db.one("SELECT COUNT(*) c FROM tests WHERE guild_id=? AND ts>=?", g, today_start))["c"]
            rec = await db.one("SELECT strftime('%Y-%m-%d', ts + ?, 'unixepoch') d, COUNT(*) c FROM tests WHERE guild_id=? "
                               "GROUP BY d ORDER BY c DESC, d DESC LIMIT 1", off, g)
            players = (await db.one("SELECT COUNT(*) c FROM players WHERE guild_id=?", g))["c"]
            ranked = (await db.one("SELECT COUNT(DISTINCT uuid) c FROM ratings WHERE guild_id=?", g))["c"]
            gd = self.bot.get_guild(g)
            presence = bool(getattr(self.bot.intents, "presences", False))
            online = sum(1 for m in gd.members if not m.bot and m.status != discord.Status.offline) if gd and presence else None
            return {"tests_total": total, "tests_today": max(today, 0), "record_tests": rec["c"] if rec else 0, "record_date": rec["d"] if rec else None,
                    "players": players, "ranked": ranked, "discord_online": online, "discord_members": gd.member_count if gd else None}
        return web.json_response(await self.cached("stats", 10, make), headers={"Cache-Control": "no-cache"})

    async def api_ranking(self, request):
        q = request.query
        cat = q.get("category", "global")
        mode = q.get("mode", "")
        if cat not in CATEGORIES:
            raise web.HTTPBadRequest(reason="Nieznana kategoria")
        if mode and mode not in mode_keys(cat):
            raise web.HTTPBadRequest(reason="Nieznany tryb")
        limit = min(max(int(q.get("limit", 50) or 50), 1), 100) if str(q.get("limit", "50")).isdigit() else 50
        offset = max(int(q.get("offset", 0)), 0) if str(q.get("offset", "0")).isdigit() else 0

        async def make():
            return await self.ranking(cat, mode, limit, offset)
        return web.json_response(await self.cached(f"rank:{cat}:{mode}:{limit}:{offset}", 10, make), headers={"Cache-Control": "no-cache"})

    async def ranking(self, cat, mode, limit, offset):
        g, db, t = await self.gid(), self.bot.db, now()
        keys = [mode] if mode else mode_keys(cat)
        ph = ",".join("?" * len(keys))
        if mode:
            total = (await db.one(f"SELECT COUNT(*) c FROM ratings r JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id "
                                  f"WHERE r.guild_id=? AND r.mode=? AND {CLEAN}", g, mode, t))["c"]
            rows = await db.all(f"SELECT p.ign ign, p.uuid uuid, r.tier tier, r.peak peak, r.points pts FROM ratings r "
                                f"JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id WHERE r.guild_id=? AND r.mode=? AND {CLEAN} "
                                f"ORDER BY r.points DESC, r.updated ASC, p.ign LIMIT ? OFFSET ?", g, mode, t, limit, offset)
            items = [{"pos": offset + n, "ign": r["ign"], "points": r["pts"], "tier": r["tier"], "peak": r["peak"], "title": rank_title(r["pts"])}
                     for n, r in enumerate(rows, 1)]
        else:
            total = (await db.one(f"SELECT COUNT(DISTINCT r.uuid) c FROM ratings r JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id "
                                  f"WHERE r.guild_id=? AND r.mode IN ({ph}) AND {CLEAN}", g, *keys, t))["c"]
            rows = await db.all(f"SELECT p.ign ign, p.uuid uuid, SUM(r.points) pts, MIN(r.updated) first FROM ratings r "
                                f"JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id WHERE r.guild_id=? AND r.mode IN ({ph}) AND {CLEAN} "
                                f"GROUP BY p.uuid ORDER BY pts DESC, first ASC, p.ign LIMIT ? OFFSET ?", g, *keys, t, limit, offset)
            tiers = {}
            if rows:
                uu = [r["uuid"] for r in rows]
                for r in await db.all(f"SELECT uuid, mode, tier FROM ratings WHERE guild_id=? AND mode IN ({ph}) "
                                      f"AND uuid IN ({','.join('?' * len(uu))})", g, *keys, *uu):
                    tiers.setdefault(r["uuid"], []).append({"mode": r["mode"], "tier": r["tier"]})
            items = [{"pos": offset + n, "ign": r["ign"], "points": r["pts"], "title": rank_title(r["pts"]),
                      "tiers": sorted(tiers.get(r["uuid"], []), key=lambda x: -tier_idx(x["tier"]))[:6]} for n, r in enumerate(rows, 1)]
        return {"category": cat, "mode": mode or None, "total": total, "offset": offset, "items": items}

    async def api_search(self, request):
        q = request.query.get("q", "").strip()
        if not q or not NICK.match(q):
            return web.json_response({"items": []})
        g, t = await self.gid(), now()
        rows = await self.bot.db.all(
            f"SELECT p.ign ign, COALESCE(SUM(r.points),0) pts FROM players p LEFT JOIN ratings r ON r.uuid=p.uuid AND r.guild_id=p.guild_id "
            f"WHERE p.guild_id=? AND lower(p.ign) LIKE lower(?) ESCAPE '\\' AND {CLEAN} GROUP BY p.uuid "
            f"ORDER BY (lower(p.ign)=lower(?)) DESC, pts DESC, p.ign LIMIT 8", g, like_escape(q) + "%", t, q)
        return web.json_response({"items": [{"ign": r["ign"], "points": r["pts"]} for r in rows]}, headers={"Cache-Control": "no-cache"})

    async def position(self, g, t, keys, mine):
        ph = ",".join("?" * len(keys))
        r = await self.bot.db.one(
            f"SELECT COUNT(*) c FROM (SELECT SUM(r.points) s FROM ratings r JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id "
            f"WHERE r.guild_id=? AND r.mode IN ({ph}) AND {CLEAN} GROUP BY r.uuid HAVING s > ?)", g, *keys, t, mine)
        return r["c"] + 1

    async def api_player(self, request):
        nick = request.match_info["nick"]
        if not NICK.match(nick):
            raise web.HTTPNotFound(reason="Nie znaleziono gracza")
        g, db, t = await self.gid(), self.bot.db, now()
        p = await db.one(f"SELECT p.* FROM players p WHERE p.guild_id=? AND lower(p.ign)=lower(?) AND {CLEAN}", g, nick, t)
        if not p:                                                       # gracz mógł zmienić nick — szukamy po starym
            p = await db.one(f"SELECT p.* FROM name_history h JOIN players p ON p.guild_id=h.guild_id AND p.uuid=h.uuid "
                             f"WHERE h.guild_id=? AND lower(h.old_name)=lower(?) AND {CLEAN} ORDER BY h.rowid DESC", g, nick, t)
        if not p:
            raise web.HTTPNotFound(reason="Nie znaleziono gracza")
        rows = await db.all("SELECT mode, tier, peak, points FROM ratings WHERE guild_id=? AND uuid=?", g, p["uuid"])
        ratings = []
        for r in sorted(rows, key=lambda r: [m["key"] for m in config.MODES].index(r["mode"]) if mode_by_key(r["mode"]) else 99):
            if not mode_by_key(r["mode"]):
                continue
            better = (await db.one(f"SELECT COUNT(*) c FROM ratings r JOIN players p ON p.uuid=r.uuid AND p.guild_id=r.guild_id "
                                   f"WHERE r.guild_id=? AND r.mode=? AND r.points>? AND {CLEAN}", g, r["mode"], r["points"], t))["c"]
            ratings.append({**self.mode_info(r["mode"]), "tier": r["tier"], "peak": r["peak"], "points": r["points"], "pos": better + 1})
        total = sum(r["points"] for r in ratings)
        cats = {}
        for c in CATEGORIES:
            pts = sum(r["points"] for r in ratings if c == "global" or r["group"] == c)
            cats[c] = {"points": pts, "pos": await self.position(g, t, mode_keys(c), pts) if pts else None}
        tests = await db.all("SELECT ts, mode, old_tier, new_tier FROM tests WHERE guild_id=? AND uuid=? ORDER BY ts DESC, id DESC LIMIT 8", g, p["uuid"])
        chain = [r["old_name"] for r in await db.all("SELECT old_name FROM name_history WHERE guild_id=? AND uuid=? ORDER BY rowid", g, p["uuid"])]
        return web.json_response({
            "ign": p["ign"], "points": total, "title": rank_title(total), "categories": cats, "ratings": ratings,
            "tests": [{"ts": r["ts"], "old": r["old_tier"], "new": r["new_tier"], **self.mode_info(r["mode"])} for r in tests if mode_by_key(r["mode"])],
            "old_names": chain[-5:], "since": p["ts"]}, headers={"Cache-Control": "no-cache"})

    async def api_tests(self, request):
        q = request.query
        mode = q.get("mode", "")
        if mode and not mode_by_key(mode):
            raise web.HTTPBadRequest(reason="Nieznany tryb")
        limit = min(int(q["limit"]), 100) if str(q.get("limit", "")).isdigit() and int(q["limit"]) > 0 else 40
        offset = int(q["offset"]) if str(q.get("offset", "")).isdigit() else 0

        async def make():
            g, t = await self.gid(), now()
            args = [g] + ([mode] if mode else [])
            rows = await self.bot.db.all(
                f"SELECT t.ts ts, t.mode mode, COALESCE(p.ign, t.ign) ign, t.old_tier old, t.new_tier new FROM tests t "
                f"LEFT JOIN players p ON p.guild_id=t.guild_id AND p.uuid=t.uuid WHERE t.guild_id=?{' AND t.mode=?' if mode else ''} "
                f"AND NOT EXISTS (SELECT 1 FROM punishments x WHERE x.guild_id=t.guild_id AND x.active=1 AND (x.until=0 OR x.until>?) "
                f"AND (x.uuid=t.uuid OR lower(x.ign)=lower(t.ign))) ORDER BY t.ts DESC, t.id DESC LIMIT ? OFFSET ?", *args, t, limit, offset)
            return {"items": [{"ts": r["ts"], "ign": r["ign"], "old": r["old"], "new": r["new"], **self.mode_info(r["mode"])} for r in rows
                              if mode_by_key(r["mode"])]}
        return web.json_response(await self.cached(f"tests:{mode}:{limit}:{offset}", 5, make), headers={"Cache-Control": "no-cache"})

    async def api_live(self, request):
        """Strumień zdarzeń (Server-Sent Events): nowy wynik testu pojawia się na otwartych stronach bez odświeżania."""
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache", "X-Accel-Buffering": "no",
                                           "Access-Control-Allow-Origin": "*"})
        await resp.prepare(request)
        q = asyncio.Queue()
        self.clients.add(q)
        try:
            await resp.write(b"retry: 5000\n\n")
            while True:
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=25)
                except asyncio.TimeoutError:
                    await resp.write(b": ping\n\n")                    # podtrzymanie połączenia (proxy zrywa ciche)
                    continue
                if ev is None:
                    break
                await resp.write(f"data: {json.dumps(ev, ensure_ascii=False)}\n\n".encode())
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            self.clients.discard(q)
        return resp


async def setup(bot):
    await bot.add_cog(Web(bot))
