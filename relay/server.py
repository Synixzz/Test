"""
MobileConnect Relay – läuft auf Render (oder jedem anderen Host mit HTTPS).

Handy  --wss-->  Relay  <--wss--  PC (baut die Verbindung selbst nach AUSSEN auf)

Dadurch braucht der PC keine offene Firewall, keine IP-Adresse und Handy und PC
müssen nicht im selben WLAN sein. Zuordnung über einen geheimen, zufälligen
Raum-Schlüssel (128 Bit), den der PC erzeugt und per QR-Code ans Handy gibt.
"""
import asyncio
import json
import os
import time
from pathlib import Path

from aiohttp import WSMsgType, web

STATIC = Path(__file__).parent / "static"
MAX_MSG = 64 * 1024

agents: dict[str, web.WebSocketResponse] = {}           # room -> PC-Verbindung
agent_state: dict[str, dict] = {}                        # room -> {"paused": bool, "pc": str}
phones: dict[str, set[web.WebSocketResponse]] = {}       # room -> Handy-Verbindungen
fails: dict[str, tuple[int, float]] = {}                 # ip -> (Fehlversuche, gesperrt bis)


def valid_room(room: str) -> bool:
    return 16 <= len(room) <= 64 and all(c.isalnum() or c in "-_" for c in room)


def client_ip(request: web.Request) -> str:
    return (request.headers.get("X-Forwarded-For", "").split(",")[0].strip() or request.remote or "?")


async def send(ws: web.WebSocketResponse, obj) -> None:
    if not ws.closed:
        try:
            await ws.send_str(json.dumps(obj))
        except ConnectionResetError:
            pass


# ------------------------------------------------------------------ Seiten

async def page(request: web.Request) -> web.StreamResponse:
    name = request.match_info.get("name") or "index.html"
    if name not in ("index.html", "manifest.json", "icon.png"):
        raise web.HTTPNotFound()
    resp = web.FileResponse(STATIC / name)
    resp.headers["Cache-Control"] = "no-store"
    return resp


async def health(_: web.Request) -> web.Response:
    return web.Response(text=f"ok – {len(agents)} PC(s) online")


# ------------------------------------------------------------------ PC (Agent)

async def agent_ws(request: web.Request) -> web.WebSocketResponse:
    room = request.query.get("room", "")
    ws = web.WebSocketResponse(heartbeat=25, max_msg_size=MAX_MSG)
    await ws.prepare(request)
    if not valid_room(room):
        await ws.close(code=4000, message=b"bad room")
        return ws

    old = agents.get(room)
    if old is not None and not old.closed:
        await old.close(code=4001, message=b"replaced")       # PC neu gestartet -> alte Verbindung ersetzen
    agents[room] = ws
    agent_state[room] = {"paused": False, "pc": request.query.get("pc", "PC")[:40]}
    await send(ws, {"t": "hello", "phones": len(phones.get(room, ()))})
    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            try:
                m = json.loads(msg.data)
            except ValueError:
                continue
            if m.get("t") == "status":
                agent_state[room]["paused"] = bool(m.get("paused"))
            elif m.get("t") == "kick":                            # "Neuer Code" am PC -> Handys trennen
                for p in list(phones.get(room, ())):
                    await send(p, {"t": "auth", "ok": False, "error": "Am PC wurde ein neuer Code erstellt. Bitte neu scannen."})
                    await p.close()
    finally:
        if agents.get(room) is ws:
            agents.pop(room, None)
            for p in list(phones.get(room, ())):
                await send(p, {"t": "pcstatus", "online": False})
    return ws


# ------------------------------------------------------------------ Handy

async def phone_ws(request: web.Request) -> web.WebSocketResponse:
    ip = client_ip(request)
    ws = web.WebSocketResponse(heartbeat=25, max_msg_size=MAX_MSG)
    await ws.prepare(request)

    try:
        first = await ws.receive(timeout=15)
        m = json.loads(first.data) if first.type == WSMsgType.TEXT else {}
    except (asyncio.TimeoutError, ValueError):
        await ws.close()
        return ws
    if m.get("t") != "auth":
        await ws.close()
        return ws

    n, until = fails.get(ip, (0, 0.0))
    if until > time.time():
        await send(ws, {"t": "auth", "ok": False, "error": "Zu viele Fehlversuche. Bitte 1 Minute warten."})
        await ws.close()
        return ws

    room = str(m.get("code", ""))
    agent = agents.get(room)
    if not valid_room(room):
        n += 1
        fails[ip] = (n, time.time() + 60 if n >= 10 else 0.0)
        await send(ws, {"t": "auth", "ok": False, "error": "Ungültiger Code. Bitte QR-Code am PC neu scannen."})
        await ws.close()
        return ws
    if agent is None or agent.closed:
        # Raum unbekannt oder PC aus: Code behalten und später erneut versuchen
        await send(ws, {"t": "auth", "ok": False, "retry": True,
                        "error": "PC ist nicht online. Ist MobileConnect am PC gestartet?"})
        await ws.close()
        return ws
    fails.pop(ip, None)

    device = str(m.get("device") or "Handy")[:60]
    phones.setdefault(room, set()).add(ws)
    await send(ws, {"t": "auth", "ok": True, "pc": agent_state.get(room, {}).get("pc", "PC")})
    await send(agent, {"t": "phone", "event": "connected", "device": device, "count": len(phones[room])})
    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            try:
                m = json.loads(msg.data)
            except ValueError:
                continue
            t = m.get("t")
            agent = agents.get(room)
            if t == "ping":
                online = agent is not None and not agent.closed
                await send(ws, {"t": "pong", "id": str(m.get("id")), "online": online,
                                "paused": agent_state.get(room, {}).get("paused", False)})
            elif t in ("text", "bs", "key", "mouse", "log") and agent is not None:
                m["device"] = device
                await send(agent, m)
            elif agent is None:
                await send(ws, {"t": "pcstatus", "online": False})
    finally:
        phones.get(room, set()).discard(ws)
        agent = agents.get(room)
        if agent is not None:
            await send(agent, {"t": "phone", "event": "disconnected", "device": device, "count": len(phones.get(room, ()))})
    return ws


def main() -> None:
    app = web.Application()
    app.router.add_get("/", page)
    app.router.add_get("/health", health)
    app.router.add_get("/agent", agent_ws)
    app.router.add_get("/ws", phone_ws)
    app.router.add_get("/{name}", page)
    web.run_app(app, host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))


if __name__ == "__main__":
    main()
