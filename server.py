"""pi-remote: web chat UI that remote-controls Pi Code via RPC mode.

- Spawns `pi --mode rpc` as a child process (sessions persisted to disk).
- Streams events to the browser over SSE.
- Lists Pi sessions grouped by project (scanned from ~/.pi/agent/sessions).
- Can open/switch sessions and start new ones, restarting pi when the
  project directory changes.
"""

import asyncio
import base64
import json
import mimetypes
import os
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

WORKDIR = Path.home() / "Project" / "pi-remote"
UPLOADS_DIR = WORKDIR / "uploads"
MAX_UPLOAD = 25 * 1024 * 1024
PROJECTS_ROOT = Path.home() / "Project"
PI_BIN = str(Path.home() / ".pi/agent/bin/pi")
SESSIONS_ROOT = Path.home() / ".pi" / "agent" / "sessions"
_WARNED_GHOST = set()
_USAGE_CACHE = {"ts": 0.0, "data": None}
_LASTGOOD_FILE = Path(f"/run/user/{os.getuid()}/pi-remote-last-session")

def _load_last_good():
    try:
        return _LASTGOOD_FILE.read_text().strip() or None
    except Exception:
        return None

def set_last_good(p):
    _LAST_GOOD["path"] = p
    try:
        _LASTGOOD_FILE.write_text(p or "")
    except Exception:
        pass

_LAST_GOOD = {"path": _load_last_good()}

def resolve_session_file(st):
    """pi's get_state.sessionFile can stick on a deleted path after external
    deletion; prefer a known-good path we opened ourselves when it exists."""
    sf = st.get("sessionFile")
    if sf and Path(sf).exists():
        return sf, False
    lp = _LAST_GOOD["path"]
    if lp and Path(lp).exists():
        return lp, False
    # a brand-new session has no file on disk until its first message;
    # that is not "deleted elsewhere" — only flag missing with real content.
    return sf, bool(st.get("messageCount"))

TRUNCATE = 2000  # max chars kept for tool args / partial results
MAX_SCAN_BYTES = 8 * 1024 * 1024  # cap per session file when scanning

JUNK_EXACT = {"pong", "ping", "yo", "hey", "hello", "hi", "test", "ok", "continue", "auto-start ok"}


def _is_junk(size: int, first_user: str | None) -> bool:
    """Tiny probe/test sessions (pong tests, 'Yo', 'Continue') — hidden by default in the UI."""
    if size >= 30_000:
        return False
    fu = (first_user or "").strip().lower()
    if fu in JUNK_EXACT:
        return True
    return fu.startswith(("reply with", "reply exactly", "count from"))


def clip(value, limit=TRUNCATE):
    if isinstance(value, str):
        return value if len(value) <= limit else value[:limit] + f"... [+{len(value) - limit} chars]"
    if isinstance(value, dict):
        return {k: clip(v, limit) for k, v in value.items()}
    if isinstance(value, list):
        return [clip(v, limit) for v in value[:20]]
    return value


def message_text(msg: dict) -> str | None:
    """Extract display text from an AgentMessage; None if not displayable."""
    role = msg.get("role")
    if role not in ("user", "assistant"):
        return None
    content = msg.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text"]
        text = "\n".join(p for p in parts if p)
        return text or None
    return None


def scan_session_file(path: Path) -> dict | None:
    """Read session metadata: id, cwd, display name, first user message."""
    try:
        with open(path, "rb") as f:
            raw = f.read(MAX_SCAN_BYTES)
    except OSError:
        return None
    lines = raw.decode("utf-8", errors="replace").split("\n")
    meta = {"path": str(path), "id": None, "cwd": None, "name": None,
            "firstUser": None, "mtime": path.stat().st_mtime}
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        rtype = rec.get("type")
        if rtype == "session" and meta["id"] is None:
            meta["id"] = rec.get("id")
            meta["cwd"] = rec.get("cwd")
            meta["ts"] = rec.get("timestamp")
        elif rtype == "session_info" and rec.get("name"):
            meta["name"] = rec["name"]  # last one wins
        elif rtype == "message" and meta["firstUser"] is None:
            msg = rec.get("message") or {}
            if msg.get("role") == "user":
                meta["firstUser"] = (message_text(msg) or "")[:120]
    if meta["id"] is None:
        return None
    meta["junk"] = _is_junk(path.stat().st_size, meta["firstUser"])
    return meta


def _display_name(cwd: str) -> str:
    p = Path(cwd)
    if p == Path.home():
        return "home"
    return p.name or str(cwd)


def list_projects() -> list[dict]:
    """Group all pi sessions by project cwd, newest activity first."""
    projects: dict[str, dict] = {}
    if not SESSIONS_ROOT.is_dir():
        return []
    for dirpath in sorted(SESSIONS_ROOT.iterdir()):
        if not dirpath.is_dir():
            continue
        for jf in dirpath.glob("*.jsonl"):
            meta = scan_session_file(jf)
            if not meta:
                continue
            cwd = meta["cwd"] or dirpath.name
            proj = projects.setdefault(cwd, {"cwd": cwd, "name": _display_name(cwd), "sessions": []})
            proj["sessions"].append({
                "path": meta["path"], "id": meta["id"], "name": meta["name"],
                "firstUser": meta["firstUser"], "mtime": meta["mtime"],
                "junk": meta.get("junk", False),
            })
    result = []
    for proj in projects.values():
        proj["sessions"].sort(key=lambda s: s["mtime"], reverse=True)
        proj["latest"] = max(s["mtime"] for s in proj["sessions"])
        result.append(proj)
    result.sort(key=lambda p: p["latest"], reverse=True)
    return result


SOCK = Path(f"/run/user/{os.getuid()}/pi-remote-bridge.sock")


class DaemonClient:
    """Thin client talking to bridge.py over the unix socket."""

    async def _call(self, msg: dict, timeout: float = 30):
        reader, writer = await asyncio.open_unix_connection(str(SOCK), limit=64 * 1024 * 1024)
        try:
            writer.write((json.dumps(msg) + "\n").encode())
            await writer.drain()
            line = await asyncio.wait_for(reader.readline(), timeout)
            return json.loads(line) if line else {"ok": False, "error": "daemon closed"}
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def send(self, command: dict, wait_response=True, timeout=15):
        r = await self._call({"op": "send", "command": command, "wait": wait_response,
                              "timeout": timeout}, timeout + 10)
        if not r.get("ok"):
            return {"success": False, "error": r.get("error", "daemon error")}
        return r.get("result") or {"success": True}

    async def state(self) -> dict:
        r = await self._call({"op": "state"}, 10)
        if r.get("ok"):
            return r["state"]
        return {"alive": False, "busy": False, "lastError": "bridge unreachable",
                "cwd": str(WORKDIR), "sessionFile": None, "sessionName": None, "model": None}

    async def ensure(self, cwd: str | None = None):
        r = await self._call({"op": "ensure", "cwd": cwd}, 30)
        if not r.get("ok"):
            raise RuntimeError(r.get("error", "ensure failed"))

    async def broadcast(self, event: dict):
        await self._call({"op": "broadcast", "event": event}, 10)


client = DaemonClient()

app = FastAPI(title="pi-remote")


@app.middleware("http")
async def no_store(request, call_next):
    resp = await call_next(request)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.get("/", response_class=HTMLResponse)
async def index():
    # read per request so UI tweaks go live on refresh, no server restart
    return (WORKDIR / "index.html").read_text()


@app.get("/api/state")
async def state():
    st = await client.state()
    sf, missing = resolve_session_file(st)
    st["sessionFile"] = sf
    st["sessionMissing"] = missing
    return st


@app.get("/api/usage")
async def usage():
    now = time.time()
    if _USAGE_CACHE["data"] and now - _USAGE_CACHE["ts"] < 60:
        return _USAGE_CACHE["data"]
    data = await asyncio.to_thread(_scan_usage)
    _USAGE_CACHE.update(ts=now, data=data)
    return data


def _scan_usage():
    """All-time token usage, same source as Claude Code's stats: the session
    files on disk. Cached for 60s; the scan touches ~100MB so keep it off-loop."""
    tot = {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}
    days = {}
    models = {}
    sess = 0
    for f in sorted(SESSIONS_ROOT.glob("*/*.jsonl")):
        sess += 1
        try:
            fh = open(f, encoding="utf-8", errors="replace")
        except Exception:
            continue
        with fh:
            for line in fh:
                if '"usage"' not in line:
                    continue
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                m = d.get("message") or {}
                u = m.get("usage")
                if not u:
                    continue
                tot["input"] += u.get("input") or 0
                tot["output"] += u.get("output") or 0
                tot["cacheRead"] += u.get("cacheRead") or 0
                tot["cacheWrite"] += u.get("cacheWrite") or 0
                tot["total"] += u.get("totalTokens") or 0
                ts = (d.get("timestamp") or "")[:10]
                if ts:
                    days[ts] = days.get(ts, 0) + (u.get("totalTokens") or 0)
                if m.get("role") == "assistant":
                    mod = d.get("model") or m.get("model")
                    if mod and len(mod) < 40:
                        models[mod] = models.get(mod, 0) + 1
    keys = sorted(days)
    best = max(days, key=days.get) if days else None
    span = None
    if keys:
        a = datetime.fromisoformat(keys[0]).date()
        b = datetime.fromisoformat(keys[-1]).date()
        span = (b - a).days + 1
    return {
        "sessions": sess,
        "activeDays": len(days),
        "rangeDays": span,
        "range": [keys[0], keys[-1]] if keys else None,
        "mostActiveDay": best,
        "models": sorted(models.items(), key=lambda kv: -kv[1])[:5],
        "tokens": tot,
        "days": days,
    }


@app.get("/api/models")
async def models():
    r = await client.send({"type": "get_available_models"})
    data = (r or {}).get("data") or {}
    return {"models": data.get("models") or []}


@app.get("/api/commands")
async def commands():
    r = await client.send({"type": "get_commands"})
    data = (r or {}).get("data") or {}
    return {"commands": data.get("commands") or []}


@app.post("/api/compact")
async def compact(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    cmd = {"type": "compact"}
    if body.get("instructions"):
        cmd["customInstructions"] = body["instructions"]
    r = await client.send(cmd)
    return {"success": bool(r and r.get("success")), "error": (r or {}).get("error")}


@app.get("/api/thinking")
async def thinking_get():
    lv = await client.send({"type": "get_available_thinking_levels"})
    st = await client.send({"type": "get_state"})
    levels = ((lv or {}).get("data") or {}).get("levels") or []
    current = ((st or {}).get("data") or {}).get("thinkingLevel")
    return {"levels": levels, "current": current}


@app.post("/api/thinking")
async def thinking_set(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    level = body.get("level")
    if not level:
        return {"success": False, "error": "level required"}
    r = await client.send({"type": "set_thinking_level", "level": level})
    return {"success": bool(r and r.get("success")), "error": (r or {}).get("error")}


@app.post("/api/set_model")
async def set_model(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    model_id = body.get("modelId")
    if not model_id:
        return {"success": False, "error": "modelId required"}
    r = await client.send({"type": "set_model", "modelId": model_id})
    return {"success": bool(r and r.get("success")), "error": (r or {}).get("error")}


@app.get("/api/projects")
async def projects():
    st = await client.state()
    return {"projects": list_projects(), "current": {"cwd": st["cwd"], "sessionFile": st["sessionFile"]}}


@app.post("/api/attach")
async def attach(request: Request):
    """Save an uploaded file (base64) to uploads/ so pi can read it by path."""
    body = await request.json()
    name = Path(body.get("name") or "attachment").name
    data = body.get("data")
    if not name or not data:
        return JSONResponse({"success": False, "error": "name and data required"}, status_code=400)
    try:
        raw = base64.b64decode(data)
    except Exception:
        return JSONResponse({"success": False, "error": "invalid base64"}, status_code=400)
    if len(raw) > MAX_UPLOAD:
        return JSONResponse({"success": False, "error": "file too large (max 25MB)"}, status_code=413)
    UPLOADS_DIR.mkdir(exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    path = UPLOADS_DIR / f"{stamp}_{name}"
    path.write_bytes(raw)
    return {"success": True, "path": str(path), "name": name, "size": len(raw)}


@app.post("/api/prompt")
async def prompt(request: Request):
    body = await request.json()
    message = (body.get("message") or "").strip()
    images = body.get("images") or []
    if not message and not images:
        return JSONResponse({"success": False, "error": "empty message"}, status_code=400)
    st = await client.state()
    if st["busy"]:
        return JSONResponse({"success": False, "error": "agent is busy — wait for the reply or press Stop"}, status_code=409)
    cmd = {"type": "prompt", "message": message}
    if images:
        cmd["images"] = images
    result = await client.send(cmd)
    if not result.get("success"):
        return JSONResponse({"success": False, "error": result.get("error", "failed")}, status_code=502)
    return {"success": True, "disposition": result.get("data", {}).get("disposition")}


@app.post("/api/abort")
async def abort():
    st = await client.state()
    if not st["alive"]:
        return {"success": False, "error": "pi not running"}
    await client.send({"type": "abort"}, wait_response=False)
    return {"success": True}


async def _session_payload():
    """Current session info + rendered history, via pi itself."""
    msgs_res = await client.send({"type": "get_messages"})
    history = []
    if msgs_res.get("success"):
        for msg in (msgs_res.get("data") or {}).get("messages", []):
            text = message_text(msg)
            entry = {"role": msg.get("role"), "text": text}
            if msg.get("role") == "user":
                content = msg.get("content")
                imgs = [
                    {"mime": b.get("mimeType", "image/png"), "data": b["data"]}
                    for b in (content if isinstance(content, list) else [])
                    if isinstance(b, dict) and b.get("type") == "image" and b.get("data")
                ]
                if imgs:
                    entry["images"] = imgs
            if text or entry.get("images"):
                history.append(entry)
    st = await client.state()
    sf, missing = resolve_session_file(st)
    if sf and Path(sf).exists():
        set_last_good(sf)
    if missing and st["sessionFile"] not in _WARNED_GHOST:
        _WARNED_GHOST.add(st["sessionFile"])
        print(f"WARNING: session file vanished (deleted externally?): {st['sessionFile']}", flush=True)
    return {
        "cwd": st["cwd"], "sessionFile": sf, "sessionName": st["sessionName"],
        "sessionMissing": missing,
        "history": history,
    }


@app.get("/api/history")
async def history():
    """Read-only: current session info + history (no switching)."""
    st = await client.state()
    if not st["alive"]:
        sf, missing = resolve_session_file(st)
        return {"cwd": st["cwd"], "sessionFile": sf, "sessionMissing": missing,
                "sessionName": st["sessionName"], "history": []}
    return await _session_payload()


@app.post("/api/open_session")
async def open_session(request: Request):
    body = await request.json()
    path = body.get("path")
    if not path or not Path(path).is_file():
        return JSONResponse({"success": False, "error": "session not found"}, status_code=404)
    meta = scan_session_file(Path(path))
    if not meta:
        return JSONResponse({"success": False, "error": "unreadable session"}, status_code=400)
    st = await client.state()
    if st["busy"]:
        return JSONResponse({"success": False, "error": "agent is busy — press Stop first, then switch"}, status_code=409)
    try:
        await client.ensure(cwd=meta["cwd"])
        res = await client.send({"type": "switch_session", "sessionPath": path})
    except Exception as e:
        return JSONResponse({"success": False, "error": f"switch failed: {e}"}, status_code=502)
    if not isinstance(res, dict) or not res.get("success"):
        return JSONResponse({"success": False, "error": res.get("error", "switch failed")}, status_code=502)
    _LAST_GOOD["path"] = path
    set_last_good(path)
    payload = await _session_payload()
    await client.broadcast({"type": "history", **payload})
    return {"success": True, **payload}


@app.get("/api/folders")
async def folders():
    items = []
    if PROJECTS_ROOT.is_dir():
        for p in sorted(PROJECTS_ROOT.iterdir(), key=lambda x: x.name.lower()):
            if p.is_dir() and not p.name.startswith("."):
                items.append({"name": p.name, "path": str(p)})
    return {"folders": items, "home": str(Path.home())}


@app.post("/api/new_session")
async def new_session(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    cwd = body.get("cwd")
    if cwd:
        cp = Path(cwd).expanduser()
        if not cp.is_dir():
            return JSONResponse({"success": False, "error": f"not a directory: {cwd}"}, status_code=400)
        cwd = str(cp)
    st = await client.state()
    if st["busy"]:
        return JSONResponse({"success": False, "error": "agent is busy — press Stop first, then switch"}, status_code=409)
    await client.ensure(cwd=cwd)
    res = await client.send({"type": "new_session"})
    if not res.get("success"):
        return JSONResponse({"success": False, "error": res.get("error", "new session failed")}, status_code=502)
    payload = await _session_payload()
    await client.broadcast({"type": "history", **payload})
    return {"success": True, **payload}


@app.get("/api/events")
async def events(request: Request):
    async def stream():
        st = await client.state()
        yield f"data: {json.dumps({'type': 'hello', 'alive': st['alive']})}\n\n"
        writer = None
        while not (await request.is_disconnected()):
            try:
                reader, writer = await asyncio.open_unix_connection(str(SOCK), limit=64 * 1024 * 1024)
                writer.write((json.dumps({"op": "events"}) + "\n").encode())
                await writer.drain()
                while True:
                    try:
                        line = await asyncio.wait_for(reader.readline(), timeout=15)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    if not line:
                        break
                    try:
                        ev = json.loads(line).get("ev")
                    except Exception:
                        continue
                    if ev:
                        yield f"data: {json.dumps(ev)}\n\n"
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if await request.is_disconnected():
                break
            await asyncio.sleep(1.5)  # daemon gone; retry
        try:
            if writer:
                writer.close()
        except Exception:
            pass

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# --- local file serving (for chat images/videos): allowlisted dirs + Range support ---
FILE_ROOTS = [Path(r).resolve() for r in
              ("/home/ray/media", "/home/ray/Project", "/home/ray/.scratchpad", "/tmp")]
MEDIA_TYPES = {".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime",
               ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
               ".gif": "image/gif", ".webp": "image/webp", ".mp3": "audio/mpeg",
               ".wav": "audio/wav", ".vtt": "text/vtt"}

@app.api_route("/api/file", methods=["GET", "HEAD"])
async def serve_file(path: str, request: Request):
    p = Path(path).resolve()
    if not any(p == root or str(p).startswith(str(root) + os.sep) for root in FILE_ROOTS):
        return JSONResponse({"error": "path not allowed"}, status_code=403)
    if not p.is_file():
        return JSONResponse({"error": "not found"}, status_code=404)
    size = p.stat().st_size
    mime = MEDIA_TYPES.get(p.suffix.lower()) or mimetypes.guess_type(str(p))[0] or "application/octet-stream"
    start, end, status = 0, size - 1, 200
    headers = {"Accept-Ranges": "bytes"}
    rng = request.headers.get("range")
    if rng:
        m = re.match(r"bytes=(\d*)-(\d*)", rng)
        if m and (m.group(1) or m.group(2)):
            if m.group(1):
                start = int(m.group(1))
                if m.group(2):
                    end = min(int(m.group(2)), size - 1)
            else:
                start = max(size - int(m.group(2)), 0)  # suffix range: bytes=-N
            if start > end or start >= size:
                return JSONResponse({"error": "range not satisfiable"}, status_code=416,
                                    headers={"Content-Range": f"bytes */{size}"})
            status = 206
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    length = end - start + 1

    def iter_file():
        with open(p, "rb") as f:
            f.seek(start)
            remaining = length
            while remaining > 0:
                chunk = f.read(min(256 * 1024, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk

    return StreamingResponse(iter_file(), status_code=status, media_type=mime,
                             headers={**headers, "Content-Length": str(length)})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8790, timeout_graceful_shutdown=3)
