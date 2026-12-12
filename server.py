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

TRUNCATE = 2000  # max chars kept for tool args / partial results
MAX_SCAN_BYTES = 8 * 1024 * 1024  # cap per session file when scanning


def clip(value, limit=TRUNCATE):
    if isinstance(value, str):
        return value if len(value) <= limit else value[:limit] + f"... [+{len(value) - limit} chars]"
    if isinstance(value, dict):
        return {k: clip(v, limit) for k, v in value.items()}
    if isinstance(value, list):
        return [clip(v, limit) for v in value[:20]]
    return value


def light_event(event: dict) -> dict | None:
    """Filter the RPC event stream down to what the UI needs."""
    etype = event.get("type")
    if etype == "agent_start":
        return {"type": "agent_start"}
    if etype == "agent_settled":
        return {"type": "agent_settled", "aborted": event.get("aborted", False)}
    if etype == "message_update":
        upd = event.get("assistantMessageEvent") or {}
        utype = upd.get("type")
        if utype == "text_delta":
            return {"type": "text_delta", "contentIndex": upd.get("contentIndex"), "delta": upd.get("delta", "")}
        if utype == "text_end":
            return {"type": "text_end", "contentIndex": upd.get("contentIndex"), "content": upd.get("content", "")}
        if utype == "toolcall_end":
            tc = upd.get("toolCall") or {}
            return {"type": "tool_call", "id": tc.get("id"), "toolName": tc.get("toolName"),
                    "args": clip(tc.get("arguments"))}
        if utype == "error":
            return {"type": "stream_error", "reason": upd.get("reason"), "error": clip(upd.get("error"))}
        return None
    if etype == "tool_execution_start":
        return {"type": "tool_start", "toolCallId": event.get("toolCallId"),
                "toolName": event.get("toolName"), "args": clip(event.get("args"))}
    if etype == "tool_execution_end":
        return {"type": "tool_end", "toolCallId": event.get("toolCallId"),
                "toolName": event.get("toolName"), "isError": event.get("isError", False),
                "durationMs": event.get("durationMs"), "result": clip(event.get("result"))}
    return None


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
            })
    result = []
    for proj in projects.values():
        proj["sessions"].sort(key=lambda s: s["mtime"], reverse=True)
        proj["latest"] = max(s["mtime"] for s in proj["sessions"])
        result.append(proj)
    result.sort(key=lambda p: p["latest"], reverse=True)
    return result


class PiBridge:
    def __init__(self):
        self.proc: asyncio.subprocess.Process | None = None
        self.reader_task: asyncio.Task | None = None
        self.subscribers: list[asyncio.Queue] = []
        self.pending: dict[str, asyncio.Future] = {}
        self._id = 0
        self.busy = False
        self._restarting = False
        self.cwd = str(WORKDIR)
        self.session_file: str | None = None
        self.session_name: str | None = None
        self.model: dict | None = None
        self.last_error: str | None = None

    @property
    def alive(self) -> bool:
        return self.proc is not None and self.proc.returncode is None

    async def ensure(self, cwd: str | None = None):
        """Ensure pi is running, in `cwd` if given (restarts if different)."""
        if cwd and self.alive and cwd != self.cwd:
            await self._kill()
        if self.alive:
            return
        self.cwd = cwd or self.cwd
        self._restarting = False
        self.last_error = None
        self.proc = await asyncio.create_subprocess_exec(
            PI_BIN, "--mode", "rpc",
            cwd=self.cwd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            limit=64 * 1024 * 1024,
        )
        self.reader_task = asyncio.create_task(self._read_loop())
        state = await self.send({"type": "get_state"}, wait_response=True)
        if state.get("success"):
            self._apply_state(state.get("data") or {})

    async def _kill(self):
        self._restarting = True
        self.busy = False
        task = self.reader_task
        if self.proc and self.proc.returncode is None:
            try:  # cancel in-flight work so pi can exit promptly
                self.proc.stdin.write(b'{"type":"abort"}\n')
                await self.proc.stdin.drain()
            except Exception:
                pass
            try:
                self.proc.stdin.close()
            except Exception:
                pass
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=3)
            except asyncio.TimeoutError:
                self.proc.kill()
                await self.proc.wait()
        self.proc = None
        self.reader_task = None
        # wait for the old read loop to finish BEFORE ensure() clears the
        # restarting flag, so its EOF never broadcasts a fake "pi died"
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=3)
            except asyncio.TimeoutError:
                task.cancel()
            except Exception:
                pass  # reader crashed on a malformed line; not fatal here

    def _apply_state(self, data: dict):
        self.session_file = data.get("sessionFile") or self.session_file
        self.session_name = data.get("sessionName") or self.session_name
        if data.get("model"):
            self.model = data.get("model")

    async def send(self, command: dict, wait_response=False, timeout=15.0):
        await self.ensure()
        self._id += 1
        command["id"] = f"cmd-{self._id}"
        future = None
        if wait_response:
            future = asyncio.get_running_loop().create_future()
            self.pending[command["id"]] = future
        assert self.proc and self.proc.stdin
        self.proc.stdin.write((json.dumps(command) + "\n").encode())
        await self.proc.stdin.drain()
        if future:
            try:
                return await asyncio.wait_for(future, timeout)
            except asyncio.TimeoutError:
                return {"success": False, "error": "timed out waiting for pi"}
            finally:
                self.pending.pop(command["id"], None)
        return {"success": True, "id": command["id"]}

    async def _read_loop(self):
        proc = self.proc
        assert proc and proc.stdout
        while True:
            try:
                line = await proc.stdout.readline()
            except (ValueError, OSError):
                # oversized/malformed line killed the stream; restart pi
                try:
                    proc.kill()
                except Exception:
                    pass
                break
            if not line:
                break
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            rtype = record.get("type")
            if rtype == "response":
                fut = self.pending.get(record.get("id"))
                if fut and not fut.done():
                    fut.set_result(record)
                if not record.get("success"):
                    self.last_error = record.get("error")
                continue
            if rtype == "agent_start":
                self.busy = True
            elif rtype == "agent_settled":
                self.busy = False
            light = light_event(record)
            if light is not None:
                for q in list(self.subscribers):
                    if q.qsize() < 500:
                        q.put_nowait(light)
        # EOF reached. Only treat it as a crash if this reader still owns the
        # current process; after an intentional restart a stale reader would
        # otherwise clobber the fresh process and emit a fake pi_died.
        if self.proc is not proc or self._restarting:
            return  # stale reader after an intentional restart
        self.proc = None
        self.busy = False
        for fut in self.pending.values():
            if not fut.done():
                fut.set_result({"success": False, "error": "pi exited"})
        self.pending.clear()
        self.broadcast({"type": "pi_died"})

        def _auto_restart():
            asyncio.ensure_future(self.ensure())
        asyncio.get_running_loop().call_later(1.0, _auto_restart)

    def broadcast(self, event: dict):
        for q in list(self.subscribers):
            q.put_nowait(event)

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self.subscribers.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        if q in self.subscribers:
            self.subscribers.remove(q)

    async def shutdown(self):
        await self._kill()


bridge = PiBridge()


@asynccontextmanager
async def lifespan(app):
    asyncio.create_task(bridge.ensure())  # warm start in background
    yield
    await bridge.shutdown()


app = FastAPI(title="pi-remote", lifespan=lifespan)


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
    return {
        "alive": bridge.alive, "busy": bridge.busy, "lastError": bridge.last_error,
        "cwd": bridge.cwd, "sessionFile": bridge.session_file, "sessionName": bridge.session_name,
        "model": bridge.model,
    }


@app.get("/api/models")
async def models():
    r = await bridge.send({"type": "get_available_models"}, wait_response=True)
    data = (r or {}).get("data") or {}
    return {"models": data.get("models") or []}


@app.get("/api/commands")
async def commands():
    r = await bridge.send({"type": "get_commands"}, wait_response=True)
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
    r = await bridge.send(cmd, wait_response=True)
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
    r = await bridge.send({"type": "set_model", "modelId": model_id}, wait_response=True)
    if r and r.get("success") and r.get("data"):
        bridge.model = r["data"]
    return {"success": bool(r and r.get("success")), "error": (r or {}).get("error")}


@app.get("/api/projects")
async def projects():
    return {"projects": list_projects(), "current": {"cwd": bridge.cwd, "sessionFile": bridge.session_file}}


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
    bridge.last_error = None
    cmd = {"type": "prompt", "message": message}
    if images:
        cmd["images"] = images
    result = await bridge.send(cmd, wait_response=True)
    if not result.get("success"):
        return JSONResponse({"success": False, "error": result.get("error", "failed")}, status_code=502)
    return {"success": True, "disposition": result.get("data", {}).get("disposition")}


@app.post("/api/abort")
async def abort():
    if not bridge.alive:
        return {"success": False, "error": "pi not running"}
    await bridge.send({"type": "abort"})
    return {"success": True}


async def _session_payload():
    """Current session info + rendered history, via pi itself."""
    state_res = await bridge.send({"type": "get_state"}, wait_response=True)
    if state_res.get("success"):
        bridge._apply_state(state_res.get("data") or {})
    msgs_res = await bridge.send({"type": "get_messages"}, wait_response=True)
    history = []
    if msgs_res.get("success"):
        for msg in (msgs_res.get("data") or {}).get("messages", []):
            text = message_text(msg)
            if text:
                history.append({"role": msg.get("role"), "text": text})
    return {
        "cwd": bridge.cwd, "sessionFile": bridge.session_file, "sessionName": bridge.session_name,
        "history": history,
    }


@app.get("/api/history")
async def history():
    """Read-only: current session info + history (no switching)."""
    if not bridge.alive:
        return {"cwd": bridge.cwd, "sessionFile": bridge.session_file,
                "sessionName": bridge.session_name, "history": []}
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
    if bridge.busy:
        await bridge.send({"type": "abort"})
    try:
        await bridge.ensure(cwd=meta["cwd"])
        res = await bridge.send({"type": "switch_session", "sessionPath": path}, wait_response=True)
    except Exception as e:
        return JSONResponse({"success": False, "error": f"switch failed: {e}"}, status_code=502)
    if not isinstance(res, dict) or not res.get("success"):
        return JSONResponse({"success": False, "error": res.get("error", "switch failed")}, status_code=502)
    payload = await _session_payload()
    bridge.broadcast({"type": "history", **payload})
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
    if bridge.busy:
        await bridge.send({"type": "abort"})
    await bridge.ensure(cwd=cwd)
    res = await bridge.send({"type": "new_session"}, wait_response=True)
    if not res.get("success"):
        return JSONResponse({"success": False, "error": res.get("error", "new session failed")}, status_code=502)
    bridge.session_name = None
    payload = await _session_payload()
    bridge.broadcast({"type": "history", **payload})
    return {"success": True, **payload}


@app.get("/api/events")
async def events(request: Request):
    q = bridge.subscribe()

    async def stream():
        try:
            yield f"data: {json.dumps({'type': 'hello', 'alive': bridge.alive})}\n\n"
            while not (await request.is_disconnected()):
                try:
                    event = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            bridge.unsubscribe(q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8790, timeout_graceful_shutdown=3)
