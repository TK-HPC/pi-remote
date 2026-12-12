"""pi-remote bridge daemon: owns the `pi --mode rpc` process.

Runs as its own systemd unit (pi-bridge.service) so the web server
(server.py) can restart, crash, or redeploy without killing an in-flight
agent run. The web server connects over a unix socket and becomes a thin
inspector/poster: it forwards commands and relays events.

Socket protocol (one JSON object per line per connection):
  {"op": "send", "command": {...}, "wait": bool, "timeout": float}
      -> {"ok": true, "result": <rpc response>} | {"ok": false, "error": str}
  {"op": "state"}                    -> {"ok": true, "state": {...}}
  {"op": "ensure", "cwd": str|null}  -> {"ok": true} | {"ok": false, ...}
  {"op": "broadcast", "event": {...}}-> {"ok": true}
  {"op": "events"}                   -> connection becomes an event stream:
                                        {"ev": <event>} lines until disconnect.
"""

import asyncio
import json
import os
from pathlib import Path

WORKDIR = Path.home() / "Project" / "pi-remote"
PI_BIN = str(Path.home() / ".pi/agent/bin/pi")
SOCK = Path(f"/run/user/{os.getuid()}/pi-remote-bridge.sock")

TRUNCATE = 2000  # max chars kept for tool args / partial results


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


def state_snapshot() -> dict:
    return {
        "alive": bridge.alive, "busy": bridge.busy, "lastError": bridge.last_error,
        "cwd": bridge.cwd, "sessionFile": bridge.session_file, "sessionName": bridge.session_name,
        "model": bridge.model,
    }


async def _reply(writer, obj: dict):
    writer.write((json.dumps(obj) + "\n").encode())
    await writer.drain()


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    q = None
    try:
        line = await reader.readline()
        if not line:
            return
        msg = json.loads(line)
        op = msg.get("op")
        if op == "events":
            q = bridge.subscribe()
            while True:
                ev = await q.get()
                writer.write((json.dumps({"ev": ev}) + "\n").encode())
                await writer.drain()
        elif op == "state":
            await _reply(writer, {"ok": True, "state": state_snapshot()})
        elif op == "ensure":
            try:
                await bridge.ensure(cwd=msg.get("cwd"))
                await _reply(writer, {"ok": True})
            except Exception as e:
                await _reply(writer, {"ok": False, "error": str(e)})
        elif op == "broadcast":
            bridge.broadcast(msg.get("event") or {})
            await _reply(writer, {"ok": True})
        elif op == "send":
            command = msg.get("command") or {}
            ctype = command.get("type")
            if ctype == "prompt":
                bridge.last_error = None
            try:
                res = await bridge.send(command, wait_response=bool(msg.get("wait", True)),
                                        timeout=float(msg.get("timeout", 15)))
            except Exception as e:
                await _reply(writer, {"ok": False, "error": str(e)})
                return
            # keep daemon-side attributes fresh
            if res and res.get("success"):
                if ctype == "set_model" and res.get("data"):
                    bridge.model = res["data"]
                elif ctype == "get_state":
                    bridge._apply_state(res.get("data") or {})
                elif ctype == "new_session":
                    bridge.session_name = None
            await _reply(writer, {"ok": True, "result": res})
        else:
            await _reply(writer, {"ok": False, "error": f"unknown op: {op}"})
    except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
        pass
    except Exception:
        pass
    finally:
        if q is not None:
            bridge.unsubscribe(q)
        try:
            writer.close()
        except Exception:
            pass


async def main():
    if SOCK.exists():
        SOCK.unlink()
    server = await asyncio.start_unix_server(handle_client, path=str(SOCK), limit=64 * 1024 * 1024)
    print(f"pi-bridge listening on {SOCK}", flush=True)
    asyncio.create_task(bridge.ensure())  # warm start pi in background
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        if SOCK.exists():
            SOCK.unlink()