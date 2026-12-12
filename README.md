# pi-remote

A web chat UI that remote-controls [Pi Code](https://pi.dev/) from your browser.

pi-remote runs a small FastAPI server on your machine and bridges pi to the browser:
your prompts go in over HTTP, the agent's streaming replies, tool calls, and errors come
back over Server-Sent Events. No build step, no frontend framework — one HTML file,
two small Python files.

![pi-remote on phone](screenshot.png)

## Use it on your phone

The UI works great on a phone. Open the server in **Safari**, then tap
**Share → Add to Home Screen** — it installs and runs like a native app.
The phone needs to be able to reach the server (same LAN or a tunnel), since
it binds to `127.0.0.1` by default.

## Features

- **Live chat streaming** — text deltas render as they arrive; tool calls show name +
  (truncated) arguments and results.
- **Session browser** — every pi session on disk (`~/.pi/agent/sessions`) is grouped by
  project directory, searchable, and one click away. Switching sessions re-renders the
  full history.
- **New sessions anywhere** — pick any folder under `~/Project` (or type a custom path);
  the daemon restarts pi in that directory when needed.
- **Model switcher** — list all configured models and switch the live one on the fly.
- **Slash commands** — pi's commands (including extension commands) are fetched live and
  autocomplete in the input box. `/compact` works from the UI with optional instructions.
- **File attachments** — images are sent to pi inline; other files are saved to
  `uploads/` and referenced by path in the prompt (25 MB limit).
- **Safe in/out flow** — switching sessions or starting a new chat never silently kills a
  running turn: you're asked to confirm a stop first. The browser remembers your last
  session and reopens it when you come back.
- **Restart-proof** — pi lives in a separate daemon, so restarting the web server never
  kills an in-flight run.

## Quick start

Prerequisites:

- [Pi Code](https://pi.dev/) installed, with the binary at `~/.pi/agent/bin/pi`
  (edit `PI_BIN` in `bridge.py` if yours lives elsewhere).
- Python 3.13+ and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/TK-HPC/pi-remote.git
cd pi-remote
uv venv
uv pip install fastapi uvicorn
uv run python bridge.py     # terminal 1: pi daemon
uv run python server.py     # terminal 2: thin web server
```

Then open <http://127.0.0.1:8790>.

## How it works

```
browser ── HTTP / SSE ──▶ server.py (thin web client)
                              │ unix socket
                              ▼
                        bridge.py (daemon, owns pi)
                              │ stdin/stdout NDJSON
                              ▼
                        pi --mode rpc
```

- **bridge.py** owns the pi RPC process behind a unix socket, so web restarts never
  kill an in-flight agent run. It warm-starts pi and broadcasts events to all web clients.
- **server.py** is a thin web client: HTTP API in, SSE out. It never talks to pi directly.
- **index.html** is the entire frontend: chat rendering, session sidebar, model picker,
  command autocomplete, attachments. Vanilla JS, no dependencies, served per request
  (UI edits are hot — no restart needed).
- Sessions themselves are persisted by pi as usual — pi-remote only reads the session
  files for metadata (project, name, first message) to build the sidebar.

## Configuration

Everything lives as constants at the top of the two Python files:

| Constant | Default | Meaning |
|---|---|---|
| `PI_BIN` | `~/.pi/agent/bin/pi` | pi executable |
| port | `8790` | listen port (see bottom of `server.py`) |
| `PROJECTS_ROOT` | `~/Project` | folders offered for new sessions |
| `SESSIONS_ROOT` | `~/.pi/agent/sessions` | where session files are scanned |
| `UPLOADS_DIR` | `./uploads` | where attached non-image files land |

## Security notes

- The server binds to `127.0.0.1` only and has **no authentication** — it assumes you
  are the only user of the machine. Do not expose it to a network or tunnel without
  adding auth first.
- It can read your pi session files and run pi with full tool permissions in whatever
  directory you point it at. Treat it as a remote control for *your own* machine.

## Project layout

```
bridge.py    pi RPC daemon: owns pi, unix socket, event broadcast
server.py    FastAPI web: thin client over the socket, SSE, session/project APIs
index.html   single-file web UI
pyproject.toml
```