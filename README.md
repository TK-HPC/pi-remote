# pi-remote

A web chat UI that remote-controls [Pi Code](https://pi.dev/) from your browser.

pi-remote runs a small FastAPI server on your machine. The server spawns `pi --mode rpc`
as a child process and bridges it to the browser: your prompts go in over HTTP, the
agent's streaming replies, tool calls, and errors come back over Server-Sent Events.
No build step, no frontend framework — one HTML file, one Python file.

![pi-remote on desktop](screenshot-desktop.png)

## Use it on your phone

The UI works great on a phone. Open the server in **Safari**, then tap
**Share → Add to Home Screen** — it installs and runs like a native app.
The phone needs to be able to reach the server (same LAN or a tunnel), since
it binds to `127.0.0.1` by default.

<img src="screenshot.png" width="280" alt="pi-remote on iPhone">

## Features

- **Live chat streaming** — text deltas render as they arrive; tool calls show name +
  (truncated) arguments and results.
- **Session browser** — every pi session on disk (`~/.pi/agent/sessions`) is grouped by
  project directory, searchable, and one click away. Switching sessions re-renders the
  full history.
- **New sessions anywhere** — pick any folder under `~/Project` (or type a custom path);
  the server restarts pi in that directory when needed.
- **Model switcher** — list all configured models and switch the live one on the fly.
- **Slash commands** — pi's commands (including extension commands) are fetched live and
  autocomplete in the input box. `/compact` works from the UI with optional instructions.
- **File attachments** — images are sent to pi inline; other files are saved to
  `uploads/` and referenced by path in the prompt (25 MB limit).
- **Abort button** and automatic pi restart if the agent process dies.

## Quick start

Prerequisites:

- [Pi Code](https://pi.dev/) installed, with the binary at `~/.pi/agent/bin/pi`
  (edit `PI_BIN` in `server.py` if yours lives elsewhere).
- Python 3.13+ and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/TK-HPC/pi-remote.git
cd pi-remote
uv venv
uv pip install fastapi uvicorn
uv run python server.py
```

Then open <http://127.0.0.1:8790>.

## How it works

```
browser ── HTTP ──▶ FastAPI (server.py) ── stdin/stdout NDJSON ──▶ pi --mode rpc
   ▲                      │
   └──── SSE ─────────────┘
```

- **server.py** owns exactly one pi process per project directory. Commands are sent as
  JSON lines on stdin; responses and events are read back on stdout and filtered down to
  what the UI needs before being broadcast to all connected browsers.
- **index.html** is the entire frontend: chat rendering, session sidebar, model picker,
  command autocomplete, attachments. Vanilla JS, no dependencies.
- Sessions themselves are persisted by pi as usual — pi-remote only reads the session
  files for metadata (project, name, first message) to build the sidebar.

## Configuration

Everything lives as constants at the top of `server.py`:

| Constant | Default | Meaning |
|---|---|---|
| `PI_BIN` | `~/.pi/agent/bin/pi` | pi executable |
| port | `8790` | listen port (see bottom of file) |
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
server.py    FastAPI app: pi bridge (RPC), SSE stream, session/project APIs
index.html   single-file web UI
pyproject.toml
```
