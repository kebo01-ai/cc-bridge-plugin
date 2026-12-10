#!/usr/bin/env python3
"""CC Bridge — manage Claude Code sessions on worker nodes via tmux.

Architecture:  你(如流) -> kebo02(透传) -> Ray remote -> worker tmux -> claude

Usage (from Head, via loop .venv):
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py start <node_ip> [--cwd /path] [--name session]
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py send  <node_ip> <session> "<message>" [--wait] [--timeout 120]
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py read  <node_ip> <session> [--lines 80]
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py list  [node_ip]   # omit to list all known nodes
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py stop  <node_ip> <session>
    .venv/bin/python3 .claude/skills/cc-bridge/cc_bridge.py keys  <node_ip> <session> <key>   # send raw key: Enter/Escape/Up/etc
"""

import argparse
import contextlib
import fcntl
import http.client
import json
import os
import re
import shlex
import socket
import sys
import threading
import time
import urllib.parse

ray = None  # Lazy-imported in _ensure_ray() only when falling back to legacy Ray nodes.

TMUX_PREFIX = os.environ.get("CC_BRIDGE_PREFIX", "cc-")
# CC busy markers: session is busy when any of these appear in pane output.
# This list should be updated if CC changes its UI strings.
BUSY_MARKERS = (
    "esc to interrupt",
    "Topsy-turvying",
    "Thinking",
    "esc to cancel",
    "Generating",
)
# CC readiness markers: session is ready when any of these appear after start.
# Kept as a tuple for easy extension when CC versions change.
READY_MARKERS = (
    "bypass permissions",
    "Welcome back",
    "for getting started",
    "What can I help",
    ">",  # prompt char (generic fallback)
)
# Codex (OpenAI CLI) equivalents. These scraped markers are best-effort and only back the
# CLI/MCP path (cc_send --wait, cc_status/cc_list); the workbench board reads the authoritative
# @cc_state tmux option written by Codex hooks. Tune freely if Codex changes its TUI strings.
CODEX_BUSY_MARKERS = (
    "Esc to interrupt",
    "esc to interrupt",
    "Working",
    "Thinking",
    "Esc to cancel",
)
# Tightened 2026-11-16 from real captured panes (codex v0.169.0). The ONLY reliable "the
# interactive prompt is live" signals are the input box and the ready-screen hint bar — both
# absent while a popup/onboarding screen is up. The old generic ">" / "Codex" matched the
# startup banner (">_ OpenAI Codex") and almost any pane, so they falsely reported ready while
# a popup was still on screen; removed.
CODEX_READY_MARKERS = (
    "Ask Codex to do anything",   # the live input box
    "? for shortcuts",            # ready-screen hint bar
)
# Popup/onboarding screens that must NOT be read as ready. Captured 2026-11-16 from a fresh
# CODEX_HOME first-run (a sign-in MENU). With tools/config_codex.sh applied, codex goes
# straight to the prompt in an untrusted dir (no trust popup) — verified live two ways — so in
# production these mainly guard the unconfigured/first-run case. A sign-in menu must NOT be
# blind-passed (Enter would start ChatGPT device auth), so codex carries no auto-pass key
# (see AGENT_KINDS 'prompt_key'): a popup leaves start 'unconfirmed' with the pane surfaced,
# never mistaken for ready.
CODEX_PROMPT_MARKERS = (
    "Welcome to Codex",
    "Choose how you want to use Codex",
    "Press enter to continue",
    "Sign in with ChatGPT",
)
# Claude's first-boot "trust this folder" confirmation — a yes/no, safe to auto-pass with Enter.
CLAUDE_PROMPT_MARKERS = (
    "trust this folder",
    "Yes, I trust",
)
# Antigravity CLI (`agy`) markers. The workbench board reads @cc_state written by
# ~/.gemini/config/hooks.json; these scraped markers only back the CLI/MCP fallback.
AGY_BUSY_MARKERS = (
    "esc to cancel",
    "Running command...",
    "○ Running (",
    "Generating",
    "Thinking...",
)
AGY_READY_MARKERS = (
    "shift+tab to cycle",
    "auto · ",
    "accept-edits · ",
    "plan · ",
    "default · ",
)
AGY_PROMPT_MARKERS = (
    "Sign in",
    "Google OAuth",
    "authorization code",
    "Other sign-in options",
    "trust this folder",
    "Trust workspace",
    "Do you trust",
)
DEFAULT_AGY_PROXY = "http://agent.baidu.com:8891"
DEFAULT_AGY_NO_PROXY = "10.0.0.0/8,127.0.0.1,localhost,*.baidu-int.com,*.baidu.com"

# Per-agent launch + detection spec. `kind` selects which binary/flags to start and which
# marker sets to scrape. Binaries are env-overridable so a node can point at a non-PATH
# install or dodge the Noah /usr/bin/codex conflict (CC_CODEX_BIN=/usr/bin/codex-cli).
AGENT_KINDS = {
    "claude": {
        "bin": os.environ.get("CC_CLAUDE_BIN", "claude"),
        "args": ["--dangerously-skip-permissions"],
        "env": "IS_SANDBOX=1 ",   # bypasses root+skip-permissions block in CC 2.1+
        "proc": "claude",
        "busy": BUSY_MARKERS,
        "ready": READY_MARKERS,
        "prompts": CLAUDE_PROMPT_MARKERS,
        "prompt_key": "Enter",    # trust-folder is a yes/no → Enter passes it
    },
    "codex": {
        "bin": os.environ.get("CC_CODEX_BIN", "codex"),
        # -a never -s danger-full-access = yolo mode; --dangerously-bypass-hook-trust lets our
        # @cc_state hooks run unattended (same risk posture as danger-full-access).
        # --no-alt-screen = inline TUI (no alternate screen) so the board's scrollback/history
        # is preserved and scrollable, matching claude.
        "args": ["-a", "never", "-s", "danger-full-access",
                 "--dangerously-bypass-hook-trust", "--no-alt-screen"],
        "env": "",
        "proc": "codex",
        "busy": CODEX_BUSY_MARKERS,
        "ready": CODEX_READY_MARKERS,
        "prompts": CODEX_PROMPT_MARKERS,
        "prompt_key": None,       # sign-in menu → do NOT blind-Enter; surface it instead
        # OPENAI_API_KEY is resolved at launch from loop's config/envs (the owner-managed source
        # of truth, same precedence config_codex.sh uses) and injected into the start command,
        # so codex has the key regardless of shell dotfiles. The value never lands in this
        # source/logs. See _resolve_env_prefix.
        "inject_env": "OPENAI_API_KEY",
        "key_vars": ("CODEX_API_KEY", "ANTHROPIC_API_KEY"),
    },
    "antigravity": {
        "bin": os.environ.get("CC_AGY_BIN", "agy"),
        # Inline rendering is default in agy (altScreenMode=default); skip-permissions matches
        # claude/codex unattended posture on worker panes.
        "args": ["--dangerously-skip-permissions"],
        "env": "",
        "proc": "agy",
        "busy": AGY_BUSY_MARKERS,
        "ready": AGY_READY_MARKERS,
        "prompts": AGY_PROMPT_MARKERS,
        "prompt_key": None,       # OAuth/trust menu → do NOT blind-Enter; surface it instead
        # Antigravity needs an outbound HTTP(S) proxy at launch; keep internal cluster CIDRs and
        # Baidu internal domains in NO_PROXY so local MCP/Ray/services stay direct.
        "proxy_env": True,
        "proxy_vars": ("AGY_PROXY", "CC_AGY_PROXY"),
        "default_proxy": DEFAULT_AGY_PROXY,
    },
}
DEFAULT_KIND = "claude"


def _kind_spec(kind: str) -> dict:
    """Resolve an agent-kind spec; unknown kinds fall back to the default (claude)."""
    return AGENT_KINDS.get(kind or DEFAULT_KIND, AGENT_KINDS[DEFAULT_KIND])


def _registered_kind(name: str) -> str:
    """Agent kind recorded for a session; legacy/unregistered sessions default to claude."""
    return (_load_registry().get(name) or {}).get("kind") or DEFAULT_KIND


def _boot_state(pane: str, kind: str) -> str:
    """Classify a booting pane for `kind`, pure (unit-testable):
      'prompt'  — a popup/onboarding screen is up; NEVER treat as ready (checked first, so a
                  banner that also contains a ready marker can't sneak through during a popup).
      'ready'   — the interactive prompt is live.
      'waiting' — neither yet; keep polling.
    """
    spec = _kind_spec(kind)
    if any(m in pane for m in spec.get("prompts", ())):
        return "prompt"
    if any(m in pane for m in spec["ready"]):
        return "ready"
    return "waiting"


def _config_envs_path() -> str:
    """Path to loop's `config/envs` (the owner-managed key source). `CC_ENVS_FILE` overrides;
    default is derived from this file's real location (loop/3rdparty/cc-bridge-plugin/bridge →
    loop/config/envs), so a symlinked deploy still points back at the real repo."""
    return os.environ.get("CC_ENVS_FILE") or os.path.normpath(
        os.path.join(os.path.dirname(os.path.realpath(__file__)), "..", "..", "..", "config", "envs"))


def _read_envs_var(path: str, names: tuple) -> str:
    """Return the first of `names` set in a shell env file (`export NAME=val` / `NAME=val`),
    honoring later overrides (last assignment wins, like sourcing). Quotes stripped. Does NOT
    execute the file. '' if the file is unreadable or none of the names are set non-empty."""
    try:
        txt = open(path).read()
    except OSError:
        return ""
    for name in names:
        found = None
        for line in txt.splitlines():
            m = re.match(rf"^\s*(?:export\s+)?{re.escape(name)}\s*=\s*(.*)$", line)
            if m:
                found = m.group(1).strip()
        if found:
            if (found[:1] == '"' and found[-1:] == '"') or (found[:1] == "'" and found[-1:] == "'"):
                found = found[1:-1]
            if found:
                return found
    return ""


def _resolve_env_prefix(kind: str) -> str:
    """Env-var prefix prepended to a kind's launch command.

    Claude → the static `env` (IS_SANDBOX=1). Codex → the static `env` plus its API key injected
    as `OPENAI_API_KEY=…`, so codex has the key regardless of shell dotfiles (the tmux pane may
    not source ~/.bashrc). Antigravity → injects `http_proxy`/`https_proxy` (plus uppercase forms
    and cluster `NO_PROXY`) so `agy` reaches Google endpoints through the corporate proxy while
    internal cluster traffic stays direct. Raises ValueError if a required API key is missing."""
    spec = _kind_spec(kind)
    prefix = spec.get("env", "")
    envs = _config_envs_path()
    if spec.get("proxy_env"):
        proxy = (os.environ.get("CC_AGY_PROXY") or os.environ.get("AGY_PROXY")
                 or _read_envs_var(envs, spec.get("proxy_vars", ()))
                 or spec.get("default_proxy", ""))
        if proxy:
            q_proxy = shlex.quote(proxy)
            q_no = shlex.quote(DEFAULT_AGY_NO_PROXY)
            prefix += (f"http_proxy={q_proxy} https_proxy={q_proxy} "
                       f"HTTP_PROXY={q_proxy} HTTPS_PROXY={q_proxy} "
                       f"no_proxy={q_no} NO_PROXY={q_no} ")
    inject = spec.get("inject_env")
    if not inject:
        return prefix
    val = os.environ.get("CC_CODEX_API_KEY") or _read_envs_var(envs, spec.get("key_vars", ()))
    if not val:
        raise ValueError(
            f"{kind}: no API key for {inject} — set one of "
            f"{', '.join(spec.get('key_vars', ()))} in {envs} (or export CC_CODEX_API_KEY)")
    return f"{prefix}{inject}={shlex.quote(val)} "


ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\x1b[()][AB012]")
# Deterministic JSON output delimiter — printed before JSON so parser doesn't
# need to hunt for '{' in arbitrary Ray/python output.
JSON_DELIMITER = "__CC_BRIDGE_JSON__"

# --- Input validation ---
IP_RE = re.compile(r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$")
SESSION_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")

# --- Session registry ---
REGISTRY_DIR = os.path.expanduser("~/.cc-bridge")
REGISTRY_FILE = os.path.join(REGISTRY_DIR, "sessions.json")
_registry_thread_lock = threading.Lock()


def _validate_ip(ip: str) -> str:
    """Validate IP address format."""
    if not IP_RE.match(ip):
        raise ValueError(f"Invalid IP address format: {ip!r}")
    parts = ip.split(".")
    if not all(0 <= int(p) <= 255 for p in parts):
        raise ValueError(f"IP octets out of range: {ip!r}")
    return ip


def _validate_session_name(name: str) -> str:
    """Validate session name (alphanumeric, hyphens, underscores only)."""
    if not SESSION_NAME_RE.match(name):
        raise ValueError(f"Invalid session name: {name!r} (use alphanumeric, hyphens, underscores, max 64 chars)")
    return name


def _load_registry() -> dict:
    """Load session registry from disk. Corrupt file is quarantined, not discarded."""
    if not os.path.exists(REGISTRY_FILE):
        return {}
    try:
        with open(REGISTRY_FILE) as f:
            fcntl.flock(f.fileno(), fcntl.LOCK_SH)
            try:
                data = json.load(f)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        # Don't silently start from {} — that would make the next save wipe the record.
        bad = REGISTRY_FILE + ".corrupt." + time.strftime("%Y%m%d-%H%M%S")
        try:
            os.replace(REGISTRY_FILE, bad)
            print(f"[cc_bridge] registry was corrupt; moved to {bad}", file=sys.stderr, flush=True)
        except OSError:
            pass
        return {}
    except OSError:
        return {}


def _save_registry(registry: dict):
    """Atomically persist the registry (temp file + os.replace), so a crash mid-write
    can never leave a truncated/corrupt sessions.json."""
    os.makedirs(REGISTRY_DIR, exist_ok=True)
    tmp = f"{REGISTRY_FILE}.tmp.{os.getpid()}"
    with open(tmp, "w") as f:
        json.dump(registry, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, REGISTRY_FILE)


@contextlib.contextmanager
def _registry_txn():
    """Serialize read-modify-write on the registry across processes and threads.

    Several writers share one file: the MCP server (threadpool), the workbench's
    read/write agent children, and the CLI. Without this, two concurrent
    load→mutate→save cycles lose one of the two edits (last writer wins).
    """
    os.makedirs(REGISTRY_DIR, exist_ok=True)
    lock_path = REGISTRY_FILE + ".lock"
    with _registry_thread_lock:
        with open(lock_path, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _register_session(name: str, node_ip: str, cwd: str, role: str = "", kind: str = DEFAULT_KIND):
    """Register a session in the registry."""
    with _registry_txn():
        registry = _load_registry()
        registry[name] = {
            "node_ip": node_ip,
            "cwd": cwd,
            "role": role,
            "kind": kind,
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        }
        _save_registry(registry)


def _unregister_session(name: str):
    """Remove a session from the registry."""
    with _registry_txn():
        registry = _load_registry()
        registry.pop(name, None)
        _save_registry(registry)


def _get_registered_nodes() -> list[str]:
    """Get unique node IPs from registry."""
    registry = _load_registry()
    return list({v["node_ip"] for v in registry.values()})


# ---------------------------------------------------------------------------
# loopd fast-path transport (Unix socket or HTTP, zero Ray dependency)
# ---------------------------------------------------------------------------


VALID_BACKENDS = ("auto", "ray", "loopd")
_POLICY_BACKEND: str = ""  # Optional runtime override set by ccops hot-reloadable policy()


def set_default_backend(mode: str) -> None:
    """Allow ccops to sync its hot-reloaded `dispatch-allowlist.json` `cc.backend` setting."""
    global _POLICY_BACKEND
    m = (mode or "").strip().lower()
    _POLICY_BACKEND = m if m in VALID_BACKENDS else ""


def resolve_backend() -> str:
    """Active dual-communication backend: `auto` (loopd->ray), `ray`, or `loopd`."""
    for raw in (os.environ.get("CC_BACKEND"), os.environ.get("LOOP_BACKEND"), _POLICY_BACKEND):
        cand = (raw or "").strip().lower()
        if cand in VALID_BACKENDS:
            return cand
    if os.environ.get("LOOP_FORCE_RAY") == "1":
        return "ray"
    if os.environ.get("LOOP_DISABLE_RAY") == "1":
        return "loopd"
    return "auto"


class _LoopdUnixConn(http.client.HTTPConnection):
    def __init__(self, sock_path: str, timeout: float = 10.0):
        super().__init__("localhost", timeout=timeout)
        self._sock_path = sock_path

    def connect(self) -> None:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self._sock_path)
        self.sock = s


def loopd_endpoint() -> tuple[str, str, int, bool, str]:
    """Return (sock_path, host, port, tls, token) for loopd, or all-empty if unconfigured/disabled."""
    if resolve_backend() == "ray":
        return ("", "", 0, False, "")
    loop_dir = os.environ.get("LOOP_HOME", "").strip() or os.path.expanduser("~/.loop")
    tok = os.environ.get("LOOP_TOKEN", "").strip()
    if not tok:
        tok_path = os.environ.get("LOOP_TOKEN_FILE", "").strip() or os.path.join(loop_dir, "loopd.token")
        try:
            with open(tok_path, encoding="utf-8") as f:
                tok = f.read().strip()
        except OSError:
            tok = ""

    explicit_srv = os.environ.get("LOOP_SERVER", "").strip()
    sock_path = os.environ.get("LOOPD_SOCK", "").strip() or os.path.join(loop_dir, "loopd.sock")
    if not explicit_srv and sock_path and os.path.exists(sock_path):
        return (sock_path, "", 0, False, tok)

    srv = explicit_srv
    if not srv:
        try:
            with open(os.path.join(loop_dir, "loopd.url"), encoding="utf-8") as f:
                srv = f.read().strip()
        except OSError:
            srv = ""
    if not srv:
        return ("", "", 0, False, "")
    if "://" not in srv:
        srv = "http://" + srv
    parsed = urllib.parse.urlparse(srv)
    if not parsed.hostname:
        return ("", "", 0, False, "")
    tls = parsed.scheme in ("https", "wss")
    port = parsed.port or (443 if tls else 8680)
    return ("", parsed.hostname, port, tls, tok)


def _loopd_request(method: str, path: str, body: dict | None = None, timeout: float = 10.0) -> tuple[int, dict] | None:
    """Send one JSON request to loopd. Returns (status_code, parsed_json) or None if loopd unreachable."""
    sock_path, host, port, tls, tok = loopd_endpoint()
    if not sock_path and not host:
        return None
    payload = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs: dict[str, str] = {}
    if tok:
        hdrs["Authorization"] = f"Bearer {tok}"
    if payload is not None:
        hdrs["Content-Type"] = "application/json"
    conn = (
        _LoopdUnixConn(sock_path, timeout=timeout)
        if sock_path
        else (http.client.HTTPSConnection(host, port, timeout=timeout) if tls else http.client.HTTPConnection(host, port, timeout=timeout))
    )
    try:
        conn.request(method, path, body=payload, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
    except OSError:
        return None
    finally:
        conn.close()
    try:
        data = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
    except json.JSONDecodeError:
        data = {"error": raw.decode("utf-8", errors="replace").strip()}
    return (resp.status, data)


def loopd_nodes(primary_only: bool = False) -> list[dict] | None:
    path = "/api/v1/nodes?primary=1" if primary_only else "/api/v1/nodes"
    ans = _loopd_request("GET", path, timeout=3.0)
    if ans is None or ans[0] != 200:
        return None
    nodes = ans[1].get("nodes")
    return nodes if isinstance(nodes, list) else []


_loopd_endpoint = loopd_endpoint
_loopd_nodes = loopd_nodes


def _loopd_exec(node_ip: str, cmd: str, timeout: int = 30) -> dict | None:
    """Execute `cmd` on `node_ip` via loopd. Returns {stdout, stderr, returncode} or None to fall back to Ray."""
    ans = _loopd_request(
        "POST",
        "/api/v1/exec",
        body={"target": node_ip, "cmd": cmd, "timeout_sec": int(timeout), "stream": False},
        timeout=max(10.0, float(timeout) + 10.0),
    )
    if ans is None:
        return None
    code, data = ans
    if code == 404:
        return None  # Target node is not on loopd yet -> fall back to Ray
    if code != 200:
        raise RuntimeError(f"loopd exec on {node_ip} failed (HTTP {code}): {data.get('error') or data}")
    return {
        "stdout": data.get("stdout") or "",
        "stderr": data.get("stderr") or "",
        "returncode": int(data.get("returncode", 0)),
    }


_ray_ready = False
_ray_lock = threading.Lock()


def _ensure_ray():
    """Connect to Ray lazily, ONLY when falling back to a legacy non-loopd node."""
    global _ray_ready, ray
    if ray is not None and _ray_ready and ray.is_initialized():
        return
    with _ray_lock:
        if ray is None:
            import ray as _ray_pkg

            ray = _ray_pkg
        if ray.is_initialized():
            _ray_ready = True
            return
        for var in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY"):
            os.environ.pop(var, None)
        os.environ.setdefault("NO_PROXY", "10.0.0.0/8,127.0.0.1,localhost,*.baidu-int.com,*.baidu.com")
        os.environ.setdefault("no_proxy", os.environ["NO_PROXY"])
        ray.init(address=os.environ.get("RAY_ADDRESS", "auto"),
                 ignore_reinit_error=True, logging_level="ERROR")
        _ray_ready = True


def _ray_run_fn(node_ip: str):
    node_ip = _validate_ip(node_ip)
    _ensure_ray()

    @ray.remote(num_cpus=0, resources={f"node:{node_ip}": 0.001})
    def run_on_node(cmd: str, timeout: int = 30):
        import subprocess

        r = subprocess.run(
            cmd, shell=True, capture_output=True, text=True, timeout=timeout
        )
        return {"stdout": r.stdout, "stderr": r.stderr, "returncode": r.returncode}

    return run_on_node


class _DualStackRunner:
    """Dual-backend runner pinned to `node_ip` supporting `auto` (loopd->ray), `ray`, and `loopd`."""

    def __init__(self, node_ip: str):
        self.node_ip = _validate_ip(node_ip)
        self._ray_fn = None

    def _exec_ray(self, cmd: str, timeout: int) -> dict:
        _ensure_ray()
        if self._ray_fn is None:
            self._ray_fn = _ray_run_fn(self.node_ip)
        return ray.get(self._ray_fn.remote(cmd, timeout), timeout=timeout + 15)

    def exec(self, cmd: str, timeout: int = 30) -> dict:
        mode = resolve_backend()
        if mode == "ray":
            return self._exec_ray(cmd, timeout)
        if mode == "loopd":
            res = _loopd_exec(self.node_ip, cmd, timeout=timeout)
            if res is None:
                raise ConnectionError(f"node {self.node_ip} is not connected to loopd (backend=loopd)")
            return res

        # Default `auto`: loopd fast-path first -> automatic Ray fallback on ANY transport error
        try:
            res = _loopd_exec(self.node_ip, cmd, timeout=timeout)
            if res is not None:
                return res
        except Exception as exc:
            print(f"[cc_bridge] loopd exec fallback to Ray on {self.node_ip}: {exc!r}",
                  file=sys.stderr, flush=True)
        return self._exec_ray(cmd, timeout)

    def remote(self, cmd: str, timeout: int = 30):
        if self._ray_fn is None:
            self._ray_fn = _ray_run_fn(self.node_ip)
        return self._ray_fn.remote(cmd, timeout)


def _run_fn(node_ip: str) -> _DualStackRunner:
    return _DualStackRunner(node_ip)


def _invoke(run, cmd: str, timeout: int = 15) -> dict:
    if hasattr(run, "exec"):
        return run.exec(cmd, timeout=timeout)
    _ensure_ray()
    return ray.get(run.remote(cmd, timeout), timeout=timeout + 10)


def _norm_name(name: str) -> str:
    raw = name if name.startswith(TMUX_PREFIX) else TMUX_PREFIX + name
    _validate_session_name(raw)
    return raw


def _clean(text: str) -> str:
    """Strip ANSI escapes and trailing blank lines."""
    text = ANSI_RE.sub("", text)
    lines = [ln.rstrip() for ln in text.splitlines()]
    # drop trailing empties
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines)


def _has_session(run, name: str) -> bool:
    r = _invoke(run, f"tmux has-session -t {name} 2>/dev/null && echo YES || echo NO", timeout=15)
    return "YES" in r["stdout"]


def _capture(run, name: str, lines: int = 120) -> str:
    r = _invoke(run, f"tmux capture-pane -t {name} -p -S -{lines}", timeout=15)
    return r["stdout"]


def _is_busy(pane: str, kind: str = DEFAULT_KIND) -> bool:
    return any(m in pane for m in _kind_spec(kind)["busy"])


def _state_option(run, name: str) -> str:
    """The authoritative busy/idle the in-session hooks write to the @cc_state tmux
    option (UserPromptSubmit->busy, Stop->idle). Empty when the session has no hooks
    installed or hasn't run a turn yet — callers then fall back to pane scraping."""
    try:
        r = _invoke(run, f"tmux show-option -qv -t {name} @cc_state", timeout=10)
        return (r.get("stdout") or "").strip()
    except Exception:
        return ""


def _busy(run, name: str, kind: str, pane: str = None) -> bool:
    """Busy state, preferring the hook-written @cc_state option over the brittle
    pane-marker scrape. @cc_state is version-proof (set by the lifecycle hooks); the
    scrape is kept only as a fallback for sessions without hooks / not yet active."""
    state = _state_option(run, name)
    if state in ("busy", "idle"):
        return state == "busy"
    return _is_busy(pane if pane is not None else _capture(run, name, 200), kind)


# tmux key names only (Enter, Escape, C-c, M-x, PageUp, F1, BSpace…). `key` is
# interpolated into a remote tmux command, so anything outside this shape is a
# caller trying to append a second command.
TMUX_KEY_RE = re.compile(r"^[A-Za-z0-9-]{1,16}$")


def validate_key(key: str) -> str:
    if not TMUX_KEY_RE.match(key or ""):
        raise ValueError(f"invalid tmux key: {key!r} (letters, digits and - only, <=16 chars)")
    return key


def quote_path(p: str) -> str:
    """Quote a path for a remote shell while keeping a leading ``~`` expandable.

    `shlex.quote("~")` → `'~'` which no shell expands (default cwd would break).
    `~/x` → `"$HOME"'/x'`: $HOME still expands, the rest is literal, and nothing a
    caller supplies can end the quoting early (closes the cwd shell-injection hole).
    """
    if p == "~":
        return '"$HOME"'
    if p.startswith("~/"):
        return '"$HOME"' + shlex.quote("/" + p[2:])
    return shlex.quote(p)


_session_locks: dict[str, threading.Lock] = {}
_session_locks_guard = threading.Lock()


def session_lock(node_ip: str, name: str) -> threading.RLock:
    """Per-session REENTRANT lock: writes serialize per pane so concurrent sends cannot
    interleave keystrokes. Reentrant because an outer caller (ccops' write agent) also
    takes it around the same verb — a plain Lock would self-deadlock."""
    key = f"{node_ip}/{name}"
    with _session_locks_guard:
        lock = _session_locks.get(key)
        if lock is None:
            lock = threading.RLock()
            _session_locks[key] = lock
        return lock


def _send_keys_unlocked(run, name: str, literal: str = None, key: str = None):
    """Raw send — caller must already hold session_lock(node_ip, name)."""
    if key:
        _invoke(run, f"tmux send-keys -t {name} {validate_key(key)}", timeout=15)
    else:
        escaped = literal.replace("'", "'\\''")
        _invoke(run, f"tmux send-keys -t {name} '{escaped}'", timeout=15)


def _send_keys(run, name: str, literal: str = None, key: str = None):
    """Backwards-compatible alias; prefer taking session_lock in the verb."""
    _send_keys_unlocked(run, name, literal=literal, key=key)


def _launch_cmd(kind: str, name: str, q_cwd: str, bin_override: str = None,
                env_prefix: str = None) -> str:
    """Build the remote shell command that starts an agent of `kind` in a fresh tmux.

    Pure string construction (no Ray) so launch logic is unit-testable. `name` is already
    validated (SESSION_NAME_RE) and `q_cwd` already quoted by the caller. Sets a session-scoped
    `@cc_kind` tmux option right after new-session so the roster/board and the kind-aware
    hooks can tell claude from codex. `bin_override` (claude's legacy claude_path) wins over the
    configured binary. `env_prefix` overrides the kind's static env (cc_start passes the
    secret-resolved prefix here for codex); default keeps the static `env`, so the claude
    command stays byte-identical and this function never has to read secrets.
    """
    spec = _kind_spec(kind)
    kind_key = kind if kind in AGENT_KINDS else DEFAULT_KIND
    agent_bin = bin_override or spec["bin"]
    agent_args = " ".join(shlex.quote(a) for a in spec["args"])
    env = spec["env"] if env_prefix is None else env_prefix
    # cwd/bin come from a caller (LLM/MCP/workbench) and land in a remote shell → quote them.
    inner = f"cd {q_cwd} && {env}{shlex.quote(agent_bin)} {agent_args}"
    return (
        f"tmux new-session -d -s {name} -c {q_cwd} && "
        f"tmux set -t {name} @cc_kind {shlex.quote(kind_key)} && "
        f"tmux send-keys -t {name} {shlex.quote(inner)} Enter && "
        f"echo OK"
    )


def cc_start(node_ip: str, name: str = None, cwd: str = "~", role: str = "",
             claude_path: str = None, kind: str = DEFAULT_KIND) -> dict:
    """Start an agent session in a fresh tmux on `node_ip`.

    `kind` selects the agent (claude | codex); unknown kinds fall back to claude. Positional
    order is (node_ip, name, cwd, role) — ccops.py calls it positionally that way; do not
    reorder without fixing that caller. `claude_path` is kept as a legacy binary override.
    """
    run = _run_fn(node_ip)
    kind = kind if kind in AGENT_KINDS else DEFAULT_KIND
    if name is None:
        name = f"cc-{int(time.time()) % 100000}"
    else:
        name = _norm_name(name)

    with session_lock(node_ip, name):
        if _has_session(run, name):
            return {"ok": False, "error": f"Session '{name}' already exists", "name": name}

        # Resolve cwd to absolute path (expand ~)
        resolve_cwd = cwd or "~"
        if resolve_cwd != "~" and not resolve_cwd.startswith("/") and not resolve_cwd.startswith("~/"):
            resolve_cwd = f"~/{resolve_cwd}"

        # Resolve the env prefix BEFORE touching tmux: for codex this reads the API key and
        # fails loudly if its secret file is missing, so we never start a 401-doomed session.
        try:
            env_prefix = _resolve_env_prefix(kind)
        except ValueError as exc:
            return {"ok": False, "error": str(exc), "name": name}

        q_cwd = quote_path(resolve_cwd)
        cmd = _launch_cmd(kind, name, q_cwd, bin_override=claude_path, env_prefix=env_prefix)
        r = _invoke(run, cmd, timeout=20)
        if "OK" not in r["stdout"]:
            return {"ok": False, "error": r["stderr"] or r["stdout"], "name": name}

        # Wait for the agent to boot. A popup/onboarding screen is NEVER ready: if this kind has
        # a safe auto-pass key (claude's trust-folder → Enter) we send it; otherwise (codex's
        # sign-in menu) we leave it for a human/agent rather than blind-navigating a menu.
        prompt_key = _kind_spec(kind).get("prompt_key")
        for _ in range(20):
            time.sleep(1)
            pane = _capture(run, name, 40)
            st = _boot_state(pane, kind)
            if st == "prompt":
                if prompt_key:
                    _send_keys_unlocked(run, name, key=prompt_key)
                    time.sleep(2)
                continue  # popup on screen → not ready (passed or surfaced), keep waiting
            if st == "ready":
                _register_session(name, node_ip, cwd, role, kind)
                return {"ok": True, "name": name, "node": node_ip, "node_ip": node_ip,
                        "cwd": cwd, "role": role, "kind": kind, "state": "ready"}

        # started but readiness unconfirmed (still booting, or a popup we won't auto-pass) —
        # register anyway and surface the current pane so the caller can see what it's stuck on.
        _register_session(name, node_ip, cwd, role, kind)
        return {"ok": True, "name": name, "node": node_ip, "node_ip": node_ip,
                "cwd": cwd, "role": role, "kind": kind, "state": "started_unconfirmed",
                "pane": _clean(_capture(run, name, 40))}


def cc_send(node_ip: str, name: str, message: str, wait: bool = False,
            timeout: int = 120) -> dict:
    run = _run_fn(node_ip)
    name = _norm_name(name)
    if not _has_session(run, name):
        return {"ok": False, "error": f"Session '{name}' not found"}
    kind = _registered_kind(name)

    # Serialize the keystroke delivery per pane: two concurrent sends would otherwise
    # interleave characters into the same prompt. Only the typing is held — the
    # wait-for-idle poll below is a read and must not block another session's writes.
    with session_lock(node_ip, name):
        # type the message, then Enter as a separate send so multi-word text lands intact
        if message:
            _send_keys_unlocked(run, name, literal=message)
            time.sleep(0.3)
        _send_keys_unlocked(run, name, key="Enter")

    if not wait:
        time.sleep(3)
        return {"ok": True, "name": name, "output": _clean(_capture(run, name, 120))}

    # wait mode: poll the authoritative @cc_state option until idle for 2 consecutive
    # checks (scrape fallback for unhooked sessions). The pane is only captured when we
    # return, not every tick — @cc_state answers "busy?" without reading TUI text.
    deadline = time.time() + timeout
    idle_streak = 0
    time.sleep(2)  # let CC register the input first
    while time.time() < deadline:
        if _busy(run, name, kind):
            idle_streak = 0
        else:
            idle_streak += 1
            if idle_streak >= 2:
                return {
                    "ok": True,
                    "name": name,
                    "state": "idle",
                    "output": _clean(_capture(run, name, 200)),
                }
        time.sleep(2)

    return {
        "ok": True,
        "name": name,
        "state": "timeout",
        "note": f"still busy after {timeout}s; output is partial",
        "output": _clean(_capture(run, name, 200)),
    }


def cc_read(node_ip: str, name: str, lines: int = 80) -> dict:
    run = _run_fn(node_ip)
    name = _norm_name(name)
    if not _has_session(run, name):
        return {"ok": False, "error": f"Session '{name}' not found"}
    pane = _capture(run, name, lines)
    kind = _registered_kind(name)
    return {"ok": True, "name": name, "kind": kind, "busy": _busy(run, name, kind, pane), "output": _clean(pane)}


def cc_keys(node_ip: str, name: str, key: str) -> dict:
    """Send a raw tmux key (Enter/Escape/Up/Down/C-c/'2' etc) — for menus/interrupts."""
    run = _run_fn(node_ip)
    name = _norm_name(name)
    if not _has_session(run, name):
        return {"ok": False, "error": f"Session '{name}' not found"}
    with session_lock(node_ip, name):
        _send_keys_unlocked(run, name, key=key)
    time.sleep(1.5)
    return {"ok": True, "name": name, "sent_key": key, "output": _clean(_capture(run, name, 60))}


def cc_status(node_ip: str, name: str) -> dict:
    """Check health of a CC session: tmux alive + claude process alive + busy state."""
    run = _run_fn(node_ip)
    name = _norm_name(name)

    kind = _registered_kind(name)
    proc = _kind_spec(kind)["proc"]

    # 1. tmux session exists?
    if not _has_session(run, name):
        return {"ok": True, "name": name, "kind": kind, "tmux": False, "claude": False, "state": "dead"}

    # 2. agent process alive inside that tmux? (proc name depends on kind: claude / codex)
    r = _invoke(
        run,
        f"tmux list-panes -t {name} -F '#{{pane_pid}}' | head -1 | "
        f"xargs -I{{}} sh -c 'pgrep -P {{}} -a 2>/dev/null | grep -q {shlex.quote(proc)} && echo ALIVE || echo GONE'",
        timeout=15,
    )
    proc_alive = "ALIVE" in r["stdout"]

    # 3. Busy state — prefer @cc_state option, scrape the pane only as fallback
    pane = _capture(run, name, 40)
    busy = _busy(run, name, kind, pane)

    if not proc_alive:
        state = "tmux_only"  # tmux alive but the agent process exited/crashed
    elif busy:
        state = "busy"
    else:
        state = "idle"

    return {
        "ok": True,
        "name": name,
        "kind": kind,
        "tmux": True,
        "claude": proc_alive,  # kept key for back-compat; means "agent process alive"
        "state": state,
        "busy": busy,
    }


def _load_owner_aliases() -> tuple[dict, dict]:
    """owners.yaml → (job_id→alias, ip→alias). Pure file read, no cluster round trip."""
    owners_file = os.environ.get(
        "LOOP_OWNERS_YAML", "/root/.openclaw/workspace/cauldron/data/owners.yaml")
    job_id_to_alias, ip_to_alias = {}, {}
    try:
        import yaml

        with open(owners_file) as f:
            owners = yaml.safe_load(f) or {}
        for jid, meta in (owners.get("by_job_id") or {}).items():
            exp, owner = meta.get("exp", ""), meta.get("owner", "")
            if exp:
                job_id_to_alias[jid] = f"{owner}/{exp}" if owner else exp
        for ip, meta in (owners.get("by_ip") or {}).items():
            exp, owner = meta.get("exp", ""), meta.get("owner", "")
            if exp:
                ip_to_alias[ip] = f"{owner}/{exp}" if owner else exp
    except Exception:
        pass
    return job_id_to_alias, ip_to_alias


# job facts come from loop-ray's registry actor, which is itself a cache the `loop-ray
# status` CLI also reads — so reading the actor is exactly as fresh as shelling out, minus
# ~4s of process start + working-dir packaging per call. Memoized because one roster
# refresh asks for this once per node it lists. Pass force=True (the board's manual
# refresh does) to bypass.
JOB_MAP_TTL = float(os.environ.get("CC_JOB_MAP_TTL", "60"))
_job_map_cache: tuple[float, dict] | None = None
_job_map_lock = threading.Lock()

LOOP_REGISTRY_NAME = "loop-registry"
LOOP_NAMESPACE = "loop"


def _get_job_name_map(force: bool = False) -> dict:
    """ip -> {job_name, job_id, alias, user, gpus, nnode, status}.

    Reads the loop-ray registry actor in-process. Degrades to bare `ray.nodes()` facts
    (node present, job_name empty) when the actor is unreachable — never to a subprocess,
    so a registry hiccup can't stall every caller for seconds.
    """
    global _job_map_cache
    with _job_map_lock:
        hit = _job_map_cache
        if not force and hit and time.time() - hit[0] < JOB_MAP_TTL:
            return hit[1]

    job_id_to_alias, ip_to_alias = _load_owner_aliases()
    out: dict = {}
    mode = resolve_backend()

    def _merge_loopd() -> None:
        ld_nodes = _loopd_nodes(primary_only=False)
        if not ld_nodes:
            return
        for r in ld_nodes:
            if not isinstance(r, dict):
                continue
            ip = r.get("node_ip") or ""
            if not IP_RE.match(ip) or ip in out:
                continue
            job_id = r.get("job_id") or ""
            out[ip] = {
                "job_name": r.get("job_name") or r.get("agent_name") or "",
                "job_id": job_id,
                "alias": job_id_to_alias.get(job_id) or ip_to_alias.get(ip, ""),
                "user": r.get("user_name") or "",
                "gpus": r.get("gpus") or 0,
                "nnode": r.get("nnode") or 0,
                "cpus": r.get("cpus") or 0,
                "status": "running" if r.get("alive", True) else (r.get("status") or ""),
            }

    def _merge_ray() -> None:
        records = None
        try:
            _ensure_ray()
            reg = ray.get_actor(LOOP_REGISTRY_NAME, namespace=LOOP_NAMESPACE)
            records = ray.get(reg.list_all.remote(), timeout=10)
        except Exception as e:
            if not out:
                print(f"[cc_bridge] job_map: registry actor unavailable ({e!r}); "
                      f"falling back to bare ray.nodes()", file=sys.stderr, flush=True)

        if isinstance(records, list):
            for r in records:
                if not isinstance(r, dict):
                    continue
                ip = r.get("node_ip") or ""
                if not IP_RE.match(ip) or ip in out:
                    continue
                job_id = r.get("job_id") or ""
                out[ip] = {
                    "job_name": r.get("job_name") or r.get("agent_name") or "",
                    "job_id": job_id,
                    "alias": job_id_to_alias.get(job_id) or ip_to_alias.get(ip, ""),
                    "user": r.get("user_name") or "",
                    "gpus": r.get("gpus") or 0,
                    "nnode": r.get("nnode") or 0,
                    "status": r.get("status") or "",
                }

        try:
            _ensure_ray()
            for n in ray.nodes():
                ip = n.get("NodeManagerAddress") or ""
                if not n.get("Alive") or not IP_RE.match(ip):
                    continue
                entry = out.setdefault(ip, {"job_name": "", "job_id": "",
                                            "alias": ip_to_alias.get(ip, ""),
                                            "user": "", "status": ""})
                res = n.get("Resources") or {}
                entry.setdefault("gpus", int(res.get("GPU", 0)))
                entry.setdefault("cpus", int(res.get("CPU", 0)))
        except Exception:
            pass

    if mode == "ray":
        _merge_ray()
    elif mode == "loopd":
        _merge_loopd()
    else:
        _merge_loopd()
        _merge_ray()

    with _job_map_lock:
        _job_map_cache = (time.time(), out)
    return out


def _get_session_summary(run, name: str) -> str:
    """Get a meaningful summary from the session — find the last substantive CC output."""
    try:
        pane = _capture(run, name, 80)
        cleaned = _clean(pane)
        lines = cleaned.splitlines()

        # Skip lines that are just UI chrome (prompt, borders, status)
        chrome_markers = (
            "───", "───", "━━━", "bypass permissions",
            "new task?", "/clear to save", "shift+tab",
            "← for agents", "⏵⏵", "esc to cancel",
            "Press up to edit queued messages",
        )

        # Walk backwards to find substantive content
        substantive = []
        for line in reversed(lines):
            stripped = line.strip()
            if not stripped:
                continue
            # Skip chrome
            if any(m in stripped for m in chrome_markers):
                continue
            # Skip bare prompt chars
            if stripped in ("❯", ">", "$"):
                continue
            substantive.append(stripped)
            if len(substantive) >= 3:
                break

        substantive.reverse()
        return "\n".join(substantive) if substantive else "(empty session)"
    except Exception:
        return ""


def _live_node_ips() -> set:
    """IPs of nodes currently alive across active backend(s) (`auto`, `ray`, `loopd`)."""
    mode = resolve_backend()
    if mode == "ray":
        _ensure_ray()
        return {n.get("NodeManagerAddress") for n in ray.nodes() if n.get("Alive")}

    live: set[str] = set()
    loopd_ok = False
    ld_nodes = _loopd_nodes(primary_only=False)
    if ld_nodes is not None:
        loopd_ok = True
        for r in ld_nodes:
            ip = r.get("node_ip") if isinstance(r, dict) else ""
            if ip and r.get("alive", True):
                live.add(ip)

    if mode == "loopd":
        if not loopd_ok:
            raise ConnectionError("loopd is unreachable (backend=loopd)")
        return live

    try:
        _ensure_ray()
        for n in ray.nodes():
            if n.get("Alive") and n.get("NodeManagerAddress"):
                live.add(n["NodeManagerAddress"])
        return live
    except Exception:
        if loopd_ok:
            return live
        raise


def _live_node_ips_or_none() -> set | None:
    """Same, but None when liveness is unknowable (Ray blip / GCS stall)."""
    try:
        return _live_node_ips()
    except Exception as e:
        print(f"[cc_bridge] ray.nodes() unavailable: {e!r}", file=sys.stderr, flush=True)
        return None


MAX_OUTPUT_CHARS = int(os.environ.get("CC_MAX_OUTPUT_CHARS", "20000"))
CHROME_MARKERS = ("───", "━━━", "bypass permissions", "new task?", "/clear to save",
                  "shift+tab", "← for agents", "⏵⏵", "esc to cancel",
                  "Press up to edit queued messages")


def _capture_ip(node_ip: str, name: str, lines: int = 120) -> str:
    """Capture a pane by IP (via sh), for the roster/list path."""
    return sh(node_ip, f"tmux capture-pane -t {name} -p -S -{lines}", 20)["stdout"]


def _summarize(node_ip: str, name: str) -> str:
    """Last few substantive lines (skip CC UI chrome) — the roster's 'what is it doing'."""
    try:
        picked = []
        for line in reversed(_clean(_capture_ip(node_ip, name, 80)).splitlines()):
            s = line.strip()
            if not s or s in ("❯", ">", "$") or any(m in s for m in CHROME_MARKERS):
                continue
            picked.append(s)
            if len(picked) >= 3:
                break
        picked.reverse()
        return "\n".join(picked) if picked else "(empty session)"
    except Exception:
        return ""


def cc_list(node_ip: str = None, with_summary: bool = True, force: bool = False) -> dict:
    """List cc sessions on one node, or (node_ip=None) across the live-registry nodes.

    Returns {ok, session_count, sessions:[{name,node_ip,job_name,alias,role,cwd,state,
    summary}], unreachable_nodes?}. For the full scan, dead registry nodes (absent from
    ray.nodes()) are pruned and skipped so one recycled node can't stall or hang the sweep.
    """
    jm = job_map(force=force)
    reg = _load_registry()
    pruned: list[str] = []
    if node_ip:
        targets = [_validate_ip(node_ip)]
    else:
        live = _live_node_ips_or_none()
        reg_ips = {v.get("node_ip") for v in reg.values() if v.get("node_ip")}
        if live is None:
            # Liveness unknown (Ray blip). Scan what the registry claims and DO NOT
            # prune: treating "can't ask" as "all dead" once emptied sessions.json.
            targets = sorted(reg_ips)
        else:
            # Auto-cleanup: a node absent from the Ray cluster is unreachable by
            # definition (we only reach panes via Ray), so its sessions are gone.
            # Guarded by `live` being non-empty — an empty cluster answer is suspect.
            if live:
                dead = [k for k, v in reg.items() if v.get("node_ip") not in live]
                if dead:
                    with _registry_txn():
                        cur = _load_registry()
                        for k in dead:
                            cur.pop(k, None)
                        _save_registry(cur)
                    reg = {k: v for k, v in reg.items() if k not in dead}
                    pruned = sorted(dead)
            targets = sorted(reg_ips & live) or sorted(live)

    sessions, unreachable = [], []
    for ip in targets:
        try:
            r = sh(ip, f"tmux list-sessions 2>/dev/null | grep '^{TMUX_PREFIX}' || echo NONE", 20)
        except Exception:
            unreachable.append(ip)
            continue
        if "NONE" in r["stdout"]:
            continue
        facts = jm.get(ip, {})
        for line in r["stdout"].strip().splitlines():
            name = line.split(":")[0].strip()
            # The name comes from remote `tmux ls` and goes straight back into a remote
            # command, so hold it to the same regex as caller-supplied names.
            if not name or not SESSION_NAME_RE.match(name):
                continue
            kind = (reg.get(name) or {}).get("kind") or DEFAULT_KIND
            # Prefer the hook-written @cc_state option; only capture+scrape the pane as a
            # fallback for sessions without hooks (saves a capture per session per node).
            try:
                state = sh(ip, f"tmux show-option -qv -t {name} @cc_state", 10)["stdout"].strip()
            except Exception:
                state = ""
            if state not in ("busy", "idle"):
                pane = ""
                try:
                    pane = _capture_ip(ip, name, 40)
                except Exception:
                    pass
                state = "busy" if _is_busy(pane, kind) else "idle"
            entry = {
                "name": name, "node_ip": ip,
                "job_name": facts.get("job_name", ""), "alias": facts.get("alias", ""),
                "role": (reg.get(name) or {}).get("role", ""),
                "cwd": (reg.get(name) or {}).get("cwd", ""),
                "kind": kind,
                "state": state,
            }
            if with_summary:
                entry["summary"] = _summarize(ip, name)
            sessions.append(entry)

    out = {"ok": True, "session_count": len(sessions), "sessions": sessions}
    if unreachable:
        out["unreachable_nodes"] = unreachable
    if pruned:
        out["pruned_sessions"] = pruned
    return out


def _list_single_node(node_ip: str) -> dict:
    run = _run_fn(node_ip)
    r = _invoke(
        run,
        f"tmux list-sessions 2>/dev/null | grep '^{TMUX_PREFIX}' || echo NONE",
        timeout=15,
    )
    if "NONE" in r["stdout"]:
        return {"ok": True, "sessions": []}
    sessions = []
    for line in r["stdout"].strip().splitlines():
        parts = line.split(":")
        if parts:
            sessions.append({"name": parts[0].strip(), "info": line.strip()})
    return {"ok": True, "sessions": sessions}


def cc_stop(node_ip: str, name: str) -> dict:
    run = _run_fn(node_ip)
    name = _norm_name(name)
    with session_lock(node_ip, name):
        r = _invoke(
            run,
            f"tmux kill-session -t {name} 2>&1 && echo OK || echo FAIL",
            timeout=15,
        )
        if "OK" in r["stdout"]:
            _unregister_session(name)
            return {"ok": True, "name": name, "action": "stopped"}
    return {"ok": False, "error": r["stdout"]}


# ---------------------------------------------------------------------------
# Public surface for external callers (workbench/ccops.py). The driving logic
# above stays the single source of truth; these just expose it under the names
# ccops expects, plus cluster-level helpers ported from the RSI ccbridge.
# ---------------------------------------------------------------------------

# aliases: ccops calls the public spellings
norm_name = _norm_name
clean = _clean
validate_ip = _validate_ip
is_busy = _is_busy


def ray_mod():
    """Return the ray module, connected (ccops asks for it this way)."""
    _ensure_ray()
    return ray


def sh(node_ip: str, cmd: str, timeout: int = 30) -> dict:
    """Run one shell command on a node via loopd (1xRTT) or Ray fallback; returns {stdout,stderr,returncode}."""
    return _run_fn(node_ip).exec(cmd, timeout=timeout)




def alive_ips() -> list:
    """IPs of Ray nodes currently alive in the cluster."""
    return sorted(ip for ip in _live_node_ips() if ip)


def job_map(force: bool = False) -> dict:
    """ip -> job facts (job_name/job_id/alias/user/gpus/status), from loop-ray's registry
    actor + owners.yaml. Memoized JOB_MAP_TTL seconds; force=True bypasses the cache."""
    return _get_job_name_map(force=force)


def cc_cluster(force: bool = False) -> dict:
    """Cluster roster: one entry per node (union of loop-ray jobs + live Ray nodes).

    Each node carries `alive` (its raylet is in ray.nodes()) and `status` (loop-ray job
    state; "" = unknown, which downstream treats as live). ccops' node_live() reads both
    to decide whether a session is writable.
    """
    jm = job_map(force=force)
    live_or_none = _live_node_ips_or_none()
    if live_or_none is None:
        # Liveness unknown: report the nodes we know of without claiming any is dead.
        # ccops' node_live() refuses writes on alive=False, so guessing "dead" here
        # would lock out every write on a transient Ray blip.
        nodes = [{"node_ip": ip, **facts, "alive": True, "status": facts.get("status", "")}
                 for ip, facts in sorted(jm.items())]
        return {"ok": True, "node_count": len(nodes), "nodes": nodes,
                "liveness": "unknown (ray.nodes() unavailable)"}
    live = {ip for ip in live_or_none if ip}
    nodes = []
    for ip in sorted(set(jm) | live):
        facts = jm.get(ip, {})
        nodes.append({"node_ip": ip, **facts, "alive": ip in live, "status": facts.get("status", "")})
    return {"ok": True, "node_count": len(nodes), "nodes": nodes}


def main():
    p = argparse.ArgumentParser(description="CC Bridge — Claude Code on workers (dual-backend: loopd + Ray)")
    p.add_argument("--backend", choices=list(VALID_BACKENDS), default=None,
                   help="Transport backend override: auto (loopd->ray), ray, loopd")
    sub = p.add_subparsers(dest="action", required=True)

    s = sub.add_parser("start")
    s.add_argument("node_ip")
    s.add_argument("--cwd", default="~")
    s.add_argument("--name", default=None)
    s.add_argument("--kind", default=DEFAULT_KIND, choices=sorted(AGENT_KINDS), help="agent to launch (default: claude)")
    s.add_argument("--claude-path", default=None, help="Absolute path to claude binary (default: 'claude' from PATH)")

    s = sub.add_parser("send")
    s.add_argument("node_ip")
    s.add_argument("session_name")
    s.add_argument("message")
    s.add_argument("--wait", action="store_true", help="poll until CC finishes")
    s.add_argument("--timeout", type=int, default=600)

    s = sub.add_parser("read")
    s.add_argument("node_ip")
    s.add_argument("session_name")
    s.add_argument("--lines", type=int, default=80)

    s = sub.add_parser("keys")
    s.add_argument("node_ip")
    s.add_argument("session_name")
    s.add_argument("key", help="tmux key: Enter/Escape/Up/Down/C-c or a literal like '2'")

    s = sub.add_parser("status")
    s.add_argument("node_ip")
    s.add_argument("session_name")

    s = sub.add_parser("list")
    s.add_argument("node_ip", nargs="?", default=None)

    s = sub.add_parser("stop")
    s.add_argument("node_ip")
    s.add_argument("session_name")

    args = p.parse_args()
    if args.backend:
        os.environ["LOOP_BACKEND"] = args.backend

    if args.action == "start":
        out = cc_start(args.node_ip, cwd=args.cwd, name=args.name,
                       claude_path=args.claude_path, kind=args.kind)
    elif args.action == "send":
        out = cc_send(args.node_ip, args.session_name, args.message,
                      wait=args.wait, timeout=args.timeout)
    elif args.action == "read":
        out = cc_read(args.node_ip, args.session_name, lines=args.lines)
    elif args.action == "keys":
        out = cc_keys(args.node_ip, args.session_name, args.key)
    elif args.action == "status":
        out = cc_status(args.node_ip, args.session_name)
    elif args.action == "list":
        out = cc_list(args.node_ip)
    elif args.action == "stop":
        out = cc_stop(args.node_ip, args.session_name)
    else:
        p.print_help()
        sys.exit(1)

    # Print deterministic delimiter before JSON so consumers can reliably
    # find the start of structured output (skips Ray warnings on stdout).
    print(JSON_DELIMITER)
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
