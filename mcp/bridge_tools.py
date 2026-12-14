#!/usr/bin/env python3
"""Bridge tool group — thin wrappers over bridge/cc_bridge.py (loopd -> tmux).

Each wrapper calls the existing cc_bridge function and returns its dict verbatim,
converting unexpected exceptions into {"ok": False, "error": ...} so a single bad
call never takes the MCP server down.
"""
import os
import sys


# bridge/cc_bridge.py is a sibling of this mcp/ dir.
_BRIDGE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bridge")
if _BRIDGE_DIR not in sys.path:
    sys.path.insert(0, _BRIDGE_DIR)

try:
    import cc_bridge  # 577-line canonical bridge — single source of truth
    _IMPORT_ERR = None
except Exception as e:  # ray missing / not a Head box → mailbox-only server still runs
    cc_bridge = None
    _IMPORT_ERR = f"{type(e).__name__}: {e}"


def _guard(fn_name, *args, **kwargs) -> dict:
    if cc_bridge is None:
        return {"ok": False, "error": f"bridge unavailable: {_IMPORT_ERR}"}
    try:
        return getattr(cc_bridge, fn_name)(*args, **kwargs)
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


# --- node-name echo (addressing stays by IP; we only annotate results) ---
# No cache here: cc_bridge.job_map() reads loopd `/api/v1/nodes` in-process and is
# itself memoized (CC_JOB_MAP_TTL).
def _node_label(node_ip: str) -> dict:
    ident = {"node_ip": node_ip}
    if cc_bridge is None or not node_ip:
        return ident
    try:
        info = (cc_bridge.job_map() or {}).get(node_ip) or {}
    except Exception:
        return ident
    if info.get("job_name"):
        ident["job_name"] = info["job_name"]
    if info.get("alias"):
        ident["alias"] = info["alias"]
    return ident


def _enrich(res: dict, node_ip: str) -> dict:
    """Annotate a successful result with node_ip + job_name (node name). Non-destructive."""
    if isinstance(res, dict):
        for k, v in _node_label(node_ip).items():
            res.setdefault(k, v)
    return res


def cc_start(
    node_ip: str,
    session: str,
    cwd: str = "~",
    kind: str = "antigravity",
    role: str = "",
    wait_timeout: int = 15,
    notify_mailbox: str = "",
) -> dict:
    """Start a persistent tmux CLI session (antigravity/agy | claude | codex) on `node_ip` via loopd.

    Registers the session in Head sessions.json and waits up to `wait_timeout` seconds for READY.
    If not confirmed ready (e.g. OAuth/trust popup), returns state='started_unconfirmed' with the
    current pane snapshot so the caller can inspect or drive it with cc_keys.
    """
    return _enrich(
        _guard(
            "cc_start",
            node_ip,
            session,
            cwd=cwd,
            role=role,
            kind=kind,
            wait_timeout=wait_timeout,
            notify_mailbox=notify_mailbox,
        ),
        node_ip,
    )


def cc_send(node_ip: str, session: str, message: str, wait: bool = True, timeout: int = 600) -> dict:
    """Send a message to a running CC session's tmux and (by default) wait until it goes idle."""
    return _enrich(_guard("cc_send", node_ip, session, message, wait=wait, timeout=timeout), node_ip)


def cc_read(node_ip: str, session: str, lines: int = 80) -> dict:
    """Read the last N lines of a CC session's tmux pane."""
    return _enrich(_guard("cc_read", node_ip, session, lines=lines), node_ip)


def cc_list(node_ip: str = None) -> dict:
    """List CC sessions on a node (omit node_ip to scan all registered nodes)."""
    return _guard("cc_list", node_ip)


def cc_status(node_ip: str, session: str) -> dict:
    """Health of a CC session: tmux alive + claude process alive + busy/idle."""
    return _enrich(_guard("cc_status", node_ip, session), node_ip)


def cc_keys(node_ip: str, session: str, key: str) -> dict:
    """Send a raw key to a CC session (Enter/Escape/Up/Down/C-c/Y/N or a literal like '2').

    Use to interrupt a busy session (Escape), answer confirmation prompts / menus,
    or send a bare Enter — things cc_send (which types text) can't do.
    """
    return _enrich(_guard("cc_keys", node_ip, session, key), node_ip)


def cc_watch_bind(node_ip: str, session: str, notify_mailbox: str = "") -> dict:
    """Bind or unbind a session's lifecycle transition events (idle/exited/node_offline) to a mailbox.

    Pass a non-empty `notify_mailbox` (e.g. 'kebo03-brain') to receive automatic cc_post updates
    when the session transitions busy->idle (via Stop hook) or exits unexpectedly (via watchdog).
    Pass notify_mailbox='' to unbind.
    """
    return _enrich(_guard("cc_watch_bind", node_ip, session, notify_mailbox=notify_mailbox), node_ip)


def cc_stop(node_ip: str, session: str) -> dict:
    """Kill a CC session's tmux and unregister it."""
    return _enrich(_guard("cc_stop", node_ip, session), node_ip)
