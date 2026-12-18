#!/usr/bin/env python3
"""cc-mcp — Streamable-HTTP MCP server exposing CC Bridge over loopd + sqlite mailbox.

Two tool groups on one server:
  - bridge (loopd):       cc_start / cc_send / cc_read / cc_list / cc_status / cc_keys / cc_stop -> drives worker tmux
  - mailbox (sqlite):     cc_register / cc_post / cc_inbox / ...                      -> agent-to-agent channel

Deploy on the Loop Head. Remote Claude / Codex / Antigravity clients point MCP config at
this server's URL with a bearer token. See README.md.

Run:
  CC_MCP_TOKEN=xxx python mcp/server.py --host 0.0.0.0 --port 8765
"""
import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import mailbox  # noqa: E402
import board  # noqa: E402
import bridge_tools  # noqa: E402
from mcp.server.mcpserver import MCPServer  # noqa: E402  (mcp 2.x; FastMCP was renamed MCPServer)
from mcp.server.transport_security import TransportSecuritySettings  # noqa: E402
from starlette.requests import Request  # noqa: E402
from starlette.responses import JSONResponse  # noqa: E402

# Set by main() before the app is built.
CONFIG = {"token": None, "allowed_hosts": None}


def _watchdog_tick() -> None:
    """One synchronous watchdog pass: check watched sessions and post exited/node_offline events."""
    cc_bridge = bridge_tools.cc_bridge
    if cc_bridge is None:
        return
    watched = cc_bridge.list_watched_sessions()
    if not watched:
        return
    uptime = cc_bridge.loopd_uptime_sec()
    if uptime is None or uptime < 60:
        return
    live_ips = cc_bridge._live_node_ips_or_none()
    if live_ips is None:
        return

    for item in watched:
        ip = item["node_ip"]
        name = item["name"]
        mb = item["notify_mailbox"]
        kind = item["kind"]
        miss = item["miss_streak"]
        sent = item["exited_sent"]
        created_at = item.get("created_at") or ""

        # Once exited/node_offline has been emitted, stop polling this dead entry until
        # cc_start or cc_watch_bind recreates/rebinds it (which resets exited_sent=False).
        if sent:
            continue

        event_name = None
        term_reason = None
        if ip not in live_ips:
            event_name = "node_offline"
            term_reason = "NODE_OFFLINE"
        else:
            try:
                st = cc_bridge.cc_status(ip, name)
            except Exception as exc:
                print(f"[cc-mcp] watchdog status probe failed for {ip}/{name}: {exc!r}", flush=True)
                continue
            if not st.get("ok"):
                continue
            if not st.get("tmux"):
                event_name = "exited"
                term_reason = "TMUX_GONE"
            elif not st.get("claude"):
                event_name = "exited"
                term_reason = "PROCESS_DEAD"

        if event_name is None:
            if miss != 0:
                cc_bridge.mark_watch_state(ip, name, miss_streak=0, exited_sent=False)
            continue

        new_miss = miss + 1
        if new_miss < 2:
            cc_bridge.mark_watch_state(ip, name, miss_streak=new_miss, exited_sent=False)
            continue

        bucket_ts = (int(time.time()) // 300) * 300
        ev_id = hashlib.sha256(
            f"{event_name}:{ip}:{name}:{created_at}:{bucket_ts}".encode()
        ).hexdigest()[:16]
        payload = {
            "type": "cc_session_event",
            "event": event_name,
            "event_id": ev_id,
            "node_ip": ip,
            "session": name,
            "kind": kind,
            "conv_id": "",
            "termination_reason": term_reason,
            "ts": bucket_ts,
        }
        sender = re.sub(r"[^a-zA-Z0-9_.-]", "_", f"cc-watchdog.{name}")[:64]
        try:
            mailbox.post(
                to=mb,
                body=json.dumps(payload, ensure_ascii=False),
                sender=sender,
                kind="update",
                requires_reply=False,
                wake=True,
                idempotency_key=f"wd-{ev_id}",
            )
            cc_bridge.mark_watch_state(ip, name, miss_streak=new_miss, exited_sent=True)
        except Exception as exc:
            print(f"[cc-mcp] watchdog notify error for {ip}/{name} -> {mb}: {exc!r}", flush=True)


async def _watchdog_loop(interval: float) -> None:
    while True:
        try:
            await asyncio.sleep(interval)
            await asyncio.to_thread(_watchdog_tick)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            print(f"[cc-mcp] watchdog loop error: {exc!r}", flush=True)


@contextlib.asynccontextmanager
async def lifespan(_server: "MCPServer"):
    print("[cc-mcp] bridge (loopd) and mailbox live", flush=True)
    interval = float(os.environ.get("CC_WATCHDOG_INTERVAL", "20"))
    task = asyncio.create_task(_watchdog_loop(interval)) if interval > 0 else None
    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


def build_mcp() -> "MCPServer":
    mcp = MCPServer(
        "cc-bridge",
        instructions="Drive and observe Claude Code / Codex / Antigravity sessions on Loop worker nodes, "
        "and exchange messages between agents via a shared mailbox.",
        lifespan=lifespan,
    )
    # bridge group (loopd -> tmux)
    mcp.add_tool(bridge_tools.cc_start)
    mcp.add_tool(bridge_tools.cc_send)
    mcp.add_tool(bridge_tools.cc_read)
    mcp.add_tool(bridge_tools.cc_list)
    mcp.add_tool(bridge_tools.cc_status)
    mcp.add_tool(bridge_tools.cc_keys)
    mcp.add_tool(bridge_tools.cc_watch_bind)
    mcp.add_tool(bridge_tools.cc_stop)
    # mailbox group (sqlite); rename to cc_* for a clean tool namespace
    mcp.add_tool(mailbox.register, name="cc_register",
                 description="Create/claim a mailbox inbox under `name` (idempotent).")
    mcp.add_tool(mailbox.post, name="cc_post",
                 description="Post to a resolved mailbox. Use topic_id/reply_to for discussion threads, "
                             "kind=request/update/result/ack and requires_reply for intent. Ack defaults "
                             "to no wake/no reply. Reuse idempotency_key on transport retries. "
                             "Use cc_directory to resolve a session name before first contact.")
    mcp.add_tool(mailbox.inbox, name="cc_inbox",
                 description="Fetch messages with id > since_id for `me`; wait=true long-polls until "
                             "some arrive or timeout. Pass the returned `cursor` as next since_id.")
    mcp.add_tool(mailbox.peek, name="cc_peek",
                 description="Observe mailbox messages without marking them read; same cursor and "
                             "long-poll semantics as cc_inbox. Used by lifecycle notification hooks.")
    mcp.add_tool(mailbox.directory, name="cc_directory",
                 description="Find stable mailbox addresses by session/node/name and inspect current receiver leases.")
    mcp.add_tool(mailbox.heartbeat, name="cc_heartbeat",
                 description="Receiver-internal: renew the current CLI instance lease, not a message acknowledgement.")
    mcp.add_tool(mailbox.receipt, name="cc_receipt",
                 description="Report handed_off, acknowledged or completed for message IDs addressed to me. "
                             "Handoff only means given to the client; acknowledge/complete only when actually true. "
                             "Receipts do not send another message or wake a peer.")
    mcp.add_tool(mailbox.delivery_status, name="cc_delivery_status",
                 description="Inspect message stages, timestamps and handoff latency without consuming messages.")
    # board group (RSI-Swarm cross-engine collaboration board on shared sqlite WAL)
    mcp.add_tool(board.board_post, name="board_post",
                 description="Post a message to a collaboration board with explicit mentions, deterministic "
                             "anti-ping-pong circuit breakers, coalesced mailbox doorbells, and 3-state wake dispatch "
                             "(watch | busy_queued | async cc_send for idle watcherless sessions).")
    mcp.add_tool(board.board_read, name="board_read",
                 description="Read collaboration board messages by cursor (since_seq) or explicit seqs; "
                             "when `me` is provided, atomically advances board_members.last_read_seq.")
    mcp.add_tool(board.board_wait_async, name="board_wait",
                 description="Async-native zero-thread-pinning blocking wait (timeout_s<=60) for new collaboration board "
                             "messages mentioning `me` (or all/eval_result/breaker/done). Supports expected_epoch "
                             "reset detection and atomically advances last_read_seq.")
    mcp.add_tool(board.board_roster, name="board_roster",
                 description="Get, join, update, or set_plan on collaboration board roster members, member states "
                             "(active/working/latched/blocked_on_human), board title, and structured goal/plan.")
    return mcp


def _json_error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"ok": False, "error": message}, status_code=status)


async def _http_board_post(request: Request) -> JSONResponse:
    board_id = request.path_params["board_id"]
    try:
        payload = await request.json()
        if not isinstance(payload, dict):
            return _json_error(400, "JSON object body required")
    except Exception as exc:
        return _json_error(400, f"invalid JSON: {exc}")

    try:
        res = await asyncio.to_thread(
            board.board_post,
            board_id=board_id,
            sender=payload.get("sender", ""),
            text=payload.get("text", ""),
            kind=payload.get("kind", "chat"),
            mentions=payload.get("mentions", None),
            reply_to=payload.get("reply_to", None),
            meta=payload.get("meta", None),
            idempotency_key=payload.get("idempotency_key", None),
        )
        return JSONResponse(res, status_code=200)
    except ValueError as exc:
        return _json_error(400, str(exc))
    except Exception as exc:
        return _json_error(500, f"{type(exc).__name__}: {exc}")


async def _http_board_read(request: Request) -> JSONResponse:
    board_id = request.path_params["board_id"]
    q = request.query_params
    try:
        since_seq = int(q.get("since_seq", "0") or "0")
        limit = int(q.get("limit", "100") or "100")
        seqs_raw = q.get("seqs", "")
        seqs = [int(x.strip()) for x in seqs_raw.split(",") if x.strip()] if seqs_raw else None
        me = q.get("me") or None
        res = await asyncio.to_thread(
            board.board_read,
            board_id=board_id,
            since_seq=since_seq,
            limit=limit,
            seqs=seqs,
            me=me,
        )
        return JSONResponse(res, status_code=200)
    except ValueError as exc:
        return _json_error(400, str(exc))
    except Exception as exc:
        return _json_error(500, f"{type(exc).__name__}: {exc}")


def _parse_bool(val, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("1", "true", "yes", "on"):
            return True
        if s in ("0", "false", "no", "off", ""):
            return False
    return bool(val)


async def _http_board_wait(request: Request) -> JSONResponse:
    board_id = request.path_params["board_id"]
    q = request.query_params
    try:
        me = (q.get("me") or "").strip()
        if not me:
            return _json_error(400, "me query parameter is required")
        since_seq = int(q.get("since_seq", "0") or "0")
        mentions_only = _parse_bool(q.get("mentions_only", "1"), default=True)
        timeout_s = int(q.get("timeout_s", "30") or "30")
        expected_epoch = q.get("expected_epoch") or None
        res = await board.board_wait_async(
            board_id=board_id,
            me=me,
            since_seq=since_seq,
            mentions_only=mentions_only,
            timeout_s=timeout_s,
            expected_epoch=expected_epoch,
        )
        return JSONResponse(res, status_code=200)
    except ValueError as exc:
        return _json_error(400, str(exc))
    except Exception as exc:
        return _json_error(500, f"{type(exc).__name__}: {exc}")


async def _http_board_member_state(request: Request) -> JSONResponse:
    try:
        payload = await request.json()
        if not isinstance(payload, dict):
            return _json_error(400, "JSON object body required")
    except Exception as exc:
        return _json_error(400, f"invalid JSON: {exc}")

    try:
        res = await asyncio.to_thread(
            board.board_member_state,
            state=payload.get("state", ""),
            mailbox_name=payload.get("mailbox_name", ""),
            session_name=payload.get("session_name", ""),
            node_ip=payload.get("node_ip", ""),
            board_id=payload.get("board_id", ""),
            reason=payload.get("reason", ""),
            escalate_text=payload.get("escalate_text", ""),
            only_if_blocked=_parse_bool(payload.get("only_if_blocked", False), default=False),
        )
        return JSONResponse(res, status_code=200)
    except ValueError as exc:
        return _json_error(400, str(exc))
    except Exception as exc:
        return _json_error(500, f"{type(exc).__name__}: {exc}")


async def _http_board_roster(request: Request) -> JSONResponse:
    board_id = request.path_params["board_id"]
    if request.method == "GET":
        payload = {"action": "get"}
    else:
        try:
            payload = await request.json()
            if not isinstance(payload, dict):
                return _json_error(400, "JSON object body required")
        except Exception as exc:
            return _json_error(400, f"invalid JSON: {exc}")

    try:
        res = await asyncio.to_thread(
            board.board_roster,
            board_id=board_id,
            action=payload.get("action", "get"),
            handle=payload.get("handle", ""),
            role=payload.get("role", ""),
            engine=payload.get("engine", ""),
            model=payload.get("model", ""),
            mailbox_name=payload.get("mailbox_name", ""),
            node_ip=payload.get("node_ip", ""),
            session_name=payload.get("session_name", ""),
            conv_id=payload.get("conv_id", ""),
            state=payload.get("state", ""),
            title=payload.get("title", None),
            goal=payload.get("goal", None),
            sender=payload.get("sender", ""),
        )
        return JSONResponse(res, status_code=200)
    except ValueError as exc:
        return _json_error(400, str(exc))
    except Exception as exc:
        return _json_error(500, f"{type(exc).__name__}: {exc}")


def build_http_app(token: str | None = None, transport_security: TransportSecuritySettings | None = None):
    if transport_security is None:
        transport_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    starlette_app = build_mcp().streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        stateless_http=True,
        transport_security=transport_security,
    )
    # Register isomorphic HTTP board endpoints behind the exact same BearerAuth middleware.
    # Static /member-state route MUST come before /{board_id} wildcard route!
    starlette_app.add_route("/api/boards/member-state", _http_board_member_state, methods=["POST"])
    starlette_app.add_route("/api/boards/{board_id}/post", _http_board_post, methods=["POST"])
    starlette_app.add_route("/api/boards/{board_id}/wait", _http_board_wait, methods=["GET"])
    starlette_app.add_route("/api/boards/{board_id}/roster", _http_board_roster, methods=["GET", "POST"])
    starlette_app.add_route("/api/boards/{board_id}", _http_board_read, methods=["GET"])
    return BearerAuth(starlette_app, token)


class BearerAuth:
    """ASGI middleware: require `Authorization: Bearer <token>` on every HTTP request.

    A token is MANDATORY unless the operator passes --insecure. These tools type into a
    root `claude --dangerously-skip-permissions` session on cluster workers, so an open
    port here is remote code execution, not just an open dashboard.
    """

    def __init__(self, app, token: str | None):
        self.app = app
        self.token = token

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not self.token:
            return await self.app(scope, receive, send)
        raw = dict(scope.get("headers") or []).get(b"authorization", b"")
        try:
            presented = raw.decode("latin-1")
        except Exception:
            presented = ""
        # Constant-time: a plain == leaks the token prefix through response timing.
        if hmac.compare_digest(presented, f"Bearer {self.token}"):
            return await self.app(scope, receive, send)
        await send({"type": "http.response.start", "status": 401,
                    "headers": [(b"content-type", b"text/plain"), (b"www-authenticate", b"Bearer")]})
        await send({"type": "http.response.body", "body": b"unauthorized"})


def main():
    p = argparse.ArgumentParser(description="cc-mcp Streamable-HTTP server")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--token-env", default="CC_MCP_TOKEN",
                   help="env var holding the bearer token (required unless --insecure)")
    p.add_argument("--insecure", action="store_true",
                   help="run with NO authentication. These tools drive a root "
                        "--dangerously-skip-permissions Claude on workers, so this is "
                        "remote code execution for anyone who can reach the port. "
                        "Localhost experiments only.")
    # Kept hidden as harmless no-ops so legacy launchers / integration tests passing them don't fail CLI parse.
    p.add_argument("--ray-address", default=None, help=argparse.SUPPRESS)
    p.add_argument("--no-ray", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--access-log", action="store_true", help="enable verbose HTTP request logs for debugging")
    p.add_argument("--allowed-hosts", default=None,
                   help="comma-list of Host:port to allow (keeps DNS-rebinding protection on). "
                        "Omit to disable the check and accept any Host (internal + token-gated).")
    opt = p.parse_args()

    CONFIG["token"] = os.environ.get(opt.token_env) or None
    CONFIG["allowed_hosts"] = [h.strip() for h in opt.allowed_hosts.split(",")] if opt.allowed_hosts else None

    if not CONFIG["token"]:
        if not opt.insecure:
            p.error(
                f"no token in ${opt.token_env}. These tools type into a root "
                f"`claude --dangerously-skip-permissions` session on cluster workers, so an "
                f"unauthenticated port is remote code execution.\n"
                f"  Set one:   export {opt.token_env}=$(python3 -c 'import secrets;print(secrets.token_hex(16))')\n"
                f"  Or accept the risk explicitly with --insecure (localhost only)."
            )
        print("[cc-mcp] *** --insecure: NO AUTHENTICATION. Anyone who can reach this port "
              "can run commands on cluster workers. ***", flush=True)

    import uvicorn

    # DNS-rebinding protection rejects any Host not in the allowlist with HTTP 421.
    # Default (internal cluster + bearer token): disable it so clients can use the real
    # host:port. Pass --allowed-hosts to keep protection on with an explicit allowlist.
    if CONFIG["allowed_hosts"]:
        sec = TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=CONFIG["allowed_hosts"],
            allowed_origins=CONFIG["allowed_hosts"],
        )
    else:
        sec = TransportSecuritySettings(enable_dns_rebinding_protection=False)

    app = build_http_app(CONFIG["token"], transport_security=sec)
    print(f"[cc-mcp] serving on http://{opt.host}:{opt.port}/mcp  (transport=loopd)", flush=True)
    mailbox.configure_logging()
    logging.getLogger("mcp").setLevel(logging.WARNING)
    uvicorn.run(app, host=opt.host, port=opt.port, access_log=opt.access_log, timeout_graceful_shutdown=5)


if __name__ == "__main__":
    main()
