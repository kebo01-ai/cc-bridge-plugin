#!/usr/bin/env python3
"""RSI-Swarm cross-engine collaboration board over cc-bridge's shared SQLite WAL DB.

Reuses `~/.cc-bridge/mailbox.db` and `mailbox._notify()` so zero extra daemon or port is
needed. Implements:
  - 3 core tables (`boards`, `board_members`, `board_messages`) + `board_wakes` audit/breaker table
  - Atomic single-transaction writes (`head_seq++`, message insert, coalesced doorbell upsert)
  - Deterministic server-side anti-ping-pong circuit breakers
  - 3-state dual-path wake dispatch (`watch` | `busy_queued` | `cc_send` for idle watcherless agy/claude)
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
import uuid

import bridge_tools
import mailbox

_logger = logging.getLogger("cc.board")

_BOARD_ID_RE = re.compile(r"^[a-zA-Z0-9_.:-]{1,128}$")
_HANDLE_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")
_KIND_RE = re.compile(r"^[a-z0-9_-]{1,32}$")
_MENTION_RE = re.compile(r"(?<![a-zA-Z0-9_.-])@([a-zA-Z0-9_.-]{1,64})")
_COALESCE_CNT_RE = re.compile(r"共\s*(\d+)\s*条合并")

WAKE_KINDS = frozenset({"request", "result", "steer", "escalate", "eval_result"})
HUMAN_SENDERS = frozenset({"pi", "director"})
HUMAN_ROLES = frozenset({"pi", "director", "human"})
ALL_ALLOWED_SENDERS = frozenset({"pi", "director", "referee"})
ALL_ALLOWED_ROLES = frozenset({"pi", "director", "referee"})
RESET_ROLES = frozenset({"pi", "director", "referee", "human"})
BLOCKED_TARGET_STATES = frozenset({"latched", "blocked_on_human"})

# Deterministic breaker thresholds (overrideable in unit tests if needed).
PAIR_PING_PONG_MAX = 4
SENDER_RATE_10M = 6
SENDER_RATE_1H = 30
MIN_RING_INTERVAL_S = 30.0
RUN_ITER_WAKE_MAX = 40
DOORBELL_TTL_S = 1800.0
DOORBELL_MAX_CHARS = 800

_board_init_lock = threading.Lock()
_board_initialized_key = None
_board_conditions = [threading.Condition() for _ in range(64)]

WAIT_ALWAYS_KINDS = frozenset({"eval_result", "breaker", "done"})
MAX_BOARD_WAIT_S = 60


def _board_condition(board_id: str) -> threading.Condition:
    idx = int(hashlib.sha256(board_id.encode("utf-8")).hexdigest()[:8], 16) % len(_board_conditions)
    return _board_conditions[idx]


def _notify_board(board_id: str) -> None:
    cond = _board_condition(board_id)
    with cond:
        cond.notify_all()


def _default_probe_session(node_ip: str, session_name: str) -> dict:
    if not node_ip or not session_name:
        return {"ok": False, "error": "missing_session_target"}
    return bridge_tools.cc_status(node_ip, session_name)


def _default_cc_send(node_ip: str, session_name: str, message: str, wait: bool = False) -> dict:
    return bridge_tools.cc_send(node_ip, session_name, message, wait=wait)


# Injectable hooks for deterministic unit testing of the 3-state wake branches.
probe_session_fn = _default_probe_session
cc_send_fn = _default_cc_send


def _valid_board_id(board_id: str) -> str:
    if not isinstance(board_id, str) or not _BOARD_ID_RE.fullmatch(board_id):
        raise ValueError("invalid board_id (alphanumeric . _ : - only, max 128)")
    return board_id


def _valid_handle(handle: str, field: str = "handle") -> str:
    if not isinstance(handle, str) or not _HANDLE_RE.fullmatch(handle):
        raise ValueError(f"invalid {field} (alphanumeric . _ - only, max 64)")
    return handle


def _valid_kind(kind: str) -> str:
    if not isinstance(kind, str) or not _KIND_RE.fullmatch(kind):
        raise ValueError("invalid kind (lowercase alphanumeric _ - only, max 32)")
    return kind


def _ensure_schema(conn) -> None:
    global _board_initialized_key
    cur_key = mailbox._db_identity(mailbox.DB_PATH)
    with _board_init_lock:
        if _board_initialized_key == cur_key and cur_key[2] is not None:
            return
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS boards(
                board_id TEXT PRIMARY KEY,
                epoch TEXT NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                goal_json TEXT NOT NULL DEFAULT '{}',
                head_seq INTEGER NOT NULL DEFAULT 0,
                plan_reset_seq INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS board_members(
                board_id TEXT NOT NULL,
                handle TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'agent',
                engine TEXT NOT NULL DEFAULT '',
                model TEXT NOT NULL DEFAULT '',
                mailbox_name TEXT NOT NULL DEFAULT '',
                node_ip TEXT NOT NULL DEFAULT '',
                session_name TEXT NOT NULL DEFAULT '',
                conv_id TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL DEFAULT 'active',
                last_read_seq INTEGER NOT NULL DEFAULT 0,
                last_post_seq INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL,
                PRIMARY KEY(board_id, handle)
            );
            CREATE TABLE IF NOT EXISTS board_messages(
                board_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                sender TEXT NOT NULL,
                kind TEXT NOT NULL DEFAULT 'chat',
                text TEXT NOT NULL,
                mentions_json TEXT NOT NULL DEFAULT '[]',
                reply_to INTEGER,
                meta_json TEXT NOT NULL DEFAULT '{}',
                idempotency_key TEXT,
                created_at REAL NOT NULL,
                PRIMARY KEY(board_id, seq)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_board_msg_idem
                ON board_messages(board_id, sender, idempotency_key)
                WHERE idempotency_key IS NOT NULL;
            CREATE TABLE IF NOT EXISTS board_wakes(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                board_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                sender TEXT NOT NULL,
                sender_role TEXT NOT NULL DEFAULT 'agent',
                target TEXT NOT NULL,
                mode TEXT NOT NULL,
                run_id TEXT NOT NULL DEFAULT '',
                iter_num INTEGER,
                created_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_board_wakes_board_at
                ON board_wakes(board_id, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_board_wakes_sender_at
                ON board_wakes(board_id, sender, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_board_wakes_target_at
                ON board_wakes(board_id, target, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_board_wakes_run
                ON board_wakes(board_id, run_id, iter_num);
        """)
        board_cols = {r[1] for r in conn.execute("PRAGMA table_info(boards)")}
        if "plan_reset_seq" not in board_cols:
            conn.execute("ALTER TABLE boards ADD COLUMN plan_reset_seq INTEGER NOT NULL DEFAULT 0")
        conn.commit()
        _board_initialized_key = mailbox._db_identity(mailbox.DB_PATH)


def _ensure_board_row(conn, board_id: str, now: float) -> dict:
    row = conn.execute("SELECT * FROM boards WHERE board_id=?", (board_id,)).fetchone()
    if row:
        return dict(row)
    epoch = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO boards(board_id, epoch, title, goal_json, head_seq, created_at, updated_at) "
        "VALUES(?, ?, '', '{}', 0, ?, ?)",
        (board_id, epoch, now, now),
    )
    return {
        "board_id": board_id,
        "epoch": epoch,
        "title": "",
        "goal_json": "{}",
        "head_seq": 0,
        "created_at": now,
        "updated_at": now,
    }


def _row_to_member(row) -> dict:
    return {
        "handle": row["handle"],
        "role": row["role"],
        "engine": row["engine"],
        "model": row["model"],
        "mailbox_name": row["mailbox_name"],
        "node_ip": row["node_ip"],
        "session_name": row["session_name"],
        "conv_id": row["conv_id"],
        "state": row["state"],
        "last_read_seq": row["last_read_seq"],
        "last_post_seq": row["last_post_seq"],
        "updated_at": row["updated_at"],
    }


def _row_to_message(row) -> dict:
    try:
        mentions = json.loads(row["mentions_json"] or "[]")
    except Exception:
        mentions = []
    try:
        meta = json.loads(row["meta_json"] or "{}")
    except Exception:
        meta = {}
    return {
        "seq": row["seq"],
        "sender": row["sender"],
        "kind": row["kind"],
        "text": row["text"],
        "mentions": mentions,
        "reply_to": row["reply_to"],
        "meta": meta,
        "idempotency_key": row["idempotency_key"],
        "created_at": row["created_at"],
    }


def _list_members(conn, board_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM board_members WHERE board_id=? ORDER BY handle ASC",
        (board_id,),
    ).fetchall()
    return [_row_to_member(r) for r in rows]


def _parse_json_obj(raw: str | None) -> dict:
    if not raw:
        return {}
    try:
        val = json.loads(raw)
        return val if isinstance(val, dict) else {}
    except Exception:
        return {}


def _extract_mentions(sender: str, text: str, mentions: list[str] | None) -> list[str]:
    if mentions is None:
        if sender in HUMAN_SENDERS:
            raw = _MENTION_RE.findall(text or "")
        else:
            raw = []
    else:
        if not isinstance(mentions, list):
            raise ValueError("mentions must be a list of handles")
        raw = [str(m).strip().lstrip("@") for m in mentions]

    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        if not item:
            continue
        if not _HANDLE_RE.fullmatch(item):
            continue
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


def _single_line(text: str, max_chars: int) -> str:
    collapsed = re.sub(r"\s+", " ", (text or "").strip())
    if len(collapsed) <= max_chars:
        return collapsed
    return collapsed[: max(0, max_chars - 1)].rstrip() + "…"


def _format_doorbell_body(
    board_id: str,
    seq: int,
    sender: str,
    kind: str,
    target_handle: str,
    since_seq: int,
    text: str,
    count: int = 1,
) -> str:
    prefix = f"[RSI-BOARD:{board_id}#{seq}:{sender}] "
    if count >= 2:
        header = f"收到新的协作板 @ 提及（共 {count} 条合并，最新 #{seq} {kind}）："
    else:
        header = f"收到新的协作板 @ 提及（{kind}）："
    suffix = f' 请调用 board_read(board_id="{board_id}", me="{target_handle}", since_seq={since_seq}) 查看处理。'
    budget = DOORBELL_MAX_CHARS - len(prefix) - len(header) - len(suffix)
    if budget < 24:
        body = f"{prefix}收到新的协作板 @ 提及，{suffix.strip()}"
        return body[:DOORBELL_MAX_CHARS]
    snippet = _single_line(text, budget)
    return f"{prefix}{header}{snippet}{suffix}"


def _upsert_doorbell(
    conn,
    board_id: str,
    seq: int,
    sender: str,
    kind: str,
    target_handle: str,
    target_mailbox: str,
    since_seq: int,
    text: str,
    now: float,
    wake: int,
    mark_handed_off: bool = False,
) -> tuple[int, str, str]:
    """Coalesce at most 1 undelivered doorbell per (board_id, target) in mailbox.messages.

    Runs inside the caller's SQLite transaction so board_messages + doorbell commit atomically.
    Returns (message_id, canonical_recipient, body).
    """
    canonical = mailbox._resolve(conn, target_mailbox)
    topic_id = f"board:{board_id}"
    expires_at = now + DOORBELL_TTL_S

    existing = conn.execute(
        "SELECT id, body, wake FROM messages "
        "WHERE recipient=? AND topic_id=? AND kind='board_mention' AND delivered_at IS NULL "
        "ORDER BY id DESC LIMIT 1",
        (canonical, topic_id),
    ).fetchone()

    if existing:
        m = _COALESCE_CNT_RE.search(existing["body"] or "")
        prev_count = int(m.group(1)) if m else 1
        new_count = prev_count + 1
        eff_wake = max(int(existing["wake"] or 0), int(wake))
        body = _format_doorbell_body(
            board_id, seq, sender, kind, target_handle, since_seq, text, count=new_count
        )
        delivered_at = now if mark_handed_off else None
        conn.execute(
            "UPDATE messages SET sender=?, body=?, ts=?, reply_to=?, wake=?, read=0, "
            "created_at=?, expires_at=?, delivered_at=? WHERE id=?",
            (sender, body, mailbox._now(), seq, eff_wake, now, expires_at, delivered_at, existing["id"]),
        )
        msg_id = int(existing["id"])
        if mark_handed_off:
            mailbox._event(conn, msg_id, "handed_off", canonical, "board_cc_send")
        else:
            mailbox._event(conn, msg_id, "coalesced", sender, "board")
        return msg_id, canonical, body

    body = _format_doorbell_body(
        board_id, seq, sender, kind, target_handle, since_seq, text, count=1
    )
    delivered_at = now if mark_handed_off else None
    cur = conn.execute(
        "INSERT INTO messages(recipient, sender, body, ts, topic_id, reply_to, kind, "
        "requires_reply, wake, created_at, delivered_at, expires_at) "
        "VALUES(?, ?, ?, ?, ?, ?, 'board_mention', 0, ?, ?, ?, ?)",
        (canonical, sender, body, mailbox._now(), topic_id, seq, int(wake), now, delivered_at, expires_at),
    )
    msg_id = int(cur.lastrowid)
    mailbox._event(conn, msg_id, "queued", sender, "board")
    if mark_handed_off:
        mailbox._event(conn, msg_id, "handed_off", canonical, "board_cc_send")
    return msg_id, canonical, body


def _last_reset_seq(conn, board_id: str, members_by_handle: dict[str, dict]) -> int:
    reset_handles = set(ALL_ALLOWED_SENDERS)
    for h, m in members_by_handle.items():
        if (m.get("role") or "").lower() in RESET_ROLES:
            reset_handles.add(h)
    placeholders = ",".join("?" * len(reset_handles))
    row = conn.execute(
        f"SELECT COALESCE(MAX(seq), 0) FROM board_messages "
        f"WHERE board_id=? AND (kind='breaker' OR sender IN ({placeholders}))",
        [board_id, *sorted(reset_handles)],
    ).fetchone()
    msg_reset = int(row[0]) if row else 0
    brow = conn.execute("SELECT plan_reset_seq FROM boards WHERE board_id=?", (board_id,)).fetchone()
    plan_reset = int(brow["plan_reset_seq"]) if (brow and brow["plan_reset_seq"]) else 0
    return max(msg_reset, plan_reset)


def _pair_ping_pong_hops(conn, board_id: str, a: str, b: str, after_seq: int) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM board_wakes "
        "WHERE board_id=? AND seq>? AND mode IN ('watch','busy_queued','cc_send') "
        "AND ((sender=? AND target=?) OR (sender=? AND target=?))",
        (board_id, after_seq, a, b, b, a),
    ).fetchone()
    return int(row[0]) if row else 0


def _sender_wake_counts(conn, board_id: str, sender: str, now: float) -> tuple[int, int]:
    r10 = conn.execute(
        "SELECT COUNT(*) FROM board_wakes "
        "WHERE board_id=? AND sender=? AND mode IN ('watch','busy_queued','cc_send') AND created_at>=?",
        (board_id, sender, now - 600.0),
    ).fetchone()
    r60 = conn.execute(
        "SELECT COUNT(*) FROM board_wakes "
        "WHERE board_id=? AND sender=? AND mode IN ('watch','busy_queued','cc_send') AND created_at>=?",
        (board_id, sender, now - 3600.0),
    ).fetchone()
    return (int(r10[0]) if r10 else 0, int(r60[0]) if r60 else 0)


def _run_iter_wake_count(conn, board_id: str, run_id: str, iter_num: int) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM board_wakes "
        "WHERE board_id=? AND run_id=? AND iter_num=? "
        "AND sender_role NOT IN ('pi','director','human') "
        "AND mode IN ('watch','busy_queued','cc_send')",
        (board_id, run_id, iter_num),
    ).fetchone()
    return int(row[0]) if row else 0


def _last_target_ring(conn, board_id: str, target: str):
    return conn.execute(
        "SELECT seq, created_at FROM board_wakes "
        "WHERE board_id=? AND target=? AND mode IN ('watch','cc_send') "
        "ORDER BY id DESC LIMIT 1",
        (board_id, target),
    ).fetchone()


def _extract_run_iter(meta: dict) -> tuple[str, int | None]:
    run_id = str(meta.get("run_id") or "").strip()
    raw_iter = meta.get("iter_num")
    iter_num: int | None = None
    if raw_iter is not None and raw_iter != "":
        try:
            iter_num = int(raw_iter)
        except (TypeError, ValueError):
            iter_num = None
    return run_id, iter_num


def _dispatch_cc_send_async(node_ip: str, session_name: str, body: str, target_handle: str) -> None:
    def _worker():
        try:
            res = cc_send_fn(node_ip, session_name, body, wait=False)
            if isinstance(res, dict) and not res.get("ok"):
                _logger.warning("board cc_send failed target=%s %s/%s: %s",
                                target_handle, node_ip, session_name, res.get("error"))
        except Exception as exc:
            _logger.warning("board cc_send exception target=%s %s/%s: %r",
                            target_handle, node_ip, session_name, exc)

    t = threading.Thread(target=_worker, name=f"board-cc-send-{target_handle}", daemon=True)
    t.start()


def board_roster(
    board_id: str,
    action: str = "get",
    handle: str = "",
    role: str = "",
    engine: str = "",
    model: str = "",
    mailbox_name: str = "",
    node_ip: str = "",
    session_name: str = "",
    conv_id: str = "",
    state: str = "",
    title: str | None = None,
    goal: dict | None = None,
    sender: str = "",
) -> dict:
    """Inspect or register/update collaboration board roster, member state, title, and goal/plan."""
    _valid_board_id(board_id)
    if action not in ("get", "join", "update", "set_plan"):
        raise ValueError("action must be one of: get, join, update, set_plan")
    if handle:
        _valid_handle(handle, "handle")
    if sender:
        _valid_handle(sender, "sender")
    if mailbox_name:
        mailbox._valid_name(mailbox_name)
    if goal is not None and not isinstance(goal, dict):
        raise ValueError("goal must be a JSON object")

    now = time.time()
    notify_board_after = False
    with mailbox._db() as conn:
        _ensure_schema(conn)
        if action == "get":
            brow = conn.execute("SELECT * FROM boards WHERE board_id=?", (board_id,)).fetchone()
            if not brow:
                return {
                    "ok": True,
                    "board_id": board_id,
                    "epoch": "",
                    "head_seq": 0,
                    "title": "",
                    "goal": {},
                    "members": [],
                }
            return {
                "ok": True,
                "board_id": board_id,
                "epoch": brow["epoch"],
                "head_seq": brow["head_seq"],
                "title": brow["title"],
                "goal": _parse_json_obj(brow["goal_json"]),
                "members": _list_members(conn, board_id),
            }

        conn.execute("BEGIN IMMEDIATE")
        b = _ensure_board_row(conn, board_id, now)
        if action == "set_plan":
            new_title = b["title"] if title is None else str(title)
            if title is None and isinstance(goal, dict) and isinstance(goal.get("title"), str) and goal.get("title"):
                new_title = str(goal["title"])
            new_goal_json = b["goal_json"] if goal is None else json.dumps(goal, ensure_ascii=False)
            # Reset pair ping-pong depth up to current head_seq (same checkpoint semantics as referee/human).
            conn.execute(
                "UPDATE boards SET title=?, goal_json=?, plan_reset_seq=MAX(plan_reset_seq, head_seq), "
                "updated_at=? WHERE board_id=?",
                (new_title, new_goal_json, now, board_id),
            )
            notify_board_after = True
        else:
            new_title = b["title"] if title is None else str(title)
            new_goal_json = b["goal_json"] if goal is None else json.dumps(goal, ensure_ascii=False)
            conn.execute(
                "UPDATE boards SET title=?, goal_json=?, updated_at=? WHERE board_id=?",
                (new_title, new_goal_json, now, board_id),
            )

        if handle and action != "set_plan":
            existing = conn.execute(
                "SELECT * FROM board_members WHERE board_id=? AND handle=?",
                (board_id, handle),
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE board_members SET role=?, engine=?, model=?, mailbox_name=?, "
                    "node_ip=?, session_name=?, conv_id=?, state=?, updated_at=? "
                    "WHERE board_id=? AND handle=?",
                    (
                        role or existing["role"],
                        engine or existing["engine"],
                        model or existing["model"],
                        mailbox_name or existing["mailbox_name"],
                        node_ip or existing["node_ip"],
                        session_name or existing["session_name"],
                        conv_id or existing["conv_id"],
                        state or existing["state"],
                        now,
                        board_id,
                        handle,
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO board_members("
                    "board_id, handle, role, engine, model, mailbox_name, node_ip, session_name, "
                    "conv_id, state, last_read_seq, last_post_seq, updated_at"
                    ") VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?)",
                    (
                        board_id,
                        handle,
                        role or ("pi" if handle == "pi" else "director" if handle == "director" else "agent"),
                        engine,
                        model,
                        mailbox_name,
                        node_ip,
                        session_name,
                        conv_id,
                        state or "active",
                        now,
                    ),
                )

        brow = conn.execute("SELECT * FROM boards WHERE board_id=?", (board_id,)).fetchone()
        members = _list_members(conn, board_id)

    if notify_board_after:
        _notify_board(board_id)

    return {
        "ok": True,
        "board_id": board_id,
        "epoch": brow["epoch"],
        "head_seq": brow["head_seq"],
        "title": brow["title"],
        "goal": _parse_json_obj(brow["goal_json"]),
        "members": members,
    }


def _match_wait_messages(messages: list[dict], me: str, mentions_only: bool) -> list[dict]:
    out: list[dict] = []
    for m in messages:
        if m["sender"] == me:
            continue
        if not mentions_only:
            out.append(m)
            continue
        mentions = m.get("mentions") or []
        if me in mentions or "all" in mentions or m.get("kind") in WAIT_ALWAYS_KINDS:
            out.append(m)
    return out


def _advance_member_read(conn, board_id: str, me: str, max_seq: int, now: float) -> None:
    if not me or max_seq <= 0:
        return
    conn.execute(
        "UPDATE board_members SET last_read_seq=MAX(last_read_seq, ?), updated_at=? "
        "WHERE board_id=? AND handle=?",
        (max_seq, now, board_id, me),
    )
    mrow = conn.execute(
        "SELECT mailbox_name FROM board_members WHERE board_id=? AND handle=?",
        (board_id, me),
    ).fetchone()
    mb_target = (mrow["mailbox_name"] if mrow and mrow["mailbox_name"] else me)
    try:
        canonical = mailbox._resolve(conn, mb_target)
        conn.execute(
            "UPDATE messages SET read=1, fetched_at=COALESCE(fetched_at, ?), "
            "delivered_at=COALESCE(delivered_at, ?) "
            "WHERE recipient=? AND topic_id=? AND kind='board_mention' "
            "AND COALESCE(reply_to, 0)<=? AND fetched_at IS NULL",
            (now, now, canonical, f"board:{board_id}", max_seq),
        )
    except ValueError:
        pass


def board_wait(
    board_id: str,
    me: str,
    since_seq: int = 0,
    mentions_only: bool = True,
    timeout_s: int = 60,
    expected_epoch: str | None = None,
) -> dict:
    """Zero-CPU Condition-backed blocking wait for new board messages matching `me`."""
    _valid_board_id(board_id)
    _valid_handle(me, "me")
    since_seq = max(0, int(since_seq or 0))
    timeout_s = max(1, min(MAX_BOARD_WAIT_S, int(timeout_s if timeout_s is not None else MAX_BOARD_WAIT_S)))
    mentions_only = bool(mentions_only)
    exp_epoch = str(expected_epoch).strip() if expected_epoch else ""

    deadline = time.monotonic() + timeout_s
    cond = _board_condition(board_id)

    def _check_once():
        with mailbox._db() as conn:
            _ensure_schema(conn)
            brow = conn.execute("SELECT * FROM boards WHERE board_id=?", (board_id,)).fetchone()
            if not brow:
                return False, False, "", 0, []
            cur_epoch = brow["epoch"]
            head_seq = int(brow["head_seq"])
            epoch_changed = bool(exp_epoch and cur_epoch != exp_epoch)
            eff_since = 0 if epoch_changed else since_seq
            if head_seq <= eff_since and not epoch_changed:
                return False, False, cur_epoch, head_seq, []

            mrows = conn.execute(
                "SELECT * FROM board_messages WHERE board_id=? AND seq>? ORDER BY seq ASC LIMIT 200",
                (board_id, eff_since),
            ).fetchall()
            all_msgs = [_row_to_message(r) for r in mrows]
            matched = _match_wait_messages(all_msgs, me, mentions_only)
            if not matched and not epoch_changed:
                return False, False, cur_epoch, head_seq, []

            max_ret = max((m["seq"] for m in matched), default=0)
            if max_ret > 0:
                now = time.time()
                conn.execute("BEGIN IMMEDIATE")
                _advance_member_read(conn, board_id, me, max_ret, now)
            return True, epoch_changed, cur_epoch, head_seq, matched

    with cond:
        while True:
            woken, epoch_changed, cur_epoch, head_seq, matched = _check_once()
            if woken:
                return {
                    "ok": True,
                    "woken": True,
                    "epoch_changed": epoch_changed,
                    "board_id": board_id,
                    "epoch": cur_epoch,
                    "head_seq": head_seq,
                    "messages": matched,
                }
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {
                    "ok": True,
                    "woken": False,
                    "epoch_changed": False,
                    "board_id": board_id,
                    "epoch": cur_epoch,
                    "head_seq": head_seq,
                    "messages": [],
                }
            cond.wait(min(5.0, remaining))


def board_member_state(
    state: str,
    mailbox_name: str = "",
    session_name: str = "",
    board_id: str = "",
    reason: str = "",
    escalate_text: str = "",
    only_if_blocked: bool = False,
) -> dict:
    """Batch-update a member's state across active boards (used by cc_agent Notification/recovery hooks).

    When transitioning into `blocked_on_human`, pauses non-human wakes (via Rule f) and appends
    a `kind='escalate'` alert mentioning `@pi` on each affected board.
    """
    state = str(state or "").strip().lower()
    if not state or not re.fullmatch(r"[a-z0-9_-]{1,32}", state):
        raise ValueError("invalid member state")
    if board_id:
        _valid_board_id(board_id)
    if not mailbox_name and not session_name:
        raise ValueError("mailbox_name or session_name is required")

    now = time.time()
    updated: list[dict] = []
    notify_boards: list[str] = []
    notify_mailboxes: list[str] = []

    with mailbox._db() as conn:
        _ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")

        cand_mailboxes: list[str] = []
        if mailbox_name:
            try:
                canon = mailbox._resolve(conn, mailbox_name)
                cand_mailboxes = list(dict.fromkeys([mailbox_name, canon, *mailbox._addresses(conn, canon)]))
            except ValueError:
                cand_mailboxes = [mailbox_name]

        where_parts = []
        args: list = []
        if cand_mailboxes:
            where_parts.append("mailbox_name IN (" + ",".join("?" * len(cand_mailboxes)) + ")")
            args.extend(cand_mailboxes)
        if session_name:
            where_parts.append("session_name=?")
            args.append(session_name)

        sql = "SELECT * FROM board_members WHERE (" + " OR ".join(where_parts) + ")"
        if board_id:
            sql += " AND board_id=?"
            args.append(board_id)
        rows = conn.execute(sql, args).fetchall()

        for row in rows:
            bid = row["board_id"]
            handle = row["handle"]
            prev_state = (row["state"] or "").lower()
            if only_if_blocked and prev_state != "blocked_on_human":
                continue
            if prev_state == state:
                updated.append({
                    "board_id": bid, "handle": handle,
                    "prev_state": prev_state, "state": state, "escalate_seq": None,
                })
                continue

            conn.execute(
                "UPDATE board_members SET state=?, updated_at=? WHERE board_id=? AND handle=?",
                (state, now, bid, handle),
            )
            escalate_seq = None

            if state == "blocked_on_human" and prev_state != "blocked_on_human":
                b = _ensure_board_row(conn, bid, now)
                escalate_seq = int(b["head_seq"]) + 1
                msg_text = escalate_text or (
                    f"[{handle}] 触发 {reason or 'permission_prompt'} 等待人工介入，"
                    f"状态已切换为 blocked_on_human（暂停 Agent 自动唤醒）。@pi 请协助确认。"
                )
                conn.execute(
                    "UPDATE boards SET head_seq=?, updated_at=? WHERE board_id=?",
                    (escalate_seq, now, bid),
                )
                conn.execute(
                    "INSERT INTO board_messages("
                    "board_id, seq, sender, kind, text, mentions_json, meta_json, created_at"
                    ") VALUES(?, ?, ?, 'escalate', ?, ?, ?, ?)",
                    (
                        bid,
                        escalate_seq,
                        handle,
                        msg_text,
                        json.dumps(["pi"]),
                        json.dumps({"reason": reason or "permission_prompt", "member_state": state}, ensure_ascii=False),
                        now,
                    ),
                )
                members_by_handle = {m["handle"]: m for m in _list_members(conn, bid)}
                pi_member = members_by_handle.get("pi")
                pi_mb = (pi_member["mailbox_name"] if pi_member and pi_member["mailbox_name"] else "pi")
                pi_since = int(pi_member["last_read_seq"]) if pi_member else 0
                pi_agent = conn.execute("SELECT 1 FROM agents WHERE name=?", (pi_mb,)).fetchone()
                if pi_member or pi_agent:
                    _, pi_canon, _ = _upsert_doorbell(
                        conn, bid, escalate_seq, handle, "escalate", "pi", pi_mb,
                        pi_since, msg_text, now, wake=1, mark_handed_off=False,
                    )
                    notify_mailboxes.append(pi_canon)
                notify_boards.append(bid)

            updated.append({
                "board_id": bid, "handle": handle,
                "prev_state": prev_state, "state": state, "escalate_seq": escalate_seq,
            })

    for bid in dict.fromkeys(notify_boards):
        _notify_board(bid)
    for mb_name in dict.fromkeys(notify_mailboxes):
        mailbox._notify(mb_name)

    return {"ok": True, "updated": updated}


def board_read(
    board_id: str,
    since_seq: int = 0,
    limit: int = 50,
    seqs: list[int] | None = None,
    me: str | None = None,
) -> dict:
    """Read board messages by cursor (`since_seq`) or explicit `seqs`, optionally advancing `me`'s `last_read_seq`."""
    _valid_board_id(board_id)
    since_seq = max(0, int(since_seq or 0))
    limit = max(1, min(500, int(limit or 50)))
    if me:
        _valid_handle(me, "me")

    clean_seqs: list[int] = []
    if seqs is not None:
        if not isinstance(seqs, list):
            raise ValueError("seqs must be a list of integers")
        for s in seqs[:500]:
            iv = int(s)
            if iv >= 1:
                clean_seqs.append(iv)
        clean_seqs = sorted(set(clean_seqs))

    with mailbox._db() as conn:
        _ensure_schema(conn)
        brow = conn.execute("SELECT * FROM boards WHERE board_id=?", (board_id,)).fetchone()
        if not brow:
            return {
                "ok": True,
                "board_id": board_id,
                "epoch": "",
                "head_seq": 0,
                "title": "",
                "goal": {},
                "members": [],
                "messages": [],
            }

        if clean_seqs:
            placeholders = ",".join("?" * len(clean_seqs))
            mrows = conn.execute(
                f"SELECT * FROM board_messages WHERE board_id=? AND seq IN ({placeholders}) ORDER BY seq ASC",
                [board_id, *clean_seqs],
            ).fetchall()
        else:
            mrows = conn.execute(
                "SELECT * FROM board_messages WHERE board_id=? AND seq>? ORDER BY seq ASC LIMIT ?",
                (board_id, since_seq, limit),
            ).fetchall()

        messages = [_row_to_message(r) for r in mrows]
        max_ret_seq = max((m["seq"] for m in messages), default=0)

        if me and max_ret_seq > 0:
            now = time.time()
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE board_members SET last_read_seq=MAX(last_read_seq, ?), updated_at=? "
                "WHERE board_id=? AND handle=?",
                (max_ret_seq, now, board_id, me),
            )
            # Mark any corresponding doorbell up to max_ret_seq as fetched so stale bells clear cleanly.
            mrow = conn.execute(
                "SELECT mailbox_name FROM board_members WHERE board_id=? AND handle=?",
                (board_id, me),
            ).fetchone()
            mb_target = (mrow["mailbox_name"] if mrow and mrow["mailbox_name"] else me)
            try:
                canonical = mailbox._resolve(conn, mb_target)
                conn.execute(
                    "UPDATE messages SET read=1, fetched_at=COALESCE(fetched_at, ?), "
                    "delivered_at=COALESCE(delivered_at, ?) "
                    "WHERE recipient=? AND topic_id=? AND kind='board_mention' "
                    "AND COALESCE(reply_to, 0)<=? AND fetched_at IS NULL",
                    (now, now, canonical, f"board:{board_id}", max_ret_seq),
                )
            except ValueError:
                pass

        members = _list_members(conn, board_id)

    return {
        "ok": True,
        "board_id": board_id,
        "epoch": brow["epoch"],
        "head_seq": brow["head_seq"],
        "title": brow["title"],
        "goal": _parse_json_obj(brow["goal_json"]),
        "members": members,
        "messages": messages,
    }


def board_post(
    board_id: str,
    sender: str,
    text: str,
    kind: str = "chat",
    mentions: list[str] | None = None,
    reply_to: int | None = None,
    meta: dict | None = None,
    idempotency_key: str | None = None,
) -> dict:
    """Append a message to `board_id`, evaluate deterministic circuit breakers, coalesce doorbells,
    and dispatch 3-state wakes (watch | busy_queued | async cc_send for idle watcherless engines).
    """
    _valid_board_id(board_id)
    _valid_handle(sender, "sender")
    _valid_kind(kind)
    if not isinstance(text, str) or not text.strip():
        raise ValueError("text must be a non-empty string")
    if len(text.encode("utf-8")) > mailbox.MAX_BODY_BYTES:
        raise ValueError("text exceeds 256 KiB")
    if meta is None:
        meta = {}
    elif not isinstance(meta, dict):
        raise ValueError("meta must be a JSON object")
    if idempotency_key is not None:
        if not isinstance(idempotency_key, str) or not (1 <= len(idempotency_key) <= 128):
            raise ValueError("idempotency_key must be 1..128 chars")
    if reply_to is not None:
        reply_to = int(reply_to)
        if reply_to < 1:
            raise ValueError("reply_to must be >= 1")

    raw_mentions = _extract_mentions(sender, text, mentions)
    run_id, iter_num = _extract_run_iter(meta)

    # Phase A (outside write lock): read roster + watcher status and probe live tmux busy/idle
    # for candidate targets that have (node_ip, session_name) and NO active watcher.
    probed_status: dict[str, dict] = {}
    if kind in WAKE_KINDS and raw_mentions:
        probe_candidates: list[tuple[str, str, str]] = []
        with mailbox._db() as rconn:
            _ensure_schema(rconn)
            m_map = {m["handle"]: m for m in _list_members(rconn, board_id)}
            sender_role_pre = (m_map.get(sender, {}).get("role") or "").lower()
            can_all_pre = (sender in ALL_ALLOWED_SENDERS) or (sender_role_pre in ALL_ALLOWED_ROLES)
            cand_handles: list[str] = []
            for h in raw_mentions:
                if h == "all":
                    if can_all_pre:
                        for mh in m_map:
                            if mh != sender and mh not in cand_handles:
                                cand_handles.append(mh)
                elif h != sender and h not in cand_handles:
                    cand_handles.append(h)

            for h in cand_handles:
                m = m_map.get(h)
                if not m:
                    continue
                mb_name = m["mailbox_name"] or h
                if mailbox.has_active_watcher(rconn, mb_name):
                    continue
                if m["node_ip"] and m["session_name"]:
                    probe_candidates.append((h, m["node_ip"], m["session_name"]))

        for h, node_ip, sess in probe_candidates:
            try:
                probed_status[h] = probe_session_fn(node_ip, sess) or {}
            except Exception as exc:
                probed_status[h] = {"ok": False, "error": repr(exc)}

    # Phase B (single atomic BEGIN IMMEDIATE transaction): head_seq++ + board_messages + doorbells + wakes.
    notify_mailboxes: list[str] = []
    cc_send_jobs: list[tuple[str, str, str, str]] = []
    wake_targets: list[str] = []
    wake_modes: dict[str, str] = {}
    breaker_tripped = False
    breaker_reason = ""

    now = time.time()
    with mailbox._db() as conn:
        _ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        b = _ensure_board_row(conn, board_id, now)
        epoch = b["epoch"]

        # Idempotent retry check before incrementing head_seq.
        if idempotency_key is not None:
            dup = conn.execute(
                "SELECT seq FROM board_messages WHERE board_id=? AND sender=? AND idempotency_key=?",
                (board_id, sender, idempotency_key),
            ).fetchone()
            if dup:
                return {
                    "ok": True,
                    "board_id": board_id,
                    "epoch": epoch,
                    "seq": int(dup["seq"]),
                    "deduped": True,
                    "wake_targets": [],
                    "wake_modes": {},
                    "breaker_tripped": False,
                    "breaker_reason": "",
                }

        members_by_handle = {m["handle"]: m for m in _list_members(conn, board_id)}
        sender_member = members_by_handle.get(sender)
        sender_role = (sender_member["role"].lower() if sender_member else (
            "pi" if sender == "pi" else "director" if sender == "director" else "agent"
        ))
        is_human = (sender in HUMAN_SENDERS) or (sender_role in HUMAN_ROLES)
        is_human_or_referee = is_human or (sender == "referee") or (sender_role == "referee")
        can_all_wake = (sender in ALL_ALLOWED_SENDERS) or (sender_role in ALL_ALLOWED_ROLES)

        # Increment head_seq and persist the board message unconditionally.
        seq = int(b["head_seq"]) + 1
        conn.execute(
            "UPDATE boards SET head_seq=?, updated_at=? WHERE board_id=?",
            (seq, now, board_id),
        )
        conn.execute(
            "INSERT INTO board_messages("
            "board_id, seq, sender, kind, text, mentions_json, reply_to, meta_json, idempotency_key, created_at"
            ") VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                board_id,
                seq,
                sender,
                kind,
                text,
                json.dumps(raw_mentions, ensure_ascii=False),
                reply_to,
                json.dumps(meta, ensure_ascii=False),
                idempotency_key,
                now,
            ),
        )
        if sender_member:
            conn.execute(
                "UPDATE board_members SET last_post_seq=?, last_read_seq=MAX(last_read_seq, ?), updated_at=? "
                "WHERE board_id=? AND handle=?",
                (seq, seq, now, board_id, sender),
            )

        # Resolve candidate wake targets according to @all discipline.
        resolved_targets: list[str] = []
        for h in raw_mentions:
            if h == "all":
                if can_all_wake:
                    for mh in members_by_handle:
                        if mh != sender and mh not in resolved_targets:
                            resolved_targets.append(mh)
                else:
                    wake_modes["all"] = "skipped:all_forbidden"
            elif h == sender:
                wake_modes[h] = "skipped:self"
            elif h not in resolved_targets:
                resolved_targets.append(h)

        # Rule (a): only WAKE_KINDS may trigger wakes.
        if kind not in WAKE_KINDS:
            for t in resolved_targets:
                wake_modes[t] = f"skipped:kind_{kind}"
            resolved_targets = []

        # Evaluate global/sender/pair/run-iter circuit breakers for non-human senders.
        if resolved_targets and not is_human:
            # Rule (c): per non-human sender rate limits (6/10m, 30/1h).
            cnt_10m, cnt_1h = _sender_wake_counts(conn, board_id, sender, now)
            if cnt_10m >= SENDER_RATE_10M:
                breaker_tripped = True
                breaker_reason = f"sender_rate_10m>{SENDER_RATE_10M} ({sender}: {cnt_10m} wakes in 10m)"
            elif cnt_1h >= SENDER_RATE_1H:
                breaker_tripped = True
                breaker_reason = f"sender_rate_1h>{SENDER_RATE_1H} ({sender}: {cnt_1h} wakes in 1h)"

            # Rule (e): per (run_id, iter_num) agent wake cap <= 40.
            if not breaker_tripped and run_id and iter_num is not None:
                run_cnt = _run_iter_wake_count(conn, board_id, run_id, iter_num)
                if run_cnt >= RUN_ITER_WAKE_MAX:
                    breaker_tripped = True
                    breaker_reason = f"run_iter_wake_cap>{RUN_ITER_WAKE_MAX} ({run_id}#{iter_num}: {run_cnt})"

            # Rule (b): pair ping-pong depth <= 4 between two non-human/non-referee agents.
            if not breaker_tripped and not is_human_or_referee:
                reset_seq = _last_reset_seq(conn, board_id, members_by_handle)
                for t in resolved_targets:
                    tm = members_by_handle.get(t)
                    t_role = (tm["role"].lower() if tm else "")
                    t_is_priv = (t in ALL_ALLOWED_SENDERS) or (t_role in RESET_ROLES)
                    if t_is_priv:
                        continue
                    hops = _pair_ping_pong_hops(conn, board_id, sender, t, reset_seq)
                    if hops >= PAIR_PING_PONG_MAX:
                        breaker_tripped = True
                        breaker_reason = f"pair_ping_pong_depth>{PAIR_PING_PONG_MAX} ({sender}<->{t}: {hops} hops)"
                        break

        if breaker_tripped:
            for t in resolved_targets:
                wake_modes[t] = "skipped:breaker"
            # Append a `kind="breaker"` system message + @pi alert inside the same transaction.
            breaker_seq = seq + 1
            breaker_text = (
                f"[BREAKER] {breaker_reason}; triggered by {sender} at #{seq}. "
                f"@pi 请介入处理。"
            )
            conn.execute(
                "UPDATE boards SET head_seq=?, updated_at=? WHERE board_id=?",
                (breaker_seq, now, board_id),
            )
            conn.execute(
                "INSERT INTO board_messages("
                "board_id, seq, sender, kind, text, mentions_json, reply_to, meta_json, created_at"
                ") VALUES(?, ?, 'system', 'breaker', ?, ?, ?, ?, ?)",
                (
                    board_id,
                    breaker_seq,
                    breaker_text,
                    json.dumps(["pi"]),
                    seq,
                    json.dumps({"reason": breaker_reason, "trigger_sender": sender, "trigger_seq": seq}, ensure_ascii=False),
                    now,
                ),
            )
            # Alert `pi` mailbox if registered in roster or mailbox.agents.
            pi_member = members_by_handle.get("pi")
            pi_mb = (pi_member["mailbox_name"] if pi_member and pi_member["mailbox_name"] else "pi")
            pi_since = int(pi_member["last_read_seq"]) if pi_member else 0
            pi_agent = conn.execute("SELECT 1 FROM agents WHERE name=?", (pi_mb,)).fetchone()
            if pi_member or pi_agent:
                _, pi_canon, _ = _upsert_doorbell(
                    conn, board_id, breaker_seq, "system", "breaker", "pi", pi_mb,
                    pi_since, breaker_text, now, wake=1, mark_handed_off=False,
                )
                notify_mailboxes.append(pi_canon)
        else:
            # Dispatch each target through rules (f), (d), and the 3-state wake router.
            for t in resolved_targets:
                m = members_by_handle.get(t)
                t_state = (m["state"].lower() if m and m.get("state") else "active")
                t_mailbox = (m["mailbox_name"] if m and m.get("mailbox_name") else t)
                t_since = int(m["last_read_seq"]) if m else 0
                t_last_post = int(m["last_post_seq"]) if m else 0

                # Rule (f): target latched or blocked_on_human -> non-human forced wake=0 enqueue only.
                if not is_human and t_state in BLOCKED_TARGET_STATES:
                    _upsert_doorbell(
                        conn, board_id, seq, sender, kind, t, t_mailbox,
                        t_since, text, now, wake=0, mark_handed_off=False,
                    )
                    wake_modes[t] = f"skipped:state_{t_state}"
                    continue

                # Rule (d): per-target min ring interval >= 30s -> coalesce doorbell, skip re-ring.
                if not is_human_or_referee:
                    last_ring = _last_target_ring(conn, board_id, t)
                    if last_ring and (now - float(last_ring["created_at"])) < MIN_RING_INTERVAL_S:
                        last_ring_seq = int(last_ring["seq"])
                        if t_since < last_ring_seq and t_last_post < last_ring_seq:
                            _upsert_doorbell(
                                conn, board_id, seq, sender, kind, t, t_mailbox,
                                t_since, text, now, wake=1, mark_handed_off=False,
                            )
                            wake_modes[t] = "skipped:min_interval_30s"
                            continue

                # 3-State Dual-Path Wake Routing:
                # State (1): Active watch long-poll / watching lease -> mailbox._notify() zero-tmux injection.
                if mailbox.has_active_watcher(conn, t_mailbox):
                    _, canon, _ = _upsert_doorbell(
                        conn, board_id, seq, sender, kind, t, t_mailbox,
                        t_since, text, now, wake=1, mark_handed_off=False,
                    )
                    wake_modes[t] = "watch"
                    wake_targets.append(t)
                    notify_mailboxes.append(canon)
                    conn.execute(
                        "INSERT INTO board_wakes(board_id, seq, sender, sender_role, target, mode, run_id, iter_num, created_at) "
                        "VALUES(?, ?, ?, ?, ?, 'watch', ?, ?, ?)",
                        (board_id, seq, sender, sender_role, t, run_id, iter_num, now),
                    )
                    continue

                # State (2) & (3): No active watcher -> inspect probed tmux session status.
                st = probed_status.get(t) or {}
                online = bool(st.get("ok") and st.get("tmux") and st.get("claude"))
                if online and bool(st.get("busy")):
                    # State (2): Busy mid-turn (agy or claude) -> keep coalesced doorbell for next Hook boundary.
                    _, canon, _ = _upsert_doorbell(
                        conn, board_id, seq, sender, kind, t, t_mailbox,
                        t_since, text, now, wake=1, mark_handed_off=False,
                    )
                    wake_modes[t] = "busy_queued"
                    wake_targets.append(t)
                    notify_mailboxes.append(canon)
                    conn.execute(
                        "INSERT INTO board_wakes(board_id, seq, sender, sender_role, target, mode, run_id, iter_num, created_at) "
                        "VALUES(?, ?, ?, ?, ?, 'busy_queued', ?, ?, ?)",
                        (board_id, seq, sender, sender_role, t, run_id, iter_num, now),
                    )
                elif online and not bool(st.get("busy")) and m and m["node_ip"] and m["session_name"]:
                    # State (3): Online + Idle + NO watcher (e.g., idle Antigravity / watcherless Claude)
                    # -> coalesce doorbell, mark handed_off (`delivered_at=now`), and async cc_send after COMMIT.
                    _, _, doorbell_body = _upsert_doorbell(
                        conn, board_id, seq, sender, kind, t, t_mailbox,
                        t_since, text, now, wake=1, mark_handed_off=True,
                    )
                    wake_modes[t] = "cc_send"
                    wake_targets.append(t)
                    cc_send_jobs.append((m["node_ip"], m["session_name"], doorbell_body, t))
                    conn.execute(
                        "INSERT INTO board_wakes(board_id, seq, sender, sender_role, target, mode, run_id, iter_num, created_at) "
                        "VALUES(?, ?, ?, ?, ?, 'cc_send', ?, ?, ?)",
                        (board_id, seq, sender, sender_role, t, run_id, iter_num, now),
                    )
                else:
                    # Offline / unregistered tmux target -> queue doorbell with 30m TTL, skip immediate wake.
                    _upsert_doorbell(
                        conn, board_id, seq, sender, kind, t, t_mailbox,
                        t_since, text, now, wake=1, mark_handed_off=False,
                    )
                    wake_modes[t] = "skipped:offline"

    # Phase C (STRICTLY AFTER COMMIT): fire board + mailbox condition notifications & async cc_send threads.
    _notify_board(board_id)
    for mb_name in dict.fromkeys(notify_mailboxes):
        mailbox._notify(mb_name)
    for node_ip, session_name, doorbell_body, target_handle in cc_send_jobs:
        _dispatch_cc_send_async(node_ip, session_name, doorbell_body, target_handle)

    return {
        "ok": True,
        "board_id": board_id,
        "epoch": epoch,
        "seq": seq,
        "deduped": False,
        "wake_targets": wake_targets,
        "wake_modes": wake_modes,
        "breaker_tripped": breaker_tripped,
        "breaker_reason": breaker_reason,
    }
