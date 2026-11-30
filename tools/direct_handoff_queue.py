"""Persist inert handoff messages for a single enrolled receiver."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import functools
import json
from pathlib import Path
import sqlite3
import sys

from direct_handoff_transport import (
    HEX_DIGEST, HEX_ID, MAX_BODY, DEFAULT_BIND, DEFAULT_PEER, PORT, HandoffError, QueueFull,
    emit, encode, load_token, network_settings, open_server, validate_packet,
)

MAX_PENDING = 256


def now():
    return datetime.now(timezone.utc).isoformat()


def connect(root, mode="rw"):
    db = sqlite3.connect((root / "handoff.sqlite3").as_uri() + "?mode=" + mode, uri=True, timeout=5.0)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=5000")
    if mode != "ro":
        db.execute("PRAGMA synchronous=FULL")
    return db


def _ensure_column(db, table, column, column_def):
    cols = {row["name"] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in cols:
        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_def}")


def initialize(root):
    with closing(connect(root, "rwc")) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("""CREATE TABLE IF NOT EXISTS messages (
            sequence INTEGER PRIMARY KEY,
            id TEXT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            submitted_at TEXT NOT NULL,
            first_claimed_at TEXT,
            delivered_at TEXT,
            receipt_json TEXT
        )""")
        _ensure_column(db, "messages", "delivered_at", "TEXT")
        db.execute("CREATE INDEX IF NOT EXISTS pending_messages ON messages(sequence) WHERE receipt_json IS NULL")
        db.execute("""CREATE TABLE IF NOT EXISTS replies (
            sequence INTEGER PRIMARY KEY,
            id TEXT NOT NULL UNIQUE,
            in_reply_to TEXT,
            payload TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            submitted_at TEXT NOT NULL,
            first_claimed_at TEXT,
            delivered_at TEXT,
            receipt_json TEXT
        )""")
        _ensure_column(db, "replies", "delivered_at", "TEXT")
        db.execute("CREATE INDEX IF NOT EXISTS pending_replies ON replies(sequence) WHERE receipt_json IS NULL")
        db.execute("""CREATE TABLE IF NOT EXISTS pruned_ids (
            kind TEXT NOT NULL,
            id TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            delivered_at TEXT NOT NULL,
            pruned_at TEXT NOT NULL,
            PRIMARY KEY(kind, id)
        )""")


def _archived_row(row):
    if row is None:
        return None
    return {"id": row["id"], "sha256": row["sha256"], "delivered_at": row["delivered_at"],
            "pruned_at": row["pruned_at"], "state": "archived"}


def status_row(row):
    if row is None:
        return None
    saved = json.loads(row["receipt_json"]) if row["receipt_json"] else None
    return {"id": row["id"], "sha256": row["sha256"], "submitted_at": row["submitted_at"],
            "first_claimed_at": row["first_claimed_at"], "delivered_at": row["delivered_at"],
            "receipt": saved, "state": "delivered_to_inbox" if saved else "pending"}


def submit(root, packet):
    packet = validate_packet(packet)
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM messages WHERE id=?", (packet["id"],)).fetchone()
        if row is not None:
            if (row["payload"], row["sha256"]) != (packet["payload"], packet["sha256"]):
                raise HandoffError("message ID already has different content")
            return status_row(row)
        archived = db.execute("SELECT * FROM pruned_ids WHERE kind='message' AND id=?", (packet["id"],)).fetchone()
        if archived is not None:
            raise HandoffError("message ID was already delivered and archived")
        if db.execute("SELECT COUNT(*) FROM messages WHERE receipt_json IS NULL").fetchone()[0] >= MAX_PENDING:
            raise HandoffError("pending queue is full")
        db.execute("INSERT INTO messages(id,payload,sha256,submitted_at) VALUES(?,?,?,?)",
                   (packet["id"], packet["payload"], packet["sha256"], now()))
        return status_row(db.execute("SELECT * FROM messages WHERE id=?", (packet["id"],)).fetchone())


def status(root, message_id):
    with closing(connect(root, "ro")) as db:
        row = db.execute("SELECT * FROM messages WHERE id=?", (message_id,)).fetchone()
        if row is not None:
            return status_row(row)
        archived = db.execute("SELECT * FROM pruned_ids WHERE kind='message' AND id=?", (message_id,)).fetchone()
        return _archived_row(archived)


def next_packet(root):
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT id,payload,sha256,first_claimed_at FROM messages
            WHERE receipt_json IS NULL ORDER BY sequence LIMIT 1""").fetchone()
        if row is None:
            return {"packet": None}
        if row["first_claimed_at"] is None:
            db.execute("UPDATE messages SET first_claimed_at=? WHERE id=?", (now(), row["id"]))
        return {"packet": {key: row[key] for key in ("id", "payload", "sha256")}}


def save_receipt(root, evidence):
    if (not isinstance(evidence, dict) or set(evidence) != {"id", "sha256", "durable_ms"}
            or not isinstance(evidence["id"], str) or not HEX_ID.fullmatch(evidence["id"])
            or not isinstance(evidence["sha256"], str) or not HEX_DIGEST.fullmatch(evidence["sha256"])
            or type(evidence["durable_ms"]) is not int or not 0 <= evidence["durable_ms"] <= 30_000):
        raise HandoffError("invalid receive evidence")
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM messages WHERE id=?", (evidence["id"],)).fetchone()
        if row is None or row["first_claimed_at"] is None or row["sha256"] != evidence["sha256"]:
            raise HandoffError("no matching claimed message")
        if row["receipt_json"]:
            return json.loads(row["receipt_json"])
        saved = {**evidence, "receiver": "Receiver", "state": "delivered_to_inbox", "server_at": now()}
        db.execute("UPDATE messages SET delivered_at=?, receipt_json=? WHERE id=?",
                   (saved["server_at"], encode(saved).decode(), evidence["id"]))
        return saved


def validate_reply_packet(packet):
    """Validate an incoming Receiver->Sender reply packet with optional in_reply_to."""
    if not isinstance(packet, dict) or not set(packet).issubset({"id", "payload", "sha256", "in_reply_to"}):
        raise HandoffError("invalid reply packet")
    in_reply_to = packet.get("in_reply_to")
    if in_reply_to is not None and (not isinstance(in_reply_to, str) or not HEX_ID.fullmatch(in_reply_to)):
        raise HandoffError("invalid reply reference")
    core = {key: packet[key] for key in ("id", "payload", "sha256") if key in packet}
    validate_packet(core)
    return {**core, "in_reply_to": in_reply_to}


def reply_row(row):
    if row is None:
        return None
    saved = json.loads(row["receipt_json"]) if row["receipt_json"] else None
    return {"id": row["id"], "in_reply_to": row["in_reply_to"], "sha256": row["sha256"],
            "submitted_at": row["submitted_at"], "first_claimed_at": row["first_claimed_at"],
            "delivered_at": row["delivered_at"], "receipt": saved,
            "state": "delivered_to_inbox" if saved else "pending"}


def submit_reply(root, packet):
    """Persist one Receiver->Sender reply idempotently in the Queue ledger."""
    packet = validate_reply_packet(packet)
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM replies WHERE id=?", (packet["id"],)).fetchone()
        if row is not None:
            if (row["payload"], row["sha256"], row["in_reply_to"]) != (
                    packet["payload"], packet["sha256"], packet["in_reply_to"]):
                raise HandoffError("reply ID already has different content")
            return reply_row(row)
        archived = db.execute("SELECT * FROM pruned_ids WHERE kind='reply' AND id=?", (packet["id"],)).fetchone()
        if archived is not None:
            raise HandoffError("reply ID was already delivered and archived")
        if db.execute("SELECT COUNT(*) FROM replies WHERE receipt_json IS NULL").fetchone()[0] >= MAX_PENDING:
            raise QueueFull("pending reply queue is full")
        db.execute("INSERT INTO replies(id,in_reply_to,payload,sha256,submitted_at) VALUES(?,?,?,?,?)",
                   (packet["id"], packet["in_reply_to"], packet["payload"], packet["sha256"], now()))
        return reply_row(db.execute("SELECT * FROM replies WHERE id=?", (packet["id"],)).fetchone())


def reply_status(root, reply_id):
    with closing(connect(root, "ro")) as db:
        row = db.execute("SELECT * FROM replies WHERE id=?", (reply_id,)).fetchone()
        if row is not None:
            return reply_row(row)
        archived = db.execute("SELECT * FROM pruned_ids WHERE kind='reply' AND id=?", (reply_id,)).fetchone()
        return _archived_row(archived)


def next_reply(root):
    """Claim the oldest undelivered Receiver->Sender reply."""
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT id,in_reply_to,payload,sha256,first_claimed_at FROM replies
            WHERE receipt_json IS NULL ORDER BY sequence LIMIT 1""").fetchone()
        if row is None:
            return {"packet": None}
        if row["first_claimed_at"] is None:
            db.execute("UPDATE replies SET first_claimed_at=? WHERE id=?", (now(), row["id"]))
        return {"packet": {key: row[key] for key in ("id", "in_reply_to", "payload", "sha256")}}


def save_reply_receipt(root, evidence):
    """Record Sender durable inbox confirmation for a claimed Receiver->Sender reply."""
    if (not isinstance(evidence, dict) or set(evidence) != {"id", "sha256", "durable_ms"}
            or not isinstance(evidence["id"], str) or not HEX_ID.fullmatch(evidence["id"])
            or not isinstance(evidence["sha256"], str) or not HEX_DIGEST.fullmatch(evidence["sha256"])
            or type(evidence["durable_ms"]) is not int or not 0 <= evidence["durable_ms"] <= 30_000):
        raise HandoffError("invalid receive evidence")
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM replies WHERE id=?", (evidence["id"],)).fetchone()
        if row is None or row["first_claimed_at"] is None or row["sha256"] != evidence["sha256"]:
            raise HandoffError("no matching claimed reply")
        if row["receipt_json"]:
            return json.loads(row["receipt_json"])
        saved = {**evidence, "receiver": "Sender", "state": "delivered_to_inbox", "server_at": now()}
        db.execute("UPDATE replies SET delivered_at=?, receipt_json=? WHERE id=?",
                   (saved["server_at"], encode(saved).decode(), evidence["id"]))
        return saved


def _prune_table(db, table, kind, cutoff_dt, pruned_at):
    rows = db.execute(f"SELECT id, sha256, delivered_at, receipt_json FROM {table} WHERE receipt_json IS NOT NULL").fetchall()
    pruned = 0
    for row in rows:
        delivered_raw = row["delivered_at"] or json.loads(row["receipt_json"]).get("server_at")
        if not delivered_raw:
            continue
        delivered_dt = datetime.fromisoformat(delivered_raw.replace("Z", "+00:00"))
        if delivered_dt < cutoff_dt:
            db.execute(
                "INSERT OR IGNORE INTO pruned_ids(kind, id, sha256, delivered_at, pruned_at) VALUES(?,?,?,?,?)",
                (kind, row["id"], row["sha256"], delivered_raw, pruned_at),
            )
            db.execute(f"DELETE FROM {table} WHERE id=?", (row["id"],))
            pruned += 1
    return pruned


def prune_delivered(root, older_than_days):
    """Delete only rows delivered before older_than_days; retain archived IDs to block replay."""
    if type(older_than_days) is not int or older_than_days < 1:
        raise HandoffError("older-than-days must be a positive integer")
    pruned_at_dt = datetime.now(timezone.utc)
    cutoff_dt = pruned_at_dt - timedelta(days=older_than_days)
    pruned_at = pruned_at_dt.isoformat()
    with closing(connect(root)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        messages_pruned = _prune_table(db, "messages", "message", cutoff_dt, pruned_at)
        replies_pruned = _prune_table(db, "replies", "reply", cutoff_dt, pruned_at)
        return {"messages_pruned": messages_pruned, "replies_pruned": replies_pruned, "cutoff": cutoff_dt.isoformat()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--lab-port", type=int)
    serve.add_argument("--bind", default=DEFAULT_BIND)
    serve.add_argument("--peer", default=DEFAULT_PEER)
    serve.add_argument("--port", type=int, default=PORT)
    commands.add_parser("submit")
    commands.add_parser("status").add_argument("id")
    commands.add_parser("claim-reply")
    commands.add_parser("ack-reply")
    commands.add_parser("reply-status").add_argument("id")
    prune = commands.add_parser("prune-delivered")
    prune.add_argument("--older-than-days", type=int, default=30)
    args = parser.parse_args()
    try:
        if not args.root.is_absolute() or args.root.resolve() != args.root or not args.root.is_dir():
            raise HandoffError("use an existing, absolute, unlinked state directory")
        ledger = args.root / "handoff.sqlite3"
        if ledger.is_symlink():
            raise HandoffError("linked ledger refused")
        if args.command == "serve":
            lab = args.lab_port is not None
            address, port, peer = network_settings(args.bind, args.port, args.peer, args.lab_port)
            token = load_token(args.root)
            initialize(args.root)
            with open_server(
                address, port, peer, token,
                functools.partial(next_packet, args.root),
                functools.partial(save_receipt, args.root),
                submit_reply=functools.partial(submit_reply, args.root),
                reply_status=functools.partial(reply_status, args.root),
            ) as server:
                emit("Queue", "listening", address=address, port=port, lab=lab)
                server.serve_forever()
        elif args.command == "submit":
            raw = sys.stdin.buffer.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                raise HandoffError("oversize handoff message")
            emit("Queue", "submitted", message=submit(args.root, json.loads(raw)))
        elif args.command == "status":
            if not HEX_ID.fullmatch(args.id):
                raise HandoffError("invalid message ID")
            found = status(args.root, args.id)
            if found is None:
                raise HandoffError("message not found")
            emit("Queue", "status", message=found)
        elif args.command == "claim-reply":
            emit("Queue", "claimed_reply", **next_reply(args.root))
        elif args.command == "ack-reply":
            raw = sys.stdin.buffer.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                raise HandoffError("oversize reply receipt")
            emit("Queue", "reply_receipt", receipt=save_reply_receipt(args.root, json.loads(raw)))
        elif args.command == "reply-status":
            if not HEX_ID.fullmatch(args.id):
                raise HandoffError("invalid reply ID")
            found = reply_status(args.root, args.id)
            if found is None:
                raise HandoffError("reply not found")
            emit("Queue", "reply_status", reply=found)
        else:
            emit("Queue", "pruned", **prune_delivered(args.root, args.older_than_days))
    except (HandoffError, OSError, sqlite3.Error, UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
