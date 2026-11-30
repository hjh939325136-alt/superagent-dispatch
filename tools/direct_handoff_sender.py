"""Pack UTF-8 handoff files up to 256 KiB and durably store claimed replies on Sender."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import time
from uuid import uuid4

from direct_handoff_transport import (
    HEX_DIGEST, HEX_ID, MAX_BODY, MAX_PAYLOAD, HandoffError,
    digest, encode, validate_packet,
)

if os.name == "nt":
    import msvcrt
else:
    import fcntl


def _normalize_lexical(path):
    """Return lexical absolute Path without resolving symlinks; reject traversal."""
    if ".." in path.parts:
        raise HandoffError(f"parent traversal refused: {path}")
    return path if path.is_absolute() else Path(os.path.abspath(os.fspath(path)))


def _assert_ordinary_dir(path):
    """Ensure every directory from path up to its root exists and is not linked."""
    candidate = _normalize_lexical(path)
    for node in [candidate, *candidate.parents]:
        info = node.lstat()
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise HandoffError(f"linked directory refused: {node}")
        if not stat.S_ISDIR(info.st_mode):
            raise HandoffError(f"expected directory: {node}")
        if node.parent == node:
            break
    return candidate


def _assert_ordinary_target(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if (stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400
            or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
        raise HandoffError(f"linked or shared target file refused: {path}")
    return info


@contextmanager
def _inbox_lock(inbox_dir):
    lock_path = inbox_dir / ".inbox.lock"
    _assert_ordinary_target(lock_path)
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(lock_path, flags, 0o600)
    try:
        _assert_ordinary_target(lock_path)
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            while True:
                try:
                    msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
                    break
                except OSError:
                    time.sleep(0.01)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            if os.name == "nt":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def pack_file(file_path, *, message_id=None, in_reply_to=None):
    """Read an ordinary unlinked UTF-8 file up to MAX_PAYLOAD bytes into a packet."""
    candidate = _normalize_lexical(file_path)
    _assert_ordinary_dir(candidate.parent)
    info = _assert_ordinary_target(candidate)
    if info is None:
        raise HandoffError(f"source file not found: {file_path}")
    if info.st_size == 0 or info.st_size > MAX_PAYLOAD:
        raise HandoffError("source file must be between 1 and 262144 bytes")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(candidate, flags)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
            raise HandoffError(f"source file changed during open: {file_path}")
        raw = os.read(fd, MAX_PAYLOAD + 1)
    finally:
        os.close(fd)
    if len(raw) == 0 or len(raw) > MAX_PAYLOAD:
        raise HandoffError("source file must be between 1 and 262144 bytes")
    payload = raw.decode("utf-8")
    packet_id = message_id or uuid4().hex
    if not HEX_ID.fullmatch(packet_id):
        raise HandoffError("invalid message ID")
    packet = {"id": packet_id, "payload": payload, "sha256": digest(raw)}
    validate_packet(packet)
    if in_reply_to is not None:
        if not HEX_ID.fullmatch(in_reply_to):
            raise HandoffError("invalid in_reply_to ID")
        packet["in_reply_to"] = in_reply_to
    return packet


def store_reply(inbox_dir, claimed):
    """Durably persist a claimed Queue reply JSON file on Sender without overwriting."""
    started_ns = time.monotonic_ns()
    if not inbox_dir.is_absolute():
        raise HandoffError("use an absolute, unlinked directory")
    verified_dir = _assert_ordinary_dir(inbox_dir)
    packet = claimed.get("packet") if isinstance(claimed, dict) and "packet" in claimed else claimed
    if not isinstance(packet, dict) or not set(packet).issubset({"id", "in_reply_to", "payload", "sha256"}):
        raise HandoffError("invalid claimed reply packet")
    in_reply_to = packet.get("in_reply_to")
    if in_reply_to is not None and (not isinstance(in_reply_to, str) or not HEX_ID.fullmatch(in_reply_to)):
        raise HandoffError("invalid reply reference")
    core = {key: packet[key] for key in ("id", "payload", "sha256") if key in packet}
    validate_packet(core)
    serialized = encode({**core, **({"in_reply_to": in_reply_to} if in_reply_to is not None else {})})
    target = verified_dir / f"{packet['id']}.json"

    with _inbox_lock(verified_dir):
        existing = _assert_ordinary_target(target)
        if existing is not None:
            if target.read_bytes() != serialized:
                raise HandoffError("existing inbox reply differs from claimed content")
        else:
            fd, tmp_name = tempfile.mkstemp(prefix=f".{packet['id']}.", suffix=".receiving", dir=verified_dir)
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(serialized)
                    handle.flush()
                    os.fsync(handle.fileno())
                if os.name == "nt":
                    os.rename(tmp_path, target)
                else:
                    os.link(tmp_path, target)
            except FileExistsError as exc:
                existing = _assert_ordinary_target(target)
                if existing is None or target.read_bytes() != serialized:
                    raise HandoffError("existing inbox reply differs from claimed content") from exc
            finally:
                tmp_path.unlink(missing_ok=True)
        _assert_ordinary_target(target)
        landed = target.read_bytes()
        if landed != serialized or digest(landed) != digest(serialized):
            raise HandoffError("persisted reply readback mismatch")
    durable_ms = min(30_000, max(0, (time.monotonic_ns() - started_ns) // 1_000_000))
    return {"id": packet["id"], "sha256": packet["sha256"], "durable_ms": durable_ms}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    pack = commands.add_parser("pack-file")
    pack.add_argument("--file", type=Path, required=True)
    pack.add_argument("--id")
    pack.add_argument("--in-reply-to")
    store = commands.add_parser("store-reply")
    store.add_argument("--inbox", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "pack-file":
            packet = pack_file(args.file, message_id=args.id, in_reply_to=args.in_reply_to)
            print(encode(packet).decode("utf-8"), flush=True)
        else:
            raw = sys.stdin.buffer.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                raise HandoffError("oversize reply payload")
            receipt = store_reply(args.inbox, json.loads(raw))
            print(encode(receipt).decode("utf-8"), flush=True)
    except (HandoffError, OSError, UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
