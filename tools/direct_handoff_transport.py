"""Bounded, authenticated HTTP transport for one enrolled handoff peer."""


from datetime import datetime, timezone
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
import re
import sqlite3
import stat


DEFAULT_BIND = "127.0.0.1"
DEFAULT_PEER = "127.0.0.1"
PORT = 18473
MAX_PAYLOAD = 262144
MAX_BODY = 6 * MAX_PAYLOAD + 4096
HEX_ID = re.compile(r"[0-9a-f]{32}")
HEX_DIGEST = re.compile(r"[0-9a-f]{64}")
TOKEN = re.compile(r"[0-9a-f]{64}")


class HandoffError(ValueError):
    pass


class QueueFull(HandoffError):
    pass


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def emit(role, state, **fields):
    record = {"role": role, "state": state, "at": datetime.now(timezone.utc).isoformat(), **fields}
    print(encode(record).decode("utf-8"), flush=True)


def digest(content):
    return hashlib.sha256(content).hexdigest()


def validate_packet(packet):
    if (not isinstance(packet, dict) or set(packet) != {"id", "payload", "sha256"}
            or not isinstance(packet["id"], str) or not HEX_ID.fullmatch(packet["id"])
            or not isinstance(packet["payload"], str) or not isinstance(packet["sha256"], str)):
        raise HandoffError("invalid handoff packet")
    payload = packet["payload"].encode("utf-8")
    if not 0 < len(payload) <= MAX_PAYLOAD or digest(payload) != packet["sha256"]:
        raise HandoffError("handoff message size or hash mismatch")
    return packet


def read_json(stream, size):
    if not 0 < size <= MAX_BODY:
        raise HandoffError("handoff payload bound exceeded")
    raw = stream.read(size)
    if len(raw) != size:
        raise HandoffError("incomplete handoff request")
    return json.loads(raw)


class DirectHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 16


def open_server(address, port, peer, token, next_packet, save_receipt, *, submit_reply=None, reply_status=None):
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(10)
            super().setup()

        def log_message(self, *_):
            pass

        def respond(self, code, fields):
            body = encode(fields)
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def read_bounded_json(self):
            size = self.headers.get("Content-Length", "")
            if (not size.isascii() or not size.isdecimal() or len(size) > len(str(MAX_BODY))
                    or self.headers.get("Transfer-Encoding")):
                raise HandoffError("invalid request length")
            return read_json(self.rfile, int(size))

        def dispatch(self):
            authorization = self.headers.get("Authorization", "")
            if (self.client_address[0] != peer or not authorization.isascii()
                    or not hmac.compare_digest(authorization, "Bearer " + token)):
                self.respond(403, {"error": "handoff peer not authorized"})
                return
            if self.command == "GET" and self.path == "/claim":
                self.respond(200, next_packet())
                return
            if self.command == "POST" and self.path == "/receipt":
                evidence = self.read_bounded_json()
                self.respond(200, save_receipt(evidence))
                return
            if self.command == "POST" and self.path == "/reply" and submit_reply is not None:
                packet = self.read_bounded_json()
                self.respond(200, submit_reply(packet))
                return
            if self.command == "GET" and self.path.startswith("/reply-status/") and reply_status is not None:
                reply_id = self.path[len("/reply-status/"):]
                if not HEX_ID.fullmatch(reply_id):
                    raise HandoffError("invalid reply ID")
                found = reply_status(reply_id)
                if found is None:
                    self.respond(404, {"error": "reply not found"})
                else:
                    self.respond(200, found)
                return
            self.respond(404, {"error": "handoff operation not found"})

        def do_GET(self):
            try:
                self.dispatch()
            except (QueueFull, sqlite3.Error):
                self.respond(503, {"error": "handoff ledger unavailable or full"})
            except (HandoffError, UnicodeError, json.JSONDecodeError, RecursionError):
                self.respond(400, {"error": "handoff request rejected"})
            except OSError:
                pass

        do_POST = do_GET

    return DirectHTTPServer((address, port), Handler)


def load_token(root):
    token_path = root / "handoff.token"
    try:
        info = token_path.lstat()
    except OSError as exc:
        raise HandoffError("invalid device enrollment") from exc
    if (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1 or info.st_size > 68):
        raise HandoffError("invalid device enrollment")
    if os.name == "posix" and (info.st_mode & 0o077) != 0:
        raise HandoffError("handoff token permissions too broad")
    token = token_path.read_text(encoding="ascii").strip()
    if not TOKEN.fullmatch(token):
        raise HandoffError("invalid device enrollment")
    return token


def network_settings(bind, port, peer, lab_port=None):
    """Validate explicit IPv4 endpoints; the default pair is loopback only."""
    try:
        addresses = [ipaddress.IPv4Address(value) for value in (bind, peer)]
    except ipaddress.AddressValueError as exc:
        raise HandoffError("use numeric IPv4 bind and peer addresses") from exc
    if any(address.is_unspecified or address.is_multicast or address.is_reserved for address in addresses):
        raise HandoffError("use specific unicast bind and peer addresses")
    if lab_port is not None:
        if (bind, peer, port) != (DEFAULT_BIND, DEFAULT_PEER, PORT):
            raise HandoffError("lab mode requires default loopback endpoints")
        port = lab_port
    if type(port) is not int or not 1024 <= port <= 65535:
        raise HandoffError("port must be between 1024 and 65535")
    return bind, port, peer
