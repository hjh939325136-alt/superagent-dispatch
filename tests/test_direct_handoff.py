"""Verification suite for direct cross-node handoff closure."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from uuid import uuid4


REPO_ROOT = Path(__file__).resolve().parents[1]
TOOLS_DIR = REPO_ROOT / "tools"
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import direct_handoff_transport as pilot  # noqa: E402
import direct_handoff_queue as queue  # noqa: E402
import direct_handoff_sender as sender  # noqa: E402


def make_packet(payload, *, msg_id=None, in_reply_to=None):
    raw = payload.encode("utf-8")
    packet = {"id": msg_id or uuid4().hex, "payload": payload, "sha256": pilot.digest(raw)}
    if in_reply_to is not None:
        packet["in_reply_to"] = in_reply_to
    return packet


def http_json(port, method, path, *, token, body=None, extra_headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"Authorization": f"Bearer {token}"}
        if extra_headers:
            headers.update(extra_headers)
        raw = None
        if body is not None:
            raw = body if isinstance(body, (bytes, bytearray)) else pilot.encode(body)
            headers.setdefault("Content-Type", "application/json")
        conn.request(method, path, body=raw, headers=headers)
        resp = conn.getresponse()
        data = json.loads(resp.read().decode("utf-8"))
        return resp.status, data
    finally:
        conn.close()


class DirectHandoffClosureTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp(prefix="SuperAgentDirectTest-")).resolve()
        self.root = self.temp_dir / "state"
        self.root.mkdir()
        self.token = "a" * 64
        (self.root / "handoff.token").write_text(self.token, encoding="ascii")
        if os.name == "posix":
            (self.root / "handoff.token").chmod(0o600)
        queue.initialize(self.root)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _start_server(self):
        token = pilot.load_token(self.root)
        server = pilot.open_server(
            "127.0.0.1", 0, "127.0.0.1", token,
            lambda: queue.next_packet(self.root),
            lambda ev: queue.save_receipt(self.root, ev),
            submit_reply=lambda pkt: queue.submit_reply(self.root, pkt),
            reply_status=lambda rid: queue.reply_status(self.root, rid),
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, thread

    def test_payload_bounds_1071_20k_256k_and_oversize_rejected(self):
        for size in (1071, 20 * 1024, pilot.MAX_PAYLOAD):
            pkt = make_packet("x" * size)
            row = queue.submit(self.root, pkt)
            self.assertEqual(row["state"], "pending")
            self.assertEqual(row["sha256"], pkt["sha256"])

        oversize = make_packet("x" * (pilot.MAX_PAYLOAD + 1))
        with self.assertRaises(pilot.HandoffError):
            queue.submit(self.root, oversize)
        with self.assertRaises(pilot.HandoffError):
            queue.submit_reply(self.root, oversize)

    def test_bidirectional_flow_idempotency_conflict_and_prune(self):
        # Forward message
        fwd = make_packet("# 跨节点交接\n正文测试" * 20)
        submitted = queue.submit(self.root, fwd)
        self.assertEqual(submitted["state"], "pending")
        self.assertEqual(queue.submit(self.root, fwd), submitted)
        with self.assertRaises(pilot.HandoffError):
            queue.submit(self.root, make_packet("tampered", msg_id=fwd["id"]))

        claimed = queue.next_packet(self.root)
        self.assertEqual(claimed["packet"]["id"], fwd["id"])
        fwd_receipt = queue.save_receipt(self.root, {"id": fwd["id"], "sha256": fwd["sha256"], "durable_ms": 12})
        self.assertEqual(fwd_receipt["receiver"], "Receiver")
        self.assertEqual(fwd_receipt["state"], "delivered_to_inbox")

        # Reverse reply over HTTP
        server, thread = self._start_server()
        try:
            port = server.server_address[1]
            rev = make_packet("# synthetic 合成回执\n同意方案\n" * 50, in_reply_to=fwd["id"])
            code, res = http_json(port, "POST", "/reply", token=self.token, body=rev)
            self.assertEqual(code, 200)
            self.assertEqual(res["state"], "pending")
            self.assertEqual(res["in_reply_to"], fwd["id"])

            # Idempotent resubmit succeeds, conflicting resubmit fails with 400
            code, res2 = http_json(port, "POST", "/reply", token=self.token, body=rev)
            self.assertEqual((code, res2["id"]), (200, rev["id"]))
            bad_rev = make_packet("different reply", msg_id=rev["id"], in_reply_to=fwd["id"])
            code, _ = http_json(port, "POST", "/reply", token=self.token, body=bad_rev)
            self.assertEqual(code, 400)

            # Claim, durable store on Sender, ack, and verify HTTP reply-status
            claimed_rev = queue.next_reply(self.root)
            self.assertEqual(claimed_rev["packet"]["id"], rev["id"])
            sender_inbox = self.temp_dir / "sender-inbox"
            sender_inbox.mkdir()
            ev = sender.store_reply(sender_inbox, claimed_rev)
            saved_ack = queue.save_reply_receipt(self.root, ev)
            self.assertEqual(saved_ack["receiver"], "Sender")
            self.assertEqual(saved_ack["state"], "delivered_to_inbox")

            code, st = http_json(port, "GET", f"/reply-status/{rev['id']}", token=self.token)
            self.assertEqual(code, 200)
            self.assertEqual(st["state"], "delivered_to_inbox")
            self.assertEqual(st["receipt"]["receiver"], "Sender")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        # Verify prune_delivered uses delivered_at, preserves pending/recent, and leaves archived tombstones
        old_ts = (datetime.now(timezone.utc) - timedelta(days=45)).isoformat()
        pending_msg = make_packet("old pending msg")
        pending_rep = make_packet("old pending reply", in_reply_to=pending_msg["id"])
        queue.submit(self.root, pending_msg)
        queue.submit_reply(self.root, pending_rep)
        with closing(queue.connect(self.root)) as db, db:
            db.execute("UPDATE messages SET submitted_at=?, delivered_at=? WHERE id=?", (old_ts, old_ts, fwd["id"]))
            db.execute("UPDATE messages SET submitted_at=? WHERE id=?", (old_ts, pending_msg["id"]))
            db.execute("UPDATE replies SET submitted_at=?, delivered_at=? WHERE id=?", (old_ts, old_ts, rev["id"]))
            db.execute("UPDATE replies SET submitted_at=? WHERE id=?", (old_ts, pending_rep["id"]))
        recent = make_packet("recent delivered")
        queue.submit(self.root, recent)
        recent_ts = datetime.now(timezone.utc).isoformat()
        with closing(queue.connect(self.root)) as db, db:
            db.execute("UPDATE messages SET first_claimed_at=?, delivered_at=?, receipt_json=? WHERE id=?",
                       (recent_ts, recent_ts,
                        pilot.encode({"id": recent["id"], "sha256": recent["sha256"], "durable_ms": 1,
                                      "receiver": "Receiver", "state": "delivered_to_inbox",
                                      "server_at": recent_ts}).decode(),
                        recent["id"]))
            db.execute("UPDATE messages SET first_claimed_at=NULL WHERE id=?", (pending_msg["id"],))

        pruned = queue.prune_delivered(self.root, 30)
        self.assertEqual(pruned["messages_pruned"], 1)
        self.assertEqual(pruned["replies_pruned"], 1)
        self.assertEqual(queue.status(self.root, fwd["id"])["state"], "archived")
        self.assertEqual(queue.reply_status(self.root, rev["id"])["state"], "archived")
        self.assertEqual(queue.status(self.root, pending_msg["id"])["state"], "pending")
        self.assertEqual(queue.reply_status(self.root, pending_rep["id"])["state"], "pending")
        self.assertEqual(queue.status(self.root, recent["id"])["state"], "delivered_to_inbox")
        with self.assertRaisesRegex(pilot.HandoffError, "already delivered and archived"):
            queue.submit(self.root, fwd)
        with self.assertRaisesRegex(pilot.HandoffError, "already delivered and archived"):
            queue.submit_reply(self.root, rev)

    def test_security_boundaries_and_token_permissions(self):
        server, thread = self._start_server()
        try:
            port = server.server_address[1]
            # Wrong token -> 403
            code, _ = http_json(port, "GET", "/claim", token="b" * 64)
            self.assertEqual(code, 403)
            # Wrong path -> 404
            code, _ = http_json(port, "GET", "/unknown", token=self.token)
            self.assertEqual(code, 404)
            # Unknown reply-status -> 404; invalid id -> 400
            code, _ = http_json(port, "GET", f"/reply-status/{'0' * 32}", token=self.token)
            self.assertEqual(code, 404)
            code, _ = http_json(port, "GET", "/reply-status/not-hex", token=self.token)
            self.assertEqual(code, 400)
            # Chunked Transfer-Encoding -> 400
            code, _ = http_json(port, "POST", "/reply", token=self.token,
                                body=b"{}", extra_headers={"Transfer-Encoding": "chunked"})
            self.assertEqual(code, 400)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        # POSIX 0644 token permission rejection (verified even when test runs on Windows)
        token_path = self.root / "handoff.token"
        fake_stat = os.stat_result((stat.S_IFREG | 0o644, 1, 1, 1, 1000, 1000, 64, 0, 0, 0))
        with mock.patch.object(pilot.os, "name", "posix"), mock.patch.object(Path, "lstat", return_value=fake_stat):
            with self.assertRaisesRegex(pilot.HandoffError, "permissions too broad"):
                pilot.load_token(self.root)
        # Symlink token rejection
        symlink_stat = os.stat_result((stat.S_IFLNK | 0o600, 1, 1, 1, 1000, 1000, 64, 0, 0, 0))
        with mock.patch.object(Path, "lstat", return_value=symlink_stat):
            with self.assertRaisesRegex(pilot.HandoffError, "invalid device enrollment"):
                pilot.load_token(self.root)
        # Normal 0600 token succeeds
        strict_stat = os.stat_result((stat.S_IFREG | 0o600, 1, 1, 1, 1000, 1000, 64, 0, 0, 0))
        with mock.patch.object(pilot.os, "name", "posix"), mock.patch.object(Path, "lstat", return_value=strict_stat):
            self.assertEqual(pilot.load_token(self.root), self.token)
        # Restore real token read check
        self.assertEqual(pilot.load_token(self.root), self.token)

    def test_wal_concurrency_and_readonly_status_after_close(self):
        with closing(queue.connect(self.root, "ro")) as db:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(mode.lower(), "wal")

        server, thread = self._start_server()
        try:
            port = server.server_address[1]
            packets = [make_packet(f"concurrent-{i}-" + ("z" * 1024)) for i in range(8)]
            replies = [make_packet(f"reply-{i}-" + ("y" * 1024), in_reply_to=packets[i]["id"]) for i in range(8)]

            def submit_and_poll(i):
                s1 = queue.submit(self.root, packets[i])
                code, r1 = http_json(port, "POST", "/reply", token=self.token, body=replies[i])
                st = queue.status(self.root, packets[i]["id"])
                code2, rst = http_json(port, "GET", f"/reply-status/{replies[i]['id']}", token=self.token)
                return s1["state"], code, r1["state"], st["id"], code2, rst["id"]

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(submit_and_poll, range(8)))
            for idx, item in enumerate(results):
                self.assertEqual(item, ("pending", 200, "pending", packets[idx]["id"], 200, replies[idx]["id"]))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.assertEqual(queue.status(self.root, packets[0]["id"])["state"], "pending")
        self.assertEqual(queue.reply_status(self.root, replies[0]["id"])["state"], "pending")

    def test_sender_pack_file_and_store_reply_cli(self):
        doc = self.temp_dir / "sample-19k.md"
        text = "# 测试提案\r\n跨节点直连正文内容。\r\n" * 600 + "\x1a后续内容"
        self.assertGreater(len(text.encode("utf-8")), 18_450)
        doc.write_bytes(text.encode("utf-8"))

        packed_out = subprocess.run(
            [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_sender.py"),
             "pack-file", "--file", str(doc)],
            capture_output=True, text=True, encoding="utf-8", check=True, timeout=15,
        )
        packet = json.loads(packed_out.stdout)
        self.assertEqual(packet["sha256"], pilot.digest(text.encode("utf-8")))

        sender_inbox = self.temp_dir / "sender-inbox"
        sender_inbox.mkdir()
        stored_out = subprocess.run(
            [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_sender.py"),
             "store-reply", "--inbox", str(sender_inbox)],
            input=json.dumps({"packet": packet}), capture_output=True, text=True, encoding="utf-8", check=True, timeout=15,
        )
        evidence = json.loads(stored_out.stdout)
        self.assertEqual(evidence["id"], packet["id"])
        self.assertEqual(evidence["sha256"], packet["sha256"])
        landed = json.loads((sender_inbox / f"{packet['id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(landed, packet)

    def test_full_reply_queue_asks_worker_to_retry_without_quarantine(self):
        server, thread = self._start_server()
        try:
            port = server.server_port
            with mock.patch.object(queue, "MAX_PENDING", 1):
                first = make_packet("first pending reply")
                second = make_packet("retry when capacity becomes available")
                self.assertEqual(http_json(port, "POST", "/reply", token=self.token, body=first)[0], 200)
                self.assertEqual(http_json(port, "POST", "/reply", token=self.token, body=second)[0], 503)
                self.assertIsNone(queue.reply_status(self.root, second["id"]))
                queue.next_reply(self.root)
                queue.save_reply_receipt(self.root, {"id": first["id"], "sha256": first["sha256"], "durable_ms": 1})
                self.assertEqual(http_json(port, "POST", "/reply", token=self.token, body=second)[0], 200)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_windows_receiver_starts_with_readonly_root(self):
        if sys.platform != "win32":
            self.skipTest("Windows root ACL integration test")
        import base64

        root = Path(tempfile.gettempdir()) / f"SuperAgentDirectLab-{uuid4().hex}"
        root.mkdir()
        (root / "inbox").mkdir()
        (root / "handoff.token").write_text(self.token, encoding="ascii")
        server, thread = self._start_server()
        env = dict(os.environ, SA_DIRECT_TEST_ROOT=str(root))
        acl_setup = r"""
        $ErrorActionPreference='Stop'
        $p=$env:SA_DIRECT_TEST_ROOT
        $acl=[IO.Directory]::GetAccessControl($p)
        $sid=[Security.Principal.WindowsIdentity]::GetCurrent().User
        $deny=[Security.AccessControl.FileSystemAccessRule]::new($sid,'WriteData','Deny')
        $acl.AddAccessRule($deny)
        [IO.Directory]::SetAccessControl($p,$acl)
        try {
            [IO.File]::WriteAllText((Join-Path $p 'root-probe.tmp'),'denied')
            throw 'Test ACL did not deny file creation'
        } catch {
            if ($_.Exception.InnerException -isnot [UnauthorizedAccessException]) { throw }
        }
        Write-Output 'root creation denied'
        """
        acl_restore = r"""
        $ErrorActionPreference='Stop'
        $p=$env:SA_DIRECT_TEST_ROOT
        $acl=[IO.Directory]::GetAccessControl($p)
        $sid=[Security.Principal.WindowsIdentity]::GetCurrent().User
        $deny=[Security.AccessControl.FileSystemAccessRule]::new($sid,'WriteData','Deny')
        $acl.RemoveAccessRuleSpecific($deny)
        [IO.Directory]::SetAccessControl($p,$acl)
        Write-Output 'root ACL restored'
        """

        def run_acl(script):
            encoded = base64.b64encode(script.encode("utf-16le")).decode("ascii")
            return subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                                  env=env, capture_output=True, timeout=10)

        try:
            acl = run_acl(acl_setup)
            self.assertEqual(acl.returncode, 0, acl.stdout + acl.stderr)
            self.assertIn(b"root creation denied", acl.stdout)
            worker = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-File", str(TOOLS_DIR / "direct_handoff_receiver.ps1"), "-Root", str(root), "-Continuous",
                 "-Seconds", "2", "-LabPort", str(server.server_port)],
                capture_output=True, timeout=12)
            self.assertEqual(worker.returncode, 0, worker.stderr)
            self.assertIn(b'"state":"ready"', worker.stdout)
            self.assertTrue((root / "inbox/receiver.lock").is_file())
            self.assertFalse((root / "receiver.lock").exists())
        finally:
            restored = run_acl(acl_restore)
            if restored.returncode == 0:
                shutil.rmtree(root)
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
            self.assertEqual(restored.returncode, 0, restored.stderr)

    def test_windows_powershell_20k_bidirectional_roundtrip_live_cli(self):
        if sys.platform != "win32":
            self.skipTest("Windows PowerShell integration test")
        import socket

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

        ps_root = Path(tempfile.gettempdir()) / f"SuperAgentDirectLab-{uuid4().hex}"
        ps_root.mkdir()
        (ps_root / "handoff.token").write_text(self.token, encoding="ascii")
        sender_inbox = self.temp_dir / "sender-inbox"
        sender_inbox.mkdir()

        srv_proc = None
        ps_proc = None
        try:
            srv_proc = subprocess.Popen(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "serve", "--lab-port", str(port)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            )
            listening = json.loads(srv_proc.stdout.readline())
            self.assertEqual(listening["state"], "listening")
            self.assertEqual(listening["port"], port)

            ps_proc = subprocess.Popen(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-File", str(TOOLS_DIR / "direct_handoff_receiver.ps1"),
                 "-Root", str(ps_root), "-Continuous", "-EnableOutbox", "-Seconds", "60", "-LabPort", str(port)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            )
            ready = json.loads(ps_proc.stdout.readline())
            self.assertEqual(ready["state"], "ready")

            # 1) Sender -> Queue -> Receiver 20 KiB Chinese Markdown handoff
            fwd_text = "# 合成跨节点交接文档\n中文与Markdown正文。" * 450
            self.assertGreater(len(fwd_text.encode("utf-8")), 20_000)
            fwd_pkt = make_packet(fwd_text)
            subprocess.run(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "submit"],
                input=json.dumps(fwd_pkt), text=True, encoding="utf-8", check=True, capture_output=True,
            )
            confirmed = json.loads(ps_proc.stdout.readline())
            self.assertEqual(confirmed["state"], "receipt_confirmed")
            self.assertEqual(confirmed["id"], fwd_pkt["id"])
            self.assertLessEqual(confirmed["receive_to_confirmation_ms"], 5000)
            fwd_file = ps_root / "inbox" / f"{fwd_pkt['id']}.json"
            self.assertEqual(hashlib.sha256(fwd_file.read_bytes()).hexdigest(), confirmed["inbox_file_sha256"])

            fwd_status = json.loads(subprocess.run(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "status", fwd_pkt["id"]],
                text=True, encoding="utf-8", check=True, capture_output=True,
            ).stdout)["message"]
            self.assertEqual(fwd_status["state"], "delivered_to_inbox")

            # 2) Receiver outbox -> Queue -> Sender 20 KiB Chinese Markdown reply
            rev_text = "# Receiver synthetic 合成回执\n这是一份自动生成的合成样例。\n" * 400
            self.assertGreater(len(rev_text.encode("utf-8")), 20_000)
            rev_pkt = make_packet(rev_text, in_reply_to=fwd_pkt["id"])
            outbox_dir = ps_root / "outbox"
            outbox_dir.mkdir(exist_ok=True)
            outbox_file = outbox_dir / f"{rev_pkt['id']}.json"
            outbox_tmp = outbox_dir / f".{rev_pkt['id']}.tmp"
            outbox_tmp.write_bytes(json.dumps(rev_pkt, ensure_ascii=False).encode("utf-8"))
            os.replace(outbox_tmp, outbox_file)

            submitted_ev = json.loads(ps_proc.stdout.readline())
            self.assertEqual(submitted_ev["state"], "reply_submitted")
            self.assertEqual(submitted_ev["id"], rev_pkt["id"])
            self.assertFalse(outbox_file.exists())
            self.assertTrue((ps_root / "outbox-sent" / f"{rev_pkt['id']}.json").is_file())

            claimed_rev = json.loads(subprocess.run(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "claim-reply"],
                text=True, encoding="utf-8", check=True, capture_output=True,
            ).stdout)
            self.assertEqual(claimed_rev["packet"]["id"], rev_pkt["id"])
            self.assertEqual(claimed_rev["packet"]["in_reply_to"], fwd_pkt["id"])

            sender_ev = subprocess.run(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_sender.py"),
                 "store-reply", "--inbox", str(sender_inbox)],
                input=json.dumps(claimed_rev), text=True, encoding="utf-8", check=True, capture_output=True,
            ).stdout
            ack_out = json.loads(subprocess.run(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "ack-reply"],
                input=sender_ev, text=True, encoding="utf-8", check=True, capture_output=True,
            ).stdout)
            self.assertEqual(ack_out["receipt"]["receiver"], "Sender")
            self.assertEqual(ack_out["receipt"]["state"], "delivered_to_inbox")

            code, http_reply = http_json(port, "GET", f"/reply-status/{rev_pkt['id']}", token=self.token)
            self.assertEqual(code, 200)
            self.assertEqual(http_reply["state"], "delivered_to_inbox")
            self.assertEqual(http_reply["receipt"]["receiver"], "Sender")
            landed_rev = json.loads((sender_inbox / f"{rev_pkt['id']}.json").read_text(encoding="utf-8"))
            self.assertEqual(landed_rev["payload"], rev_text)
        finally:
            for proc in (ps_proc, srv_proc):
                if proc is not None:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=5)
                    for pipe in (proc.stdout, proc.stderr):
                        if pipe is not None:
                            pipe.close()
            shutil.rmtree(ps_root, ignore_errors=True)

    def test_worst_case_256k_control_char_json_envelope(self):
        worst = make_packet("\x01" * pilot.MAX_PAYLOAD)
        pilot.validate_packet(worst)
        wire = pilot.encode(worst)
        self.assertGreater(len(wire), 1_500_000)
        self.assertLessEqual(len(wire), pilot.MAX_BODY)

        server, thread = self._start_server()
        try:
            port = server.server_address[1]
            code, res = http_json(port, "POST", "/reply", token=self.token, body=wire)
            self.assertEqual(code, 200)
            self.assertEqual(res["id"], worst["id"])
            self.assertEqual(res["state"], "pending")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_prune_uses_delivery_time_and_blocks_reopening_pruned_ids(self):
        msg = make_packet("backlogged old submission delivered today")
        queue.submit(self.root, msg)
        with closing(queue.connect(self.root)) as db, db:
            db.execute("UPDATE messages SET submitted_at=? WHERE id=?", ("2001-01-01T00:00:00+00:00", msg["id"]))
        claimed = queue.next_packet(self.root)["packet"]
        queue.save_receipt(self.root, {"id": claimed["id"], "sha256": claimed["sha256"], "durable_ms": 2})

        # Delivered just now -> MUST NOT be pruned even though submitted_at is from 2001
        res = queue.prune_delivered(self.root, 30)
        self.assertEqual(res["messages_pruned"], 0)
        self.assertEqual(queue.status(self.root, msg["id"])["state"], "delivered_to_inbox")

    def test_sender_pack_file_rejects_linked_source_before_dereference_and_concurrent_store_reply(self):
        src = self.temp_dir / "source.txt"
        src.write_bytes(b"ordinary target content")
        linked = self.temp_dir / "linked.txt"
        real_lstat = Path.lstat
        symlink_stat = os.stat_result((stat.S_IFLNK | 0o777, 1, 1, 1, 0, 0, 10, 0, 0, 0))

        def fake_lstat(path_obj):
            if path_obj == linked:
                return symlink_stat
            return real_lstat(path_obj)

        with mock.patch.object(Path, "lstat", fake_lstat):
            with self.assertRaisesRegex(pilot.HandoffError, "linked or shared target file refused"):
                sender.pack_file(linked)

        sender_inbox = self.temp_dir / "sender-concurrent"
        sender_inbox.mkdir()
        pkt = make_packet("concurrent reply payload " * 10)
        with ThreadPoolExecutor(max_workers=6) as pool:
            evs = list(pool.map(lambda _: sender.store_reply(sender_inbox, {"packet": pkt}), range(6)))
        self.assertTrue(all(ev["sha256"] == pkt["sha256"] for ev in evs))
        conflict = make_packet("conflicting replacement", msg_id=pkt["id"])
        with self.assertRaisesRegex(pilot.HandoffError, "differs from claimed content"):
            sender.store_reply(sender_inbox, {"packet": conflict})

    def test_powershell_poison_outbox_quarantined_and_anti_starvation(self):
        if sys.platform != "win32":
            self.skipTest("Windows PowerShell integration test")
        import socket

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

        ps_root = Path(tempfile.gettempdir()) / f"SuperAgentDirectLab-{uuid4().hex}"
        ps_root.mkdir()
        (ps_root / "handoff.token").write_text(self.token, encoding="ascii")
        outbox = ps_root / "outbox"
        outbox.mkdir()
        # Poison malformed JSON placed directly between two valid replies
        rep_a = make_packet("Valid reply A before poison", msg_id="1" * 32)
        poison = outbox / ("2" * 32 + ".json")
        rep_b = make_packet("Valid reply B after poison", msg_id="3" * 32)
        (outbox / (rep_a["id"] + ".json")).write_bytes(json.dumps(rep_a).encode("utf-8"))
        poison.write_bytes(b"{broken-json")
        (outbox / (rep_b["id"] + ".json")).write_bytes(json.dumps(rep_b).encode("utf-8"))

        # Continuous stream of 5 forward messages already queued before worker starts
        fwd_ids = []
        for idx in range(5):
            pkt = make_packet(f"Forward stream item {idx}")
            queue.submit(self.root, pkt)
            fwd_ids.append(pkt["id"])

        srv_proc = None
        ps_proc = None
        try:
            srv_proc = subprocess.Popen(
                [sys.executable, "-X", "utf8", "-B", str(TOOLS_DIR / "direct_handoff_queue.py"),
                 "--root", str(self.root), "serve", "--lab-port", str(port)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            )
            self.assertEqual(json.loads(srv_proc.stdout.readline())["state"], "listening")
            ps_proc = subprocess.Popen(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-File", str(TOOLS_DIR / "direct_handoff_receiver.ps1"),
                 "-Root", str(ps_root), "-Continuous", "-EnableOutbox", "-Seconds", "30", "-LabPort", str(port)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            )
            events = []
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                line = ps_proc.stdout.readline()
                if not line:
                    break
                ev = json.loads(line)
                events.append(ev)
                confirmed = {e["id"] for e in events if e["state"] == "receipt_confirmed"}
                submitted = {e["id"] for e in events if e["state"] == "reply_submitted"}
                rejected = [e for e in events if e["state"] == "reply_rejected"]
                if set(fwd_ids).issubset(confirmed) and {rep_a["id"], rep_b["id"]}.issubset(submitted) and rejected:
                    break

            self.assertEqual(len([e for e in events if e["state"] == "receipt_confirmed"]), 5)
            self.assertEqual({e["id"] for e in events if e["state"] == "reply_submitted"}, {rep_a["id"], rep_b["id"]})
            self.assertTrue(any(e["state"] == "reply_rejected" and e["file"] == poison.name for e in events))
            self.assertFalse(poison.exists())
            self.assertTrue((ps_root / "outbox-rejected" / poison.name).is_file())
            self.assertTrue((ps_root / "outbox-sent" / (rep_a["id"] + ".json")).is_file())
            self.assertTrue((ps_root / "outbox-sent" / (rep_b["id"] + ".json")).is_file())
            self.assertIsNone(ps_proc.poll())
        finally:
            for proc in (ps_proc, srv_proc):
                if proc is not None:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=5)
                    for pipe in (proc.stdout, proc.stderr):
                        if pipe is not None:
                            pipe.close()
            shutil.rmtree(ps_root, ignore_errors=True)

    def test_powershell_token_acl_sid_allowlist(self):
        if sys.platform != "win32":
            self.skipTest("Windows PowerShell ACL test")

        ps_root = Path(tempfile.gettempdir()) / f"SuperAgentDirectLab-{uuid4().hex}"
        ps_root.mkdir()
        try:
            tok = ps_root / "handoff.token"
            tok.write_text(self.token, encoding="ascii")

            # 1) Unprotected inheritance must be rejected
            res_inh = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-File", str(TOOLS_DIR / "direct_handoff_receiver.ps1"),
                 "-Root", str(ps_root), "-Seconds", "2", "-EnforceAcl", "-LabPort", "65001"],
                capture_output=True, text=True, encoding="utf-8", timeout=15,
            )
            self.assertNotEqual(res_inh.returncode, 0)
            self.assertIn("inheritance", res_inh.stderr)

            # 2) Protected ACL with extra SID S-1-5-32-546 (Guests) must be rejected
            ps_script = f"""
            $acl = [IO.File]::GetAccessControl('{tok}')
            $acl.SetAccessRuleProtection($true, $false)
            foreach ($r in @($acl.Access)) {{ $acl.RemoveAccessRule($r) | Out-Null }}
            $cur = [Security.Principal.WindowsIdentity]::GetCurrent().User
            $acl.SetAccessRule([Security.AccessControl.FileSystemAccessRule]::new($cur, 'Read', 'Allow'))
            $guests = [Security.Principal.SecurityIdentifier]::new('S-1-5-32-546')
            $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($guests, 'Read', 'Allow'))
            [IO.File]::SetAccessControl('{tok}', $acl)
            ([IO.File]::GetAccessControl('{tok}')).AreAccessRulesProtected
            """
            prep = subprocess.run(["powershell.exe", "-NoProfile", "-Command", ps_script], check=True, capture_output=True, text=True, timeout=15)
            if prep.stdout.strip().lower() != "true":
                self.skipTest("Filesystem neutralized SetAccessControl ACL protection on TEMP")
            res_sid = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-File", str(TOOLS_DIR / "direct_handoff_receiver.ps1"),
                 "-Root", str(ps_root), "-Seconds", "2", "-EnforceAcl", "-LabPort", "65001"],
                capture_output=True, text=True, encoding="utf-8", timeout=15,
            )
            self.assertNotEqual(res_sid.returncode, 0)
            self.assertIn("S-1-5-32-546", res_sid.stderr)

            # 3) Strict private ACL (current user only, inheritance protected) passes ACL gate and emits ready
            ps_strict = f"""
            $acl = [IO.File]::GetAccessControl('{tok}')
            $acl.SetAccessRuleProtection($true, $false)
            foreach ($r in @($acl.Access)) {{ $acl.RemoveAccessRule($r) | Out-Null }}
            $cur = [Security.Principal.WindowsIdentity]::GetCurrent().User
            $acl.SetAccessRule([Security.AccessControl.FileSystemAccessRule]::new($cur, 'Read', 'Allow'))
            [IO.File]::SetAccessControl('{tok}', $acl)
            """
            local_receiver = ps_root / "direct_handoff_receiver.ps1"
            local_receiver.write_bytes((TOOLS_DIR / "direct_handoff_receiver.ps1").read_bytes())
            ps_strict += f"""
            $rootAcl = [IO.Directory]::GetAccessControl('{ps_root}')
            $rootAcl.SetAccessRuleProtection($true, $false)
            foreach ($r in @($rootAcl.Access)) {{ $rootAcl.RemoveAccessRule($r) | Out-Null }}
            $rootAcl.SetAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
                $cur, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'))
            [IO.Directory]::SetAccessControl('{ps_root}', $rootAcl)
            """
            subprocess.run(["powershell.exe", "-NoProfile", "-Command", ps_strict], check=True, capture_output=True, timeout=15)
            server, thread = self._start_server()
            try:
                port = server.server_address[1]
                res_ok = subprocess.run(
                    ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                     "-File", str(local_receiver),
                     "-Root", str(ps_root), "-Continuous", "-Seconds", "1", "-ServerUri", f"http://127.0.0.1:{port}/"],
                    capture_output=True, text=True, encoding="utf-8", timeout=15,
                )
                self.assertEqual(res_ok.returncode, 0, msg=res_ok.stderr)
                self.assertIn('"state":"ready"', res_ok.stdout)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)
        finally:
            shutil.rmtree(ps_root, ignore_errors=True)

    def test_configurable_endpoints_default_to_loopback_and_reject_wildcards(self):
        self.assertEqual(pilot.network_settings(pilot.DEFAULT_BIND, pilot.PORT, pilot.DEFAULT_PEER),
                         ("127.0.0.1", pilot.PORT, "127.0.0.1"))
        self.assertEqual(pilot.network_settings("192.0.2.1", 20481, "192.0.2.2"),
                         ("192.0.2.1", 20481, "192.0.2.2"))
        for bind, port, peer in (("0.0.0.0", 20481, "127.0.0.1"),
                                 ("127.0.0.1", 20481, "224.0.0.1"),
                                 ("127.0.0.1", 80, "127.0.0.1"),
                                 ("example.invalid", 20481, "127.0.0.1")):
            with self.assertRaises(pilot.HandoffError):
                pilot.network_settings(bind, port, peer)
        with self.assertRaises(pilot.HandoffError):
            pilot.network_settings("192.0.2.1", 20481, "192.0.2.2", 20482)

    def test_receiver_rejects_invalid_server_configuration_before_opening_state(self):
        if sys.platform != "win32":
            self.skipTest("Windows PowerShell configuration test")
        for endpoint in ("http://example.invalid:20481/", "http://0.0.0.0:20481/",
                         "http://127.0.0.1:20481/private", "http://127.0.0.1:20481/?key=test",
                         "http://user@127.0.0.1:20481/"):
            result = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned", "-File",
                 str(TOOLS_DIR / "direct_handoff_receiver.ps1"), "-Root", str(self.root),
                 "-ServerUri", endpoint], capture_output=True, timeout=15)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(b'server URI' in result.stderr or b'unicast server' in result.stderr, result.stderr)
            self.assertNotIn(b'"state":"ready"', result.stdout)
        self.assertEqual(list(self.root.glob("inbox/*")), [])

    def test_windows_receiver_accepts_normalized_short_path(self):
        if sys.platform != "win32":
            self.skipTest("Windows PowerShell short-path test")
        root = Path(tempfile.gettempdir()) / f"SuperAgentDirectLab-{uuid4().hex}"
        root.mkdir()
        (root / "handoff.token").write_text(self.token, encoding="ascii")
        server, thread = self._start_server()
        env = dict(os.environ, SA_DIRECT_ALIAS_ROOT=str(root),
                   SA_DIRECT_RECEIVER=str(TOOLS_DIR / "direct_handoff_receiver.ps1"),
                   SA_DIRECT_ALIAS_PORT=str(server.server_port))
        script = """
        $ErrorActionPreference='Stop'
        $folder=(New-Object -ComObject Scripting.FileSystemObject).GetFolder($env:SA_DIRECT_ALIAS_ROOT)
        $alias=$folder.ShortPath
        & $env:SA_DIRECT_RECEIVER -Root $alias -Continuous -Seconds 1 -LabPort ([int]$env:SA_DIRECT_ALIAS_PORT)
        """
        try:
            result = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned",
                 "-Command", script], env=env, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(b'"state":"ready"', result.stdout)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
            shutil.rmtree(root, ignore_errors=True)

    def test_control_char_envelope_retention_and_path_traversal(self):
        # 1) 256 KiB \x01 worst-case JSON (~1.57 MB wire) succeeds over POST /reply with full body
        worst = make_packet("\x01" * pilot.MAX_PAYLOAD)
        wire = pilot.encode(worst)
        server, thread = self._start_server()
        try:
            port = server.server_address[1]
            code, res = http_json(port, "POST", "/reply", token=self.token, body=wire)
            self.assertEqual((code, res["id"], res["state"]), (200, worst["id"], "pending"))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        # 2) Old submitted_at + fresh delivered_at is retained on 30-day prune
        msg = make_packet("Backlogged item delivered today")
        queue.submit(self.root, msg)
        with closing(queue.connect(self.root)) as db, db:
            db.execute("UPDATE messages SET submitted_at=? WHERE id=?", ("2001-01-01T00:00:00+00:00", msg["id"]))
        claimed = queue.next_packet(self.root)["packet"]
        queue.save_receipt(self.root, {"id": claimed["id"], "sha256": claimed["sha256"], "durable_ms": 4})
        self.assertEqual(queue.prune_delivered(self.root, 30)["messages_pruned"], 0)
        self.assertEqual(queue.status(self.root, msg["id"])["state"], "delivered_to_inbox")

        # 3) Parent traversal in sender.pack_file / store_reply is rejected before filesystem dereference
        with self.assertRaisesRegex(pilot.HandoffError, "parent traversal refused"):
            sender.pack_file(self.temp_dir / ".." / "escape.txt")
        with self.assertRaisesRegex(pilot.HandoffError, "absolute"):
            sender.store_reply(Path("relative-inbox"), {"packet": msg})


if __name__ == "__main__":
    unittest.main()
