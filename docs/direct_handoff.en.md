# Direct handoff and durable inbox receipts

[简体中文](direct_handoff.md) · **English** · [Project overview](../README.en.md)

Direct handoff transfers a UTF-8 message to a receiver inbox and records a receipt after the file has been flushed and read back. The receiver can also submit replies, which the sender claims and stores in its own inbox before acknowledging them. Each direction keeps an ID and SHA-256 digest so a retry can reuse the same message safely.

For example, a sender can hand a synthetic review document to a receiver, collect a synthetic reply, and check both delivery states in the queue's SQLite ledger. `delivered_to_inbox` confirms that the recipient saved the bytes. A separate consumer must decide what to do with them. Automatic headless CLI execution remains pending.

## Run the synthetic checks

Use Python 3.11 or later, from the repository root.

```sh
python -X utf8 -B -m unittest discover -s tests -p test_direct_handoff.py -v
```

The suite generates its messages and enrollment token at runtime and uses temporary directories and loopback sockets. Windows checks also launch the actual queue CLI and Windows PowerShell receiver, including a bidirectional Chinese-text transfer, outbox rejection, read-only runtime roots, and token ACL checks. Windows PowerShell 5.1 is required for these .NET Framework ACL operations. Linux and macOS run the Python checks and report Windows-specific skips.

The checks cover a 256 KiB UTF-8 payload, worst-case JSON expansion, duplicate and conflicting submissions, concurrent replies, receipts, retention, and archived IDs that prevent replay. The configurable receiver also runs in a private temporary directory using `-ServerUri`. These results cover synthetic loopback delivery and local persistence. Physical power-loss recovery and unattended operation across devices require separate validation.

Windows validation also starts the receiver using a short-path alias. The receiver rejects traversal before canonicalizing a valid absolute local path and checking its directories and ACLs.

## Configure a queue and receiver

Choose existing absolute state directories and provision the same fresh 64-character lowercase hexadecimal token as `handoff.token` in the queue root and receiver root. Keep this token local. On POSIX its file permissions must be `0600`. On Windows its protected ACL must allow only the receiver account, SYSTEM, and Administrators to read it. The receiver checks ACLs without editing them. Its state and script must also pass the writer allowlist.

| Component | Command or parameter |
| --- | --- |
| Queue | `python -B tools/direct_handoff_queue.py --root "$QueueRoot" serve` |
| Explicit network endpoints | Append `--bind "$BindIPv4" --peer "$ReceiverIPv4" --port 18473` |
| Windows receiver | `powershell.exe -NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File tools/direct_handoff_receiver.ps1 -Root "$ReceiverRoot" -ServerUri "$QueueUri" -Continuous -EnableOutbox` |
| Read-only runtime root | Add `-RuntimeReadOnly` when the root, token, and script are administrator-owned. Provision writable `inbox`, `outbox`, `outbox-sent`, and `outbox-rejected` subdirectories beforehand. |

The queue binds to `127.0.0.1` and accepts only `127.0.0.1` by default. The receiver defaults to `http://127.0.0.1:18473/`. Network endpoints use numeric unicast IPv4 addresses supplied by the operator. This HTTP transport sends a bearer token and message content over the connection. For cross-device use, provide an encrypted network channel and restrict access to the enrolled peer. Proxies and redirects are disabled in the receiver.

`-Seconds` bounds a receiver run even with `-Continuous`. Without `-Continuous`, the receiver exits after confirming one message. `--lab-port` and `-LabPort` select loopback-only synthetic testing. The receiver lab root must be a dedicated `SuperAgentDirectLab-<32 lowercase hex characters>` directory directly inside the system temporary directory. ACL enforcement in lab mode is opt-in with `-EnforceAcl`.

## Send a message and collect a reply

Run the sender and queue commands on the queue host. The examples below use PowerShell variables containing the chosen local paths. Prepare a synthetic UTF-8 document and an existing inbox directory first.

```powershell
python -X utf8 -B tools/direct_handoff_sender.py pack-file --file "$SyntheticDocument" --id "$MessageId" | python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" submit
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" status "$MessageId"
```

Generate a fresh lowercase 32-character hex `$MessageId` for each new message. Retain the same ID and bytes when retrying. The queue accepts one enrolled receiver and holds up to 256 pending messages per direction. A full reply queue returns HTTP 503 so the receiver retains the outbox file for retry.

On the receiver host, prepare a reply packet with `pack-file --file "$SyntheticReply" --in-reply-to "$MessageId"`. Publish its JSON under `outbox/<reply-id>.json` using a same-directory temporary file and rename, so the receiver sees a complete packet. Accepted entries move to `outbox-sent`. Invalid entries move to `outbox-rejected` and do not block later entries.

On the queue host, store the claimed reply before acknowledging it.

```powershell
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" claim-reply | python -X utf8 -B tools/direct_handoff_sender.py store-reply --inbox "$ReplyInbox" | python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" ack-reply
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" reply-status "$ReplyId"
```

The queue records `pending`, `delivered_to_inbox`, and `archived` states. A sender may claim the same pending reply again after interruption and verify the existing inbox file. `prune-delivered --older-than-days 30` removes old delivered payloads based on delivery time while retaining their IDs and hashes to prevent reopening them. Pending and recently delivered messages remain available.

Keep enrollment tokens, inboxes, outboxes, SQLite ledgers, and generated logs out of source commits and shared bug reports. Use the synthetic suite to prepare a reproducible report.
