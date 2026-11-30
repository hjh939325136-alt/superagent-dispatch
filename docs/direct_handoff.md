# 直连交接与持久收件回执

**简体中文** · [English](direct_handoff.en.md) · [项目介绍](../README.md)

直连交接把 UTF-8 消息送到接收端收件箱，文件落盘、刷新并读回核对后，再记录收件回执。接收端也可以提交回复，由发送端领取、存入自己的收件箱并确认。两个方向都保存消息 ID 和 SHA-256，重试时可以沿用同一份消息。

例如，发送端交出一份合成审核文档，收回一份合成回复，再从 SQLite 队列账本核对双向投递状态。`delivered_to_inbox` 表示接收方已保存消息字节。后续处理由另外的消费者决定。无头 CLI 自动执行尚待接入。

## 运行合成验收

使用 Python 3.11 或更新版本，在源码根目录执行。

```sh
python -X utf8 -B -m unittest discover -s tests -p test_direct_handoff.py -v
```

测试在运行时生成消息和登记令牌，只使用临时目录与本机回环连接。Windows 测试还会启动实际队列 CLI 和 Windows PowerShell 接收端，验证双向中文传输、异常发件箱、只读运行根目录和令牌 ACL。ACL 操作依赖 .NET Framework，需要 Windows PowerShell 5.1。Linux 与 macOS 运行 Python 测试，并如实报告 Windows 专项跳过。

验收覆盖 256 KiB UTF-8 正文、最坏情况 JSON 膨胀、重复与冲突提交、并发回复、回执、保留周期和防重放归档 ID。通用接收端也在权限收紧的临时目录中通过 `-ServerUri` 运行。上述范围为合成本机传输和持久存储。物理断电恢复、跨设备长期无人值守运行仍需另行验收。

Windows 验收还会使用短路径别名启动接收端。接收端先拒绝目录穿越，再规范化合法的本机绝对路径，并继续检查目录和 ACL。

## 配置队列与接收端

选择已有的绝对状态目录，在队列根目录和接收端根目录中各放一份相同的新令牌，文件名为 `handoff.token`，内容为 64 个小写十六进制字符。令牌保留在本机。POSIX 文件权限须为 `0600`。Windows 令牌 ACL 须禁用继承，只允许接收账户、SYSTEM 和 Administrators 读取。接收端检查 ACL，权限由操作方准备。状态根目录和脚本也需要通过写入者允许清单检查。

| 组件 | 命令或参数 |
| --- | --- |
| 队列 | `python -B tools/direct_handoff_queue.py --root "$QueueRoot" serve` |
| 指定网络端点 | 追加 `--bind "$BindIPv4" --peer "$ReceiverIPv4" --port 18473` |
| Windows 接收端 | `powershell.exe -NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File tools/direct_handoff_receiver.ps1 -Root "$ReceiverRoot" -ServerUri "$QueueUri" -Continuous -EnableOutbox` |
| 只读运行根目录 | 根目录、令牌和脚本由管理员持有时追加 `-RuntimeReadOnly`。提前准备可写的 `inbox`、`outbox`、`outbox-sent` 和 `outbox-rejected` 子目录。 |

队列默认绑定 `127.0.0.1`，只接受来自 `127.0.0.1` 的连接。接收端默认连接 `http://127.0.0.1:18473/`。网络端点使用操作方指定的数字单播 IPv4 地址。HTTP 连接携带 bearer 令牌和消息正文。跨设备使用时，需要提供加密网络通道，并把访问范围限制到已登记的对端。接收端禁用代理和重定向。

`-Seconds` 可以给 `-Continuous` 运行设置时限。省略 `-Continuous` 时，接收端在确认一条消息后退出。`--lab-port` 和 `-LabPort` 用于本机回环合成试验。接收端试验根目录须直接位于系统临时目录，名称为 `SuperAgentDirectLab-<32 个小写十六进制字符>`。试验模式可用 `-EnforceAcl` 显式检查 ACL。

## 发送消息并接收回复

发送端和队列命令在队列所在主机执行。以下 PowerShell 变量代表自行选择的本地路径。先准备合成 UTF-8 文档和已有的回复收件目录。

```powershell
python -X utf8 -B tools/direct_handoff_sender.py pack-file --file "$SyntheticDocument" --id "$MessageId" | python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" submit
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" status "$MessageId"
```

每条新消息使用新生成的 32 字符小写十六进制 `$MessageId`。重试时保留原 ID 与正文。队列服务一个已登记接收端，每个方向最多保留 256 条待投递消息。回复队列满时返回 HTTP 503，接收端保留发件箱文件等待重试。

在接收端主机上，用 `pack-file --file "$SyntheticReply" --in-reply-to "$MessageId"` 准备回复包。把完整 JSON 先写入同目录临时文件，再重命名为 `outbox/<reply-id>.json`，避免接收端看到半份内容。队列接收后，文件移入 `outbox-sent`。不合法文件移入 `outbox-rejected`，后续条目继续处理。

在队列主机领取回复，先持久存储，再登记回执。

```powershell
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" claim-reply | python -X utf8 -B tools/direct_handoff_sender.py store-reply --inbox "$ReplyInbox" | python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" ack-reply
python -X utf8 -B tools/direct_handoff_queue.py --root "$QueueRoot" reply-status "$ReplyId"
```

队列记录 `pending`、`delivered_to_inbox` 和 `archived` 状态。中断后可以重新领取同一条待确认回复，并核对已有收件文件。`prune-delivered --older-than-days 30` 按投递时间清理已确认的旧正文，同时保留 ID 和哈希防止重开消息。待投递和近期已投递内容继续保留。

令牌、收发件箱、SQLite 账本和生成日志请留在源码提交与公开反馈之外。复现问题时使用合成验收。
