# Requires Windows PowerShell 5.1 for the .NET Framework ACL APIs.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Root,
    [ValidateRange(1, 600)][int]$Seconds = 120,
    [switch]$Continuous,
    [switch]$EnableOutbox,
    [switch]$EnforceAcl,
    [switch]$RuntimeReadOnly,
    [string]$ServerUri = 'http://127.0.0.1:18473/',
    [ValidateRange(1024, 65535)][int]$LabPort
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$MaxPayloadBytes = 262144
$MaxBodyBytes = 6 * $MaxPayloadBytes + 4096
$lab = $PSBoundParameters.ContainsKey('LabPort')
$bounded = !$Continuous -or $PSBoundParameters.ContainsKey('Seconds')
$endpoint = $null
$hostAddress = $null
if (![Uri]::TryCreate($ServerUri, [UriKind]::Absolute, [ref]$endpoint) -or
    $endpoint.Scheme -ne 'http' -or $endpoint.AbsolutePath -ne '/' -or
    $endpoint.Query -or $endpoint.Fragment -or $endpoint.UserInfo -or
    ![Net.IPAddress]::TryParse($endpoint.Host, [ref]$hostAddress) -or
    $hostAddress.AddressFamily -ne [Net.Sockets.AddressFamily]::InterNetwork -or
    $endpoint.Port -lt 1024 -or $endpoint.Port -gt 65535) {
    throw 'Use an HTTP IPv4 server URI with an explicit non-privileged port and no path'
}
$addressBytes = $hostAddress.GetAddressBytes()
if ($addressBytes[0] -eq 0 -or $addressBytes[0] -ge 224) {
    throw 'Use a specific unicast server address'
}
if (![IO.Path]::IsPathRooted($Root) -or
    [IO.Path]::GetPathRoot($Root) -notmatch '^[A-Za-z]:[\\/]$' -or
    $Root -match '[\\/]\.\.?([\\/]|$)') {
    throw 'Use an absolute receiver root without parent traversal'
}
$Root = [IO.Path]::GetFullPath($Root)
if ($lab) {
    if ($PSBoundParameters.ContainsKey('ServerUri')) { throw 'LabPort requires the default loopback server' }
    $tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\\')
    if ([IO.Path]::GetDirectoryName($Root) -ine $tempRoot -or
        [IO.Path]::GetFileName($Root) -cnotmatch '^SuperAgentDirectLab-[a-f0-9]{32}$') {
        throw 'Lab requires a dedicated temporary directory'
    }
    $address = "http://127.0.0.1:$LabPort/"
} else {
    $address = $endpoint.AbsoluteUri
}
$directories = @()
$cursor = $Root
while ($true) {
    $directories += $cursor
    $parent = [IO.Path]::GetDirectoryName($cursor)
    if ([string]::IsNullOrEmpty($parent)) { break }
    $cursor = $parent
}

foreach ($name in $directories) {
    $item = Get-Item -LiteralPath $name -Force
    if (!$item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Receiver root must use ordinary local directories'
    }
}

$tokenPath = Join-Path $Root 'handoff.token'
$tokenFile = Get-Item -LiteralPath $tokenPath
if ($tokenFile.PSIsContainer -or $tokenFile.Length -ne 64 -or ($tokenFile.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
    throw 'Invalid device enrollment'
}

function Test-RestrictedAcl([string]$TargetPath, [switch]$ReadMustBePrivate, [switch]$RuntimeReadOnly) {
    $currentSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $adminSids = @('S-1-5-18', 'S-1-5-32-544')
    $allowedSids = @($currentSid) + $adminSids
    $item = Get-Item -LiteralPath $TargetPath
    if ($item.PSIsContainer) {
        $acl = [IO.Directory]::GetAccessControl($TargetPath)
    } else {
        $acl = [IO.File]::GetAccessControl($TargetPath)
    }
    $ownerSid = $acl.GetOwner([Security.Principal.SecurityIdentifier]).Value
    $owners = if ($RuntimeReadOnly) { $adminSids } else { $allowedSids }
    if ($owners -notcontains $ownerSid) {
        throw "Restricted ACL rejected owner SID $ownerSid on $TargetPath"
    }
    if ($ReadMustBePrivate -and !$acl.AreAccessRulesProtected) {
        throw "Token ACL must disable inheritance: $TargetPath"
    }
    $writeMask = (
        [Security.AccessControl.FileSystemRights]::WriteData -bor
        [Security.AccessControl.FileSystemRights]::AppendData -bor
        [Security.AccessControl.FileSystemRights]::WriteAttributes -bor
        [Security.AccessControl.FileSystemRights]::WriteExtendedAttributes -bor
        [Security.AccessControl.FileSystemRights]::Delete -bor
        [Security.AccessControl.FileSystemRights]::DeleteSubdirectoriesAndFiles -bor
        [Security.AccessControl.FileSystemRights]::ChangePermissions -bor
        [Security.AccessControl.FileSystemRights]::TakeOwnership
    )
    foreach ($rule in $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier])) {
        if ($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow) { continue }
        $sid = $rule.IdentityReference.Value
        if ($ReadMustBePrivate -and $allowedSids -notcontains $sid) {
            throw "Token ACL allows unauthorized SID $sid"
        }
        if (($rule.FileSystemRights -band $writeMask) -ne 0 -and
            $adminSids -notcontains $sid -and ($sid -ne $currentSid -or $RuntimeReadOnly)) {
            throw "Protected ACL allows unauthorized writer SID $sid on $TargetPath"
        }
    }
}

if (!$lab -or $EnforceAcl) {
    Test-RestrictedAcl -TargetPath $tokenPath -ReadMustBePrivate -RuntimeReadOnly:$RuntimeReadOnly
}
if (!$lab) {
    Test-RestrictedAcl -TargetPath $Root -RuntimeReadOnly:$RuntimeReadOnly
    if ($PSCommandPath) {
        Test-RestrictedAcl -TargetPath $PSCommandPath -RuntimeReadOnly:$RuntimeReadOnly
    }
}
$token = [IO.File]::ReadAllText($tokenPath)
if ($token -cnotmatch '^[a-f0-9]{64}$') { throw 'Invalid device enrollment' }
$utf8 = [Text.UTF8Encoding]::new($false, $true)
[Console]::OutputEncoding = $utf8
$sha256 = [Security.Cryptography.SHA256]::Create()

function Measure-Digest([byte[]]$Bytes) {
    [BitConverter]::ToString($sha256.ComputeHash($Bytes)).Replace('-', '').ToLowerInvariant()
}

function Write-Event($State, $Detail) {
    $record = [ordered]@{role='Receiver'; state=$State; at=[DateTimeOffset]::UtcNow.ToString('o')}
    foreach ($key in $Detail.Keys) { $record[$key] = $Detail[$key] }
    [Console]::Out.WriteLine(($record | ConvertTo-Json -Depth 8 -Compress))
    [Console]::Out.Flush()
}

function Assert-OrdinaryFile($Path) {
    $item = Get-Item -LiteralPath $Path -Force -ErrorAction SilentlyContinue
    if ($null -ne $item -and ($item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint))) {
        throw 'Linked or non-file receiver entry refused'
    }
}

function Open-LocalDirectory([string]$Name) {
    $dir = Join-Path $Root $Name
    $item = [IO.Directory]::CreateDirectory($dir)
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Linked receiver directory refused: $Name" }
    $dir
}

Add-Type -AssemblyName System.Net.Http
$httpHandler = [Net.Http.HttpClientHandler]::new()
$httpHandler.UseProxy = $false
$httpHandler.AllowAutoRedirect = $false
$client = [Net.Http.HttpClient]::new($httpHandler)
$client.BaseAddress = [Uri]$address
$client.Timeout = [TimeSpan]::FromSeconds(10)
$client.MaxResponseContentBufferSize = $MaxBodyBytes
$client.DefaultRequestHeaders.Authorization = [Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $token)

function Invoke-HandoffRequest($Route, $Body) {
    $content = $null
    try {
        if ($null -eq $Body) {
            $reply = $client.GetAsync($Route).GetAwaiter().GetResult()
        } else {
            $content = [Net.Http.StringContent]::new(($Body | ConvertTo-Json -Compress), $utf8, 'application/json')
            $reply = $client.PostAsync($Route, $content).GetAwaiter().GetResult()
        }
    } catch [System.Management.Automation.MethodInvocationException] {
        if ($_.Exception.InnerException -isnot [Net.Http.HttpRequestException] -and
            $_.Exception.InnerException -isnot [OperationCanceledException]) { throw }
        return $null
    } finally {
        if ($null -ne $content) { $content.Dispose() }
    }
    try {
        $code = [int]$reply.StatusCode
        if ($code -eq 503) { return $null }
        if ($code -eq 400) {
            throw [InvalidOperationException]::new("HandoffClientRejected400")
        }
        if ($code -eq 403) {
            throw [UnauthorizedAccessException]::new("HandoffUnauthorized403")
        }
        if ($code -ne 200) { throw "Queue rejected handoff request ($code)" }
        $reply.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json
    } finally {
        $reply.Dispose()
    }
}

function Store-Packet($Packet) {
    if ($Packet.id -cnotmatch '^[a-f0-9]{32}$' -or $Packet.sha256 -cnotmatch '^[a-f0-9]{64}$' -or $Packet.payload -isnot [string]) {
        throw 'Invalid handoff message'
    }
    $payloadBytes = $utf8.GetBytes($Packet.payload)
    if ($payloadBytes.Length -lt 1 -or $payloadBytes.Length -gt $MaxPayloadBytes -or (Measure-Digest $payloadBytes) -cne $Packet.sha256) {
        throw 'Handoff message digest mismatch'
    }
    $inbox = Open-LocalDirectory 'inbox'
    $file = Join-Path $inbox "$($Packet.id).json"
    $bytes = $utf8.GetBytes(($Packet | ConvertTo-Json -Depth 4 -Compress))
    $fileHash = Measure-Digest $bytes
    Assert-OrdinaryFile $file
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) {
        $tmp = Join-Path $inbox ".$($Packet.id).receiving"
        Assert-OrdinaryFile $tmp
        $stream = [IO.File]::Open($tmp, [IO.FileMode]::Create, [IO.FileAccess]::Write, [IO.FileShare]::None)
        try {
            $stream.Write($bytes, 0, $bytes.Length)
            $stream.Flush($true)
        } finally {
            $stream.Dispose()
        }
        try {
            if (!(Test-Path -LiteralPath $file -PathType Leaf)) {
                [IO.File]::Move($tmp, $file)
            }
        } finally {
            if (Test-Path -LiteralPath $tmp -PathType Leaf) {
                [IO.File]::Delete($tmp)
            }
        }
    }
    $landed = Get-Item -LiteralPath $file
    if (($landed.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
        $landed.Length -ne $bytes.Length -or (Measure-Digest ([IO.File]::ReadAllBytes($file))) -cne $fileHash) {
        throw 'Persisted message readback mismatch'
    }
    @{ path=$file; sha256=$fileHash }
}

function Move-ToRejected($Entry, $RejectedDir, $Reason) {
    Assert-OrdinaryFile $Entry.FullName
    $rejectedPath = Join-Path $RejectedDir $Entry.Name
    Assert-OrdinaryFile $rejectedPath
    if (Test-Path -LiteralPath $rejectedPath -PathType Leaf) {
        $stamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
        $rejectedPath = Join-Path $RejectedDir "$($Entry.BaseName).$stamp.rejected.json"
        Assert-OrdinaryFile $rejectedPath
    }
    [IO.File]::Move($Entry.FullName, $rejectedPath)
    Write-Event 'reply_rejected' @{ file=$Entry.Name; reason=$Reason }
}

function Read-OutboxBytes([string]$Path) {
    Assert-OrdinaryFile $Path
    $stream = [IO.File]::Open($Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
    try {
        $size = $stream.Length
        if ($size -lt 1 -or $size -gt $MaxBodyBytes) { throw 'Outbox file outside protocol size limit' }
        $bytes = [byte[]]::new([int]$size)
        $offset = 0
        while ($offset -lt $bytes.Length) {
            $read = $stream.Read($bytes, $offset, $bytes.Length - $offset)
            if ($read -eq 0) { throw 'Outbox file ended before its declared size' }
            $offset += $read
        }
        ,$bytes
    } finally {
        $stream.Dispose()
    }
}

function Send-OutboxReplies {
    $outbox = Open-LocalDirectory 'outbox'
    $sentDir = Open-LocalDirectory 'outbox-sent'
    $rejectedDir = Open-LocalDirectory 'outbox-rejected'

    $items = Get-ChildItem -LiteralPath $outbox -Filter '*.json' -File -ErrorAction SilentlyContinue |
        Where-Object { -not $_.Name.StartsWith('.') -and -not ($_.Attributes -band [IO.FileAttributes]::ReparsePoint) } |
        Sort-Object Name |
        Select-Object -First 8
    $processed = 0
    foreach ($entry in $items) {
        try {
            if ($entry.Name -cnotmatch '^([a-f0-9]{32})\.json$') {
                throw 'Invalid outbox filename'
            }
            $expectedId = $Matches[1]
            $rawBytes = Read-OutboxBytes $entry.FullName
            $doc = $utf8.GetString($rawBytes) | ConvertFrom-Json
            if ($null -eq $doc -or $doc.id -cne $expectedId -or $doc.sha256 -cnotmatch '^[a-f0-9]{64}$' -or $doc.payload -isnot [string]) {
                throw 'Invalid outbox reply packet'
            }
            $payloadBytes = $utf8.GetBytes($doc.payload)
            if ($payloadBytes.Length -lt 1 -or $payloadBytes.Length -gt $MaxPayloadBytes -or (Measure-Digest $payloadBytes) -cne $doc.sha256) {
                throw 'Outbox reply digest mismatch'
            }
            $body = [ordered]@{ id=$doc.id; payload=$doc.payload; sha256=$doc.sha256 }
            if ($null -ne $doc.PSObject.Properties['in_reply_to'] -and $null -ne $doc.in_reply_to) {
                if ($doc.in_reply_to -isnot [string] -or $doc.in_reply_to -cnotmatch '^[a-f0-9]{32}$') {
                    throw 'Invalid outbox in_reply_to'
                }
                $body['in_reply_to'] = $doc.in_reply_to
            }
            $replyResp = Invoke-HandoffRequest 'reply' $body
            if ($null -eq $replyResp) {
                return @{ ok=$false; processed=$processed }
            }
            if ($replyResp.id -cne $doc.id -or $replyResp.sha256 -cne $doc.sha256) {
                throw 'Queue returned an unrelated reply receipt'
            }
            $sentPath = Join-Path $sentDir $entry.Name
            Assert-OrdinaryFile $sentPath
            if (Test-Path -LiteralPath $sentPath -PathType Leaf) {
                if ((Measure-Digest (Read-OutboxBytes $sentPath)) -cne (Measure-Digest $rawBytes)) {
                    throw 'Duplicate outbox reply differs from archived copy'
                }
                [IO.File]::Delete($entry.FullName)
            } else {
                [IO.File]::Move($entry.FullName, $sentPath)
            }
            Write-Event 'reply_submitted' @{ id=$doc.id; sha256=$doc.sha256; reply_state=$replyResp.state }
            $processed += 1
        } catch [UnauthorizedAccessException] {
            throw
        } catch {
            Move-ToRejected $entry $rejectedDir $_.Exception.Message
            $processed += 1
        }
    }
    return @{ ok=$true; processed=$processed }
}

$lock = $null
try {
    $lockPath = Join-Path (Open-LocalDirectory 'inbox') 'receiver.lock'
    Assert-OrdinaryFile $lockPath
    $lock = [IO.File]::Open($lockPath, [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
    $watch = [Diagnostics.Stopwatch]::StartNew()
    $connection = 'starting'
    $retryMs = 400
    $pending = $null
    while (!$bounded -or $watch.Elapsed.TotalSeconds -lt $Seconds) {
        if ($null -eq $pending) {
            $reply = Invoke-HandoffRequest 'claim' $null
        } else {
            $reply = Invoke-HandoffRequest 'receipt' $pending
        }
        if ($null -eq $reply) {
            if ($connection -ne 'disconnected') {
                Write-Event 'disconnected' @{}
                $connection = 'disconnected'
            }
            Start-Sleep -Milliseconds $retryMs
            $retryMs = [Math]::Min(2400, 2 * $retryMs)
            continue
        }
        if ($connection -ne 'ready') {
            $eventState = if ($connection -eq 'starting') { 'ready' } else { 'reconnected' }
            Write-Event $eventState @{}
            $connection = 'ready'
        }
        $retryMs = 400
        $didWork = $false
        if ($null -ne $pending) {
            if ($reply.id -cne $pending.id -or $reply.sha256 -cne $pending.sha256 -or
                $reply.receiver -cne 'Receiver' -or $reply.state -cne 'delivered_to_inbox') {
                throw 'Queue returned an unrelated receipt'
            }
            Write-Event 'receipt_confirmed' @{
                id=$pending.id; sha256=$pending.sha256; inbox=$stored.path; inbox_file_sha256=$stored.sha256
                durable_ms=$pending.durable_ms; receive_to_confirmation_ms=$received.ElapsedMilliseconds
            }
            if (!$Continuous) { return }
            $pending = $null
            $didWork = $true
        } elseif ($null -ne $reply.packet) {
            $received = [Diagnostics.Stopwatch]::StartNew()
            $stored = Store-Packet $reply.packet
            $pending = [ordered]@{id=$reply.packet.id; sha256=$reply.packet.sha256; durable_ms=$received.ElapsedMilliseconds}
            $didWork = $true
        }
        if ($EnableOutbox -and $null -eq $pending) {
            $outboxRes = Send-OutboxReplies
            if (-not $outboxRes.ok) {
                if ($connection -ne 'disconnected') {
                    Write-Event 'disconnected' @{}
                    $connection = 'disconnected'
                }
                Start-Sleep -Milliseconds $retryMs
                $retryMs = [Math]::Min(2400, 2 * $retryMs)
                continue
            }
            if ($outboxRes.processed -gt 0) {
                $didWork = $true
            }
        }
        if (-not $didWork) {
            Start-Sleep -Milliseconds 400
        }
    }
    if ($null -ne $pending -or !$Continuous) { throw 'Handoff receiver stopped before confirmation' }
} finally {
    if ($null -ne $lock) { $lock.Dispose() }
    $client.Dispose()
    $sha256.Dispose()
}
