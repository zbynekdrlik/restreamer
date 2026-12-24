# #469: the ingest faults of the sustained YT gate (ci.yml), dot-sourced.
#
# The gate severs the YouTube primary ingest of one endpoint, then ~2 min later
# its backup ingest, through the host's LAN-only relay; the VPS shuts the live
# socket of that ingest down, so its in-flight write fails like the 17.12.2026
# Broken pipe. Later it STALLS the backup ingest past its queue bound (its sends
# wait, nothing is cut): the backup-only gap of #467. ingest_fault_gate.py (next
# to this file) judges the VPS log and the injected deaths; every judgement
# lives in that tested Python script. This file moves HTTP answers into files,
# checks exit codes, and makes one decision of its own: a fault refused with
# `no_live_session` is retried once. Inside the stall window it also hands each
# sample's YouTube status to the script, which names the stream whose starvation
# the injected stall explains (Get-StallExcusedStreams). On every sample that is
# not good it prints what YouTube reports for each stream (Write-YtSampleIssues).
#
# Every failure throws a message starting `FAILED: (#469)`: the sustained step's
# catch blocks rethrow only `^FAILED:` and turn anything else into a warning.
#
# Tested by tests/ci/test_ingest_fault_ps.py (mock host + VPS, real pwsh).

$script:IngestFaultGate = Join-Path $PSScriptRoot "ingest_fault_gate.py"

# POST one fault to the host relay. A refusal fails the gate, except ONE retry
# when the ingest is between two sessions (`no_live_session`: a real reconnect
# is in flight, the fault has no session to act on yet). Returns the answer.
function Invoke-IngestFaultRequest {
  param(
    [Parameter(Mandatory = $true)][string]$Uri,
    [Parameter(Mandatory = $true)][string]$Body,
    [Parameter(Mandatory = $true)][string]$What,
    [Parameter(Mandatory = $true)][ValidateSet("severed", "stalled")][string]$Done,
    [Parameter(Mandatory = $true)][int]$RetryDelaySec
  )
  for ($try = 1; $try -le 2; $try++) {
    try {
      return Invoke-RestMethod -Method Post -Uri $Uri -ContentType "application/json" -Body $Body -TimeoutSec 20
    } catch {
      $detail = "$($_.ErrorDetails.Message)"
      if ($try -eq 1 -and $detail -match "no_live_session") {
        Write-Host "#469 $What is between sessions (no_live_session): one retry in ${RetryDelaySec}s"
        Start-Sleep -Seconds $RetryDelaySec
        continue
      }
      throw "FAILED: (#469) $What could not be ${Done}: $($_.Exception.Message) $detail"
    }
  }
}

# Sever one ingest of $Alias on event $EventId's VPS.
function Invoke-IngestSever {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][ValidateSet("primary", "backup")][string]$Ingest,
    [int]$RetryDelaySec = 5
  )
  $body = @{ event_id = $EventId; alias = $Alias; ingest = $Ingest } | ConvertTo-Json -Compress
  $r = Invoke-IngestFaultRequest -Uri "$HostBase/api/v1/delivery/fault/sever-ingest" -Body $body -What "the $Ingest ingest of '$Alias'" -Done severed -RetryDelaySec $RetryDelaySec
  Write-Host "#469 severed the $Ingest ingest of '$Alias' (last pushed chunk $($r.last_pushed_chunk_id), unix_ms $($r.unix_ms))"
}

# Stall the BACKUP ingest of $Alias for $StallMs: its sends wait, its session
# stays up. The VPS refuses a length outside 1000..25000 ms (bad_stall_ms).
function Invoke-IngestStall {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][int]$StallMs,
    [int]$RetryDelaySec = 5
  )
  $body = @{ event_id = $EventId; alias = $Alias; ingest = "backup"; stall_ms = $StallMs } | ConvertTo-Json -Compress
  $r = Invoke-IngestFaultRequest -Uri "$HostBase/api/v1/delivery/fault/stall-ingest" -Body $body -What "the backup ingest of '$Alias'" -Done stalled -RetryDelaySec $RetryDelaySec
  Write-Host "#469 stalled the backup ingest of '$Alias' for $($r.stall_ms) ms (last pushed chunk $($r.last_pushed_chunk_id), unix_ms $($r.unix_ms))"
}

# Judge the VPS delivery log: -Check log after both severs (fault lines,
# alignment, the backup carrying the failed chunk, no re-send), -Check align at
# the end of the window (alignment only), -Check stall after the backup stall
# (the backup fell past its queue bound and jumped forward in step).
function Test-IngestFaultLog {
  param(
    [Parameter(Mandatory = $true)][string]$VpsBase,
    [Parameter(Mandatory = $true)][hashtable]$Headers,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][string]$Dir,
    [Parameter(Mandatory = $true)][ValidateSet("log", "align", "stall")][string]$Check
  )
  $logFile = Join-Path $Dir "vps-log-$Check.json"
  try {
    Invoke-WebRequest -Uri "$VpsBase/api/logs?limit=20000" -Headers $Headers -TimeoutSec 60 -OutFile $logFile
  } catch {
    throw "FAILED: (#469) the VPS log could not be read for the '$Check' check: $($_.Exception.Message) $($_.ErrorDetails.Message)"
  }
  python3 $script:IngestFaultGate $Check --log $logFile --alias $Alias
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the VPS log check '$Check' of '$Alias' failed (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  Write-Host "#469 VPS log check '$Check' of '$Alias': pass"
}

# The endpoint_rtmp_push_died count per endpoint over the window, NET of the
# deaths the primary severs caused (each fault_injected row excuses exactly one
# death of its endpoint; a sever without its death row fails). Returns a
# hashtable endpoint -> count.
function Get-NetPushDeaths {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Since,
    [Parameter(Mandatory = $true)][string]$Dir
  )
  $files = @{}
  foreach ($action in @("endpoint_rtmp_push_died", "fault_injected", "endpoint_backup_push_died")) {
    $files[$action] = Join-Path $Dir "audit-$action.json"
    try {
      Invoke-WebRequest -Uri "$HostBase/api/v1/audit?event_id=$EventId&action=$action&since=$Since&limit=10000" -TimeoutSec 30 -OutFile $files[$action]
    } catch {
      throw "FAILED: (#469) the $action audit rows could not be read: $($_.Exception.Message) $($_.ErrorDetails.Message)"
    }
  }
  $out = python3 $script:IngestFaultGate deaths --faults $files["fault_injected"] --deaths $files["endpoint_rtmp_push_died"] --backup-deaths $files["endpoint_backup_push_died"]
  if ($LASTEXITCODE -eq 2) {
    throw "FAILED: (#469) an audit answer was unreadable (exit 2, reasons above)"
  }
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the injected deaths do not match their fault_injected rows (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  $result = $out | Out-String | ConvertFrom-Json
  foreach ($p in $result.excused.PSObject.Properties) {
    Write-Host "  deaths: $($p.Name) -> $($p.Value) injected by the #469 severs, excused"
  }
  $net = @{}
  foreach ($p in $result.net.PSObject.Properties) { $net[$p.Name] = [int]$p.Value }
  return $net
}

# Inside the stall window: the titles of the YouTube streams whose issue is the
# backup's injected hole (videoIngestionStarved on the stalled endpoint's
# stream, at most with YouTube's bitrate advice, and no other active stream of that title with anything
# else; ingest_fault_gate.py starved decides). -Window severed, between the first
# sever and the stall, excuses only YouTube's grade 'ok' of that stream (#476). The caller judges every other
# stream as usual, and the stall check at the window's end proves the primary
# kept real time over the same span. Emits zero or more titles.
function Get-StallExcusedStreams {
  param(
    [Parameter(Mandatory = $true)]$Status,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][string]$Dir,
    [Parameter(Mandatory = $true)][int]$Sample,
    [ValidateSet("severed", "starved")][string]$Window = "starved"
  )
  $file = Join-Path $Dir "youtube-status-$Sample.json"
  $Status | ConvertTo-Json -Depth 8 | Set-Content -Path $file -Encoding utf8
  $out = python3 $script:IngestFaultGate $Window --youtube $file --alias $Alias
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the stall excuse could not read the YouTube status of sample $Sample (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  $result = $out | Out-String | ConvertFrom-Json
  foreach ($e in @($result.excused)) {
    if ($null -eq $e) { continue }
    $why = if ($e.health -eq "ok") { "a planned death; the log check proves the twin pushed every chunk" } else { "the injected backup stall's hole; the stall check proves the primary kept real time" }
    Write-Host "  sample ${Sample}: #469 excused: '$($e.title)' health=$($e.health) issues=$(@($e.issues) -join ',') ($why)"
    [string]$e.title
  }
}

# After the stall window YouTube must be back. One bad sample there is the
# general YouTube jitter allowance (#216); a second one, even with good samples
# between, means the stream never recovered from the stall. Returns the count
# of bad samples after -StallCheckSample, and throws at the second.
function Get-PostStallBlips {
  param(
    [Parameter(Mandatory = $true)][int]$Count,
    [Parameter(Mandatory = $true)][int]$Sample,
    [Parameter(Mandatory = $true)][int]$StallCheckSample,
    [AllowEmptyString()][string]$Blip
  )
  if ($Sample -le $StallCheckSample -or -not $Blip) { return $Count }
  $Count += 1
  if ($Count -ge 2) {
    throw "FAILED: (#469) YouTube did not recover after the stall: $Count bad samples after sample $StallCheckSample (sample ${Sample}: $Blip)"
  }
  return $Count
}

# On every sample that is not good: what YouTube itself reports for each stream
# (status, health, and every configuration issue with its severity), printed
# BEFORE the tolerated blip's `continue` skips the issue check. Dev run
# 50401764232 attempt 2 failed on health 'ok' right after the deliberate severs,
# and nothing in the log said which issue YouTube saw (#469). Prints only.
function Write-YtSampleIssues {
  param(
    [Parameter(Mandatory = $true)][AllowEmptyCollection()][object[]]$Streams,
    [Parameter(Mandatory = $true)][int]$Sample
  )
  $listed = @($Streams | Where-Object { $null -ne $_ })
  if ($listed.Count -eq 0) {
    Write-Host "  sample ${Sample}: YouTube lists no stream"
    return
  }
  foreach ($s in $listed) {
    $issues = @($s.configuration_issues | Where-Object { $null -ne $_ })
    $text = 'none'
    if ($issues.Count -gt 0) {
      $text = ($issues | ForEach-Object {
          $line = "$($_.type): $($_.reason) ($($_.severity))"
          if ($_.description) { $line += " - $($_.description)" }
          $line
        }) -join '; '
    }
    $health = if ($s.health_status) { $s.health_status } else { 'none' }
    Write-Host "  sample ${Sample}: YouTube '$($s.title)' $($s.stream_status) health=$health issues: $text"
  }
}
