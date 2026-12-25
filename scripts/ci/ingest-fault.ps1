# #469: the planned ingest death of the sustained YT gate (ci.yml), dot-sourced.
#
# The gate severs the YouTube ingest of one endpoint once, through the host's
# LAN-only relay; the VPS shuts the live socket down, so its in-flight write fails
# like the 17.12.2026 Broken pipe. ingest_fault_gate.py (next to this file) judges
# the VPS log and the injected death; every judgement lives in that tested Python
# script. This file moves HTTP answers into files, checks exit codes, and makes one
# decision of its own: a sever refused with `no_live_session` is retried once. Until
# the log check it also hands each sample's YouTube status to the script, which names
# the stream whose grade 'ok' the death explains (Get-SeverExcusedStreams). On every
# sample that is not good it prints what YouTube reports for each stream
# (Write-YtSampleIssues).
#
# Every failure throws a message starting `FAILED: (#469)`: the sustained step's
# catch blocks rethrow only `^FAILED:` and turn anything else into a warning.
#
# Tested by tests/ci/test_ingest_fault_ps.py (mock host + VPS, real pwsh).

$script:IngestFaultGate = Join-Path $PSScriptRoot "ingest_fault_gate.py"

# Sever the ingest of $Alias on event $EventId's VPS. A refusal fails the gate,
# except ONE retry when the ingest is between two sessions (`no_live_session`: a
# real reconnect is in flight, there is no session to cut yet).
function Invoke-IngestSever {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Alias,
    [int]$RetryDelaySec = 5
  )
  $body = @{ event_id = $EventId; alias = $Alias; ingest = "primary" } | ConvertTo-Json -Compress
  for ($try = 1; $try -le 2; $try++) {
    try {
      $r = Invoke-RestMethod -Method Post -Uri "$HostBase/api/v1/delivery/fault/sever-ingest" -ContentType "application/json" -Body $body -TimeoutSec 20
      Write-Host "#469 severed the ingest of '$Alias' (last pushed chunk $($r.last_pushed_chunk_id), unix_ms $($r.unix_ms))"
      return
    } catch {
      $detail = "$($_.ErrorDetails.Message)"
      if ($try -eq 1 -and $detail -match "no_live_session") {
        Write-Host "#469 the ingest of '$Alias' is between sessions (no_live_session): one retry in ${RetryDelaySec}s"
        Start-Sleep -Seconds $RetryDelaySec
        continue
      }
      throw "FAILED: (#469) the ingest of '$Alias' could not be severed: $($_.Exception.Message) $detail"
    }
  }
}

# Judge the VPS delivery log after the sever: the failed chunk re-sent, no chunk
# missing, the push back within seconds and in real time again.
function Test-IngestFaultLog {
  param(
    [Parameter(Mandatory = $true)][string]$VpsBase,
    [Parameter(Mandatory = $true)][hashtable]$Headers,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][string]$Dir
  )
  $logFile = Join-Path $Dir "vps-log.json"
  try {
    Invoke-WebRequest -Uri "$VpsBase/api/logs?limit=20000" -Headers $Headers -TimeoutSec 60 -OutFile $logFile
  } catch {
    throw "FAILED: (#469) the VPS log could not be read: $($_.Exception.Message) $($_.ErrorDetails.Message)"
  }
  python3 $script:IngestFaultGate log --log $logFile --alias $Alias
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the VPS log check of '$Alias' failed (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  Write-Host "#469 VPS log check of '$Alias': pass"
}

# The endpoint_rtmp_push_died count per endpoint over the window, NET of the
# death the sever caused (each fault_injected row excuses exactly one death of its
# endpoint; a sever without its death row fails). Returns a hashtable
# endpoint -> count.
function Get-NetPushDeaths {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Since,
    [Parameter(Mandatory = $true)][string]$Dir
  )
  $files = @{}
  foreach ($action in @("endpoint_rtmp_push_died", "fault_injected")) {
    $files[$action] = Join-Path $Dir "audit-$action.json"
    try {
      Invoke-WebRequest -Uri "$HostBase/api/v1/audit?event_id=$EventId&action=$action&since=$Since&limit=10000" -TimeoutSec 30 -OutFile $files[$action]
    } catch {
      throw "FAILED: (#469) the $action audit rows could not be read: $($_.Exception.Message) $($_.ErrorDetails.Message)"
    }
  }
  $out = python3 $script:IngestFaultGate deaths --faults $files["fault_injected"] --deaths $files["endpoint_rtmp_push_died"]
  if ($LASTEXITCODE -eq 2) {
    throw "FAILED: (#469) an audit answer was unreadable (exit 2, reasons above)"
  }
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the injected death does not match its fault_injected row (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  $result = $out | Out-String | ConvertFrom-Json
  foreach ($p in $result.excused.PSObject.Properties) {
    Write-Host "  deaths: $($p.Name) -> $($p.Value) injected by the #469 sever, excused"
  }
  $net = @{}
  foreach ($p in $result.net.PSObject.Properties) { $net[$p.Name] = [int]$p.Value }
  return $net
}

# From the sever to the log check: the titles of the YouTube streams that YouTube
# only grades 'ok' after the planned death (the severed endpoint's stream, and no
# other active stream of that title with anything else; ingest_fault_gate.py severed
# decides, #476). The caller judges every other stream as usual. Emits zero or more
# titles.
function Get-SeverExcusedStreams {
  param(
    [Parameter(Mandatory = $true)]$Status,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][string]$Dir,
    [Parameter(Mandatory = $true)][int]$Sample
  )
  $file = Join-Path $Dir "youtube-status-$Sample.json"
  $Status | ConvertTo-Json -Depth 8 | Set-Content -Path $file -Encoding utf8
  $out = python3 $script:IngestFaultGate severed --youtube $file --alias $Alias
  if ($LASTEXITCODE -ne 0) {
    throw "FAILED: (#469) the grade excuse could not read the YouTube status of sample $Sample (exit $LASTEXITCODE, reasons above)"
  }
  $global:LASTEXITCODE = 0
  $result = $out | Out-String | ConvertFrom-Json
  foreach ($e in @($result.excused)) {
    if ($null -eq $e) { continue }
    Write-Host "  sample ${Sample}: #469 excused: '$($e.title)' health=$($e.health) issues=$(@($e.issues) -join ',') (the planned death; the log check proves the push came back whole)"
    [string]$e.title
  }
}

# On every sample that is not good: what YouTube itself reports for each stream
# (status, health, and every configuration issue with its severity), printed
# BEFORE the tolerated blip's `continue` skips the issue check. Dev run
# 50401764232 attempt 2 failed on health 'ok' right after a planned death,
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
