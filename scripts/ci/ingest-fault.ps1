# #469: the ingest faults of the sustained YT gate (ci.yml), dot-sourced.
#
# The gate severs the YouTube primary ingest of one endpoint, then ~60 s later
# its backup ingest, through the host's LAN-only relay; the VPS shuts the live
# socket of that ingest down, so its in-flight write fails like the 17.12.2026
# Broken pipe. ingest_fault_gate.py (next to this file) judges the VPS log and
# the injected deaths; every judgement lives in that tested Python script. This
# file moves HTTP answers into files, checks exit codes, and makes one decision
# of its own: a sever refused with `no_live_session` is retried once.
#
# Every failure throws a message starting `FAILED: (#469)`: the sustained step's
# catch blocks rethrow only `^FAILED:` and turn anything else into a warning.
#
# Tested by tests/ci/test_ingest_fault_ps.py (mock host + VPS, real pwsh).

$script:IngestFaultGate = Join-Path $PSScriptRoot "ingest_fault_gate.py"

# Sever one ingest of $Alias on event $EventId's VPS. A refusal fails the gate,
# except ONE retry when the ingest is between two sessions (`no_live_session`:
# a real reconnect is in flight, the sever has nothing to shut down yet).
function Invoke-IngestSever {
  param(
    [Parameter(Mandatory = $true)][string]$HostBase,
    [Parameter(Mandatory = $true)][int64]$EventId,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][ValidateSet("primary", "backup")][string]$Ingest,
    [int]$RetryDelaySec = 5
  )
  $body = @{ event_id = $EventId; alias = $Alias; ingest = $Ingest } | ConvertTo-Json -Compress
  for ($try = 1; $try -le 2; $try++) {
    try {
      $r = Invoke-RestMethod -Method Post -Uri "$HostBase/api/v1/delivery/fault/sever-ingest" -ContentType "application/json" -Body $body -TimeoutSec 20
      Write-Host "#469 severed the $Ingest ingest of '$Alias' (last pushed chunk $($r.last_pushed_chunk_id), unix_ms $($r.unix_ms))"
      return
    } catch {
      $detail = "$($_.ErrorDetails.Message)"
      if ($try -eq 1 -and $detail -match "no_live_session") {
        Write-Host "#469 the $Ingest ingest of '$Alias' is between sessions (no_live_session): one retry in ${RetryDelaySec}s"
        Start-Sleep -Seconds $RetryDelaySec
        continue
      }
      throw "FAILED: (#469) the $Ingest ingest of '$Alias' could not be severed: $($_.Exception.Message) $detail"
    }
  }
}

# Judge the VPS delivery log: -Check log after both severs (fault lines,
# alignment, the backup carrying the failed chunk, no re-send), -Check align at
# the end of the window (alignment only).
function Test-IngestFaultLog {
  param(
    [Parameter(Mandatory = $true)][string]$VpsBase,
    [Parameter(Mandatory = $true)][hashtable]$Headers,
    [Parameter(Mandatory = $true)][string]$Alias,
    [Parameter(Mandatory = $true)][string]$Dir,
    [Parameter(Mandatory = $true)][ValidateSet("log", "align")][string]$Check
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
