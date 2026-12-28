# rig-lease-scope.ps1 -- which machines of the rig our jobs use, and the question about
# exactly those. Dot-source it:  . (Join-Path $PSScriptRoot "rig-lease-scope.ps1")
#
# Several projects hold the lease at once, each its own machines, so the overall `held` /
# `holder` of /rig-lease.json says nothing about ours (28.12.2026: a hold on resolume-snv
# alone kept our job waiting). With ?resources= the server (dcontroller
# rig/lease/rig-lease-server.py) answers `held` only when a holder covers one of the named
# machines, and the other fields are that holder's. A server that does not know the query
# answers for the whole rig: we then wait too long, never too little.

$RigLeaseResources = @("strih-snv", "stream-snv")

function Get-RigLeaseReadUrl {
  $url = if ($env:RIG_LEASE_URL) { $env:RIG_LEASE_URL } else { "http://dev1.local:8890/rig-lease.json" }
  return "${url}?resources=$($RigLeaseResources -join ',')"
}
