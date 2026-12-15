# ==============================================================================
# botsol-requests.ps1 - Flywheel job requests for botsol-agent.ps1 (GrowthOps K5)
#
# Dot-sourced by botsol-agent.ps1 when FLYWHEEL_REQUESTS_URL is set in
# orchestrator.env; it defines functions only. Needs Write-Log from the agent.
# GrowthOps queues the Botsol scrapes people request in Flywheel:
#   GET  <base>/api/botsol/agent/next  -> 200 {id,country,category,keywords[],filename} | 204
#   POST <base>/api/botsol/agent/requests/<id>/status  {status, csv?, rows?, error?}
#        status accepted (ack, and the lease while the job runs) | scraped | failed
# Rules:
#   * One request at a time: a new one is taken only when none is open and the
#     agent is starting jobs (AUTO_START_NEXT=true, DRY_RUN=false).
#   * Its keywords become keywords_v2\<country>\<category>_req-<id8>.txt (ASCII,
#     CRLF, no BOM); Get-NextQueueItem runs request files before anything else.
#   * While it is the running job, 'accepted' is re-sent at most hourly (the
#     lease), for at most 24 h of run time.
#   * The end is reported as 'scraped' (CSV file name + rows) or 'failed' (a
#     short reason). A report is saved first and re-sent each tick until
#     GrowthOps answers. A request file that left the queue unreported is
#     reconciled from where it went (done\ = scraped, skipped\ | quarantine\ =
#     failed).
#   * Every call has a 10 s timeout and never throws; the first call with no
#     usable answer ends that tick's calls. The key is never logged.
# State: C:\worker\state\botsol-requests.json = { "<id8>": {id8, id, country,
#   category, filename, accepted_at, renewed_at, final_status, final_csv,
#   final_rows, final_error} }.
# Tests (pure parts + mocked calls): contabo-worker/tests/botsol-requests.Tests.ps1
# ==============================================================================

# ---------- Pure helpers ----------

function Get-FwCategoryPattern {
    return '(cafe|do|drink|eat|essentials|explore|stay|wellness)'
}

function Test-FwUuid {
    param([string]$Id)
    return ($Id -cmatch '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z')
}

function Test-FwCountry {
    param([string]$Country)
    return ($Country.Length -le 64 -and $Country -cmatch '^[a-z]+(-[a-z]+)*\z')
}

# '1a2b3c4d' from a request file name ('eat_req-1a2b3c4d.txt') or its stem, else ''.
function Get-FwRequestId8 {
    param([string]$Name)
    if (-not $Name) { return '' }
    $m = [regex]::Match($Name, '^' + (Get-FwCategoryPattern) + '_req-([0-9a-f]{8})(\.txt)?\z')
    if (-not $m.Success) { return '' }
    return $m.Groups[2].Value
}

# '' when a GET next answer is safe to write to disk, else a short reason.
# Mirrors GrowthOps' own checks (defence in depth): the values become a path and
# a file Botsol reads.
function Test-FwRequest {
    param($Request)
    if (-not $Request) { return 'empty answer' }
    $id = [string]$Request.id
    if (-not (Test-FwUuid $id)) { return 'bad id' }
    if (-not (Test-FwCountry ([string]$Request.country))) { return 'bad country' }
    $category = [string]$Request.category
    if ($category -cnotmatch ('^' + (Get-FwCategoryPattern) + '\z')) { return 'bad category' }
    if ([string]$Request.filename -cne ('{0}_req-{1}.txt' -f $category, $id.Substring(0, 8))) { return 'bad filename' }
    $kws = @($Request.keywords)
    if ($kws.Count -lt 1 -or $kws.Count -gt 60) { return 'bad keywords' }
    foreach ($k in $kws) {
        if ($k -isnot [string]) { return 'bad keywords' }
        if ($k -cnotmatch '^[A-Za-z0-9 &''.,()/-]{1,120}\z') { return 'bad keywords' }
        if ($k -match '^[=+@-]' -or -not $k.Trim()) { return 'bad keywords' }
    }
    return ''
}

# The keyword file's text: one keyword per line, each line ending in CRLF.
# Explicit CRLF (not Environment.NewLine) so the bytes are the same everywhere.
function ConvertTo-FwKeywordText {
    param([string[]]$Keywords)
    return ((@($Keywords) | ForEach-Object { $_.Trim() }) -join "`r`n") + "`r`n"
}

# The request file to run next: not already in done\, oldest first, then by name.
# Candidates: objects with Country, Name, FullName, Created (UTC), Done.
function Select-FwRequestFile {
    param([object[]]$Candidates)
    $ok = @($Candidates | Where-Object { $_ -and -not $_.Done -and (Get-FwRequestId8 $_.Name) })
    if ($ok.Count -eq 0) { return $null }
    return ($ok | Sort-Object -Property @{ Expression = { $_.Created } }, @{ Expression = { $_.Name } } |
        Select-Object -First 1)
}

# A UTC [datetime] from an ISO string or a [datetime], else $null.
function ConvertTo-FwUtc {
    param($Value)
    if ($Value -is [datetime]) { return $Value.ToUniversalTime() }
    if (-not $Value) { return $null }
    try {
        return [datetime]::Parse([string]$Value, [Globalization.CultureInfo]::InvariantCulture,
            ([Globalization.DateTimeStyles]::AdjustToUniversal -bor [Globalization.DateTimeStyles]::AssumeUniversal))
    } catch { return $null }
}

# True when the lease was never renewed or was renewed $Minutes or more ago.
function Test-FwLeaseDue {
    param($LastRenewed, [datetime]$NowUtc, [int]$Minutes = 60)
    $last = ConvertTo-FwUtc $LastRenewed
    if (-not $last) { return $true }
    return (($NowUtc - $last).TotalMinutes -ge $Minutes)
}

# JSON body of a status report. csv: the file name only; error: short.
function New-FwStatusBody {
    param([string]$Status, [string]$Csv = '', [int]$Rows = -1, [string]$Reason = '')
    $body = [ordered]@{ status = $Status }
    $name = $Csv -replace '^.*[\\/]', ''
    if ($name) { if ($name.Length -gt 260) { $name = $name.Substring(0, 260) }; $body.csv = $name }
    if ($Rows -ge 0) { $body.rows = $Rows }
    if ($Reason) { if ($Reason.Length -gt 200) { $Reason = $Reason.Substring(0, 200) }; $body.error = $Reason }
    return (ConvertTo-Json -InputObject $body -Compress)
}

# ---------- Config + state file ----------

# The feature's settings, or $null (feature off) when the URL or the key is unusable.
function New-FwConfig {
    param([string]$BaseUrl, [string]$KeyFile, [string]$StatePath, [string]$KeywordsRoot)
    $url = ([string]$BaseUrl).Trim().TrimEnd('/') -replace '/api/botsol/agent\z', ''
    if ($url -cnotmatch '^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?(/[A-Za-z0-9._~/-]*)?\z') {
        Write-Log 'flywheel: off (FLYWHEEL_REQUESTS_URL must be an https:// base URL)' 'warn'
        return $null
    }
    $key = ''
    try { if (Test-Path -LiteralPath $KeyFile) { $key = ([IO.File]::ReadAllText($KeyFile)).Trim() } } catch {}
    if ($key -cnotmatch '^[\x21-\x7E]{8,512}\z') {
        Write-Log "flywheel: off (no usable key in $KeyFile)" 'warn'
        return $null
    }
    # Windows PowerShell 5.1 may not offer TLS 1.2 by default; add it (additive, process-wide).
    try { [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12 } catch {}
    return @{ BaseUrl = $url; Key = $key; StatePath = $StatePath; KeywordsRoot = $KeywordsRoot
              Down = $false; Deadline = $null }
}

# { id8 -> entry hashtable }. Entries that don't look like ours are dropped.
function Read-FwState {
    param([string]$Path)
    $st = @{}
    if (-not (Test-Path -LiteralPath $Path)) { return $st }
    try {
        $raw = [IO.File]::ReadAllText($Path)
        if (-not $raw.Trim()) { return $st }
        $obj = ConvertFrom-Json -InputObject $raw
        foreach ($p in $obj.PSObject.Properties) {
            $e = @{}
            foreach ($q in $p.Value.PSObject.Properties) {
                $v = $q.Value
                if ($v -is [datetime]) { $v = $v.ToUniversalTime().ToString('o') }
                $e[$q.Name] = $v
            }
            $ok = (Test-FwUuid ([string]$e.id)) -and ([string]$e.id).StartsWith($p.Name) -and
                  (Test-FwCountry ([string]$e.country)) -and ((Get-FwRequestId8 ([string]$e.filename)) -ceq $p.Name)
            if ($ok) { $st[$p.Name] = $e }
        }
    } catch {
        Write-Log "flywheel: state file unreadable, starting empty: $($_.Exception.Message)" 'warn'
    }
    return $st
}

function Write-FwState {
    param([string]$Path, [hashtable]$State)
    try {
        $dir = Split-Path -Parent $Path
        if ($dir -and -not (Test-Path -LiteralPath $dir)) { New-Item -ItemType Directory -Path $dir -Force | Out-Null }
        $tmp = "$Path.tmp"
        [IO.File]::WriteAllText($tmp, (ConvertTo-Json -InputObject $State -Depth 5), (New-Object System.Text.UTF8Encoding($false)))
        Move-Item -LiteralPath $tmp -Destination $Path -Force
        return $true
    } catch {
        Write-Log "flywheel: state file write failed: $($_.Exception.Message)" 'warn'
        return $false
    }
}

# Where a request's keyword file is: pending (queued or running), done, skipped,
# quarantine, or missing.
function Get-FwRequestFileState {
    param([string]$KeywordsRoot, [string]$Country, [string]$FileName)
    $dir = Join-Path $KeywordsRoot $Country
    if (Test-Path -LiteralPath (Join-Path $dir $FileName)) { return 'pending' }
    foreach ($sub in @('done', 'skipped', 'quarantine')) {
        if (Test-Path -LiteralPath (Join-Path (Join-Path $dir $sub) $FileName)) { return $sub }
    }
    return 'missing'
}

# The next request file across all country dirs, in Get-NextQueueItem's shape, or $null.
function Get-FwQueueItem {
    param([string]$KeywordsRoot)
    $cands = @()
    foreach ($d in @(Get-ChildItem -LiteralPath $KeywordsRoot -Directory -ErrorAction SilentlyContinue)) {
        if ($d.Name -notmatch '^[a-z]+(-[a-z]+)*\z') { continue }
        $doneDir = Join-Path $d.FullName 'done'
        foreach ($f in @(Get-ChildItem -LiteralPath $d.FullName -File -Filter '*_req-*.txt' -ErrorAction SilentlyContinue)) {
            $cands += [pscustomobject]@{
                Country  = $d.Name
                Name     = $f.Name
                FullName = $f.FullName
                Created  = $f.CreationTimeUtc
                Done     = (Test-Path -LiteralPath (Join-Path $doneDir $f.Name))
            }
        }
    }
    $pick = Select-FwRequestFile -Candidates $cands
    if (-not $pick) { return $null }
    return [pscustomobject]@{
        Country  = $pick.Country
        Stem     = [IO.Path]::GetFileNameWithoutExtension($pick.Name)
        FileName = $pick.Name
        FullPath = $pick.FullName
        Variant  = 'request'
    }
}

# ---------- Calls to GrowthOps ----------

# One call. Returns @{ Status; Content }; Status 0 = no answer or skipped. Never
# throws. No usable answer (network, timeout, 401/403, 5xx) or a spent time
# budget marks the tick down: no further call waits this tick.
function Invoke-FwApi {
    param([hashtable]$Fw, [string]$Method, [string]$Path, [string]$Body = '')
    if ($Fw.Down) { return @{ Status = 0; Content = '' } }
    if ($Fw.Deadline -and (Get-Date) -gt $Fw.Deadline) {
        Write-Log 'flywheel: time budget spent; remaining calls wait for the next tick' 'warn'
        $Fw.Down = $true
        return @{ Status = 0; Content = '' }
    }
    $ProgressPreference = 'SilentlyContinue'
    $call = @{
        Uri             = $Fw.BaseUrl + $Path
        Method          = $Method
        Headers         = @{ 'X-Botsol-Key' = $Fw.Key }
        TimeoutSec      = 10
        UseBasicParsing = $true
        ErrorAction     = 'Stop'
    }
    if ($Method -eq 'POST') { $call.Body = $Body; $call.ContentType = 'application/json' }
    try {
        $r = Invoke-WebRequest @call
        return @{ Status = [int]$r.StatusCode; Content = [string]$r.Content }
    } catch {
        $code = 0
        try { if ($_.Exception.Response) { $code = [int]$_.Exception.Response.StatusCode } } catch {}
        $detail = ''
        try {
            if ($_.ErrorDetails -and $_.ErrorDetails.Message) {
                $detail = [string]$_.ErrorDetails.Message
                if ($detail.Length -gt 200) { $detail = $detail.Substring(0, 200) }
                $detail = " body=$detail"
            }
        } catch {}
        Write-Log ("flywheel: {0} {1} -> {2} {3}{4}" -f $Method, $Path, $code, $_.Exception.Message, $detail) 'warn'
        if ($code -eq 0 -or $code -eq 401 -or $code -eq 403 -or $code -ge 500) { $Fw.Down = $true }
        return @{ Status = $code; Content = '' }
    }
}

# POST a status. 'ok' | 'gone' (GrowthOps will never take it: 400/404/409/422) | 'retry'.
function Send-FwStatus {
    param([hashtable]$Fw, [string]$Id, [string]$BodyJson)
    if (-not (Test-FwUuid $Id)) { return 'gone' }
    $r = Invoke-FwApi -Fw $Fw -Method 'POST' -Path "/api/botsol/agent/requests/$Id/status" -Body $BodyJson
    if ($r.Status -ge 200 -and $r.Status -lt 300) { return 'ok' }
    if (@(400, 404, 409, 422) -contains $r.Status) { return 'gone' }
    return 'retry'
}

# Send one saved final report; the entry leaves $State once GrowthOps has answered.
function Send-FwFinal {
    param([hashtable]$Fw, [hashtable]$State, [string]$Id8)
    $e = $State[$Id8]
    $rows = -1
    if ($null -ne $e.final_rows -and "$($e.final_rows)" -ne '') { $rows = [int]$e.final_rows }
    $body = New-FwStatusBody -Status ([string]$e.final_status) -Csv ([string]$e.final_csv) -Rows $rows -Reason ([string]$e.final_error)
    $res = Send-FwStatus -Fw $Fw -Id ([string]$e.id) -BodyJson $body
    if ($res -eq 'ok') {
        Write-Log "flywheel: req-$Id8 reported $($e.final_status)"
        $State.Remove($Id8)
    } elseif ($res -eq 'gone') {
        Write-Log "flywheel: req-$Id8 report '$($e.final_status)' refused by GrowthOps; dropped" 'warn'
        $State.Remove($Id8)
    }
    return $res
}

# GET next; on a request: write its keyword file, save it, acknowledge 'accepted'.
# Returns $true when $State changed (already written to disk).
function Receive-FwRequest {
    param([hashtable]$Fw, [hashtable]$State, [datetime]$NowUtc)
    $r = Invoke-FwApi -Fw $Fw -Method 'GET' -Path '/api/botsol/agent/next'
    if ($r.Status -ne 200) { return $false }   # 204 = nothing queued; failures are logged
    $req = $null
    try { $req = ConvertFrom-Json -InputObject $r.Content } catch {}
    $why = Test-FwRequest $req
    $id8 = ''
    if (-not $why) {
        $id8 = $req.id.Substring(0, 8)
        if ($State.ContainsKey($id8) -and [string]$State[$id8].id -cne $req.id) { $why = 'id8 already in use' }
    }
    if ($why) {
        Write-Log "flywheel: refused a request from GrowthOps ($why)" 'warn'
        if ($req -and (Test-FwUuid ([string]$req.id))) {
            Send-FwStatus -Fw $Fw -Id ([string]$req.id) -BodyJson (New-FwStatusBody -Status 'failed' -Reason "refused by the agent: $why") | Out-Null
        }
        return $false
    }

    $where = Get-FwRequestFileState -KeywordsRoot $Fw.KeywordsRoot -Country $req.country -FileName $req.filename
    if ($where -eq 'missing') {
        $dir = Join-Path $Fw.KeywordsRoot $req.country
        $path = Join-Path $dir $req.filename
        try {
            if (-not (Test-Path -LiteralPath $dir)) { New-Item -ItemType Directory -Path $dir -Force | Out-Null }
            [IO.File]::WriteAllText($path, (ConvertTo-FwKeywordText ([string[]]@($req.keywords))), [System.Text.Encoding]::ASCII)
        } catch {
            Write-Log "flywheel: could not write $($req.country)/$($req.filename): $($_.Exception.Message); not acknowledged (GrowthOps re-issues it)" 'error'
            try { Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue } catch {}
            return $false
        }
        Write-Log "flywheel: req-$id8 queued $($req.country)/$($req.filename) ($(@($req.keywords).Count) keywords)"
    } else {
        Write-Log "flywheel: req-$id8 re-issued by GrowthOps; its keyword file is $where"
    }

    $e = $State[$id8]
    if (-not $e) {
        $e = @{ id8 = $id8; id = $req.id; country = $req.country; category = $req.category
                filename = $req.filename; accepted_at = $NowUtc.ToString('o'); renewed_at = $null
                final_status = $null; final_csv = $null; final_rows = $null; final_error = $null }
        $State[$id8] = $e
    }
    if (-not $e.final_status -and $where -eq 'done') { $e.final_status = 'scraped' }
    if (-not $e.final_status -and ($where -eq 'skipped' -or $where -eq 'quarantine')) {
        $e.final_status = 'failed'; $e.final_error = 'stopped by the agent'
    }
    Write-FwState $Fw.StatePath $State | Out-Null   # saved before the acknowledgement

    if ($e.final_status) {
        Send-FwFinal -Fw $Fw -State $State -Id8 $id8 | Out-Null
    } elseif ((Send-FwStatus -Fw $Fw -Id $req.id -BodyJson (New-FwStatusBody -Status 'accepted')) -eq 'ok') {
        $e.renewed_at = $NowUtc.ToString('o')
    }
    return $true
}

# ---------- Entry points for botsol-agent.ps1 ----------

# Once per tick, before the phase work (<= ~20 s even when GrowthOps is down):
#  1. reconcile open requests whose keyword file left the queue unreported,
#  2. re-send saved final reports,
#  3. renew the running request's lease (hourly, up to 24 h of run time),
#  4. take one new request when none is open and $AllowNew.
function Invoke-FwTick {
    param([hashtable]$Fw, $QueueState, [bool]$AllowNew)
    $Fw.Deadline = (Get-Date).AddSeconds(18)
    $nowUtc = (Get-Date).ToUniversalTime()
    $st = Read-FwState $Fw.StatePath
    $dirty = $false

    foreach ($id8 in @($st.Keys)) {
        $e = $st[$id8]
        if ($e.final_status) { continue }
        $where = Get-FwRequestFileState -KeywordsRoot $Fw.KeywordsRoot -Country $e.country -FileName $e.filename
        if ($where -eq 'pending') { continue }
        if ($where -eq 'done') {
            $e.final_status = 'scraped'
        } else {
            $e.final_status = 'failed'
            $e.final_error = if ($where -eq 'missing') { 'keyword file missing' } else { 'stopped by the agent' }
        }
        Write-Log "flywheel: req-$id8 keyword file is $where with no report; reporting $($e.final_status)" 'warn'
        $dirty = $true
    }

    foreach ($id8 in @($st.Keys)) {
        if ($Fw.Down) { break }
        if (-not $st[$id8].final_status) { continue }
        Send-FwFinal -Fw $Fw -State $st -Id8 $id8 | Out-Null
        $dirty = $true
    }

    $cur = ''
    if ($QueueState -and $QueueState.current_source_file) { $cur = Get-FwRequestId8 ([string]$QueueState.current_source_file) }
    if ($cur -and $st.ContainsKey($cur) -and -not $st[$cur].final_status -and -not $Fw.Down -and
        (Test-FwLeaseDue $st[$cur].renewed_at $nowUtc 60)) {
        $e = $st[$cur]
        $started = ConvertTo-FwUtc $QueueState.started_at
        if ($started -and ($nowUtc - $started).TotalHours -ge 24) {
            Write-Log "flywheel: req-$cur has run 24 h; lease not renewed (GrowthOps times it out)" 'warn'
            $e.renewed_at = $nowUtc.ToString('o')
            $dirty = $true
        } else {
            $res = Send-FwStatus -Fw $Fw -Id ([string]$e.id) -BodyJson (New-FwStatusBody -Status 'accepted')
            if ($res -eq 'ok') { Write-Log "flywheel: req-$cur lease renewed" }
            if ($res -eq 'gone') { Write-Log "flywheel: req-$cur is no longer accepted in GrowthOps; its scrape goes on" 'warn' }
            if ($res -ne 'retry') { $e.renewed_at = $nowUtc.ToString('o'); $dirty = $true }
        }
    }

    $open = @($st.Values | Where-Object { -not $_.final_status }).Count
    if ($AllowNew -and $open -eq 0 -and -not $Fw.Down) {
        if (Receive-FwRequest -Fw $Fw -State $st -NowUtc $nowUtc) { $dirty = $true }
    }
    if ($dirty) { Write-FwState $Fw.StatePath $st | Out-Null }
}

# The agent finished a job: report it when it was a request ('scraped' with the
# CSV name + rows, or 'failed' with a short reason: no paths, no keywords).
# No-op for any other file. Saved first, so a lost report is re-sent next tick.
function Complete-FwRequest {
    param([hashtable]$Fw, [string]$SourceFile, [string]$Status, [string]$Csv = '', [int]$Rows = -1, [string]$Reason = '')
    $id8 = Get-FwRequestId8 $SourceFile
    if (-not $id8) { return }
    $st = Read-FwState $Fw.StatePath
    if (-not $st.ContainsKey($id8)) {
        Write-Log "flywheel: req-$id8 ended ($Status) but is not in the state file; not reported (GrowthOps times it out)" 'warn'
        return
    }
    $e = $st[$id8]
    $e.final_status = $Status
    $e.final_csv    = ($Csv -replace '^.*[\\/]', '')
    $e.final_rows   = $Rows
    $e.final_error  = $Reason
    Write-FwState $Fw.StatePath $st | Out-Null
    $Fw.Deadline = (Get-Date).AddSeconds(12)
    if ((Send-FwFinal -Fw $Fw -State $st -Id8 $id8) -ne 'retry') { Write-FwState $Fw.StatePath $st | Out-Null }
}
