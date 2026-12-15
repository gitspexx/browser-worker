# Pester 5 tests for contabo-worker/scripts/botsol-requests.ps1 (Flywheel job requests).
# Run: pwsh -NoProfile -Command "Invoke-Pester contabo-worker/tests -Output Detailed"
# Cross-platform: no Windows-only cmdlet is touched; GrowthOps calls are mocked.

BeforeAll {
    $script:Scripts = Join-Path (Split-Path -Parent $PSScriptRoot) 'scripts'
    . (Join-Path $script:Scripts 'botsol-requests.ps1')

    # botsol-agent.ps1 provides Write-Log; capture every line instead.
    $global:FwTestLogs = New-Object System.Collections.Generic.List[string]
    function Write-Log { param([string]$Message, [string]$Level = 'info') $global:FwTestLogs.Add("[$Level] $Message") }

    $script:Key = 'test-key-5f3c9a1e7d2b4c6a8e0f'   # placeholder, not a real key
    $script:Id  = '1a2b3c4d-0000-4000-8000-00000000abcd'
    $script:Id8 = '1a2b3c4d'

    function New-TestRequest {
        param([hashtable]$Override = @{})
        $r = @{ id = $script:Id; country = 'costa-rica'; category = 'eat'
                keywords = @('pizza near Tamarindo Costa Rica', "Joe's diner (San Jose)"); filename = 'eat_req-1a2b3c4d.txt' }
        foreach ($k in $Override.Keys) { $r[$k] = $Override[$k] }
        return [pscustomobject]$r
    }

    function New-TestFw {
        $root = Join-Path $TestDrive ('kw-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $root | Out-Null
        return @{ BaseUrl = 'https://growthops.x.test'; Key = $script:Key
                  StatePath = Join-Path (Join-Path $TestDrive ('state-' + [guid]::NewGuid().ToString('N'))) 'botsol-requests.json'
                  KeywordsRoot = $root; Down = $false; Deadline = $null }
    }

    function New-HttpError([int]$Code) {
        $resp = [System.Net.Http.HttpResponseMessage]::new([System.Net.HttpStatusCode]$Code)
        return [Microsoft.PowerShell.Commands.HttpResponseException]::new("Response status code does not indicate success: $Code.", $resp)
    }

    # Every mocked call lands here: @{ Method; Uri; Key; Body }.
    $global:FwTestCalls = New-Object System.Collections.Generic.List[object]
    function Add-TestCall { param($Method, $Uri, $Headers, $Body)
        $saved = [bool]($global:FwTestStatePath -and (Test-Path -LiteralPath $global:FwTestStatePath))
        $global:FwTestCalls.Add(@{ Method = $Method; Uri = $Uri; Key = $Headers['X-Botsol-Key']; Body = $Body; StateSaved = $saved }) }

    function Set-TestEntry {
        param([hashtable]$Fw, [hashtable]$Extra = @{})
        $e = @{ id8 = $script:Id8; id = $script:Id; country = 'costa-rica'; category = 'eat'; filename = 'eat_req-1a2b3c4d.txt'
                accepted_at = (Get-Date).ToUniversalTime().AddHours(-3).ToString('o'); renewed_at = $null
                final_status = $null; final_csv = $null; final_rows = $null; final_error = $null }
        foreach ($k in $Extra.Keys) { $e[$k] = $Extra[$k] }
        Write-FwState $Fw.StatePath @{ $script:Id8 = $e } | Out-Null
    }

    function New-TestKeywordFile {
        param([hashtable]$Fw, [string]$Sub = '')
        $dir = Join-Path $Fw.KeywordsRoot 'costa-rica'
        if ($Sub) { $dir = Join-Path $dir $Sub }
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
        Set-Content -LiteralPath (Join-Path $dir 'eat_req-1a2b3c4d.txt') -Value 'pizza' -Encoding ascii
    }
}

AfterAll {
    Remove-Variable -Name FwTestLogs, FwTestCalls, FwTestStatePath -Scope Global -ErrorAction SilentlyContinue
}

Describe 'Get-FwRequestId8' {
    It 'reads the id8 from a request file name or stem: <name>' -TestCases @(
        @{ name = 'eat_req-1a2b3c4d.txt'; want = '1a2b3c4d' }
        @{ name = 'wellness_req-0123abcd'; want = '0123abcd' }
        @{ name = 'essentials_req-ffffffff.txt'; want = 'ffffffff' }
    ) { Get-FwRequestId8 $name | Should -BeExactly $want }

    It 'is empty for anything else: <name>' -TestCases @(
        @{ name = 'eat.txt' }; @{ name = 'eat.pruned.txt' }; @{ name = 'eat_r2_1.txt' }
        @{ name = 'food_req-1a2b3c4d.txt' }; @{ name = 'eat_req-1A2B3C4D.txt' }
        @{ name = 'eat_req-1a2b3c4.txt' }; @{ name = 'eat_req-1a2b3c4d.txt.bak' }
        @{ name = "eat_req-1a2b3c4d.txt`n" }; @{ name = '..\eat_req-1a2b3c4d.txt' }; @{ name = '' }
    ) { Get-FwRequestId8 $name | Should -BeExactly '' }
}

Describe 'Test-FwRequest' {
    It 'accepts a well-formed request' { Test-FwRequest (New-TestRequest) | Should -BeExactly '' }

    It 'accepts a parsed GrowthOps answer with one keyword' {
        $json = '{"id":"' + $script:Id + '","country":"bali","category":"stay","keywords":["villa near Ubud"],"filename":"stay_req-1a2b3c4d.txt"}'
        Test-FwRequest (ConvertFrom-Json $json) | Should -BeExactly ''
    }

    It 'refuses <why>' -TestCases @(
        @{ why = 'no answer';           o = $null }
        @{ why = 'a non-uuid id';       o = @{ id = 'abc' } }
        @{ why = 'an upper-case id';    o = @{ id = '1A2B3C4D-0000-4000-8000-00000000ABCD' } }
        @{ why = 'a path in country';   o = @{ country = '..\windows' } }
        @{ why = 'an underscore slug';  o = @{ country = 'costa_rica' } }
        @{ why = 'a capital country';   o = @{ country = 'Costa-rica' } }
        @{ why = 'a 65-char country';   o = @{ country = ('a' * 65) } }
        @{ why = 'an unknown category'; o = @{ category = 'food'; filename = 'food_req-1a2b3c4d.txt' } }
        @{ why = 'a filename mismatch'; o = @{ filename = 'eat_req-deadbeef.txt' } }
        @{ why = 'a path in filename';  o = @{ filename = '..\eat_req-1a2b3c4d.txt' } }
        @{ why = 'no keywords';         o = @{ keywords = @() } }
        @{ why = '61 keywords';         o = @{ keywords = @(1..61 | ForEach-Object { "kw $_" }) } }
        @{ why = 'a non-string';        o = @{ keywords = @(42) } }
        @{ why = 'a line break';        o = @{ keywords = @("pizza`r`nC:\evil") } }
        @{ why = 'a trailing newline';  o = @{ keywords = @("pizza`n") } }
        @{ why = 'a formula start =';   o = @{ keywords = @('=HYPERLINK(1)') } }
        @{ why = 'a formula start -';   o = @{ keywords = @('-cmd') } }
        @{ why = 'a formula start @';   o = @{ keywords = @('@sum') } }
        @{ why = 'a formula start +';   o = @{ keywords = @('+1') } }
        @{ why = 'shell characters';    o = @{ keywords = @('pizza"; Remove-Item C:\ $x') } }
        @{ why = 'non-ASCII';           o = @{ keywords = @("caf$([char]0xE9) Ubud") } }
        @{ why = 'a 121-char keyword';  o = @{ keywords = @('a' * 121) } }
        @{ why = 'a blank keyword';     o = @{ keywords = @('   ') } }
    ) {
        $r = if ($null -eq $o) { $null } else { New-TestRequest $o }
        Test-FwRequest $r | Should -Not -BeNullOrEmpty
    }
}

Describe 'ConvertTo-FwKeywordText' {
    It 'is one keyword per line, CRLF after each' {
        ConvertTo-FwKeywordText @('a b', ' c ') | Should -BeExactly "a b`r`nc`r`n"
    }
}

Describe 'Select-FwRequestFile' {
    BeforeAll {
        $t = [datetime]::new(2026, 12, 15, 0, 0, 0, [DateTimeKind]::Utc)
        function C($n, $mins, $done = $false) { [pscustomobject]@{ Country = 'x'; Name = $n; FullName = "/k/x/$n"; Created = $t.AddMinutes($mins); Done = $done } }
    }
    It 'picks the oldest request file' {
        (Select-FwRequestFile @((C 'eat_req-aaaaaaaa.txt' 5), (C 'stay_req-bbbbbbbb.txt' 1))).Name | Should -Be 'stay_req-bbbbbbbb.txt'
    }
    It 'breaks a tie on the name' {
        (Select-FwRequestFile @((C 'stay_req-bbbbbbbb.txt' 1), (C 'eat_req-cccccccc.txt' 1))).Name | Should -Be 'eat_req-cccccccc.txt'
    }
    It 'skips files already in done\ and names that are not requests' {
        (Select-FwRequestFile @((C 'eat_req-aaaaaaaa.txt' 0 $true), (C 'eat.txt' 0), (C 'do_req-dddddddd.txt' 9))).Name | Should -Be 'do_req-dddddddd.txt'
    }
    It 'returns $null when nothing qualifies' {
        Select-FwRequestFile @() | Should -BeNullOrEmpty
        Select-FwRequestFile @((C 'eat_req-aaaaaaaa.txt' 0 $true)) | Should -BeNullOrEmpty
    }
}

Describe 'Test-FwLeaseDue' {
    BeforeAll { $now = [datetime]::new(2026, 12, 15, 12, 0, 0, [DateTimeKind]::Utc) }
    It 'is due when never renewed' { Test-FwLeaseDue $null $now | Should -BeTrue }
    It 'is not due 59 minutes after a renewal' { Test-FwLeaseDue $now.AddMinutes(-59).ToString('o') $now | Should -BeFalse }
    It 'is due 60 minutes after a renewal' { Test-FwLeaseDue $now.AddMinutes(-60).ToString('o') $now | Should -BeTrue }
    It 'reads a [datetime] too' { Test-FwLeaseDue $now.AddMinutes(-10) $now | Should -BeFalse }
    It 'treats garbage as due' { Test-FwLeaseDue 'yesterday-ish' $now | Should -BeTrue }
}

Describe 'New-FwStatusBody' {
    It 'is just the status for a lease renewal' { New-FwStatusBody -Status 'accepted' | Should -BeExactly '{"status":"accepted"}' }
    It 'sends the CSV file name only, with rows' {
        $b = New-FwStatusBody -Status 'scraped' -Csv 'C:\Botsol\output\costa-rica_eat_req-1a2b3c4d_20261215-1200.csv' -Rows 37 | ConvertFrom-Json
        $b.csv | Should -BeExactly 'costa-rica_eat_req-1a2b3c4d_20261215-1200.csv'
        $b.rows | Should -Be 37
        $b.PSObject.Properties.Name | Should -Not -Contain 'error'
    }
    It 'keeps rows = 0 and cuts a long reason to 200' {
        $b = New-FwStatusBody -Status 'failed' -Rows 0 -Reason ('x' * 500) | ConvertFrom-Json
        $b.rows | Should -Be 0
        $b.error.Length | Should -Be 200
    }
}

Describe 'New-FwConfig' {
    BeforeEach { $global:FwTestLogs.Clear() }
    BeforeAll {
        $keyFile = Join-Path $TestDrive 'growthops-botsol.key'
        Set-Content -LiteralPath $keyFile -Value "  $($script:Key)  " -NoNewline
    }
    It 'is on with an https URL and a key; the URL is normalised' {
        $fw = New-FwConfig -BaseUrl 'https://growthops.spexx.cloud/api/botsol/agent/' -KeyFile $keyFile -StatePath 's' -KeywordsRoot 'k'
        $fw.BaseUrl | Should -BeExactly 'https://growthops.spexx.cloud'
        $fw.Key | Should -BeExactly $script:Key
    }
    It 'is off for a plain http URL' {
        New-FwConfig -BaseUrl 'http://growthops.spexx.cloud' -KeyFile $keyFile -StatePath 's' -KeywordsRoot 'k' | Should -BeNullOrEmpty
    }
    It 'is off without a key file' {
        New-FwConfig -BaseUrl 'https://growthops.spexx.cloud' -KeyFile (Join-Path $TestDrive 'nope.key') -StatePath 's' -KeywordsRoot 'k' | Should -BeNullOrEmpty
    }
    It 'is off for an empty key file and never logs a key' {
        $empty = Join-Path $TestDrive 'empty.key'; Set-Content -LiteralPath $empty -Value '' -NoNewline
        New-FwConfig -BaseUrl 'https://growthops.spexx.cloud' -KeyFile $empty -StatePath 's' -KeywordsRoot 'k' | Should -BeNullOrEmpty
        ($global:FwTestLogs -join "`n") | Should -Not -Match ([regex]::Escape($script:Key))
    }
}

Describe 'State file' {
    It 'round-trips entries and drops ones that are not ours' {
        $fw = New-TestFw
        Set-TestEntry $fw @{ final_rows = 12 }
        $raw = Get-Content -LiteralPath $fw.StatePath -Raw | ConvertFrom-Json
        $raw | Add-Member -NotePropertyName 'deadbeef' -NotePropertyValue ([pscustomobject]@{ id = 'x'; country = '..'; filename = 'a' })
        [IO.File]::WriteAllText($fw.StatePath, ($raw | ConvertTo-Json -Depth 5))
        $st = Read-FwState $fw.StatePath
        @($st.Keys) | Should -Be @($script:Id8)
        $st[$script:Id8].id | Should -BeExactly $script:Id
        [int]$st[$script:Id8].final_rows | Should -Be 12
    }
    It 'reads a missing or corrupt file as empty' {
        (Read-FwState (Join-Path $TestDrive 'none.json')).Count | Should -Be 0
        $bad = Join-Path $TestDrive 'bad.json'; Set-Content -LiteralPath $bad -Value '{not json'
        (Read-FwState $bad).Count | Should -Be 0
    }
}

Describe 'Get-FwQueueItem' {
    It 'picks the oldest request file in any country dir, in Get-NextQueueItem''s shape' {
        $root = Join-Path $TestDrive 'kwq'
        foreach ($d in 'bali', 'peru', 'peru/done', '_tmp') { New-Item -ItemType Directory -Path (Join-Path $root $d) -Force | Out-Null }
        Set-Content -LiteralPath (Join-Path $root 'bali/eat.txt') -Value 'x'
        Set-Content -LiteralPath (Join-Path $root 'bali/stay_req-bbbbbbbb.txt') -Value 'x'
        Set-Content -LiteralPath (Join-Path $root 'peru/do_req-aaaaaaaa.txt') -Value 'x'
        Set-Content -LiteralPath (Join-Path $root 'peru/done/do_req-aaaaaaaa.txt') -Value 'x'   # already done
        Set-Content -LiteralPath (Join-Path $root '_tmp/eat_req-cccccccc.txt') -Value 'x'       # not a country dir
        $item = Get-FwQueueItem -KeywordsRoot $root
        $item.Country | Should -Be 'bali'
        $item.FileName | Should -Be 'stay_req-bbbbbbbb.txt'
        $item.Stem | Should -Be 'stay_req-bbbbbbbb'
        $item.Variant | Should -Be 'request'
        $item.FullPath | Should -Be (Join-Path $root 'bali/stay_req-bbbbbbbb.txt')
    }
    It 'returns $null when there is no request file' {
        $root = Join-Path $TestDrive 'kwq2'; New-Item -ItemType Directory -Path (Join-Path $root 'bali') -Force | Out-Null
        Set-Content -LiteralPath (Join-Path $root 'bali/eat.txt') -Value 'x'
        Get-FwQueueItem -KeywordsRoot $root | Should -BeNullOrEmpty
    }
}

Describe 'Invoke-FwTick' {
    BeforeEach {
        $global:FwTestLogs.Clear()
        $global:FwTestCalls.Clear()
        $fw = New-TestFw
        $global:FwTestStatePath = $fw.StatePath
        $script:NextJson = $null      # GET next answer; $null = 204
        $script:PostCode = 200        # POST status answer
        Mock Invoke-WebRequest {
            Add-TestCall $Method $Uri $Headers $Body
            if ($Method -eq 'GET') {
                if ($script:NextJson) { return [pscustomobject]@{ StatusCode = 200; Content = $script:NextJson } }
                return [pscustomobject]@{ StatusCode = 204; Content = '' }
            }
            if ($script:PostCode -ge 400) { throw (New-HttpError $script:PostCode) }
            return [pscustomobject]@{ StatusCode = 200; Content = '{}' }
        }
    }

    It 'takes nothing on 204' {
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        $global:FwTestCalls.Count | Should -Be 1
        Test-Path -LiteralPath $fw.StatePath | Should -BeFalse
    }

    It 'writes the keyword file (ASCII, CRLF, no BOM), saves the request and acknowledges it' {
        $script:NextJson = (New-TestRequest | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true

        $file = Join-Path (Join-Path $fw.KeywordsRoot 'costa-rica') 'eat_req-1a2b3c4d.txt'
        $bytes = [IO.File]::ReadAllBytes($file)
        $expected = [Text.Encoding]::ASCII.GetBytes("pizza near Tamarindo Costa Rica`r`nJoe's diner (San Jose)`r`n")
        [Convert]::ToBase64String($bytes) | Should -BeExactly ([Convert]::ToBase64String($expected))

        $st = Read-FwState $fw.StatePath
        $st[$script:Id8].id | Should -BeExactly $script:Id
        $st[$script:Id8].country | Should -Be 'costa-rica'
        $st[$script:Id8].accepted_at | Should -Not -BeNullOrEmpty
        $st[$script:Id8].renewed_at | Should -Not -BeNullOrEmpty

        $global:FwTestCalls.Count | Should -Be 2
        $global:FwTestCalls[0].Uri | Should -BeExactly 'https://growthops.x.test/api/botsol/agent/next'
        $global:FwTestCalls[1].Uri | Should -BeExactly "https://growthops.x.test/api/botsol/agent/requests/$($script:Id)/status"
        $global:FwTestCalls[1].Body | Should -BeExactly '{"status":"accepted"}'
        $global:FwTestCalls[1].StateSaved | Should -BeTrue -Because 'the request is saved before it is acknowledged'
        $global:FwTestCalls | ForEach-Object { $_.Key | Should -BeExactly $script:Key }
    }

    It 'takes nothing while the agent is not starting jobs' {
        $script:NextJson = (New-TestRequest | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
        $global:FwTestCalls.Count | Should -Be 0
    }

    It 'takes nothing while a request is open (one at a time)' {
        Set-TestEntry $fw; New-TestKeywordFile $fw
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        $global:FwTestCalls.Count | Should -Be 0
    }

    It 'refuses an unsafe request: no file, reported failed' {
        $script:NextJson = (New-TestRequest @{ country = '..\..\windows' } | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        @(Get-ChildItem -LiteralPath $fw.KeywordsRoot -Recurse).Count | Should -Be 0
        (Read-FwState $fw.StatePath).Count | Should -Be 0
        $global:FwTestCalls[1].Body | Should -BeExactly '{"status":"failed","error":"refused by the agent: bad country"}'
    }

    It 'does not rewrite a re-issued request whose file is already queued' {
        New-TestKeywordFile $fw
        $script:NextJson = (New-TestRequest | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        Get-Content -LiteralPath (Join-Path (Join-Path $fw.KeywordsRoot 'costa-rica') 'eat_req-1a2b3c4d.txt') | Should -Be 'pizza'
        (Read-FwState $fw.StatePath)[$script:Id8] | Should -Not -BeNullOrEmpty
        $global:FwTestCalls[1].Body | Should -BeExactly '{"status":"accepted"}'
    }

    It 'reports a re-issued request that already finished instead of queueing it again' {
        New-TestKeywordFile $fw 'done'
        $script:NextJson = (New-TestRequest | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        Test-Path -LiteralPath (Join-Path (Join-Path $fw.KeywordsRoot 'costa-rica') 'eat_req-1a2b3c4d.txt') | Should -BeFalse
        $global:FwTestCalls[1].Body | Should -BeExactly '{"status":"scraped"}'
        (Read-FwState $fw.StatePath).Count | Should -Be 0
    }

    It 'gives up on the tick after a network failure, without throwing' {
        Mock Invoke-WebRequest { Add-TestCall $Method $Uri $Headers $Body; throw [System.Net.Http.HttpRequestException]::new('No such host is known.') }
        Set-TestEntry $fw @{ final_status = 'scraped'; final_csv = 'a.csv'; final_rows = 3 }
        { Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true } | Should -Not -Throw
        $global:FwTestCalls.Count | Should -Be 1        # the report; no GET next after it
        $fw.Down | Should -BeTrue
        (Read-FwState $fw.StatePath)[$script:Id8].final_status | Should -Be 'scraped'   # kept for the next tick
    }

    It 'never logs the key, even on errors' {
        $script:PostCode = 500
        $script:NextJson = (New-TestRequest | ConvertTo-Json -Compress)
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $true
        $global:FwTestLogs.Count | Should -BeGreaterThan 0
        ($global:FwTestLogs -join "`n") | Should -Not -Match ([regex]::Escape($script:Key))
    }

    Context 'lease' {
        BeforeEach { New-TestKeywordFile $fw }
        It 'renews the running request after an hour' {
            Set-TestEntry $fw @{ renewed_at = (Get-Date).ToUniversalTime().AddMinutes(-61).ToString('o') }
            $qs = [pscustomobject]@{ current_source_file = 'eat_req-1a2b3c4d.txt'; started_at = (Get-Date).ToUniversalTime().AddHours(-2).ToString('o') }
            Invoke-FwTick -Fw $fw -QueueState $qs -AllowNew $true
            $global:FwTestCalls.Count | Should -Be 1
            $global:FwTestCalls[0].Body | Should -BeExactly '{"status":"accepted"}'
            (Test-FwLeaseDue (Read-FwState $fw.StatePath)[$script:Id8].renewed_at (Get-Date).ToUniversalTime()) | Should -BeFalse
        }
        It 'does not renew within the hour' {
            Set-TestEntry $fw @{ renewed_at = (Get-Date).ToUniversalTime().AddMinutes(-20).ToString('o') }
            $qs = [pscustomobject]@{ current_source_file = 'eat_req-1a2b3c4d.txt'; started_at = (Get-Date).ToUniversalTime().ToString('o') }
            Invoke-FwTick -Fw $fw -QueueState $qs -AllowNew $true
            $global:FwTestCalls.Count | Should -Be 0
        }
        It 'does not renew a request that is not the running job' {
            Set-TestEntry $fw
            $qs = [pscustomobject]@{ current_source_file = 'eat.txt'; started_at = (Get-Date).ToUniversalTime().ToString('o') }
            Invoke-FwTick -Fw $fw -QueueState $qs -AllowNew $true
            $global:FwTestCalls.Count | Should -Be 0
        }
        It 'stops renewing after 24 h of run time' {
            Set-TestEntry $fw
            $qs = [pscustomobject]@{ current_source_file = 'eat_req-1a2b3c4d.txt'; started_at = (Get-Date).ToUniversalTime().AddHours(-25).ToString('o') }
            Invoke-FwTick -Fw $fw -QueueState $qs -AllowNew $true
            $global:FwTestCalls.Count | Should -Be 0
            ($global:FwTestLogs -join "`n") | Should -Match 'has run 24 h'
        }
    }

    Context 'reconcile' {
        It 'reports <want> when the file went to <sub>' -TestCases @(
            @{ sub = 'done';       want = '{"status":"scraped"}' }
            @{ sub = 'skipped';    want = '{"status":"failed","error":"stopped by the agent"}' }
            @{ sub = 'quarantine'; want = '{"status":"failed","error":"stopped by the agent"}' }
            @{ sub = '';           want = '{"status":"failed","error":"keyword file missing"}' }
        ) {
            Set-TestEntry $fw
            if ($sub) { New-TestKeywordFile $fw $sub }
            Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
            $global:FwTestCalls[0].Body | Should -BeExactly $want
            (Read-FwState $fw.StatePath).Count | Should -Be 0
        }
    }

    Context 'saved reports' {
        It 'keeps a report GrowthOps did not take (5xx) and sends it on a later tick' {
            Set-TestEntry $fw @{ final_status = 'scraped'; final_csv = 'x.csv'; final_rows = 5 }
            $script:PostCode = 503
            Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
            (Read-FwState $fw.StatePath).ContainsKey($script:Id8) | Should -BeTrue
            $fw.Down = $false; $script:PostCode = 200
            Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
            (Read-FwState $fw.StatePath).Count | Should -Be 0
            $global:FwTestCalls[1].Body | Should -BeExactly '{"status":"scraped","csv":"x.csv","rows":5}'
        }
        It 'drops a report GrowthOps refuses (409)' {
            Set-TestEntry $fw @{ final_status = 'scraped' }
            $script:PostCode = 409
            Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
            (Read-FwState $fw.StatePath).Count | Should -Be 0
            $fw.Down | Should -BeFalse
        }
    }
}

Describe 'Complete-FwRequest' {
    BeforeEach {
        $global:FwTestLogs.Clear()
        $global:FwTestCalls.Clear()
        $fw = New-TestFw
        $script:PostCode = 200
        Mock Invoke-WebRequest {
            Add-TestCall $Method $Uri $Headers $Body
            if ($script:PostCode -ge 400) { throw (New-HttpError $script:PostCode) }
            return [pscustomobject]@{ StatusCode = 200; Content = '{}' }
        }
    }
    It 'ignores a file that is not a request' {
        Set-TestEntry $fw
        Complete-FwRequest -Fw $fw -SourceFile 'eat.txt' -Status 'scraped' -Csv 'a.csv' -Rows 1
        $global:FwTestCalls.Count | Should -Be 0
    }
    It 'reports scraped with the CSV name and rows, then forgets the request' {
        Set-TestEntry $fw
        Complete-FwRequest -Fw $fw -SourceFile 'eat_req-1a2b3c4d.txt' -Status 'scraped' -Csv 'C:\Botsol\output\costa-rica_eat_req-1a2b3c4d_20261215-1200.csv' -Rows 42
        $global:FwTestCalls[0].Body | Should -BeExactly '{"status":"scraped","csv":"costa-rica_eat_req-1a2b3c4d_20261215-1200.csv","rows":42}'
        (Read-FwState $fw.StatePath).Count | Should -Be 0
    }
    It 'reports failed with the reason' {
        Set-TestEntry $fw
        Complete-FwRequest -Fw $fw -SourceFile 'eat_req-1a2b3c4d.txt' -Status 'failed' -Reason 'zero rows (consent wall?)'
        $global:FwTestCalls[0].Body | Should -BeExactly '{"status":"failed","error":"zero rows (consent wall?)"}'
    }
    It 'saves the report when GrowthOps is down, and the next tick sends it' {
        Set-TestEntry $fw
        $script:PostCode = 502
        Complete-FwRequest -Fw $fw -SourceFile 'eat_req-1a2b3c4d.txt' -Status 'scraped' -Csv 'a.csv' -Rows 7
        $e = (Read-FwState $fw.StatePath)[$script:Id8]
        $e.final_status | Should -Be 'scraped'
        $e.final_csv | Should -Be 'a.csv'
        $fw.Down = $false; $script:PostCode = 200
        Invoke-FwTick -Fw $fw -QueueState $null -AllowNew $false
        $global:FwTestCalls[-1].Body | Should -BeExactly '{"status":"scraped","csv":"a.csv","rows":7}'
        (Read-FwState $fw.StatePath).Count | Should -Be 0
    }
    It 'warns and sends nothing for a request it never saved' {
        Complete-FwRequest -Fw $fw -SourceFile 'eat_req-1a2b3c4d.txt' -Status 'scraped'
        $global:FwTestCalls.Count | Should -Be 0
        ($global:FwTestLogs -join "`n") | Should -Match 'not in the state file'
    }
}

Describe 'botsol-agent.ps1 wiring' {
    # The agent itself needs Windows UIA, so it is parse-checked here and its calls into
    # botsol-requests.ps1 are checked against the functions' real parameters.
    It 'parses with no errors, and so does the module' {
        foreach ($f in 'botsol-agent.ps1', 'botsol-requests.ps1') {
            $errors = $null
            [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $script:Scripts $f), [ref]$null, [ref]$errors) | Out-Null
            $errors.Count | Should -Be 0 -Because $f
        }
    }
    It 'calls every Fw function and Report-FlywheelResult with parameters they declare' {
        $defs = @{}
        foreach ($f in 'botsol-agent.ps1', 'botsol-requests.ps1') {
            $ast = [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $script:Scripts $f), [ref]$null, [ref]$null)
            foreach ($fn in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] }, $true)) {
                if ($fn.Name -like '*-Fw*' -or $fn.Name -eq 'Report-FlywheelResult') {
                    $defs[$fn.Name] = @($fn.Body.ParamBlock.Parameters | ForEach-Object { $_.Name.VariablePath.UserPath })
                }
            }
        }
        $agent = [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $script:Scripts 'botsol-agent.ps1'), [ref]$null, [ref]$null)
        $calls = @($agent.FindAll({ param($n) $n -is [System.Management.Automation.Language.CommandAst] }, $true) |
            Where-Object { $_.GetCommandName() -and $defs.ContainsKey($_.GetCommandName()) })
        # New-FwConfig, Invoke-FwTick, Get-FwQueueItem, Get-FwRequestId8 (zero-rows halt),
        # Complete-FwRequest (in Report-FlywheelResult), Report-FlywheelResult x4
        # (Abandon-CurrentRun, HUNG skip, DONE success, file-select quarantine).
        $calls.Count | Should -Be 9
        foreach ($c in $calls) {
            foreach ($p in @($c.CommandElements | Where-Object { $_ -is [System.Management.Automation.Language.CommandParameterAst] })) {
                $defs[$c.GetCommandName()] | Should -Contain $p.ParameterName -Because "$($c.GetCommandName()) at line $($c.Extent.StartLineNumber)"
            }
        }
    }
}
