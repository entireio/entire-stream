# End-to-end check of entire-stream's self-update (internal/selfupdate) on
# Windows, with a local build of the entire CLI and a mock release host:
# nothing is published and nothing outside a temporary directory is touched,
# except entire-stream's self-update state in %LOCALAPPDATA%\entire-stream,
# which is backed up and restored. The same steps as run.sh.
#
#   powershell -ExecutionPolicy Bypass -File scripts\selfupdate-e2e\run.ps1 [-CliSrc path\to\entire-cli-checkout] [-Keep]
#
# The CLI checkout defaults to $env:ENTIRE_CLI_SRC, then ..\cli\cli. It must
# include entireio/cli#3074 (replacing a running plugin .exe), which step 5
# exercises: the upgrade runs while the entire-stream that started it does.
param(
    [string]$CliSrc = $env:ENTIRE_CLI_SRC,
    [switch]$Keep
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$streamSrc = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
if (-not $CliSrc) { $CliSrc = Join-Path $streamSrc '..\cli\cli' }
$CliSrc = (Resolve-Path $CliSrc).Path
$work = Join-Path ([IO.Path]::GetTempPath()) ("selfupdate-e2e." + [IO.Path]::GetRandomFileName())
New-Item -ItemType Directory -Path $work | Out-Null
$goarch = (& go env GOARCH).Trim()
$versionVar = 'github.com/entireio/entire-stream/internal/stream/agentrun.version'
$state = Join-Path $env:LOCALAPPDATA 'entire-stream'
$stamp = Join-Path $state 'self-update.stamp'
$log = Join-Path $state 'self-update.log'
$entire = Join-Path $work 'bin\entire.exe'
$serverProc = $null

function Step($msg) { Write-Host "`n== $msg" }
function Pass($msg) { Write-Host "PASS: $msg" }
function Fail($msg) {
    Write-Host "FAIL: $msg" -ForegroundColor Red
    if (Test-Path $log) { Write-Host '--- self-update.log'; Get-Content $log | Write-Host }
    throw "FAIL: $msg"
}
# Native runs a native command and fails on a non-zero exit.
# A simple function (no param block), so -o and the like reach the command.
function Native {
    $exe, $rest = $args
    & $exe @rest
    if ($LASTEXITCODE -ne 0) { throw "$exe $($rest -join ' ') exited $LASTEXITCODE" }
}
function Quote($s) { '"' + $s + '"' }

# RunStream is `entire stream claude` in a scratch checkout, waited for or
# not; its stderr goes to $work\stderr. Its result doesn't matter (no ingest
# here), only that it ran: the self-update runs before it does anything.
function RunStream([switch]$NoWait) {
    $p = Start-Process -FilePath $entire -ArgumentList 'stream', 'claude' -WorkingDirectory $checkout `
        -RedirectStandardError (Join-Path $work 'stderr') -RedirectStandardOutput (Join-Path $work 'stdout') `
        -NoNewWindow -PassThru
    if (-not $NoWait) { $p.WaitForExit() }
    $p
}
function InstalledVersion { ((& $entire stream version) -split ' ')[1] }
function Stderr { Get-Content -Raw -Encoding UTF8 (Join-Path $work 'stderr') }

$backup = Join-Path $work 'state-backup'
try {
    if (Test-Path $state) { Move-Item $state $backup }

    Step "build the entire CLI ($CliSrc) and the helpers into $work\bin"
    Push-Location $CliSrc
    try { Native go build -o $entire ./cmd/entire } finally { Pop-Location }
    Push-Location $streamSrc
    try {
        Native go build -o (Join-Path $work 'bin\claude.exe') ./scripts/selfupdate-e2e/testdata/helper.go
        Native go build -o (Join-Path $work 'serve.exe') ./scripts/selfupdate-e2e/testdata/helper.go
    } finally { Pop-Location }

    # Our CLI first on PATH (the self-update finds `entire` there), plugins
    # in the work directory, file:// plugin remotes allowed (the upgrade
    # inherits this environment), and no update check of the CLI itself.
    $env:PATH = (Join-Path $work 'bin') + ';' + $env:PATH
    $env:ENTIRE_PLUGIN_DIR = Join-Path $work 'plugins'
    $env:ENTIRE_TEST_ALLOW_FILE_REMOTES = '1'
    $env:ENTIRE_NO_AUTO_UPDATE = '1'
    $env:FAKE_CLAUDE_SECONDS = '20'

    Step 'start the mock release host'
    $releases = Join-Path $work 'releases'
    $portFile = Join-Path $work 'port'
    New-Item -ItemType Directory -Path $releases | Out-Null
    $serverProc = Start-Process -FilePath (Join-Path $work 'serve.exe') -ArgumentList (Quote $releases), (Quote $portFile) -NoNewWindow -PassThru
    for ($i = 0; $i -lt 50 -and -not (Test-Path $portFile); $i++) { Start-Sleep -Milliseconds 100 }
    if (-not (Test-Path $portFile)) { Fail 'release host did not start' }
    Start-Sleep -Milliseconds 100
    $port = (Get-Content -Raw $portFile).Trim()
    Write-Host "http://127.0.0.1:$port/"

    # The runs stream to that host, not to Entire: a stand-in login (`entire
    # auth token` prints ENTIRE_TOKEN; nothing verifies it here), the API and
    # a repo ID, so a run starts its agent without a login and the upgrade
    # can land while it is running.
    function B64Url($s) { [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($s)).TrimEnd('=').Replace('+', '-').Replace('/', '_') }
    $env:ENTIRE_TOKEN = (B64Url '{"alg":"RS256","typ":"JWT"}') + '.' + (B64Url '{"aud":["https://entire.io"],"sub":"selfupdate-e2e","exp":4102444800}') + '.eA'
    $env:ENTIRE_STREAM_API = "http://127.0.0.1:$port"
    $env:ENTIRE_STREAM_REPO_ID = '01ARZ3NDEKTSV4RRFFQ69G5FAV'

    $repo = Join-Path $work 'repo'
    Native git init -q $repo
    Native git -C $repo config user.email e2e@example.invalid
    Native git -C $repo config user.name selfupdate-e2e
    # Throwaway repos: no signing (it may prompt, or fail without its agent).
    Native git -C $repo config commit.gpgsign false
    Native git -C $repo config tag.gpgsign false
    $meta = (Get-Content -Raw (Join-Path $streamSrc 'entire-plugin.yml')).TrimEnd() + "`ndownload_url: `"http://127.0.0.1:$port/{tag}/{asset}`"`n"
    [IO.File]::WriteAllText((Join-Path $repo 'entire-plugin.yml'), $meta)
    Native git -C $repo add entire-plugin.yml
    Native git -C $repo commit -q -m 'mock entire-stream'
    $repoUrl = 'file:///' + ($repo -replace '\\', '/')

    # Release builds entire-stream stamped $v, publishes it as goreleaser
    # would (zip + checksums.txt) and tags the mock repo.
    function Release($v) {
        $dir = Join-Path $releases "v$v"
        $stage = Join-Path $work "stage-$v"
        New-Item -ItemType Directory -Path $dir, $stage | Out-Null
        $env:CGO_ENABLED = '0'
        Push-Location $streamSrc
        try { Native go build -trimpath -ldflags "-X $versionVar=$v" -o (Join-Path $stage 'entire-stream.exe') ./cmd/entire-stream } finally { Pop-Location }
        Remove-Item Env:CGO_ENABLED
        $archive = "entire-stream_${v}_windows_${goarch}.zip"
        Compress-Archive -Path (Join-Path $stage 'entire-stream.exe') -DestinationPath (Join-Path $dir $archive)
        $hash = (Get-FileHash -Algorithm SHA256 (Join-Path $dir $archive)).Hash.ToLower()
        [IO.File]::WriteAllText((Join-Path $dir 'checksums.txt'), "$hash  $archive`n")
        Native git -C $repo tag "v$v"
        Write-Host "released v$v"
    }

    $checkout = Join-Path $work 'checkout'
    Native git init -q $checkout
    Native git -C $checkout -c user.email=e2e@example.invalid -c user.name=e2e -c commit.gpgsign=false commit -q --allow-empty -m init

    Step '1. publish v0.0.1 and install it from the mock repo'
    Release '0.0.1'
    Native $entire plugin install $repoUrl --yes
    if ((InstalledVersion) -ne '0.0.1') { Fail "installed version is $(InstalledVersion), want 0.0.1" }
    Pass "installed entire-stream 0.0.1 ($((& $entire plugin list) -match 'stream'))"

    Step "2. version, list and -h don't self-update"
    & $entire stream version | Out-Null
    Push-Location $checkout
    # Their results don't matter; stderr is caught so that Windows
    # PowerShell doesn't turn it into a terminating error.
    try { try { & $entire stream list *> $null } catch {}; try { & $entire stream claude -h *> $null } catch {} } finally { Pop-Location }
    if (Test-Path $stamp) { Fail 'a non-agent command stamped a self-update' }
    Pass 'no stamp'

    Step '3. a run saves the self-update state and checks for a release'
    RunStream | Out-Null
    if (-not (Test-Path $stamp)) { Fail "no $stamp" }
    $last = (Get-Content -Raw (Join-Path $state 'last-run-version')).Trim()
    if ($last -ne '0.0.1') { Fail "last-run-version is $last" }
    for ($i = 0; $i -lt 60 -and -not ((Test-Path $log) -and (Select-String -Quiet -Path $log -Pattern 'up to date')); $i++) { Start-Sleep 1 }
    if (-not (Select-String -Quiet -Path $log -Pattern 'up to date')) { Fail 'the upgrade did not report up to date' }
    Pass "state saved in ${state}: $((Get-ChildItem $state).Name -join ' ')"
    Write-Host "self-update.log: $(Get-Content -Raw $log)"

    Step '4. publish v0.0.2; within the hour a run does not upgrade'
    Release '0.0.2'
    $before = (Get-Item $stamp).LastWriteTimeUtc
    RunStream | Out-Null
    Start-Sleep 3
    if ((Get-Item $stamp).LastWriteTimeUtc -ne $before) { Fail 'the stamp moved within the hour' }
    if ((InstalledVersion) -ne '0.0.1') { Fail 'upgraded within the hour' }
    Pass 'still 0.0.1, stamp unchanged'

    Step '5. an hour later a run upgrades the plugin, while it is running'
    (Get-Item $stamp).LastWriteTime = Get-Date '2020-01-01'
    $run = RunStream -NoWait
    $upgraded = $false
    for ($i = 0; $i -lt 60; $i++) {
        if ((InstalledVersion) -eq '0.0.2') { $upgraded = $true; break }
        Start-Sleep 1
    }
    $running = -not $run.HasExited
    $run.WaitForExit()
    if (-not $upgraded) { Fail 'not upgraded to 0.0.2 within 60s' }
    if (-not $running) { Fail "the run had ended before the upgrade landed; its stderr: $(Stderr)" }
    Pass 'upgraded to 0.0.2 while the run that started it was still running'
    Write-Host "self-update.log: $(Get-Content -Raw $log)"

    Step '6. the next run says it was updated, once'
    RunStream | Out-Null
    $note = 'entire-stream updated 0\.0\.1 \S+ 0\.0\.2'
    if ((Stderr) -notmatch $note) { Fail "no update note; stderr: $(Stderr)" }
    Pass $Matches[0]
    RunStream | Out-Null
    if ((Stderr) -match 'entire-stream updated') { Fail 'the update note was repeated' }
    Pass 'not repeated'

    Write-Host "`nALL PASSED" -ForegroundColor Green
}
finally {
    if ($serverProc -and -not $serverProc.HasExited) { Stop-Process -Id $serverProc.Id -Force }
    if (Test-Path $state) { Remove-Item -Recurse -Force $state }
    if (Test-Path $backup) { Move-Item $backup $state }
    if ($Keep) { Write-Host "work directory kept: $work" } else { Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue }
}
