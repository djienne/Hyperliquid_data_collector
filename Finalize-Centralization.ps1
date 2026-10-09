# Retire temporary archive bridges only after a completed UTC day and real reader checks.
# -Watch retries once per completed day. It never starts a live trading service.
param([string]$Date, [switch]$Watch, [switch]$CheckOnly)
$ErrorActionPreference = 'Stop'
$hubRoot = $PSScriptRoot
$fleetRoot = Split-Path $hubRoot -Parent
$carteaRoot = Join-Path $fleetRoot 'Cartea-Jaimungal_MARKET_MAKING_FREQTRADE'
$avellaRoot = Join-Path $fleetRoot 'AVELLANEDA_MARKET_MAKING_FREQTRADE'
$receipt = Join-Path $hubRoot 'data/centralization-complete.json'
$utf8 = New-Object System.Text.UTF8Encoding($false)

function Invoke-Compose([string]$Directory, [string[]]$Arguments, [string]$Log) {
    Push-Location $Directory
    try {
        # Windows PowerShell treats Docker's progress on stderr as error records.
        $saved = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        & docker compose @Arguments 1> $Log 2> "$Log.stderr"
        $code = $LASTEXITCODE
        $ErrorActionPreference = $saved
        if ($code -ne 0) { throw "Compose failed ($code); see $Log and $Log.stderr" }
    } finally { Pop-Location }
}

function Rewrite-Exact([string]$Path, [string]$Before, [string]$After) {
    $content = [IO.File]::ReadAllText($Path)
    if ($content.Contains($After)) { return }
    if ($content.Split(@($Before), [StringSplitOptions]::None).Count -ne 2) {
        throw "Expected exactly one migration target in $Path; file left unchanged"
    }
    $backup = Join-Path $hubRoot ('data/cutover-backups/' + (Split-Path (Split-Path $Path -Parent) -Leaf) + '-' + (Split-Path $Path -Leaf))
    if (-not (Test-Path -LiteralPath $backup)) { Copy-Item -LiteralPath $Path -Destination $backup }
    [IO.File]::WriteAllText("$Path.central-tmp", $content.Replace($Before, $After), $utf8)
    Move-Item -LiteralPath "$Path.central-tmp" -Destination $Path -Force
}

function Complete-Cutover([string]$Day) {
    $logRoot = Join-Path $hubRoot "data/acceptance-$Day"
    New-Item -ItemType Directory -Force $logRoot, (Join-Path $hubRoot 'data/cutover-backups') | Out-Null
    # Use the mounted checker so new audit fixes do not require restarting capture.
    Invoke-Compose $hubRoot @('-f','compose.hub.yml','run','--rm','--no-deps','--entrypoint','python','hub-check',
        'verify.py','--origin','http://hyperliquid-data-hub:8766','--root','/data','--full-day',$Day,'--probe-seconds','35') "$logRoot/audit.json"
    if ($CheckOnly) { return }
    $avellaArgs = @('-p','avellaneda-paper','-f','docker-compose.yml','-f','compose.paper.yml','-f','compose.central.yml')
    Invoke-Compose $avellaRoot ($avellaArgs + @('run','--rm','--no-deps','--entrypoint','python','hl-params',
        '/freqtrade/scripts/calculate_avellaneda_parameters.py','--output-dir','/freqtrade/params/central-diagnostics')) "$logRoot/avellaneda.json"
    $parameters = Get-ChildItem (Join-Path $avellaRoot 'runtime/paper/params/central-diagnostics/avellaneda_parameters_*.json') |
        Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
    if (-not $parameters -or -not (Get-Content -Raw $parameters.FullName | ConvertFrom-Json).data_valid) {
        throw 'Avellaneda canonical data check failed; archive bridges retained'
    }
    Invoke-Compose $carteaRoot @('-f','docker-compose.yml','-f','compose.central.yml','run','--rm','--no-deps',
        '-v',"${logRoot}/cashcat-run:/opt/mm/run",
        'mm-grid-dryrun','--config','/opt/mm/config/cashcat_dryrun_realistic.toml','calibrate') "$logRoot/cashcat.json"

    # Persist the accepted reader paths in the default files used after a reboot.
    Rewrite-Exact (Join-Path $carteaRoot 'docker-compose.yml') './scripts/HL_data:/opt/scripts/HL_data:ro' '../HYPERLIQUID_DATA/data/hub:/opt/scripts/HL_data:ro'
    Rewrite-Exact (Join-Path $avellaRoot 'docker-compose.yml') 'HL_DATA_LOC: /freqtrade/market-data' "HL_DATA_LOC: /freqtrade/central-data`n      PYTHONPATH: /opt/hl-reader"
    Rewrite-Exact (Join-Path $avellaRoot 'docker-compose.yml') '- ./runtime/main/market-data:/freqtrade/market-data:ro' "- ../HYPERLIQUID_DATA/data/hub:/freqtrade/central-data:ro`n      - ../HYPERLIQUID_DATA/hub:/opt/hl-reader:ro"
    Rewrite-Exact (Join-Path $avellaRoot 'compose.paper.yml') '- ./runtime/paper/market-data:/freqtrade/market-data:ro' '- ../HYPERLIQUID_DATA/data/hub:/freqtrade/central-data:ro'
    foreach ($service in @('hl-collector','hl-cashcat-collector','hl-l2-collector')) {
        Rewrite-Exact (Join-Path $hubRoot 'docker-compose.yml') "  ${service}:" "  ${service}:`n    profiles: [legacy-archive]"
    }
    Rewrite-Exact (Join-Path $avellaRoot 'docker-compose.yml') '  hl-collector:' "  hl-collector:`n    profiles: [legacy-archive]"
    Invoke-Compose $carteaRoot @('up','-d','--no-build','mm-grid-dryrun') "$logRoot/cashcat-cutover.txt"
    Invoke-Compose $avellaRoot @('-p','avellaneda-paper','-f','docker-compose.yml','-f','compose.paper.yml','up','-d','--no-build','hl-params') "$logRoot/avellaneda-cutover.txt"
    Invoke-Compose $avellaRoot @('-p','avellaneda-paper','-f','docker-compose.yml','-f','compose.paper.yml','stop','hl-collector') "$logRoot/avellaneda-stop.txt"
    Invoke-Compose $hubRoot @('stop','hl-collector','hl-cashcat-collector','hl-l2-collector') "$logRoot/bridges-stop.txt"
    [IO.File]::WriteAllText($receipt, (@{date=$Day; completed_utc=[DateTime]::UtcNow.ToString('o'); evidence=$logRoot} | ConvertTo-Json), $utf8)
}

$lastAttempt = ''
do {
    if (Test-Path -LiteralPath $receipt) { Write-Output "Already completed: $receipt"; break }
    $day = if ($Date) { $Date } else { [DateTime]::UtcNow.Date.AddDays(-1).ToString('yyyy-MM-dd') }
    $publicationGrace = $Date -or [DateTime]::UtcNow.TimeOfDay.TotalMinutes -ge 5
    if ($publicationGrace -and $day -ge '2026-10-02' -and $day -ne $lastAttempt) {
        try {
            Complete-Cutover $day
            Write-Output "Acceptance passed for $day (check only: $CheckOnly)"
            break
        } catch {
            $reason = "$(Get-Date -Format o) $day : $($_.Exception.Message)"
            Write-Output $reason
            [IO.File]::WriteAllText((Join-Path $hubRoot 'data/centralization-pending.txt'), $reason, $utf8)
            if (-not $Watch) { throw }
        }
        $lastAttempt = $day
    } elseif (-not $Watch) { throw 'The first full capture day is 2026-10-02; it must finish before acceptance' }
    if ($Watch) { Start-Sleep -Seconds 60 }
} while ($Watch)
