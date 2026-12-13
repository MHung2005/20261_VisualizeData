<#
.SYNOPSIS
    Chay tron luong du lieu Olist E-Commerce End-to-End de demo cap nhat du lieu moi vao ClickHouse -> Reload Power BI.

.DESCRIPTION
    Luong thuc thi:
      1. Kiem tra file .env va dong bo khoa LAKE_READER_SECRET_KEY <-> SOURCE_S3_SECRET_KEY.
      2. Khoi dong ha tang Docker (hosting_server + olist-lakehouse) va cho healthy.
      3. Seed bang tham chieu & tao events.parquet (idempotent, chi chay khi can).
      4. Chup trang thai ClickHouse TRUOС khi nap du lieu moi (de so sanh).
      5. Day du lieu OLTP den moc thoi gian ao (-Until) bang Simulator.
      6. Unpause & kich hoat Airflow DAGs:
         - ingest_reference_snapshot (neu chua bo qua)
         - ingest_oltp_to_landing (incremental OLTP -> MinIO Landing)
         - etl_lakehouse_medallion (Bronze -> Silver 3NF + Quarantine -> Gold Market/Seller -> ClickHouse)
           (hoac chay truc tiep qua run_lakehouse.bat neu truyen -DirectLakehouse)
      7. Chay stage ML Forecast + nap ClickHouse (olist_gold.monthly_forecast) voi cutoff tu dong khop du lieu.
      8. In bang so sanh TRUOС vs SAU tren ClickHouse -> San sang bam Refresh tren Power BI!

.EXAMPLE
    # Lan 1 (Baseline): Nap du lieu den het thang 03/2018 -> Mo Power BI bam Refresh
    .\run_full_pipeline.ps1 -Until 2018-04-01

.EXAMPLE
    # Lan 2 (Demo du lieu moi): Day them don hang den het thang 06/2018 -> Bam Refresh tren Power BI de thay du lieu moi
    .\run_full_pipeline.ps1 -Until 2018-07-01

.EXAMPLE
    # Chay full toan bo du lieu den het thang 08/2018 (mac dinh)
    .\run_full_pipeline.ps1

.EXAMPLE
    # Chay nhanh khi ha tang Docker da bat san, khong can snapshot bang tham chieu lai
    .\run_full_pipeline.ps1 -Until 2018-09-01 -SkipInfra -SkipRefSnapshot
#>

[CmdletBinding()]
param(
    # Moc thoi gian ao (ISO YYYY-MM-DD hoac YYYY-MM-DDTHH:MM:SS) de Simulator day du lieu vao OLTP.
    # Goi y demo 2 buoc: Lan 1 dung 2018-04-01 (het T3/2018), Lan 2 dung 2018-07-01 hoac 2018-09-01.
    [string]$Until = "2018-09-01",

    # Tuy chon ghi de cutoff cho ML Forecast (YYYY-MM-DD, phai la ngay cuoi thang). De trong = tu dong tinh.
    [string]$ForecastMaxOrigin = "",

    # Bo qua buoc docker compose up (dung khi cac container da chay san de demo nhanh hon).
    [switch]$SkipInfra,

    # Bo qua buoc snapshot bang tham chieu (products, sellers, geolocation, category) khi chay lan 2+.
    [switch]$SkipRefSnapshot,

    # Bo qua buoc chay ML Forecast (chi chay Bronze -> Silver -> Gold -> ClickHouse Market/Seller).
    [switch]$SkipForecast,

    # Chay Lakehouse ETL truc tiep qua run_lakehouse.bat thay vi goi qua Airflow DAG etl_lakehouse_medallion.
    [switch]$DirectLakehouse,

    # Reset sach hosting_server (docker compose down -v: OLTP + MinIO Landing + Airflow watermarks)
    # va chay Bronze o che do overwrite de bat dau lai tu dau cho kich ban demo.
    [switch]$Fresh,

    # Thoi gian cho toi da (giay) cho moi Airflow DAG run.
    [int]$DagTimeoutSec = 2400
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RootDir      = Split-Path -Parent $MyInvocation.MyCommand.Path
$HostingDir   = Join-Path $RootDir "hosting_server"
$LakehouseDir = Join-Path $RootDir "olist-lakehouse"
$HostingEnv   = Join-Path $HostingDir ".env"
$LakehouseEnv = Join-Path $LakehouseDir "infrastructure\.env"
$EventsFile   = Join-Path $HostingDir "source\events.parquet"
$AirflowUrl   = "http://127.0.0.1:8080"

# ==============================================================================
# Helper functions
# ==============================================================================

function Write-Step([string]$Message) {
    Write-Host ""
    Write-Host "======================================================================" -ForegroundColor Cyan
    Write-Host "  $Message" -ForegroundColor Cyan
    Write-Host "======================================================================" -ForegroundColor Cyan
}

function Write-Ok([string]$Message) {
    Write-Host "[OK] $Message" -ForegroundColor Green
}

function Write-Warn([string]$Message) {
    Write-Host "[WARN] $Message" -ForegroundColor Yellow
}

function Read-DotEnv([string]$Path) {
    $map = @{}
    if (-not (Test-Path $Path)) { return $map }
    foreach ($line in Get-Content $Path) {
        $trimmed = $line.Trim()
        if ($trimmed -eq "" -or $trimmed.StartsWith("#")) { continue }
        $idx = $trimmed.IndexOf("=")
        if ($idx -lt 1) { continue }
        $k = $trimmed.Substring(0, $idx).Trim()
        $v = $trimmed.Substring($idx + 1).Trim()
        if (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'"))) {
            $v = $v.Substring(1, $v.Length - 2)
        }
        $map[$k] = $v
    }
    return $map
}

function Assert-LastExit([string]$Context) {
    if ($LASTEXITCODE -ne 0) {
        throw "$Context that bai (exit code = $LASTEXITCODE)."
    }
}

function Wait-DockerContainer([string]$Name, [int]$MaxRetries = 60, [int]$DelaySec = 5) {
    for ($i = 1; $i -le $MaxRetries; $i++) {
        $status = (& docker inspect --format "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}" $Name 2>$null)
        if ($LASTEXITCODE -eq 0 -and ($status -eq "healthy" -or $status -eq "running")) {
            Write-Ok "Container $Name : $status"
            return
        }
        Start-Sleep -Seconds $DelaySec
    }
    throw "Qua thoi gian cho container '$Name' healthy (status cuoi: '$status')."
}

function Wait-AirflowWeb([string]$BaseUrl, [int]$MaxRetries = 60, [int]$DelaySec = 5) {
    for ($i = 1; $i -le $MaxRetries; $i++) {
        try {
            $resp = Invoke-RestMethod -Uri "$BaseUrl/health" -Method Get -TimeoutSec 5
            if ($resp.metadatabase.status -eq "healthy") {
                Write-Ok "Airflow Webserver & Scheduler san sang tai $BaseUrl"
                return
            }
        } catch {
            # Webserver dang khoi dong
        }
        Start-Sleep -Seconds $DelaySec
    }
    throw "Qua thoi gian cho Airflow Webserver tai $BaseUrl."
}

function Get-AirflowHeaders([string]$User, [string]$Password) {
    $raw = [System.Text.Encoding]::UTF8.GetBytes("${User}:${Password}")
    $b64 = [System.Convert]::ToBase64String($raw)
    return @{
        "Authorization" = "Basic $b64"
        "Content-Type"  = "application/json"
    }
}

function Wait-AirflowDagParsed([string]$BaseUrl, [hashtable]$Headers, [string]$DagId, [int]$MaxRetries = 40) {
    for ($i = 1; $i -le $MaxRetries; $i++) {
        try {
            $null = Invoke-RestMethod -Uri "$BaseUrl/api/v1/dags/$DagId" -Headers $Headers -Method Get -TimeoutSec 10
            return
        } catch {
            Start-Sleep -Seconds 3
        }
    }
    throw "Khong tim thay DAG '$DagId' tren Airflow sau khi cho parse."
}

function Invoke-AirflowDagAndWait(
    [string]$BaseUrl,
    [hashtable]$Headers,
    [string]$DagId,
    [hashtable]$Conf = @{},
    [int]$TimeoutSec = 2400
) {
    Wait-AirflowDagParsed -BaseUrl $BaseUrl -Headers $Headers -DagId $DagId

    # Unpause DAG neu dang pause
    $patchBody = '{"is_paused": false}'
    $null = Invoke-RestMethod -Uri "$BaseUrl/api/v1/dags/$DagId" -Headers $Headers -Method Patch -Body $patchBody -TimeoutSec 15

    $runId = "demo_$(Get-Date -Format 'yyyyMMddTHHmmss')_$([guid]::NewGuid().ToString('N').Substring(0,6))"
    $payload = @{
        dag_run_id = $runId
        conf       = $Conf
    } | ConvertTo-Json -Depth 5 -Compress

    Write-Host "  -> Trigger DAG '$DagId' (run_id=$runId) ..." -ForegroundColor White
    $null = Invoke-RestMethod -Uri "$BaseUrl/api/v1/dags/$DagId/dagRuns" -Headers $Headers -Method Post -Body $payload -TimeoutSec 30

    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $lastState = ""
    while ($true) {
        $run = Invoke-RestMethod -Uri "$BaseUrl/api/v1/dags/$DagId/dagRuns/$runId" -Headers $Headers -Method Get -TimeoutSec 15
        $state = [string]$run.state
        if ($state -ne $lastState) {
            Write-Host ("     [{0:mm\:ss}] {1} -> {2}" -f $sw.Elapsed, $DagId, $state) -ForegroundColor Gray
            $lastState = $state
        }
        if ($state -eq "success") {
            Write-Ok "DAG '$DagId' hoan thanh sau $([math]::Round($sw.Elapsed.TotalSeconds, 1))s"
            return
        }
        if ($state -eq "failed") {
            throw "DAG '$DagId' (run_id=$runId) bi FAILED! Xem chi tiet tai $BaseUrl/dags/$DagId/grid"
        }
        if ($sw.Elapsed.TotalSeconds -gt $TimeoutSec) {
            throw "DAG '$DagId' (run_id=$runId) vuot qua timeout ${TimeoutSec}s (trang thai hien tai: $state)."
        }
        Start-Sleep -Seconds 4
    }
}

function Get-ClickHouseSnapshot() {
    $running = (& docker inspect --format "{{.State.Running}}" olist-clickhouse 2>$null)
    if ($LASTEXITCODE -ne 0 -or $running -ne "true") {
        return $null
    }
    $query = @"
SELECT
    count() AS total_orders,
    countIf(is_valid = 1) AS valid_orders,
    toString(max(purchase_date)) AS max_purchase_date,
    round(sumIf(order_gmv, is_valid = 1), 2) AS total_gmv
FROM olist_gold.fact_order_summary
FORMAT TSV
"@
    $out = (& docker exec olist-clickhouse clickhouse-client --query $query 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $out) {
        return $null
    }
    $parts = ($out | Select-Object -First 1).Split("`t")
    if ($parts.Count -lt 4) { return $null }

    $fcOut = (& docker exec olist-clickhouse clickhouse-client --query "SELECT count(), toString(max(origin_month)) FROM olist_gold.monthly_forecast FORMAT TSV" 2>$null)
    $fcRows = 0
    $fcMaxOrigin = "-"
    if ($LASTEXITCODE -eq 0 -and $fcOut) {
        $fcParts = ($fcOut | Select-Object -First 1).Split("`t")
        if ($fcParts.Count -ge 2) {
            $fcRows = [int64]$fcParts[0]
            $fcMaxOrigin = $fcParts[1]
        }
    }

    return [pscustomobject]@{
        TotalOrders     = [int64]$parts[0]
        ValidOrders     = [int64]$parts[1]
        MaxPurchaseDate = $parts[2]
        TotalGmv        = [double]$parts[3]
        ForecastRows    = $fcRows
        ForecastOrigin  = $fcMaxOrigin
    }
}

function Resolve-ForecastCutoff([string]$MaxPurchaseDateStr) {
    if ($ForecastMaxOrigin -ne "") {
        return $ForecastMaxOrigin
    }
    if (-not $MaxPurchaseDateStr -or $MaxPurchaseDateStr -eq "1970-01-01") {
        return $null
    }
    $maxDate = [datetime]::ParseExact($MaxPurchaseDateStr, "yyyy-MM-dd", $null)
    # Neu max_date la ngay dau thang (vi du 2018-04-01 khi bootstrap --until 2018-04-01),
    # thang hoan tat gan nhat la thang truoc do (2018-03-31).
    if ($maxDate.Day -le 5) {
        $cutoff = (Get-Date -Year $maxDate.Year -Month $maxDate.Month -Day 1).AddDays(-1)
    } else {
        $daysInMonth = [datetime]::DaysInMonth($maxDate.Year, $maxDate.Month)
        $cutoff = Get-Date -Year $maxDate.Year -Month $maxDate.Month -Day $daysInMonth
    }
    # Gioi han tran 2018-08-31 (thang 09/2018 trong bo Olist chi co 1 don hop le)
    $cap = [datetime]::ParseExact("2018-08-31", "yyyy-MM-dd", $null)
    if ($cutoff -gt $cap) { $cutoff = $cap }

    # Ridge GMV can toi thieu 6 thang lich su (tu ~2017-07-31 tro di moi co forecast)
    $minCutoff = [datetime]::ParseExact("2017-07-31", "yyyy-MM-dd", $null)
    if ($cutoff -lt $minCutoff) {
        return $null
    }
    return $cutoff.ToString("yyyy-MM-dd")
}

# ==============================================================================
# STEP 0: Pre-flight checks
# ==============================================================================

Write-Step "BUOC 0/7: Kiem tra moi truong & cau hinh .env"

$null = (& docker info 2>$null)
Assert-LastExit "Docker Desktop chua chay! Hay mo Docker Desktop truoc"
Write-Ok "Docker Desktop dang hoat dong."

if (-not (Test-Path $HostingEnv)) {
    throw @"
Thieu file cau hinh: $HostingEnv
Hay tao file tu mau truoc khi chay:
  Copy-Item hosting_server\.env.example hosting_server\.env
Sau do dien cac gia tri mat khau (khong de 'changeme') va dam bao:
  hosting_server\.env -> LAKE_READER_SECRET_KEY == olist-lakehouse\infrastructure\.env -> SOURCE_S3_SECRET_KEY
"@
}
if (-not (Test-Path $LakehouseEnv)) {
    Copy-Item (Join-Path $LakehouseDir "infrastructure\.env.example") $LakehouseEnv
    Write-Warn "Da tu tao $LakehouseEnv tu .env.example."
}

$hEnv = Read-DotEnv $HostingEnv
$lEnv = Read-DotEnv $LakehouseEnv

$lakeReaderSecret = if ($hEnv.ContainsKey("LAKE_READER_SECRET_KEY")) { $hEnv["LAKE_READER_SECRET_KEY"] } else { "" }
$sourceS3Secret   = if ($lEnv.ContainsKey("SOURCE_S3_SECRET_KEY"))   { $lEnv["SOURCE_S3_SECRET_KEY"] }   else { "" }
if ($lakeReaderSecret -eq "" -or $lakeReaderSecret -ne $sourceS3Secret) {
    throw @"
Khoa ket noi MinIO giua hosting_server va olist-lakehouse chua khop hoac bi rong:
  - hosting_server\.env                    : LAKE_READER_SECRET_KEY
  - olist-lakehouse\infrastructure\.env    : SOURCE_S3_SECRET_KEY
Hay dat 2 gia tri nay giong nhau roi chay lai script.
"@
}
if ($lakeReaderSecret -eq "changeme") {
    Write-Warn "LAKE_READER_SECRET_KEY / SOURCE_S3_SECRET_KEY dang dung gia tri mac dinh 'changeme' (van chay duoc cho local demo)."
}

$afUser = if ($hEnv.ContainsKey("AIRFLOW_ADMIN_USER") -and $hEnv["AIRFLOW_ADMIN_USER"]) { $hEnv["AIRFLOW_ADMIN_USER"] } else { "admin" }
$afPass = if ($hEnv.ContainsKey("AIRFLOW_ADMIN_PASSWORD") -and $hEnv["AIRFLOW_ADMIN_PASSWORD"]) { $hEnv["AIRFLOW_ADMIN_PASSWORD"] } else { "admin" }
$afHeaders = Get-AirflowHeaders -User $afUser -Password $afPass

Write-Ok "Cau hinh .env hop le. Moc thoi gian ao muc tieu (-Until): $Until"

# ==============================================================================
# STEP 1: Start Docker infrastructure
# ==============================================================================

if ($Fresh -or (-not $SkipInfra)) {
    Write-Step "BUOC 1/7: Khoi dong ha tang Docker (hosting_server + olist-lakehouse)"

    Push-Location $HostingDir
    try {
        if ($Fresh) {
            Write-Warn "Che do -Fresh: dang xoa volumes cu cua hosting_server (OLTP, MinIO Landing, Airflow)..."
            & docker compose down -v
            Assert-LastExit "hosting_server docker compose down -v"
        }
        & docker compose up -d --build
        Assert-LastExit "hosting_server docker compose up"
    } finally {
        Pop-Location
    }
    Wait-DockerContainer "oltp-mysql"
    Wait-DockerContainer "minio"
    Wait-DockerContainer "airflow-postgres"

    if (-not $SkipInfra) {
        Push-Location $LakehouseDir
        try {
            & cmd /c "run_lakehouse.bat infra"
            Assert-LastExit "olist-lakehouse infra"
        } finally {
            Pop-Location
        }
    }
} else {
    Write-Step "BUOC 1/7: Bo qua khoi dong ha tang (-SkipInfra)"
}

Wait-AirflowWeb -BaseUrl $AirflowUrl

# ==============================================================================
# STEP 2: Seed reference data & build events.parquet
# ==============================================================================

Write-Step "BUOC 2/7: Chuan bi du lieu nguon (seed reference & events.parquet)"

Push-Location $HostingDir
try {
    & docker compose --profile sim run --rm simulator python seed.py
    Assert-LastExit "simulator seed.py"

    if (-not (Test-Path $EventsFile)) {
        Write-Host "  -> Chua co events.parquet, dang tao tu CSV (chi chay 1 lan)..." -ForegroundColor White
        & docker compose --profile sim run --rm simulator python build_events.py
        Assert-LastExit "simulator build_events.py"
    } else {
        Write-Ok "Da co san hosting_server\source\events.parquet, bo qua build_events.py."
    }
} finally {
    Pop-Location
}

# ==============================================================================
# STEP 3: Snapshot ClickHouse BEFORE new data
# ==============================================================================

Write-Step "BUOC 3/7: Ghi nhan trang thai ClickHouse TRUOС khi cap nhat"
$before = Get-ClickHouseSnapshot
if ($null -ne $before) {
    Write-Host ("  Truoc cap nhat -> Tong don: {0:N0} | Don hop le: {1:N0} | Ngay mua moi nhat: {2} | GMV: R$ {3:N2} | Forecast rows: {4}" -f `
        $before.TotalOrders, $before.ValidOrders, $before.MaxPurchaseDate, $before.TotalGmv, $before.ForecastRows) -ForegroundColor Yellow
} else {
    Write-Host "  ClickHouse chua co du lieu olist_gold.fact_order_summary (chay lan dau)." -ForegroundColor Gray
}

# ==============================================================================
# STEP 4: Push new data into OLTP via Simulator
# ==============================================================================

Write-Step "BUOC 4/7: Day du lieu moi vao OLTP MySQL den moc '$Until'"

Push-Location $HostingDir
try {
    & docker compose --profile sim run --rm simulator python run.py bootstrap --until $Until
    Assert-LastExit "simulator bootstrap --until $Until"
    & docker compose --profile sim run --rm simulator python run.py status
    Assert-LastExit "simulator status"
} finally {
    Pop-Location
}

# ==============================================================================
# STEP 5: Airflow Ingestion (OLTP -> MinIO Landing Zone)
# ==============================================================================

Write-Step "BUOC 5/7: Airflow keo du lieu tu OLTP sang MinIO Landing Zone"

if (-not $SkipRefSnapshot) {
    Invoke-AirflowDagAndWait -BaseUrl $AirflowUrl -Headers $afHeaders -DagId "ingest_reference_snapshot" -TimeoutSec $DagTimeoutSec
} else {
    Write-Host "  -> Bo qua ingest_reference_snapshot (-SkipRefSnapshot)." -ForegroundColor Gray
}

Invoke-AirflowDagAndWait -BaseUrl $AirflowUrl -Headers $afHeaders -DagId "ingest_oltp_to_landing" -TimeoutSec $DagTimeoutSec

# ==============================================================================
# STEP 6: Medallion ETL (Bronze -> Silver -> Gold) & ClickHouse Serving
# ==============================================================================

Write-Step "BUOC 6/7: Chay Lakehouse Medallion ETL & nap ClickHouse (Market + Seller)"

$bronzeMode = if ($Fresh) { "overwrite" } else { "append" }
if (-not $DirectLakehouse) {
    Invoke-AirflowDagAndWait -BaseUrl $AirflowUrl -Headers $afHeaders -DagId "etl_lakehouse_medallion" -Conf @{ force = $true; bronze_mode = $bronzeMode } -TimeoutSec $DagTimeoutSec
} else {
    Write-Host "  -> Chay truc tiep qua olist-lakehouse\run_lakehouse.bat (OLIST_BRONZE_MODE=$bronzeMode)..." -ForegroundColor White
    $prevBronzeMode = $env:OLIST_BRONZE_MODE
    $env:OLIST_BRONZE_MODE = $bronzeMode
    Push-Location $LakehouseDir
    try {
        & cmd /c "run_lakehouse.bat ddl bronze silver gold clickhouse-market clickhouse-seller"
        Assert-LastExit "run_lakehouse.bat medallion + clickhouse"
    } finally {
        Pop-Location
        if ($null -eq $prevBronzeMode) {
            Remove-Item Env:OLIST_BRONZE_MODE -ErrorAction SilentlyContinue
        } else {
            $env:OLIST_BRONZE_MODE = $prevBronzeMode
        }
    }
}

# ==============================================================================
# STEP 7: ML Forecast & ClickHouse Forecast Serving
# ==============================================================================

Write-Step "BUOC 7/7: Cap nhat ML Forecast (GMV + Review) vao ClickHouse"

$afterCore = Get-ClickHouseSnapshot
if (-not $SkipForecast) {
    $cutoff = Resolve-ForecastCutoff -MaxPurchaseDateStr $(if ($afterCore) { $afterCore.MaxPurchaseDate } else { "" })
    if ($null -eq $cutoff) {
        Write-Warn "Lich su du lieu chua du 6 thang (hoac chua co don) de tinh ML Forecast -> Bo qua stage forecast."
    } else {
        Write-Host "  -> Chay forecast voi OLIST_FORECAST_MAX_ORIGIN=$cutoff ..." -ForegroundColor White
        $prevCutoff = $env:OLIST_FORECAST_MAX_ORIGIN
        $env:OLIST_FORECAST_MAX_ORIGIN = $cutoff
        Push-Location $LakehouseDir
        try {
            & cmd /c "run_lakehouse.bat forecast clickhouse-forecast"
            Assert-LastExit "run_lakehouse.bat forecast clickhouse-forecast"
        } finally {
            Pop-Location
            if ($null -eq $prevCutoff) {
                Remove-Item Env:OLIST_FORECAST_MAX_ORIGIN -ErrorAction SilentlyContinue
            } else {
                $env:OLIST_FORECAST_MAX_ORIGIN = $prevCutoff
            }
        }
    }
} else {
    Write-Host "  -> Bo qua ML Forecast (-SkipForecast)." -ForegroundColor Gray
}

# ==============================================================================
# Summary: Before vs After on ClickHouse -> Ready for Power BI Reload
# ==============================================================================

$after = Get-ClickHouseSnapshot

Write-Host ""
Write-Host "======================================================================" -ForegroundColor Green
Write-Host "  HOAN TAT LUONG DU LIEU! SAN SANG RELOAD POWER BI" -ForegroundColor Green
Write-Host "======================================================================" -ForegroundColor Green

if ($null -ne $after) {
    $bOrders = if ($before) { $before.TotalOrders } else { 0 }
    $bValid  = if ($before) { $before.ValidOrders } else { 0 }
    $bGmv    = if ($before) { $before.TotalGmv }    else { 0.0 }
    $bMax    = if ($before) { $before.MaxPurchaseDate } else { "-" }
    $bFc     = if ($before) { $before.ForecastRows } else { 0 }

    $dOrders = $after.TotalOrders - $bOrders
    $dValid  = $after.ValidOrders - $bValid
    $dGmv    = $after.TotalGmv - $bGmv
    $sOrders = if ($dOrders -ge 0) { "+{0:N0}" -f $dOrders } else { "{0:N0}" -f $dOrders }
    $sValid  = if ($dValid  -ge 0) { "+{0:N0}" -f $dValid  } else { "{0:N0}" -f $dValid  }
    $sGmv    = if ($dGmv    -ge 0) { "+R$ {0:N2}" -f $dGmv } else { "-R$ {0:N2}" -f [math]::Abs($dGmv) }

    Write-Host ""
    Write-Host "  [ClickHouse: olist_gold.fact_order_summary & monthly_forecast]" -ForegroundColor Cyan
    Write-Host ("  - Tong so don hang  : {0,10:N0}  -->  {1,10:N0}  (thay doi: {2})" -f $bOrders, $after.TotalOrders, $sOrders)
    Write-Host ("  - Don hang hop le   : {0,10:N0}  -->  {1,10:N0}  (thay doi: {2})" -f $bValid,  $after.ValidOrders, $sValid)
    Write-Host ("  - Tong GMV hop le   : R$ {0,12:N2}  -->  R$ {1,12:N2}  (thay doi: {2})" -f $bGmv, $after.TotalGmv, $sGmv)
    Write-Host ("  - Ngay mua moi nhat : {0,10}  -->  {1,10}" -f $bMax, $after.MaxPurchaseDate)
    Write-Host ("  - Forecast rows     : {0,10:N0}  -->  {1,10:N0}  (max origin: {2})" -f $bFc, $after.ForecastRows, $after.ForecastOrigin)
}

Write-Host ""
Write-Host "  Cac buoc tiep theo de demo:" -ForegroundColor White
Write-Host "    1. Mo Power BI Desktop: serving\olist-eda\powerbi\Olist Market Analysis.pbip"
Write-Host "    2. Nhan nut 'Refresh' (Lam moi) -> Du lieu moi tu ClickHouse (:8123) se cap nhat ngay!"
Write-Host "    3. (Tuy chon) Xem Airflow UI: $AirflowUrl | Spark UI: http://localhost:8084 | Trino: http://localhost:8085"
Write-Host ""
