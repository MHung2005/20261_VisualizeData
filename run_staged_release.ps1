<#
.SYNOPSIS
    Phat du lieu cho Power BI theo 2 giai doan, co buoc xac nhan o giua.

.DESCRIPTION
    Giai doan 1: day du lieu den het 31/03/2018 (Until = 2018-04-01, ngay cuoi cung duoc hien thi la 31/03/2018)
                 -> Refresh Power BI, kiem tra.
    Xac nhan   : script dung lai, chi phat tiep khi ban go "yes".
    Giai doan 2: day phan du lieu con lai (mac dinh den het 30/04/2018 (Until = 2018-05-01)).

    Script goi run_full_pipeline.ps1 (khong sua file do).

.EXAMPLE
    # Chay lan dau tu dau (reset sach, bat ha tang) roi dung o 31/03/2018
    .\run_staged_release.ps1 -Fresh

.EXAMPLE
    # Ha tang da chay san
    .\run_staged_release.ps1 -SkipInfra

.EXAMPLE
    # Chi dung o 31/03/2018, khong hoi phat tiep
    .\run_staged_release.ps1 -SkipInfra -Phase1Only

.EXAMPLE
    # Da o moc 31/03/2018, bay gio chi phat tiep (sau khi da xac nhan)
    .\run_staged_release.ps1 -Phase2Only
#>

[CmdletBinding()]
param(
    # Cot moc giai doan 1: cuoi ngay 31/03/2018 (Until la gioi han loai tru -> 01/04 00:00).
    [string]$Checkpoint = "2018-04-01",

    # Moc cuoi cua giai doan 2 (Until loai tru: 2018-05-01 = het 30/04/2018) (sau khi duoc xac nhan).
    [string]$FinalUntil = "2018-05-01",

    [switch]$Fresh,
    [switch]$SkipInfra,
    [switch]$SkipForecast,
    [switch]$DirectLakehouse,

    # Chi chay giai doan 1 roi thoat.
    [switch]$Phase1Only,

    # Bo qua giai doan 1 (da dung o checkpoint), chi hoi xac nhan va phat tiep.
    [switch]$Phase2Only
)

$ErrorActionPreference = "Stop"
$Pipeline = Join-Path (Split-Path -Parent $MyInvocation.MyCommand.Path) "run_full_pipeline.ps1"

function Invoke-Stage([string]$Until, [hashtable]$Extra) {
    $args2 = @{ Until = $Until }
    foreach ($k in $Extra.Keys) { $args2[$k] = $Extra[$k] }
    & $Pipeline @args2
    if ($LASTEXITCODE -and $LASTEXITCODE -ne 0) { throw "run_full_pipeline.ps1 that bai (exit $LASTEXITCODE)." }
}

$common = @{}
if ($SkipForecast)    { $common["SkipForecast"]    = $true }
if ($DirectLakehouse) { $common["DirectLakehouse"] = $true }

# ---------------- Giai doan 1 ----------------
if (-not $Phase2Only) {
    Write-Host "`n>>> GIAI DOAN 1: phat du lieu den het 31/03/2018 (Until=$Checkpoint)" -ForegroundColor Cyan
    $p1 = $common.Clone()
    if ($Fresh)     { $p1["Fresh"]     = $true }
    if ($SkipInfra) { $p1["SkipInfra"] = $true }
    Invoke-Stage -Until $Checkpoint -Extra $p1

    Write-Host "`n[DA DUNG O MOC 31/03/2018]" -ForegroundColor Green
    Write-Host "Hay mo Power BI -> Refresh de kiem tra du lieu. Du lieu sau moc nay CHUA duoc phat." -ForegroundColor Green
}

if ($Phase1Only) { return }

# ---------------- Xac nhan ----------------
Write-Host ""
$answer = Read-Host "Phat tiep du lieu den $FinalUntil ? (yes/no)"
if ($answer.Trim().ToLower() -notin @("yes", "y", "co", "có")) {
    Write-Host "Khong xac nhan -> dung lai o 31/03/2018. Chay lai voi -Phase2Only khi san sang phat tiep." -ForegroundColor Yellow
    return
}

# ---------------- Giai doan 2 ----------------
Write-Host "`n>>> GIAI DOAN 2: phat tiep den $FinalUntil" -ForegroundColor Cyan
$p2 = $common.Clone()
$p2["SkipInfra"]       = $true   # ha tang da chay o giai doan 1
$p2["SkipRefSnapshot"] = $true
Invoke-Stage -Until $FinalUntil -Extra $p2

Write-Host "`n[HOAN TAT] Da phat du lieu den $FinalUntil. Hay Refresh Power BI." -ForegroundColor Green


