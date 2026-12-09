<#
.SYNOPSIS
    Telecharge les fichiers mensuels BTS "Reporting Carrier On-Time Performance"
    (fichiers ZIP pre-construits par BTS) pour une plage d'annees.

.DESCRIPTION
    - Source officielle : https://transtats.bts.gov/PREZIP/
    - Les fichiers sont gardes TELS QUELS (zip original, jamais modifie).
    - Le script est idempotent : un fichier deja present et valide n'est pas retelecharge.
    - Chaque zip est verifie (ouverture de l'archive) et son SHA-256 est ecrit dans un manifeste.

.EXAMPLE
    # Depuis la racine du depot :
    .\scripts\bts\download_bts.ps1                         # 2020 -> 2025
    .\scripts\bts\download_bts.ps1 -StartYear 2020 -EndYear 2020 -Months 1,2   # test rapide
#>
[CmdletBinding()]
param(
    [int]   $StartYear = 2020,
    [int]   $EndYear   = 2025,
    [int[]] $Months    = (1..12),
    [string]$OutDir    = "data/raw/bts/zip",
    [int]   $MaxRetries = 3
)

$ErrorActionPreference = "Stop"
# Sans cette ligne, la barre de progression de PowerShell 5.1 rend les telechargements tres lents.
$ProgressPreference = "SilentlyContinue"
# PowerShell 5.1 n'active pas TLS 1.2 par defaut.
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
Add-Type -AssemblyName System.IO.Compression.FileSystem

$BaseUrl = "https://transtats.bts.gov/PREZIP"
$Prefix  = "On_Time_Reporting_Carrier_On_Time_Performance_1987_present"

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ManifestPath = Join-Path $OutDir "_download_manifest.csv"

function Test-ZipValid([string]$Path) {
    try {
        $zip = [System.IO.Compression.ZipFile]::OpenRead((Resolve-Path $Path))
        $hasCsv = @($zip.Entries | Where-Object { $_.FullName -like "*.csv" }).Count -gt 0
        $zip.Dispose()
        return $hasCsv
    } catch {
        return $false
    }
}

$results = @()
foreach ($year in $StartYear..$EndYear) {
    foreach ($month in $Months) {
        $fileName = "${Prefix}_${year}_${month}.zip"
        $url      = "$BaseUrl/$fileName"
        $target   = Join-Path $OutDir $fileName
        $status   = ""

        if ((Test-Path $target) -and (Test-ZipValid $target)) {
            $status = "already_present"
            Write-Host "[SKIP] $fileName (deja telecharge et valide)"
        } else {
            $ok = $false
            for ($attempt = 1; $attempt -le $MaxRetries -and -not $ok; $attempt++) {
                try {
                    Write-Host "[GET ] $fileName (tentative $attempt/$MaxRetries)"
                    $tmp = "$target.part"
                    Invoke-WebRequest -Uri $url -OutFile $tmp -UserAgent "Mozilla/5.0" -TimeoutSec 600
                    if (Test-ZipValid $tmp) {
                        Move-Item -Force $tmp $target
                        $ok = $true
                        $status = "downloaded"
                    } else {
                        Write-Warning "Archive invalide pour $fileName"
                        Remove-Item -Force $tmp -ErrorAction SilentlyContinue
                    }
                } catch {
                    Write-Warning "Echec : $($_.Exception.Message)"
                    Start-Sleep -Seconds (5 * $attempt)
                }
            }
            if (-not $ok) { $status = "FAILED" }
        }

        $size = $null; $sha = $null
        if (Test-Path $target) {
            $size = (Get-Item $target).Length
            $sha  = (Get-FileHash -Algorithm SHA256 $target).Hash.ToLower()
        }
        $results += [PSCustomObject]@{
            year = $year; month = $month; file_name = $fileName; url = $url
            status = $status; zip_bytes = $size; sha256 = $sha
            checked_at = (Get-Date).ToString("s")
        }
    }
}

$results | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $ManifestPath
$failed = @($results | Where-Object { $_.status -eq "FAILED" })
$totalGB = [math]::Round((($results | Measure-Object zip_bytes -Sum).Sum / 1GB), 2)

Write-Host ""
Write-Host "Manifeste : $ManifestPath"
Write-Host "Fichiers attendus : $($results.Count) | en echec : $($failed.Count) | volume zip : $totalGB Go"
if ($failed.Count -gt 0) {
    $failed | Format-Table year, month, file_name
    exit 1
}
