# Instalador 1-linha do Neural-SGBD para Windows (x86_64).
# Uso (PowerShell):
#   irm https://raw.githubusercontent.com/ailake-io/neural-sgbd/main/scripts/install.ps1 | iex

$ErrorActionPreference = "Stop"

$Repo = if ($env:NSDB_REPO) { $env:NSDB_REPO } else { "ailake-io/neural-sgbd" }
$Version = if ($env:NSDB_VERSION) { $env:NSDB_VERSION } else { "latest" }
$InstallDir = if ($env:NSDB_INSTALL_DIR) { $env:NSDB_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "Programs\nsdb" }
$Asset = "nsdb-windows-x86_64.exe"

$BaseUrl = if ($Version -eq "latest") {
    "https://github.com/$Repo/releases/latest/download"
} else {
    "https://github.com/$Repo/releases/download/$Version"
}

$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("nsdb-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

try {
    $BinTmp = Join-Path $TmpDir $Asset
    $ShaTmp = Join-Path $TmpDir "$Asset.sha256"

    Write-Host "Baixando $BaseUrl/$Asset ..."
    Invoke-WebRequest -Uri "$BaseUrl/$Asset" -OutFile $BinTmp

    try {
        Invoke-WebRequest -Uri "$BaseUrl/$Asset.sha256" -OutFile $ShaTmp
        $Expected = (Get-Content $ShaTmp -Raw).Trim().Split(" ")[0].ToLower()
        $Actual = (Get-FileHash -Path $BinTmp -Algorithm SHA256).Hash.ToLower()
        if ($Actual -ne $Expected) {
            throw "Falha de integridade SHA-256! Esperado $Expected, obtido $Actual"
        }
        Write-Host "SHA-256 verificado OK."
    } catch {
        Write-Warning "Não foi possível verificar .sha256: $_"
    }

    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    $Dest = Join-Path $InstallDir "nsdb.exe"
    Move-Item -Force $BinTmp $Dest

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($UserPath -notlike "*$InstallDir*") {
        [Environment]::SetEnvironmentVariable("Path", "$UserPath;$InstallDir", "User")
        Write-Host "Adicionado ao PATH do usuário: $InstallDir (reabra o terminal para usar 'nsdb')."
    }

    Write-Host "Neural-SGBD instalado em: $Dest"
    & $Dest --version
} finally {
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}
