$ErrorActionPreference = "Stop"

$Repo = if ($env:MOLTEN_REPO) { $env:MOLTEN_REPO } else { "SpellingDragon/molten" }
$Version = if ($env:MOLTEN_VERSION) { $env:MOLTEN_VERSION } else { "latest" }
$InstallDir = if ($env:MOLTEN_INSTALL_DIR) { $env:MOLTEN_INSTALL_DIR } else { Join-Path $HOME ".molten\bin" }
$StateDir = if ($env:MOLTEN_STATE_DIR) { $env:MOLTEN_STATE_DIR } else { Join-Path $HOME ".config\molten" }
$ApiBase = if ($env:MOLTEN_API_BASE) { $env:MOLTEN_API_BASE } else { "https://api.github.com" }
$GithubBase = if ($env:MOLTEN_GITHUB_BASE) { $env:MOLTEN_GITHUB_BASE } else { "https://github.com" }
$RawBase = if ($env:MOLTEN_RAW_BASE) { $env:MOLTEN_RAW_BASE } else { "https://raw.githubusercontent.com" }

function Write-Info([string]$Msg) {
    Write-Host "[molten-install] $Msg"
}

function Resolve-ReleaseTag {
    if ($Version -ne "latest") {
        if ($Version.StartsWith("v")) { return $Version }
        return "v$Version"
    }
    try {
        $resp = Invoke-RestMethod -Uri "$ApiBase/repos/$Repo/releases/latest" -UseBasicParsing
        return [string]$resp.tag_name
    } catch {
        return ""
    }
}

function Initialize-DefaultConfig([string]$LocalExample) {
    $tomlPath = Join-Path $StateDir "config.toml"
    $jsonPath = Join-Path $StateDir "config.json"
    if ((Test-Path $tomlPath) -or (Test-Path $jsonPath)) {
        return
    }
    New-Item -ItemType Directory -Force -Path $StateDir | Out-Null
    if ($LocalExample -and (Test-Path $LocalExample)) {
        Copy-Item -Path $LocalExample -Destination $tomlPath -Force
        Write-Info "Initialized default config at $tomlPath"
        return
    }
    try {
        Invoke-WebRequest -Uri "$RawBase/$Repo/main/config.example.toml" -OutFile $tomlPath -UseBasicParsing
        Write-Info "Initialized default config at $tomlPath"
    } catch {
        # Optional bootstrap only
    }
}

$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("molten-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

try {
    $Arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString()
    $Target = if ($Arch -eq "X64") { "x86_64-pc-windows-msvc" } else { "" }
    $Tag = Resolve-ReleaseTag
    $InstalledPrebuilt = $false

    if ($Target -and $Tag) {
        $Stage = "molten-$Tag-$Target"
        $ZipUrl = "$GithubBase/$Repo/releases/download/$Tag/$Stage.zip"
        $SumUrl = "$ZipUrl.sha256"
        $ZipPath = Join-Path $TmpDir "$Stage.zip"
        $SumPath = Join-Path $TmpDir "$Stage.zip.sha256"

        try {
            Write-Info "Downloading prebuilt $Stage.zip..."
            Invoke-WebRequest -Uri $ZipUrl -OutFile $ZipPath -UseBasicParsing
            Invoke-WebRequest -Uri $SumUrl -OutFile $SumPath -UseBasicParsing

            $Expected = ((Get-Content $SumPath -Raw).Trim() -split "\s+")[0].ToLowerInvariant()
            $Actual = (Get-FileHash -Path $ZipPath -Algorithm SHA256).Hash.ToLowerInvariant()
            if (-not $Expected -or ($Expected -ne $Actual)) {
                throw "SHA-256 mismatch for $Stage.zip (expected $Expected, got $Actual)"
            }
            Write-Info "Verified SHA-256 ($Actual)"

            Expand-Archive -Path $ZipPath -DestinationPath $TmpDir -Force
            $BinSrc = Join-Path (Join-Path $TmpDir $Stage) "molten.exe"
            if (-not (Test-Path $BinSrc)) {
                throw "Archive missing binary: $Stage\molten.exe"
            }

            New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
            Copy-Item -Path $BinSrc -Destination (Join-Path $InstallDir "molten.exe") -Force
            Initialize-DefaultConfig (Join-Path (Join-Path $TmpDir $Stage) "config.example.toml")
            $InstalledPrebuilt = $true
        } catch {
            if ($_.Exception.Message -like "*SHA-256 mismatch*") {
                throw
            }
            Write-Info "Prebuilt archive unavailable for $Target ($Tag); falling back to cargo build."
        }
    }

    if (-not $InstalledPrebuilt) {
        if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
            throw "No prebuilt archive available and cargo was not found. Install Rust 1.85+ (https://rustup.rs) and re-run."
        }
        Write-Info "Building molten from source via cargo ($GithubBase/$Repo.git)..."
        $CargoStage = Join-Path $TmpDir "cargo-root"
        & cargo install --git "$GithubBase/$Repo.git" --locked --root $CargoStage molten
        if ($LASTEXITCODE -ne 0) {
            throw "cargo install failed with exit code $LASTEXITCODE"
        }
        New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
        Copy-Item -Path (Join-Path $CargoStage "bin\molten.exe") -Destination (Join-Path $InstallDir "molten.exe") -Force
        Initialize-DefaultConfig ""
    }

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    $PathEntries = if ($UserPath) { $UserPath -split ";" } else { @() }
    if ($PathEntries -notcontains $InstallDir) {
        $NewUserPath = if ($UserPath) { "$InstallDir;$UserPath" } else { $InstallDir }
        [Environment]::SetEnvironmentVariable("Path", $NewUserPath, "User")
        $env:Path = "$InstallDir;$env:Path"
        Write-Info "Added $InstallDir to user PATH"
    }

    Write-Info "Installed molten to $(Join-Path $InstallDir 'molten.exe')"
    Write-Host ""
    Write-Host "Next steps:"
    Write-Host "  molten connect qoder   # or: claude | dsh (add --mcp-only to keep your native model provider)"
    Write-Host "  molten doctor"
    Write-Host "  molten up              # or: molten serve"
} finally {
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}
