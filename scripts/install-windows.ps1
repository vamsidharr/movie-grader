[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("x64", "arm64")]
    [string] $Architecture,

    [string] $Prefix = (Join-Path $env:LOCALAPPDATA "Programs\Movie Grader"),

    [switch] $SkipBuild,
    [switch] $Uninstall
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$ScriptDirectory = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepositoryRoot = Split-Path -Parent $ScriptDirectory
$AppId = "movie-grader"
$AppName = "Movie Grader"
$ExecutableName = "movie-grader.exe"
$StartMenuDirectory = Join-Path $env:APPDATA "Microsoft\Windows\Start Menu\Programs"
$ShortcutPath = Join-Path $StartMenuDirectory "$AppName.lnk"
$ArchitectureLabel = if ($Architecture -eq "arm64") { "ARM64" } else { "x64" }
$RustTarget = if ($Architecture -eq "arm64") {
    "aarch64-pc-windows-msvc"
} else {
    "x86_64-pc-windows-msvc"
}
$InstalledExecutable = Join-Path $Prefix $ExecutableName

function Remove-Shortcut {
    if (Test-Path -LiteralPath $ShortcutPath) {
        Remove-Item -LiteralPath $ShortcutPath -Force
    }
}

if ($Uninstall) {
    Remove-Shortcut
    if (Test-Path -LiteralPath $Prefix) {
        Remove-Item -LiteralPath $Prefix -Recurse -Force
    }
    Write-Host "Uninstalled $AppName ($ArchitectureLabel)."
    return
}

if (-not $SkipBuild) {
    if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
        throw "Cargo was not found. Install Rust from https://rustup.rs/ and reopen PowerShell."
    }

    if (Get-Command rustup -ErrorAction SilentlyContinue) {
        $InstalledTargets = @(& rustup target list --installed)
        if ($LASTEXITCODE -ne 0) {
            throw "Could not query installed Rust targets."
        }
        if ($InstalledTargets -notcontains $RustTarget) {
            Write-Host "Installing Rust target $RustTarget..."
            & rustup target add $RustTarget
            if ($LASTEXITCODE -ne 0) {
                throw "Could not install Rust target $RustTarget."
            }
        }
    }

    Write-Host "Building $AppName for Windows $ArchitectureLabel ($RustTarget)..."
    Push-Location $RepositoryRoot
    try {
        & cargo build --release --target $RustTarget
        if ($LASTEXITCODE -ne 0) {
            throw "Cargo build failed. Ensure the Visual Studio C++ tools for $ArchitectureLabel are installed."
        }
    }
    finally {
        Pop-Location
    }
}

$SourceExecutable = Join-Path $RepositoryRoot "target\$RustTarget\release\$ExecutableName"
$SourceIcon = Join-Path $RepositoryRoot "ui\assets\app-icon.ico"

if (-not (Test-Path -LiteralPath $SourceExecutable -PathType Leaf)) {
    throw "Release executable not found: $SourceExecutable. Run without -SkipBuild to build it."
}
if (-not (Test-Path -LiteralPath $SourceIcon -PathType Leaf)) {
    throw "Application icon not found: $SourceIcon"
}

New-Item -ItemType Directory -Path $Prefix -Force | Out-Null
Copy-Item -LiteralPath $SourceExecutable -Destination $InstalledExecutable -Force
Copy-Item -LiteralPath $SourceIcon -Destination (Join-Path $Prefix "app-icon.ico") -Force
New-Item -ItemType Directory -Path $StartMenuDirectory -Force | Out-Null

Remove-Shortcut
$Shell = New-Object -ComObject WScript.Shell
$Shortcut = $Shell.CreateShortcut($ShortcutPath)
$Shortcut.TargetPath = $InstalledExecutable
$Shortcut.WorkingDirectory = $Prefix
$Shortcut.Description = "Compare movie and TV ratings from multiple sources"
$Shortcut.IconLocation = "$(Join-Path $Prefix 'app-icon.ico'),0"
$Shortcut.Save()

Write-Host "Installed $AppName for Windows $ArchitectureLabel."
Write-Host "  Binary:   $InstalledExecutable"
Write-Host "  Shortcut: $ShortcutPath"
Write-Host "Run '$InstalledExecutable' or launch Movie Grader from the Start menu."
