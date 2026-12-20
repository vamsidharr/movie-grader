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

function Test-IsElevated {
    $Identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $Principal = [Security.Principal.WindowsPrincipal]::new($Identity)
    return $Principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

if (Test-IsElevated) {
    throw "Refusing elevated installation: this installer builds and installs only into user-writable paths. Run it without elevation."
}

Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class SafeFileHandleInfo {
    [StructLayout(LayoutKind.Sequential)]
    public struct FileInfo {
        public uint Attributes;
        public System.Runtime.InteropServices.ComTypes.FILETIME Creation;
        public System.Runtime.InteropServices.ComTypes.FILETIME Access;
        public System.Runtime.InteropServices.ComTypes.FILETIME Write;
        public uint VolumeSerial;
        public uint SizeHigh;
        public uint SizeLow;
        public uint Links;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }
    [DllImport("kernel32.dll", SetLastError = true)]
    public static extern bool GetFileInformationByHandle(IntPtr handle, out FileInfo info);
}
'@

function Assert-NoReparseComponents {
    param([string] $Path, [string] $Label)
    $FullPath = [IO.Path]::GetFullPath($Path)
    $Current = $FullPath
    $Components = [Collections.Generic.List[string]]::new()
    while ($Current) {
        $Components.Add($Current)
        $Parent = [IO.Path]::GetDirectoryName($Current)
        if ([string]::Equals($Parent, $Current, [StringComparison]::OrdinalIgnoreCase)) {
            break
        }
        $Current = $Parent
    }
    $Components.Reverse()
    foreach ($Component in $Components) {
        $Item = Get-Item -LiteralPath $Component -Force -ErrorAction Stop
        if (($Item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw "$Label path contains a reparse point: $Component"
        }
    }
}

function Copy-StableFile {
    param([string] $Source, [string] $Destination, [string] $Label)
    Assert-NoReparseComponents -Path $Source -Label $Label
    $ExpectedOwner = ([Security.Principal.WindowsIdentity]::GetCurrent()).Name
    $ActualOwner = (Get-Acl -LiteralPath $Source).Owner
    if (-not [string]::Equals($ExpectedOwner, $ActualOwner, [StringComparison]::OrdinalIgnoreCase)) {
        throw "$Label is owned by '$ActualOwner', expected '$ExpectedOwner'"
    }
    $Options = [IO.FileOptions]::OpenReparsePoint
    $Input = [IO.FileStream]::new($Source, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read, 65536, $Options)
    try {
        $Info = New-Object SafeFileHandleInfo+FileInfo
        if (-not [SafeFileHandleInfo]::GetFileInformationByHandle(
            $Input.SafeFileHandle.DangerousGetHandle(), [ref] $Info
        )) {
            throw "$Label handle could not be verified: $([ComponentModel.Win32Exception]::new([Runtime.InteropServices.Marshal]::GetLastWin32Error()).Message)"
        }
        if (($Info.Attributes -band [int] [IO.FileAttributes]::ReparsePoint) -ne 0 -or
            ($Info.Attributes -band [int] [IO.FileAttributes]::Directory) -ne 0) {
            throw "$Label handle is not a regular non-reparse file"
        }
        $Output = [IO.FileStream]::new($Destination, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None, 65536, [IO.FileOptions]::WriteThrough)
        try {
            $Input.CopyTo($Output)
            $Output.Flush($true)
        }
        finally {
            $Output.Dispose()
        }
    }
    finally {
        $Input.Dispose()
    }
}

function Remove-Shortcut {
    if (Test-Path -LiteralPath $ShortcutPath) {
        Remove-Item -LiteralPath $ShortcutPath -Force
    }
}

if ($Uninstall) {
    Remove-Shortcut
    foreach ($InstalledPath in @(
        (Join-Path $Prefix $ExecutableName),
        (Join-Path $Prefix "app-icon.ico")
    )) {
        if (Test-Path -LiteralPath $InstalledPath -PathType Leaf) {
            Remove-Item -LiteralPath $InstalledPath -Force
        }
    }
    if (Test-Path -LiteralPath $Prefix -PathType Container) {
        $Remaining = @(Get-ChildItem -LiteralPath $Prefix -Force -ErrorAction SilentlyContinue)
        if ($Remaining.Count -eq 0) {
            Remove-Item -LiteralPath $Prefix -Force
        }
    }
    Write-Host "Uninstalled $AppName ($ArchitectureLabel)."
    return
}

if (-not $SkipBuild) {
    if (Test-IsElevated) {
        throw "Refusing to run Cargo or build scripts from an elevated installer. Run the installer without elevation, or build there first and rerun with -SkipBuild."
    }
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

$StagingDirectory = Join-Path ([IO.Path]::GetTempPath()) ("movie-grader-install-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $StagingDirectory -Force | Out-Null
try {
    $StagedExecutable = Join-Path $StagingDirectory $ExecutableName
    $StagedIcon = Join-Path $StagingDirectory "app-icon.ico"
    Copy-StableFile -Source $SourceExecutable -Destination $StagedExecutable -Label "release executable"
    Copy-StableFile -Source $SourceIcon -Destination $StagedIcon -Label "application icon"

    New-Item -ItemType Directory -Path $Prefix -Force | Out-Null
    Assert-NoReparseComponents -Path $Prefix -Label "install destination"
    Copy-Item -LiteralPath $StagedExecutable -Destination $InstalledExecutable -Force
    Copy-Item -LiteralPath $StagedIcon -Destination (Join-Path $Prefix "app-icon.ico") -Force
    New-Item -ItemType Directory -Path $StartMenuDirectory -Force | Out-Null
    Assert-NoReparseComponents -Path $StartMenuDirectory -Label "Start menu destination"
}
finally {
    Remove-Item -LiteralPath $StagingDirectory -Recurse -Force -ErrorAction SilentlyContinue
}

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
