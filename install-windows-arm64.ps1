[CmdletBinding()]
param(
    [string] $Prefix = "",
    [switch] $SkipBuild,
    [switch] $Uninstall
)

$ErrorActionPreference = "Stop"
$Installer = Join-Path $PSScriptRoot "scripts\install-windows.ps1"
$Arguments = @{
    Architecture = "arm64"
    SkipBuild = $SkipBuild
    Uninstall = $Uninstall
}
if ($Prefix) {
    $Arguments.Prefix = $Prefix
}
& $Installer @Arguments
if (-not $?) {
    exit 1
}
