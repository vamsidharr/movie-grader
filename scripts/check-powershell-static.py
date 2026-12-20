from pathlib import Path

script = Path(__file__).with_name("install-windows.ps1").read_text()
assert 'Copy-StableFile -Source $SourceExecutable' in script
assert 'Copy-StableFile -Source $SourceIcon' in script
assert 'if (Test-IsElevated)' in script
assert 'throw "Refusing elevated installation' in script
assert 'Copy-Item -LiteralPath $SourceExecutable' not in script
assert 'Copy-Item -LiteralPath $SourceIcon' not in script
print("PowerShell static provenance checks: ok")
