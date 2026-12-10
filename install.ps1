# First-time install. Existing checkouts are not overwritten.
$ErrorActionPreference = 'Stop'
$deployArgs = $args
$repo = 'https://github.com/CurioForges/RunnerMeld.git'
$dest = if ($env:RUNNERMELD_INSTALL_DIR) { $env:RUNNERMELD_INSTALL_DIR } else { Join-Path $HOME 'RunnerMeld' }
$ref = if ($env:RUNNERMELD_INSTALL_REF) { $env:RUNNERMELD_INSTALL_REF } else { 'master' }
if (Test-Path -LiteralPath $dest) {
    throw "Install directory already exists: $dest. Choose another with RUNNERMELD_INSTALL_DIR."
}
foreach ($name in @('git', 'node', 'cargo')) {
    if (-not (Get-Command $name -CommandType Application -ErrorAction SilentlyContinue)) {
        throw "Install $name first."
    }
}
$python = Get-Command python -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$pythonArgs = @()
if (-not $python) {
    $python = Get-Command py -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    $pythonArgs = @('-3')
}
if (-not $python) { throw 'Install Python 3.11.4 or newer first.' }
& $python.Source @pythonArgs -c 'import sys; sys.exit(0 if sys.version_info >= (3,11,4) else "Python 3.11.4 or newer is required")'
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
git clone --depth 1 "--branch=$ref" -- $repo $dest
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$venv = Join-Path $dest '.runtime/cli'
& $python.Source @pythonArgs -m venv $venv
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& (Join-Path $venv 'Scripts/python.exe') -m pip install --disable-pip-version-check --no-deps $dest
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& (Join-Path $venv 'Scripts/runnermeld.exe') deploy --project-dir $dest @deployArgs
exit $LASTEXITCODE
