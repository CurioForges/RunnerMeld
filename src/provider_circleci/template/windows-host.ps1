# CircleCI Windows machine bootstrap. Native commands run under the shared supervisor.
$ErrorActionPreference = 'Stop'
$phase = 'preflight'
$grant = $env:RM_HOST_BOOTSTRAP
Remove-Item Env:RM_HOST_BOOTSTRAP -ErrorAction SilentlyContinue
foreach ($key in @('CIRCLE_OIDC_TOKEN','CIRCLE_OIDC_TOKEN_V2','CIRCLE_OIDC_TOKEN_V3')) {
  Remove-Item "Env:$key" -ErrorAction SilentlyContinue
}
if (!$grant -or [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString() -ne 'X64' -or
    $env:RM_SOURCE_REVISION -notmatch '^[0-9a-f]{40}$' -or
    $env:CIRCLE_SHA1 -cne $env:RM_SOURCE_REVISION -or
    (git rev-parse HEAD) -cne $env:RM_SOURCE_REVISION) { throw 'Unexpected CircleCI Windows job' }
$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (!$principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
  throw 'CircleCI Windows host must be elevated'
}
$tag = [Guid]::NewGuid().ToString('N')
$name = 'rm-' + $tag.Substring(0,12)
$root = Join-Path $env:ProgramData "RunnerMeldHost-$tag"
$private = Join-Path $root 'private'
$work = Join-Path $root 'work'
$user = $null
$lock = @()
function Acl([string]$Path, [string[]]$Flags) {
  & icacls.exe $Path @Flags | Out-Null
  if ($LASTEXITCODE) { throw 'Windows host ACL setup failed' }
}
function Assert-Native { if ($LASTEXITCODE) { throw "Native command failed in $phase" } }
try {
  $phase = 'workload-account'
  New-Item -ItemType Directory -Path $root | Out-Null
  Acl $root @('/inheritance:r','/grant:r','*S-1-5-18:(OI)(CI)(F)','*S-1-5-32-544:(OI)(CI)(F)')
  New-Item -ItemType Directory -Path $private,$work | Out-Null
  $password = 'R1!' + [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
  $user = New-LocalUser -Name $name -Password (ConvertTo-SecureString $password -AsPlainText -Force) -AccountNeverExpires
  $sid = '*' + [string]$user.SID
  Acl $root @('/grant',"$($sid):(OI)(CI)(RX)")
  Acl $private @('/inheritance:r','/grant:r','*S-1-5-18:(OI)(CI)(F)','*S-1-5-32-544:(OI)(CI)(F)')
  Acl $work @('/grant',"$($sid):(OI)(CI)(M)")
  $checkout = (Get-Location).Path
  foreach ($candidate in @($checkout,$env:USERPROFILE) | Select-Object -Unique) {
    $resolved = (Resolve-Path -LiteralPath $candidate).Path
    Acl $resolved @('/deny',"$($sid):(OI)(CI)(F)")
    $lock += $resolved
  }
  Set-Content -LiteralPath (Join-Path $private 'account') -Encoding utf8NoBOM -Value @($name,$password)
  $password = $null
  $phase = 'rust-toolchain'
  $py = (Get-Command python.exe -ErrorAction Stop).Source
  & $py -I -c 'import sys; sys.exit(sys.version_info < (3,11))'
  Assert-Native
  $version = if (Get-Command rustc.exe -ErrorAction SilentlyContinue) { & rustc.exe --version }
  $rustInfo = if ($version) { & rustc.exe -vV }
  if (($rustInfo -notcontains 'host: x86_64-pc-windows-msvc') -or $version -notmatch '^rustc (\d+\.\d+\.\d+)' -or [version]$Matches[1] -lt [version]'1.89.0' -or
      !(Get-Command cargo.exe -ErrorAction SilentlyContinue)) {
    $rustup = Join-Path $private 'rustup-init.exe'
    Invoke-WebRequest -Uri 'https://static.rust-lang.org/rustup/archive/1.28.2/x86_64-pc-windows-msvc/rustup-init.exe' -OutFile $rustup -TimeoutSec 90
    if ((Get-FileHash -LiteralPath $rustup -Algorithm SHA256).Hash -ine '88d8258dcf6ae4f7a80c7d1088e1f36fa7025a1cfd1343731b4ee6f385121fc0') { throw 'Rust installer hash mismatch' }
    $env:RUSTUP_HOME = Join-Path $private 'rustup'
    $env:CARGO_HOME = Join-Path $private 'cargo'
    & $rustup -y --no-modify-path --profile minimal --default-host x86_64-pc-windows-msvc --default-toolchain 1.89.0
    Assert-Native
    $env:PATH = "$env:CARGO_HOME\bin;$env:PATH"
  }
  if ((& rustc.exe -vV) -notcontains 'host: x86_64-pc-windows-msvc') {
    throw 'Expected the native MSVC Rust toolchain'
  }
  $phase = 'build-supervisor'
  $output = Join-Path $private 'archive'
  & $py -I packages/provider-base/build_host.py $output --target-dir (Join-Path $private 'rust-target')
  Assert-Native
  $archives = @(Get-ChildItem -LiteralPath $output -Filter '*-windows-x64.zip')
  if ($archives.Count -ne 1) { throw 'Missing Windows supervisor archive' }
  $archive = $archives[0].FullName
  $sha = (Get-Content -LiteralPath "$archive.sha256" -TotalCount 1).Split(' ')[0]
  $phase = 'runner-download'
  $runner = Join-Path $private 'act_runner.exe'
  Invoke-WebRequest -Uri 'https://dl.gitea.com/gitea-runner/0.2.13/act_runner-0.2.13-windows-amd64.exe' -OutFile $runner -TimeoutSec 60
  $phase = 'managed-runner'
  $env:RM_WINDOWS_REGISTER_NO_PROFILE = '1'
  $env:RM_HOST_BOOTSTRAP = $grant
  $grant = $null
  $entry = 'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("provider_circleci.host_job",run_name="__main__",alter_sys=True)'
  & $py -I -c $entry (Join-Path $checkout 'src') --archive $archive --archive-sha256 $sha --runner $runner --runner-sha256 b4e89ea32fa9fa47484c255c7841f9b88dec7bf2e37887701e794e9b62f817cb --windows-root $root --spec windows-x64
  Assert-Native
} catch {
  throw "RunnerMeld CircleCI Windows bootstrap failed in $phase"
} finally {
  Remove-Item Env:RM_HOST_BOOTSTRAP -ErrorAction SilentlyContinue
  if ($user) {
    foreach ($directory in $lock) { Acl $directory @('/remove:d',$sid) }
    Remove-LocalUser -SID $user.SID
  }
  if (Test-Path -LiteralPath $root) {
    $resolved = (Resolve-Path -LiteralPath $root).Path
    if ($resolved -ne $root -or (Split-Path -Parent $resolved) -ne $env:ProgramData) {
      throw 'Unexpected Windows host directory'
    }
    Remove-Item -LiteralPath $resolved -Recurse -Force
  }
}
