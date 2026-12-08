# Azure Windows bootstrap: protect the trusted controller and state from the Gitea job user.
param(
  [Parameter(Mandatory)][string]$Source,
  [Parameter(Mandatory)][string]$ArchiveSha256,
  [Parameter(Mandatory)][string]$RunnerSha256
)
$ErrorActionPreference='Stop'
if ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString() -ne 'X64') {
  throw 'Expected a Windows x64 host'
}
if ($env:RM_RESOURCE_ID -notmatch '^azp-[0-9a-f]{32}$' -or $env:RM_OPERATION_ID -eq 'not-supplied') {
  throw 'Expected a RunnerMeld allocation'
}
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = [Security.Principal.WindowsPrincipal]::new($identity)
if (!$principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
  throw 'Windows host controller requires an elevated account'
}
$tag = [Guid]::NewGuid().ToString('N')
$name = 'rm-' + $tag.Substring(0,12)
$root = Join-Path $env:ProgramData "RunnerMeldHost-$tag"
$private = Join-Path $root 'private'
$work = Join-Path $root 'work'
$user = $null
$lock = @()
$startupTimer = [Diagnostics.Stopwatch]::StartNew()
function Acl([string]$Path, [string[]]$Flags) {
  & icacls.exe $Path @Flags | Out-Null
  if ($LASTEXITCODE) { throw 'Windows host ACL setup failed' }
}
try {
  New-Item -ItemType Directory -Path $root | Out-Null
  Acl $root @('/inheritance:r','/grant:r','*S-1-5-18:(OI)(CI)(F)','*S-1-5-32-544:(OI)(CI)(F)')
  New-Item -ItemType Directory -Path $private,$work | Out-Null
  $password = 'R1!' + [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
  $user = New-LocalUser -Name $name -Password (ConvertTo-SecureString $password -AsPlainText -Force) -AccountNeverExpires
  $sid = '*' + [string]$user.SID
  Acl $root @('/grant',"$($sid):(OI)(CI)(RX)")
  Acl $private @('/inheritance:r','/grant:r','*S-1-5-18:(OI)(CI)(F)','*S-1-5-32-544:(OI)(CI)(F)')
  Acl $work @('/grant',"$($sid):(OI)(CI)(M)")
  foreach ($candidate in @($env:AGENT_WORKFOLDER,$env:USERPROFILE) | Select-Object -Unique) {
    if (!$candidate -or !(Test-Path -LiteralPath $candidate -PathType Container)) { throw 'Expected the private Azure workspace and profile' }
    $resolved = (Resolve-Path -LiteralPath $candidate).Path
    Acl $resolved @('/deny',"$($sid):(OI)(CI)(F)")
    $lock += $resolved
  }
  Set-Content -LiteralPath (Join-Path $private 'account') -Encoding utf8NoBOM -Value @($name,$password)
  $password = $null
  Write-Host ("RunnerMeld startup phase=windows_isolation elapsed_ms=" + $startupTimer.ElapsedMilliseconds)
  $startupTimer.Restart()
  $runnerUrl = 'https://dl.gitea.com/act_runner/0.2.13/act_runner-0.2.13-windows-amd64.exe'
  $runner = Join-Path $private 'act_runner.exe'
  Invoke-WebRequest -Uri $runnerUrl -OutFile $runner -TimeoutSec 60
  Write-Host ("RunnerMeld startup phase=runner_download elapsed_ms=" + $startupTimer.ElapsedMilliseconds)
  # Only the one-shot registration skips loading the fresh user profile.
  # The Runner daemon still loads it, and older hosts can opt out.
  if ($null -eq $env:RM_WINDOWS_REGISTER_NO_PROFILE) { $env:RM_WINDOWS_REGISTER_NO_PROFILE = '1' }
  $env:RUNNERMELD_AZURE_NODE = (Get-Command node.exe -ErrorAction Stop).Source
  $entry = 'import runpy,sys; sys.path[:0]=sys.argv[1:3]; del sys.argv[1:3]; runpy.run_module("provider_azure_pipelines.host_job",run_name="__main__",alter_sys=True)'
  & python.exe -I -c $entry (Join-Path $Source 'host-src') (Join-Path $Source 'atelier_provider_http-0.1.0-py3-none-any.whl') --archive (Join-Path $Source 'runnermeld-host-0.1.0-windows-x64.zip') --archive-sha256 $ArchiveSha256 --runner $runner --runner-sha256 $RunnerSha256 --windows-root $root
  if ($LASTEXITCODE) { throw 'Azure Windows host failed' }
} finally {
  if ($user) {
    foreach ($directory in $lock) {
      try { Acl $directory @('/remove:d',$sid) } catch { Write-Warning 'Could not clear the temporary workload SID ACL' }
    }
    Remove-LocalUser -SID $user.SID
  }
  if (Test-Path -LiteralPath $root) {
    $resolved = (Resolve-Path -LiteralPath $root).Path
    if ($resolved -ne $root -or (Split-Path -Parent $resolved) -ne $env:ProgramData) { throw 'Unexpected temporary host directory' }
    Remove-Item -LiteralPath $resolved -Recurse
  }
}


