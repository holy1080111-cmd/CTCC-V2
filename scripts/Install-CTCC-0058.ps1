[CmdletBinding()]
param(
    [ValidateSet('Plan', 'Stage', 'Install', 'Reinstall', 'Verify', 'Configure', 'Check', 'CheckDemoConnection', 'ObserveDemoCurrentAccount', 'BootstrapDemoHistory', 'VerifyDemoHistoryGenesis', 'ExportAnalysisSnapshot', 'Launch', 'RecoverConfiguration', 'Upgrade', 'Rollback')]
    [string] $Mode = 'Plan',
    [Parameter(Mandatory = $true)] [string] $PackageRoot,
    [string] $PackageIdentitySha256,
    [string] $Wheelhouse,
    [string] $ProfileFile,
    [string] $Instrument,
    [string] $ConfigurationIntentId,
    [switch] $ResolveConfiguration,
    [ValidateSet('analysis', 'demo', 'demo-recovery', 'live', 'paper', 'report-0063', 'report-0064')] [string] $Tool = 'analysis',
    [ValidateRange(1024, 65535)] [int] $Port = 8128,
    [string] $Python = 'python.exe',
    [switch] $DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Bridge = 'import runpy,sys;root,module=sys.argv[1:3];sys.path.insert(0,root);sys.argv=[module,*sys.argv[3:]];runpy.run_module(module,run_name=''__main__'')'
$BootstrapProbe = @(
    'import platform,sys'
    'from pathlib import Path'
    'version=sys.version_info[:2]'
    'has_junction_check=version>=(3,12) and hasattr(Path,''is_junction'')'
    'is_install=sys.argv[1]==''install'''
    'is_windows_cpython=version==(3,12) and sys.platform==''win32'' and sys.implementation.name==''cpython'''
    'install_allowed=not is_install or (is_windows_cpython and sys.maxsize>2**32 and platform.machine().lower() in (''amd64'',''x86_64''))'
    'raise SystemExit(0 if has_junction_check and install_allowed else 1)'
) -join ';'
$SourceRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$PackageRoot = [IO.Path]::GetFullPath($PackageRoot)

function Test-CTCCBootstrapPython {
    param([string] $Interpreter, [string] $Requirement)
    try {
        $PSNativeCommandUseErrorActionPreference = $false
        & $Interpreter '-I' '-B' '-c' $BootstrapProbe $Requirement *> $null
        return $LASTEXITCODE -eq 0
    } catch {
        return $false
    }
}

function Invoke-CTCCPython {
    param([string] $Interpreter, [string] $Source, [string] $Module, [string[]] $Arguments)
    & $Interpreter '-I' '-B' '-c' $Bridge $Source $Module @Arguments
    if ($LASTEXITCODE -ne 0) { throw ('CTCC_STOP:{0}:VALIDATION_REFUSED' -f $Mode) }
}

try {
    if ($Mode -eq 'RecoverConfiguration') {
        if ($Tool -ne 'demo-recovery' -or $ConfigurationIntentId -cnotmatch '\A[a-f0-9]{64}\z' -or [string]::IsNullOrWhiteSpace($ProfileFile)) {
            throw 'CTCC_STOP:CONFIGURATION_RECOVERY_PROFILE_OR_INTENT_REQUIRED'
        }
    } elseif ($PSBoundParameters.ContainsKey('ConfigurationIntentId') -or $ResolveConfiguration) {
        throw 'CTCC_STOP:CONFIGURATION_RECOVERY_MODE_REQUIRED'
    }
    $PromptDemoConnection = $Mode -eq 'CheckDemoConnection' -and -not $PSBoundParameters.ContainsKey('ProfileFile')
    $DemoObservationModes = @('ObserveDemoCurrentAccount', 'BootstrapDemoHistory', 'VerifyDemoHistoryGenesis')
    if (($Mode -eq 'CheckDemoConnection' -or $Mode -in $DemoObservationModes) -and ($Tool -ne 'demo' -or (-not $PromptDemoConnection -and [string]::IsNullOrWhiteSpace($ProfileFile)))) {
        throw 'CTCC_STOP:DEMO_OBSERVATION_PROFILE_REQUIRED'
    }
    if ($Mode -eq 'ExportAnalysisSnapshot') {
        if ($Tool -ne 'analysis' -or $PSBoundParameters.ContainsKey('ProfileFile') -or $Instrument -cnotin @('BTC-USDT-SWAP', 'ETH-USDT-SWAP')) {
            throw 'CTCC_STOP:ANALYSIS_SNAPSHOT_ARGUMENTS_REFUSED'
        }
    } elseif ($Mode -in $DemoObservationModes) {
        if ([string]::IsNullOrWhiteSpace($Instrument)) { throw 'CTCC_STOP:DEMO_OBSERVATION_INSTRUMENT_REQUIRED' }
    } elseif ($PSBoundParameters.ContainsKey('Instrument')) {
        throw 'CTCC_STOP:DEMO_OBSERVATION_MODE_REQUIRED'
    }
    $IsStaging = $Mode -in @('Plan', 'Stage', 'Upgrade')
    if (-not $IsStaging -and $PackageIdentitySha256 -notmatch '^[a-f0-9]{64}$') {
        throw 'CTCC_STOP:PACKAGE_IDENTITY_REQUIRED'
    }
    $BootstrapRequirement = if ($Mode -in @('Install', 'Reinstall')) { 'install' } else { 'verify' }
    if (-not (Test-CTCCBootstrapPython $Python $BootstrapRequirement)) {
        $Code = if ($BootstrapRequirement -eq 'install') { 'PYTHON_312_X64_REQUIRED' } else { 'PYTHON_312_OR_NEWER_REQUIRED' }
        Write-Output ('CTCC_STOP:{0}:{1}' -f $Mode, $Code)
        exit 1
    }
    if ($IsStaging) {
        # Upgrade stages a DIFFERENT directory. It never activates a profile,
        # migrates a DB, touches old files, rolls policy out or restores Arm.
        $Operation = if ($Mode -eq 'Plan' -or $DryRun) { 'plan' } else { 'stage' }
        Invoke-CTCCPython $Python $SourceRoot 'scripts.windows_tool_0058_v1' @($Operation, '--package', $PackageRoot)
        exit 0
    }
    Invoke-CTCCPython $Python $SourceRoot 'scripts.windows_tool_0058_v1' @('verify', '--package', $PackageRoot, '--identity-sha256', $PackageIdentitySha256)
    if ($Mode -in @('Verify', 'Rollback') -or ($DryRun -and $Mode -notin @('Install', 'Reinstall', 'ExportAnalysisSnapshot'))) {
        # Rollback only verifies a preserved release. Its matching PRIVATE
        # profile must then be launched explicitly. No DB downgrade or switch.
        exit 0
    }
    if ($Mode -in @('Install', 'Reinstall')) {
        if ([string]::IsNullOrWhiteSpace($Wheelhouse)) { throw 'CTCC_STOP:OFFLINE_WHEELS_REQUIRED' }
        $InstallArguments = @($Mode.ToLowerInvariant(), '--package', $PackageRoot, '--identity-sha256', $PackageIdentitySha256, '--wheelhouse', ([IO.Path]::GetFullPath($Wheelhouse)))
        if ($DryRun) { $InstallArguments += '--dry-run' }
        Invoke-CTCCPython $Python $SourceRoot 'scripts.windows_tool_0058_v1' $InstallArguments
        exit 0
    }
    $RuntimePython = Join-Path $PackageRoot 'runtime\Scripts\python.exe'
    $RuntimeSource = Join-Path $PackageRoot 'source'
    if ($Mode -eq 'ExportAnalysisSnapshot') {
        $SnapshotArguments = @('--instrument', $Instrument, 'installed-capture', '--package', $PackageRoot, '--identity-sha256', $PackageIdentitySha256)
        if ($DryRun) { $SnapshotArguments += '--dry-run' }
        Invoke-CTCCPython $RuntimePython $RuntimeSource 'scripts.export_public_analysis_snapshot' $SnapshotArguments
        exit 0
    }
    if ($Mode -eq 'Configure' -or $PromptDemoConnection) {
        $ConfigurationArguments = @('--package', $PackageRoot, '--identity-sha256', $PackageIdentitySha256, '--mode', $Tool, '--port', $Port.ToString())
        if ($PromptDemoConnection) { $ConfigurationArguments += '--check-demo-connection' }
        Invoke-CTCCPython $RuntimePython $RuntimeSource 'scripts.configure_windows_tool_0058_v1' $ConfigurationArguments
        exit 0
    }
    if ([string]::IsNullOrWhiteSpace($ProfileFile)) { throw 'CTCC_STOP:PRIVATE_PROFILE_REQUIRED' }
    if ($Mode -eq 'RecoverConfiguration') {
        $RecoveryArguments = @('--profile', ([IO.Path]::GetFullPath($ProfileFile)), '--configuration-intent-id', $ConfigurationIntentId)
        if ($ResolveConfiguration) { $RecoveryArguments += '--resolve-configuration' }
        $PSNativeCommandUseErrorActionPreference = $false
        & $RuntimePython '-I' '-B' '-c' $Bridge $RuntimeSource 'scripts.launch_windows_tool_0058_v1' @RecoveryArguments
        $RecoveryExitCode = $LASTEXITCODE
        if ($RecoveryExitCode -notin @(0, 1, 3)) { throw 'CTCC_STOP:CONFIGURATION_RECOVERY_UNEXPECTED_EXIT' }
        exit $RecoveryExitCode
    }
    $Operation = switch ($Mode) {
        'Check' { '--check' }
        'CheckDemoConnection' { '--check-demo-connection' }
        'ObserveDemoCurrentAccount' { '--observe-demo-current-account' }
        'BootstrapDemoHistory' { '--bootstrap-demo-history' }
        'VerifyDemoHistoryGenesis' { '--verify-demo-history-genesis' }
        default { '--serve' }
    }
    $ReportTools = @('report-0063', 'report-0064')
    $Launcher = switch ($Tool) {
        'paper' { 'scripts.run_paper58_owned_v1' }
        { $_ -in $ReportTools } { 'scripts.run_native_retrospective_notion_outbox_0063_v1' }
        default { 'scripts.launch_windows_tool_0058_v1' }
    }
    $LaunchArguments = @('--profile', ([IO.Path]::GetFullPath($ProfileFile)), $Operation)
    if ($Mode -in $DemoObservationModes) {
        $LaunchArguments += $Instrument
    }
    if ($Tool -eq 'report-0064') {
        $LaunchArguments += @('--database-head', '0064')
    } elseif ($PSBoundParameters.ContainsKey('Tool') -and $Tool -ne 'paper' -and $Tool -notin $ReportTools) {
        $LaunchArguments += @('--expected-mode', $Tool.ToLowerInvariant())
    }
    Invoke-CTCCPython $RuntimePython $RuntimeSource $Launcher $LaunchArguments
    exit 0
}
catch {
    # Never print exception text: private file paths/DSNs/inputs may be inside.
    Write-Output ('CTCC_STOP:{0}:REFUSED' -f $Mode)
    exit 1
}
