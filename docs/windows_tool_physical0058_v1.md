# Windows tool package for physical0058

This is a separate exact-source installation, not the historical physical0056
trust descriptor. Its package/profile JSON is inert DATA. It never attests to
an account being flat, grants an Arm, or replaces current SQL/market/account
reconciliation. The preserved September DB0017 and its private archives remain
untouched. Do not point a fresh empty DB at an account to conceal old local
intents, unknown submissions, reservations or exposure.

The package offers four fixed applications.

| Tool | Application | Startup behavior |
| --- | --- | --- |
| Analysis | Existing offline snapshot viewer | No database, exchange or order calls; imported data remains unverified. |
| Paper | Persistent manual Paper and offline snapshot analysis | Requires a separately provisioned fresh PostgreSQL 0058 database, exact role checks and successful Paper restart recovery. |
| Demo | Canonical manual Demo application | Genuine physical0058 full role/catalog preflight, then genuine main startup/restart recovery. No restored Arm or scheduler. Normal protected holding and engineering round-trip remain separate UI actions. |
| Live | Dedicated manual Live application | Default OFF. Missing dedicated private runtime stays `NOT_CONFIGURED`. Configured startup only persists/reads the negative stop; a current exact human challenge is required for any one-shot entry. |

All listeners bind only `127.0.0.1`, use one worker, disable reload, proxy headers
and access logs. Opening the Live page does not supply trading authority. The
Demo compatibility flag still contains `0056` in its name; the new launcher
independently requires a real SQL head and full restricted graph at **0058**
before main startup, and checks main's actual recovery head again afterward.
No old descriptor or head projection is used.

## Prepare and install

Run the source-owned `scripts/Install-CTCC-0058.ps1`. `Plan` is the default.
Set `$Python312` to the full path of a trusted Windows CPython 3.12 x64
installation outside the candidate release. Supply `-Python` explicitly when
the Windows PATH selects a different Python. Source staging and verification
also accept Python 3.12 or later with `Path.is_junction` support. `Install` and
`Reinstall` require Windows CPython 3.12 x64 to match the pinned wheel inventory.
Use a clean final checkout and a NEW release directory outside it. `Stage`
checks the full manifest, exact Git blobs/tree, Git archive commit and tar
tree, Windows dependency lock/metadata, and all59 migration-source files with
single actual source head0058. Both exact `source.tar` (compatible with the
owner maintenance tools) and `source.zip` are retained with independent hashes.
The application version comes from the archived `pyproject.toml`.

```powershell
$Python312 = 'C:\Program Files\Python312\python.exe'
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Plan -PackageRoot C:\CTCC-Releases\reviewed-final
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Stage -PackageRoot C:\CTCC-Releases\reviewed-final
```

Retain the printed public `package_identity_sha256` with final CI/release
evidence. Later steps require this exact digest. It does not signify CI passed.
`Install` requires a complete reviewed Windows CPython3.12 x64 wheel directory.
Every wheel is checked against the archived lock, and pip is invoked with
`--no-index --no-deps --require-hashes`. No dependency network fallback exists.
The isolated interpreter lives in this release's `runtime` directory. An OS
byte lock excludes installation/reinstallation while its tool is running.
Process exit/crash releases the lock without deleting safety records.

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Install -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest> -Wheelhouse C:\CTCC-Wheels -DryRun
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Install -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest> -Wheelhouse C:\CTCC-Wheels
```

`Reinstall` repeats the same locked offline operation. It never deletes a
source directory, private profile, database, accepted journal or outbox. A
partial stage or failed install refuses; it is not automatically repaired,
deleted or activated. Keep it for diagnosis and stage a different directory.
Stage and Verify support long paths inside the archived source tree on Windows.
Keep the release directory itself short enough for the separate Python runtime
and dependency installation.

The actual Windows PowerShell5.1 rehearsal found that embedded double quotes
in a native `-c` argument were removed before Python received them. The reviewed
bridge now uses a Python single-quoted `__main__` literal, preserving native
argument boundaries and source identity checks. A default Windows policy may
refuse `.ps1` execution. For a locally reviewed, hash-verified release, the
operator can invoke only that process as `powershell.exe -NoProfile
-ExecutionPolicy Bypass -File ...`; no machine/user policy change is needed.
The [double-click desktop launcher](windows_tool_desktop_0058_v1.md) uses the
release's isolated Python directly and does not invoke PowerShell.

## Private configuration and launch

`Configure` prompts locally and never accepts secrets as command arguments or
prints them. It creates a NEW NTFS directory under LocalAppData with only the
current user/System granted access. No machine policy or existing ACL changes.
Configure each desired tool separately, using different loopback ports.
The Demo wizard offers Standard (default) or the canonical HighVol Momentum
profile. Both choices write a versioned risk preset to the new private Demo
profile. Its limits include two open positions, 0.5% structural stop risk per
trade, 1% aggregate stop risk, a USDT 300 margin bucket and a 60% aggregate
margin ceiling. The 3x, 5x, 8x, 10x and 20x steps cap the leverage available to
each risk tier. Each candidate must still meet the current portfolio limits.

The preset enables the scoped risk calculation for native qualification. The
calculation uses zero timed cooldown internally. Legacy automation keeps its
existing timed cooldown and trade-count state. The preset requires complete
reconciliation, a flat start, the corresponding Control policy pin and a
separate manual Arm for execution. Earlier Demo profiles remain readable and
require a new wizard profile to enter this native qualification path. HighVol
uses the same risk, publication, recheck, reservation, intent and submission
chain.

The Windows Demo profile pins the OKX Global Demo REST origin at
`https://openapi.okx.com` and the public WebSocket at
`wss://wspap.okx.com:443/ws/v5/public`. A Demo entry requires a signed account
configuration with Read and Trade permissions and one allowed IPv4 binding.
The post-publication check verifies that this binding is still the same before
creating an order intent. [OKX WebSocket port update](https://www.okx.com/docs-v5/log_en/#websocket-port-8443-discontinuation)

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Configure -Tool analysis -Port 8128 -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest>
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Configure -Tool demo -Port 8129 -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest>
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Configure -Tool live -Port 8130 -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest>
```

The wizard prints the resulting private file locations and nonsecret setup
status. The local API
token remains in the private `api_token` file; paste it only into the local
tool password field, never chat, a URL, logs or a report. The page holds it in
memory. Notion worker flags default OFF; existing reviewed destination/token
files can be bound by the private profile without moving them into a package.

For normal use, double-click `source/Open-CTCC.cmd`, select the matching private
`tool-profile.json`, and wait for the local page. Selection is explicit on each
launch. The desktop route opens a page only after checking the newly launched
process's real listener PID, one-use startup nonce and exact package identity.
It does not select an existing profile, run the wizard or restore Arm.

`CTCC_WINDOWS_TOOL_CONFIG_FILE` is the single opt-in configuration route. It
requires owner-only regular files, exact source/package/schema pins and a
closed per-tool field allowlist. It supplies **every Settings field** at init
priority with `_env_file=None`, including defaults and `None`, so neither a
working-directory `.env` nor ambient secret/risk/Live flags override it.
Without this variable, the existing Settings behavior is unchanged.

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Check -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest> -ProfileFile <private profile path>
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Launch -PackageRoot C:\CTCC-Releases\reviewed-final -PackageIdentitySha256 <reviewed digest> -ProfileFile <private profile path>
```

For `Check` and `Launch`, an explicit `-Tool` must match the private profile's
mode. A mismatch stops before settings or service initialization. When the
flag is omitted, the launcher uses the profile mode. Paper uses its dedicated
launcher. Windows Live setup also verifies the pinned runtime configuration
hash again before creating any database connection.

`Check` verifies only local files/interpreter/dependencies/settings. Its output
explicitly says `database_head=NOT_OBSERVED`, with no account/flat/Arm claim.
Actual startup/recovery can still refuse. Demo credentials/three restricted
TLS roles and an existing stopped legacy state must already be genuinely
provisioned. Live uses its distinct dedicated runtime configuration, never a
Demo DSN/identity fallback. Its legacy write flags remain OFF even when the
dedicated source credentials are configured.

### Diagnose a Demo connection before starting the tool

From a local console, run the installed release's check with its private Demo
profile:

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode CheckDemoConnection -Tool demo -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $DemoProfile
```

The launcher checks the installed source, dependencies and selected profile,
then sends one signed Demo account configuration GET to the configured
official endpoint. Run this while the tool is closed. It does not start the
API, contact the database, retry the request or submit an order. Add
`-DryRun` to verify the package without sending the request.

Before setting up PostgreSQL or saving a Demo profile, omit `-ProfileFile` and
keep `-Tool demo`. The installed tool prompts for the Demo key, secret and
passphrase in the local console, uses them for one signed GET to the pinned
Global Demo origin and exits. The prompted credentials and the result do not
become a saved profile. The console is required for hidden input. With
`-DryRun` the command verifies the installed package without prompting.

Read the diagnostic JSON's `status`. `SIGNED_CONFIG_OBSERVED` confirms that
the single read succeeded. `IP_NOT_WHITELISTED` (OKX `50110`) reports an IP
rejection. Check the key's binding against the current egress address in the
registered account. The code alone cannot establish the site, key identity or
saved whitelist. The result contains no
account ID, IP, credentials or raw exchange response. Account identity,
complete reconciliation and execution eligibility still require their
separate checks.

### Capture current Demo account source while stopped

Close the tool and verify the database is provisioned and stopped using the
[physical0058 setup](windows_tool0058_stopped_setup.md). Use the installed Demo
profile and a permitted instrument:

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode ObserveDemoCurrentAccount -Tool demo -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $DemoProfile -Instrument BTC-USDT-SWAP
```

This uses the same private configuration, verifies the actual DB0058 schema
and restricted roles, then selects the signed Demo account with one pinned
read lease. The native CURRENT page chain runs between two independent
observations of the same stopped Control event. The raw account evidence uses
private storage and existing durable database custody. A change in Control or
the private configuration withholds the final receipt and retains any evidence
already committed by the collector.

`CURRENT_ACCOUNT_SOURCE_OBSERVED` gives the SHA256 of the archived
`db0058-current-source-observation.json`. The receipt binds the CURRENT
chain and records `ENDPOINTS_ONLY` for the Control samples. Full account
history, exposure reconciliation, flat start and order permission require
their own checks. No API or scheduler starts. Add `-DryRun` to validate the
package locally before attempting collection.

### Establish the first measured Demo history observation

Run this once against a freshly provisioned **DB0058** history index and its
private Demo profile. Close the tool and confirm the account's persisted Stop
and absence of an Arm before beginning.

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode BootstrapDemoHistory -Tool demo -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $DemoProfile -Instrument BTC-USDT-SWAP
```

The bootstrap uses the exact installed dependencies and the original signed
Demo account and history collector. It persists the raw evidence and the first
account observation. The append transaction requires the same stopped Control
event and an empty original index. After commit, the tool independently rereads
sequence one, the measured balance evidence, and the private source bundle.
It also verifies the unchanged configuration before publishing a receipt.

The output gives the SHA256 of the private
`db0058-measured-history-genesis.json` receipt with
`MEASURED_HISTORY_GENESIS_OBSERVED`. Admission remains `DENY` and the
receipt marks the history tail and account completeness as unverified. There
are zero order writes. A late refusal preserves committed observations and raw
evidence. A further bootstrap against an existing sequence one refuses. Use
`-DryRun` to verify the package without opening a provider session or writing
an observation.

### Verify the committed first observation after a refusal

Use the same installed Demo profile while stopped to independently replay
an existing sequence one. This runs one signed account selection and
rechecks the original database observation and its measured balance.

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode VerifyDemoHistoryGenesis -Tool demo -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $DemoProfile -Instrument BTC-USDT-SWAP
```

`MEASURED_HISTORY_GENESIS_READBACK_VERIFIED` reports the SHA256 of a new
private readback receipt. The receipt binds the original first batch and
the unchanged stopped Control event. History and Control database writes
are zero. Original acquisition evidence remains available for reconciliation.
Complete history, custody and execution eligibility require their own evidence.
Add `-DryRun` to verify the package locally.

### Export a public snapshot on Windows

Run this from the installer for the exact installed release. Close any tool
running from that same release first so the exporter can hold its runtime lock.

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode ExportAnalysisSnapshot -Tool analysis -Instrument BTC-USDT-SWAP -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity
```

Use `ETH-USDT-SWAP` to capture ETH instead. Add `-DryRun` to verify the installed
release and runtime without creating private directories or making a request.
The capture makes one anonymous attempt at the fixed Global OKX public REST and
WebSocket origins. The collector refuses a nonempty `SSL_CERT_FILE`,
`SSL_CERT_DIR` or `SSLKEYLOGFILE` before opening either connection. It opens
no account or database. The success result gives
the snapshot, receipt and raw journal locations. Select the snapshot and
receipt together in Analysis or Paper. Keep the raw journal for verification.
Both pages show the contract, UTC snapshot time, price and four timeframe
readings. Selecting another file clears the prior result and receipt status.
Paper orders and simulated quotes still require separate manual input.
Failed captures preserve any journal or files already written and withhold
the success result. [Snapshot and receipt validation](local_analysis_installation.md#export-an-okx-public-snapshot-for-local-analysis)

### Persistent Paper on Windows

Use the installed package with a fresh, dedicated PostgreSQL 17.11 database at
revision `0058`. It must have the reviewed fresh owner profile and separately
provisioned restricted Paper actor. Complete that maintenance step before
configuring Paper. Use authenticated, direct TLS connections for the two roles
and the SHA256 of the independently verified CA. The retained bootstrap-owner
ledger has a separate continuation. [Paper database and role requirements](paper58_owned_startup_design_v1.md)

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Configure -Tool paper -Port 8131 -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Check -Tool paper -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $PaperProfile
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode Launch -Tool paper -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $PaperProfile
```

`Configure` prompts for the two database URLs without displaying them. It
prints the new private `paper-profile.json` path for `$PaperProfile`. The
profile binds three separate secret files in the same owner/System-only NTFS
directory. `Check` verifies those files, the CA and the installed package
without connecting to PostgreSQL. `Launch` holds the package runtime lock
until the server stops. Use the printed loopback URL after `/readiness`
reports `ready`. The dashboard and Paper token use the same installation
binding as the recovered service. Stop with `Ctrl+C` before reopening or
reinstalling.

## Offline fault checks

Run the component checker from a reviewed checkout with the Windows CPython
3.12 validation lock and the exact source project installed in that isolated
environment. Use a short build directory when installing the source wheel so
the Windows wheel builder can create deeply nested module paths.

```powershell
& $ValidationPython -B -m scripts.verify_offline_chaos_subset_v1 --archive $SourceTar --archive-sha256 $VerifiedSourceTarSha256 --output $NewEvidenceDirectory
```

Use the independently verified TAR digest. The checker verifies the source and
installed package inventory, runs the fixed Windows cases on loopback, and
publishes a report, JUnit and SHA256SUMS. The report records
`scope=local_regression_only` and `full_chaos_acceptance=false`.

## Upgrade, activation and rollback

`Upgrade` is `Stage` into a different version directory. It neither changes a
current profile nor starts a process. It does not migrate DB0017 or automatically
adopt its data. The existing reviewed owner0057→0058 tool remains a separate
maintenance operation with its original source/route/role/flat local guards.
An account not yet reconciled against all preserved local state remains
ineligible for policy rollout. Complete current account, positions, ordinary
pending, algo pending, tracked exposure, local uncertain state, reservations
and unresolved intent reconciliation is required before any actual risk
configuration/rollout; the native action independently enforces it. No installer
closes positions, cancels protection, changes existing leverage or Arms.

`Rollback` verifies a preserved package. Launch only its matching private
profile after the existing recovery procedure; there is no DB downgrade,
automatic profile rebinding, restored Arm or order replay. If the installed
schema/catalog differs from the old release, its genuine startup must refuse.
Preserve existing protection and risk holds while reconciling. Do not erase
unresolved state to make a rollback start.

Staging and installation operate only in the explicitly chosen release
directory; they do not start an OS service, Docker, WSL or a database, or change
an existing deployment. Explicit Launch starts the chosen local tool. Final deployment remains gated by
the final exact-source CI and parent-controlled real reconciliation. Gate3 and
actual trading examples are deferred at the user's direction and are not
reported as passed by this installer.
