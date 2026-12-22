# Local analysis installation

This installation is designed for the CTCC dashboard, offline analysis, and
persistent manual Paper on this PC. It uses a dedicated DB0058 cluster and
keeps Demo, Live, and automatic Paper execution disabled.

Use the [Windows offline viewer](offline_snapshot_only_windows.md) for snapshot
analysis without Docker or Paper state.

## Prepare and check

Use the absolute local path to `runtime\Scripts\python.exe` from a verified CTCC
Windows installation, or another reviewed CPython 3.12 executable. Use that
same executable for the PowerShell commands on this page. Create a separate,
detached Git worktree at the reviewed deployment commit. Choose a permanent
absolute path outside your development checkout and use it for this installation.

```powershell
$CtccPython = 'C:\path\to\verified-ctcc-installation\runtime\Scripts\python.exe'
if ($CtccPython -notmatch '^[A-Za-z]:[\\/]' -or -not (Test-Path -LiteralPath $CtccPython -PathType Leaf)) {
    throw 'Set CtccPython to the exact reviewed Python executable'
}
& $CtccPython -I -B -c "import sys; raise SystemExit(sys.implementation.name != 'cpython' or sys.version_info[:2] != (3, 12))"
if ($LASTEXITCODE -ne 0) { throw 'CTCC requires CPython 3.12' }

$Repository = 'C:\path\to\CTCC-V2'
$DeploymentCommit = '<reviewed full Git commit SHA>'
$DeploymentSource = 'C:\CTCC-Paper-' + $DeploymentCommit.Substring(0, 8)
git -C "$Repository" worktree add --detach "$DeploymentSource" "$DeploymentCommit"
if ($LASTEXITCODE -ne 0) { throw 'CTCC deployment checkout failed' }
Set-Location -LiteralPath "$DeploymentSource" -ErrorAction Stop
```

Keep this worktree clean and at its original path. The installer records the
resolved checkout path and exact commit. In each new PowerShell session, set
`$CtccPython` to the same reviewed executable and `$DeploymentSource` to the
deployment checkout. For an existing installation, use the deployment checkout
recorded when it was prepared. Return to that checkout before running commands.

Prepare a new private installation directory from the deployment worktree.

```powershell
& $CtccPython -B -m scripts.prepare_local_analysis_installation --prepare
```

The installer verifies the Git commit, tree, and `MANIFEST.sha256`. It creates
an owner-only directory under `%LOCALAPPDATA%` containing the API token,
PostgreSQL maintenance password, rendered Compose file, empty `compose.env`,
and installation record. Record the returned `installation_root` and
`project_name`. Preparation and checking report
`CONFIGURATION_VERIFIED_STARTUP_UNACCEPTED` without starting Docker or
connecting to PostgreSQL.

Set the installation and project values from the preparation result. In each
PowerShell session, use these values and the same local Docker Desktop
endpoint. Run both checks before each normal start.

```powershell
$Install = '<installation_root>'
$Project = '<project_name>'
$DockerEngine = 'npipe:////./pipe/dockerDesktopLinuxEngine'
Set-Location -LiteralPath $DeploymentSource -ErrorAction Stop
& $CtccPython -B -m scripts.prepare_local_analysis_installation --check "$Install"
docker --host "$DockerEngine" compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" config --quiet
```

Both checks must pass. The installer verifies the private directory, exact
file set, generated Compose, and matching source checkout. Keep its token and
password files private.

## Provision once

Start local Docker Desktop in Linux-container mode on an amd64 engine. Run
first-time provisioning explicitly for the new prepared directory.

```powershell
& $CtccPython -B -m scripts.prepare_local_analysis_installation --provision-fresh "$Install"
```

The command rechecks the installation and exact source, builds the application
image, and uses the pinned PostgreSQL image. The build and image pull can fetch
public dependencies. Provisioning allocates three fresh external volumes for
this installation.

- `<project_name>-postgres-data` holds the dedicated PostgreSQL data.
- `<project_name>-postgres-tls` holds the PostgreSQL TLS files and client
  authentication rules.
- `<project_name>-paper-profile` holds the verified Paper profile and private
  API and database connection files.

The setup workers create the private TLS CA and a PostgreSQL certificate for
the internal hostname `postgres`. They generate the owner and restricted
actor passwords inside the provisioning containers and use SCRAM
authentication. The dedicated database follows the verified canonical DB0055
catalog through revision `0058`. Provisioning checks the complete catalog and
exact Paper privileges, then writes the bound profile. It shuts down the
bootstrap PostgreSQL process, independently verifies clean data-directory
control state, and publishes the final `pg_hba.conf`. Cleanup removes the
exited temporary containers and the provisioning network.

Wait for `PAPER58_PROVISIONED_STARTUP_UNACCEPTED`. This receipt covers the
provisioned database and verified clean stop. The next step verifies startup
against that database. If provisioning is refused or interrupted, retain the
installation directory, receipt or refusal output, and any volumes it
created. A cleanup failure can occur after a valid database has been created
and the workers have exited. Keep the installation pending for a separate
maintenance review. Fresh provisioning requires an unused installation.

## Start and use

After first-time provisioning succeeds, start the checked project.

```powershell
docker --host "$DockerEngine" compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" up -d --wait --no-build
```

At each start, PostgreSQL uses a private temporary copy of the provisioned
client authentication policy. Compose checks the exact policy bytes before
starting PostgreSQL. If the policy is missing or has changed, startup exits
with `CTCC_POSTGRES_AUTH_POLICY_REFUSED`. Its Compose health check connects
over loopback, verifies the certificate for `postgres` against the provisioned
CA, and requires a successful `SELECT 1` in the dedicated database.
The API verifies the read-only profile, the image source, and the server,
database, and role identities before recovering Paper. The API listens on a Unix
socket. Its internal network with PostgreSQL and Redis has no external egress.
A separate relay forwards requests from the published loopback port to the API
socket.

The provisioned PostgreSQL server certificate is valid for 365 days and the
CA certificate for 397 days. Paper verifies the server certificate chain
and hostname when it connects. Expired or mismatched TLS material blocks
Paper startup and keeps readiness from passing. Use the [stopped TLS
maintenance procedure](#renew-postgresql-tls) with the deployment that
includes it.

Use the read-only TLS inspector to see the installed CA and server certificate
dates and verify the provisioned authentication policy. The inspector uses one
isolated container on the local Docker Desktop engine and works with the project
stopped. Run it from the installer’s exact deployment checkout when that checkout
includes the inspector.

```powershell
& $CtccPython -B -m scripts.inspect_paper58_docker_tls_v1 "$Install"
```

For the reviewed `37213845` installation, run the inspector from the reviewed
source that contains it and supply that installation’s original deployment
checkout.

```powershell
$InspectorSource = 'C:\path\to\reviewed-inspector-checkout'
Push-Location -LiteralPath $InspectorSource -ErrorAction Stop
try {
    & $CtccPython -B -m scripts.inspect_paper58_docker_tls_v1 "$Install" --deployment-source "$DeploymentSource"
} finally {
    Pop-Location
}
```

The JSON result gives the observed UTC validity interval for each certificate.
`PAPER_TLS_CURRENT` exits successfully. `PAPER_TLS_EXPIRED`,
`PAPER_TLS_NOT_YET_VALID`, and `REFUSED` exit with a failure code. Continue to
use `/readiness` after the normal start to check the running Paper service.

Open the dashboard address printed during preparation after `/readiness`
reports `ready` for database head `0058`. The default addresses are
`http://127.0.0.1:8100/dashboard` and
`http://127.0.0.1:8100/readiness`. The dashboard uses the `api_token` file in
your private Windows installation directory. Use the same token as the
`X-CTCC-Token` header for local API requests. Keep it out of chat,
screenshots, and reports.

Manual Paper activity uses the same API token and persists through PostgreSQL across restarts. Automatic Paper ticks and execution stay off. To analyze historical data, select an exported MarketSnapshot JSON file. CTCC recomputes the analysis at its recorded capture time. To cancel or close, first read the local Paper ledger. Select the pending order or open position, enter an explicit close price when applicable, and confirm the action with the local token. The page uses only the local server. Readiness and the dashboard do not establish trading or market-data completeness.

The browser retains one unresolved-operation marker at this local origin across reloads and tabs. Use a browser with Web Locks and local storage enabled. The marker records only the operation type and opaque identifiers for the operation, target, runtime, and installation. The token, price, order payload, and ledger stay out of browser storage. If a write result is unknown, keep the marker. Restart the same local installation, read the persisted ledger with the local token, and explicitly confirm reconciliation before any further simulator write. A pending or missing record does not prove the previous action failed. A different installation, a same-process read, or unavailable browser storage keeps writes blocked. The browser never retries an unresolved write automatically.

## Export an OKX public snapshot for local analysis

Run the exporter separately from the offline viewer or Paper service using the
CTCC checkout and its installed dependencies. Use two fresh owner-private
directories outside the checkout, one for the raw journal and one for the
export. On Windows, the existing `scripts.local_analysis_private_dir.create_private_work()`
helper creates these directories with the same owner-only permissions as a
local installation. On Linux, create them with mode `0700`.

```powershell
& $CtccPython -B -m scripts.export_public_analysis_snapshot --instrument BTC-USDT-SWAP --journal "<private journal directory>" --output "<private output directory>" capture
```

The command also supports `ETH-USDT-SWAP`. It makes one anonymous attempt at the
fixed Global OKX public REST and WebSocket origins, keeps the original journal,
and verifies it again before exporting. It reads no account credentials and
does not start a trading service. Select the resulting `MarketSnapshot.json`
in the viewer. Keep `snapshot-receipt.json` with the journal so that the source
time, instrument, and hashes can be checked later. Incomplete capture leaves
the rejected journal for diagnosis and produces no usable snapshot. A failed
output readback may leave files in the output directory. Use files only after
the command succeeds and the receipt hash matches the snapshot.

To check the original pair in the browser, select the snapshot and
`snapshot-receipt.json` together in the same file dialog. The copied
`<name>.receipt.json` filename is also supported. The browser checks the exact
snapshot SHA-256, instrument and observation time against the receipt before
analysis. An invalid or mismatched receipt stops the import. The receipt stays
in the browser. A snapshot selected alone still runs offline analysis and
shows that no receipt was provided. A matching receipt does not authenticate
the source or grant trading authority.

To reproduce an existing accepted snapshot without network access, replace
`capture` with `replay --plan-sha256 <digest> --journal-sha256 <digest>` and use
another empty output directory. Replay retains the original observation time.
If an interrupted export left only `MarketSnapshot.json`, use the same pinned
replay command with `--resume-output` and that directory. The exporter verifies
the existing snapshot byte-for-byte and adds only the missing receipt. Use the
pair after the command succeeds and both files have been read back. For any
other output inventory, retain the previous directory and replay into a new
empty one.
The exporter requires ticker/mark and quote receipts within five seconds of
capture completion and allows a funding data-return age of at most sixty
seconds for local analysis. Observations dated after receipt still fail.
These exports carry no trading eligibility or historical availability claim.

## Stop, preserve, recover

Use the same installation directory and project name.

```powershell
docker --host "$DockerEngine" compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" down
```

Use this command without `-v` to retain the project volumes. Keep the private
installation directory along with the external PostgreSQL data, TLS, and
Paper profile volumes. These resources belong to the exact installation that
created them. The next normal start uses `--check` and `up -d --wait --no-build` with the
same directory and source. First-time provisioning applies only to a fresh
installation.

If Docker Paper stopped unexpectedly and reports `container_paper_socket_refused`
on restart, run the same project's `down` command first. Wait for it to finish,
and keep the project stopped throughout recovery.
From the exact checkout that prepared this installation, run the following.

```powershell
& $CtccPython -B -m scripts.prepare_local_analysis_installation --recover-socket "$Install"
```

This command checks that the project and socket volume are detached, verifies
the stale Unix socket through a read-only mount, and removes just the transient
socket volume. The PostgreSQL, TLS, Paper profile, and Redis volumes stay in
place. After `STALE_SOCKET_VOLUME_REMOVED`, use the normal `--check` and
`up -d --wait --no-build` commands, then check `/readiness`. If recovery
reports a refusal or an uncertain readback, preserve the installation and
remaining volumes for review.

Keep the original deployment checkout, private installation directory, and
volumes together for rollback. Use a separate deployment checkout and
installation for a newer commit.

## Renew PostgreSQL TLS

Run this procedure from the exact deployment checkout that prepared the
installation and that includes the renewal command. A deployment prepared
from an earlier commit remains bound to that commit.

Stop manual activity, run the project's `down` command above, and keep the
project detached during maintenance. Retain a private backup of the stopped
installation and its volumes. Renew the certificate as follows.

```powershell
& $CtccPython -B -m scripts.prepare_local_analysis_installation --renew-tls "$Install"
```

The command checks the stopped project's volume and image identities. A
network-disabled maintenance worker replaces the dedicated CA, PostgreSQL
server certificate and key, and the Paper profile's CA pin. It verifies the
hostname `postgres` and the new chain before publication. The database and
Redis volumes stay detached. The SCRAM policy, local tokens, connection files,
and bound database identity are preserved. A separate read-only inspection
verifies the new certificate after the worker exits. The command reports
`PAPER_TLS_RENEWED` and leaves the project stopped.

If the command was interrupted before reporting success, keep the project
stopped and use the explicit resume command from the same checkout.

```powershell
& $CtccPython -B -m scripts.prepare_local_analysis_installation --resume-tls-renewal "$Install"
```

While a prepared renewal is incomplete, the staged files or journal block
Paper startup. Resume reads the retained journal and completes only the
recorded replacement. If the interruption left no complete journal, use the
read-only TLS inspection to check whether a clean pair is already published.
If the inventory remains uncertain, preserve the stopped installation and
backup for review. Keep the old and new certificate files paired with their
respective trust roots when handling backups.

After `PAPER_TLS_RENEWED`, use the normal `--check` and
`up -d --wait --no-build` commands. Confirm `/readiness` and read the existing
Paper ledger before continuing manual operations. PostgreSQL's
[`verify-full` certificate verification](https://www.postgresql.org/docs/17/libpq-ssl.html)
checks both the chain of trust and the server hostname.

## Save and review the Paper ledger offline

The local Windows Paper installation on port 8102 can save its simulated
orders, positions and balances to a portable JSON file. Start the original
Paper installation and wait for the dashboard to be ready. Pause manual
operations during export and use a new private output directory outside the
checkout. On Windows, use the existing
`scripts.local_analysis_private_dir.create_private_work()` helper to create an
owner-protected working directory. On Linux, use a directory owned by the
operator with mode `0700`.

```powershell
& $CtccPython -B -m scripts.paper_portable_ledger export --token-file "<original Paper directory>\api_token" --directory "<private output directory>"
```

Record the returned export SHA-256 with the file. The tool makes two
authenticated reads of the same persistent local runtime and verifies that
the view is unchanged. It keeps the original simulated order and position
identifiers in `paper-state.json`. The token and its raw installation
binding stay out of the export. Existing files are preserved. Use an export
only after the tool reports verification.

```powershell
& $CtccPython -B -m scripts.paper_portable_ledger inspect --directory "<private output directory>" --sha256 "<recorded export SHA-256>"
```

Inspection works with Paper stopped. It checks the file against the
recorded digest, validates order-to-position links, recalculates statistics
from the Paper view, and recomputes the existing durable Paper state
checksum. The export captures the local API view at the time of the two
reads. Keep the original Paper database and recovery journal for service
restart and full database recovery.
