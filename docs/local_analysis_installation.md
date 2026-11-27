# Local analysis installation

This installation is designed for the CTCC dashboard, offline analysis, and
persistent manual Paper on this PC. It uses a dedicated DB0058 cluster and
keeps Demo, Live, and automatic Paper execution disabled. Docker runtime
acceptance remains pending.

Use the [Windows offline viewer](offline_snapshot_only_windows.md) for snapshot
analysis without Docker or Paper state.

## Prepare and check

Use Windows with Python 3.12 and a clean checkout of the exact CTCC source you
intend to run. Prepare a new private installation directory.

```powershell
py -3.12 -B -m scripts.prepare_local_analysis_installation --prepare
```

The installer verifies the Git commit, tree, and `MANIFEST.sha256`. It creates
an owner-only directory under `%LOCALAPPDATA%` containing the API token,
PostgreSQL maintenance password, rendered Compose file, empty `compose.env`,
and installation record. Record the returned `installation_root` and
`project_name`. Preparation and checking report
`CONFIGURATION_VERIFIED_STARTUP_UNACCEPTED` without starting Docker or
connecting to PostgreSQL.

Set the following variables from the preparation result and check the same
directory. Use this check again before each normal start.

```powershell
$Install = '<installation_root>'
$Project = '<project_name>'
py -3.12 -B -m scripts.prepare_local_analysis_installation --check "$Install"
docker compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" config --quiet
```

Both checks must pass. The installer verifies the private directory, exact
file set, generated Compose, and matching source checkout. Keep its token and
password files private.

## Provision once

Start local Docker Desktop in Linux-container mode on an amd64 engine. Run
first-time provisioning explicitly for the new prepared directory.

```powershell
py -3.12 -B -m scripts.prepare_local_analysis_installation --provision-fresh "$Install"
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
docker compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" up -d --wait --no-build
```

PostgreSQL starts directly from the provisioned data volume. The API verifies
the read-only profile, the image source, and the server, database, and role
identities before recovering Paper. The API listens on a Unix socket. Its
internal network with PostgreSQL and Redis has no external egress. A separate
relay forwards requests from the published loopback port to the API socket.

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
python -B -m scripts.export_public_analysis_snapshot --instrument BTC-USDT-SWAP --journal "<private journal directory>" --output "<private output directory>" capture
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
docker compose --env-file "$Install\compose.env" --project-directory "$Install" -p "$Project" -f "$Install\compose.yaml" down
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
py -3.12 -B -m scripts.prepare_local_analysis_installation --recover-socket "$Install"
```

This command checks that the project and socket volume are detached, verifies
the stale Unix socket through a read-only mount, and removes just the transient
socket volume. The PostgreSQL, TLS, Paper profile, and Redis volumes stay in
place. After `STALE_SOCKET_VOLUME_REMOVED`, use the normal `--check` and
`up -d --wait --no-build` commands, then check `/readiness`. If recovery
reports a refusal or an uncertain readback, preserve the installation and
remaining volumes for review.

Keep the exact old source checkout when trying a newer CTCC commit. Stop the
old project and verify backups of its stopped volumes and private installation
directory independently before changing source. A new source uses a new
installation with its own volumes. For rollback, start the old source,
directory, and volumes together. Moving existing Paper state to another
source version requires a separate reviewed migration.

## Save and review the Paper ledger offline

The local Windows Paper installation on port 8102 can save its simulated
orders, positions and balances to a portable JSON file. Start the original
Paper installation and wait for the dashboard to be ready. Pause manual
operations during export and use a new private output directory outside the
checkout. On Windows, use the existing
`scripts.local_analysis_private_dir.create_private_work()` helper to create an
owner-protected working directory. On Linux, use a directory owned by the
operator with mode `0700`.

    python -B -m scripts.paper_portable_ledger export --token-file "<original Paper directory>\api_token" --directory "<private output directory>"

Record the returned export SHA-256 with the file. The tool makes two
authenticated reads of the same persistent local runtime and verifies that
the view is unchanged. It keeps the original simulated order and position
identifiers in `paper-state.json`. The token and its raw installation
binding stay out of the export. Existing files are preserved. Use an export
only after the tool reports verification.

    python -B -m scripts.paper_portable_ledger inspect --directory "<private output directory>" --sha256 "<recorded export SHA-256>"

Inspection works with Paper stopped. It checks the file against the
recorded digest, validates order-to-position links, recalculates statistics
from the Paper view, and recomputes the existing durable Paper state
checksum. The export captures the local API view at the time of the two
reads. Keep the original Paper database and recovery journal for service
restart and full database recovery.
