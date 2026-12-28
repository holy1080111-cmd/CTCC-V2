# Historical55 bootstrap and reviewed Linux owner upgrades

`config/compose.native-only.override.yaml` is an explicitly historical physical55
owner template. It is **not** the current58 application or a general database
initializer. Migration is pinned to `0055`, matching
`scripts.provision_native_roles_v1`. The old `upgrade head` command would have
produced58 and then correctly failed the55-only grant procedure.

All five services require an explicit profile and `restart=no`. The API has no
credentials, dependencies or health/readiness claim; even selecting its separate
profile executes only an unconditional refusal. No intermediate55 server can be
started through this template. The final Windows launcher independently requires
real physical58 and genuine current role/recovery checks.

## Preserve the actual database first

Do not start Docker Desktop merely to inspect the old installation: existing
`restart=unless-stopped` containers may resume the preserved legacy API. Preserve
the original `C:\CTCC-V2` source, private files, container/service metadata,
database/volume identity, backup and complete old intent/reservation/exposure
state first. A fresh database, research lab or new profile cannot stand in for
those records. Unknown state remains unknown and blocks rollout.

Before any owner command below, require the exact reviewed source image/archive,
manifest/dependencies, actual cluster/database/owner identity, retained-state
checkpoint, direct hostname-verified TLS and private pinned CA, and pre-created
distinct restricted roles. The historical Compose template does not create TLS
certificates, login roles or authenticate a retained volume. Its inherited base
volume/default server settings are not proof of these prerequisites. Do not
activate it until a separately reviewed retained-volume/TLS setup is present.
Do not inject a host `.env` or expose a DSN/password on a command line or report.

For the sealed revision-1 Stop copy, the offline verifier
`scripts.retained0055_stop_inventory_v1.verify_stopped0055_files_v1` takes a
held directory descriptor, the two original private inventory byte strings,
the retained acceptance receipt and independently reviewed SHA256 pins. It
checks the revision-0 parent and revision-1 journal, directory identity, entry
set, file metadata and content hashes. Its receipt covers stopped files only.
Keep both sealed copies offline. A separate approved working copy is required
for catalog inspection, and the revision-0 Stop command must never be replayed
against revision 1.

When using the old Compose loader, its base file still interpolates
`POSTGRES_PASSWORD` before the override removes that field. An isolated,
reviewed owner environment can use a clearly synthetic nonsecret placeholder
for that removed input; the effective model must contain only
`POSTGRES_PASSWORD_FILE`, never the inline field. Never supply the old runtime
environment just to satisfy interpolation. Effective-config inspection is
read-only and grants no permission to start services.

## Stopped revision 1 inventory

For an owner-only 0055 copy with the recorded negative Stop, use
`run_stopped0055_role_inventory_supervisor_v1` on Linux. Its private request
uses `ctcc.retained_pg.stopped0055_role_inventory_request.v1` and binds both
physical inventories, the accepted Stop receipt and the post-Stop snapshot.
The supervisor mounts the sealed copy read-only and starts PostgreSQL on a
new isolated copy. Two independent read-only transactions must agree with
the recorded revision 1 snapshot. Both transactions roll back. The report
contains counts and digests. It checks the same stopped account controls
and unresolved activity counts required by the 0055-to-0056 upgrade. An
empty account control table is reported as a failed prerequisite. The
report grants no authority to migrate, unlock, or trade.

For the separate disposable grants rehearsal, the supervisor
`run_stopped0055_role_rehearsal_supervisor_v1` requires a new private tmpfs
mount and the same sealed inventory chain. Its dedicated request schema is
`ctcc.retained_pg.stopped0055_role_rehearsal_request.v1`, with confirmation
`REHEARSE 0055 RESTRICTED GRANTS ON DISPOSABLE COPY ONLY`. It verifies
the original owner-only state, creates the restricted accounts, and applies
the existing 28, 11 and 3 grants. The private copy switches its owner to
SCRAM over TLS. The verifier requires rejection of an incorrect password,
two successful owner observations and two post-grant readbacks. Destroy
the temporary mount on exit. Credentials stay inside the private copy.

To prepare a single offline working database, the distinct Linux supervisor
`run_stopped0055_workspace_supervisor_v1` requires the same private temporary
mount, two sealed inventories and Stop receipt, with request schema
`ctcc.retained_pg.stopped0055_workspace_request.v1` and confirmation
`PREPARE ONE OFFLINE STOPPED 0055 WORKSPACE`. It refuses an existing
destination. After role and TLS verification, clean shutdown and original
file verification, it copies the descendant into a new root-owned directory
`/root/ctcc-retained-0055-workspace`. It reads the full copy back against
the post-grant inventory. Verify the full canonical `accepted.json` against
the supervisor receipt and inventory digest. The separate `private` directory contains the four
connection files, TLS material, host access rules and reviewed owner pins.
Keep these files outside exports and reports. Revalidate these inputs before
using the separate stopped-account procedure. The workspace receipt grants
no permission to launch services or authorize trading.

## Existing42-grant physical55 route

Run the following only from the exact reviewed source on the Linux owner host.
All uppercase shell values below denote reviewed **file paths or public hashes**;
none contains credential text. Pin files differ by stage and bind their actual
physical predecessor. Do not manufacture a newer head, role receipt or approval.

For a genuine retained pre55 database, the historical owner migration stops at55;
the historical provisioner then requires55 and installs exactly28+11+3 grants to
the three already-created restricted login roles. It independently reads them
back. A partial commit is a failure requiring review, never a grant retry. The
effective Compose dependency is `postgres healthy -> migration55 completed ->
provision55`; it cannot run the provisioner directly after58.

If the retained 0055 ledger has a stopped legacy singleton and no account
controls or control journal, the negative-only setup below can create the
first stopped account record. It requires the three restricted roles, all
42 grants, current signed Demo identity and the exact reviewed owner route.
Run this only on the separately approved working database with the private
native-only Demo settings, all order writes disabled and services stopped.

```sh
python -B -m scripts.initialize_demo_stopped_control_0055 \
  --create-stopped-control-0055 --instrument "$INSTRUMENT" \
  --reviewed-pins-file "$PINS56_FILE" --reviewed-pins-sha256 "$PINS56_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE"
```

The command preserves the legacy singleton and requires ten zero activity
counts. It commits the Stop and journal together and verifies both with two
independent readbacks. For uncertain commit or readback, replace the create
flag with `--reconcile-only`. Never repeat the write. An existing control,
even for another account, blocks creation. The receipt does not grant
startup or trading authority.

For a stopped physical55 database with reviewed V2 pins, check the owner
inventory before selecting the upgrade command. The pins must identify all
three existing roles and their OIDs. The check uses the owner login only.

```sh
python -B -m scripts.native_owner_upgrade_0056_v1 \
  --inspect-reviewed-native-owner-0055 \
  --reviewed-pins-file "$PINS56_FILE" --reviewed-pins-sha256 "$PINS56_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE"
```

`DB0055_OWNER_INVENTORY_VERIFIED` requires two matching read-only inventories.
These cover the native profile catalog, the three pinned role identities,
all 42 existing grants, stopped controls, unresolved local activity and the
retained rows. The receipt reports zero role logins and zero commit attempts.
The upgrade independently checks all three logins and repeats its own checks.
Missing role pins, unsupported catalog state or an incomplete inventory
require review. Keep sealed retained copies offline throughout this process.

For an already verified physical55 database with those 42 grants, use the
reviewed55-to56 migration:

```sh
python -B -m scripts.native_owner_upgrade_0056_v1 \
  --upgrade-reviewed-native-owner-0055-to-0056 \
  --reviewed-pins-file "$PINS56_FILE" --reviewed-pins-sha256 "$PINS56_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE"
```

After its independent committed readbacks, verify the actual restricted56 graph
and unchanged42 grants. Do not invoke an ungranted56 bootstrap over this already
granted account. The source58 historical adapter preserves actual physical56;
it does not rewrite a source/DB observation to a different version.

## Alternative: actual ungranted physical56

If independent inspection proves actual56 with pre-created restricted login
roles and **no grants yet**, the existing target planner and attended Linux
grant command provide the supported42-grant path:

```sh
python -B -m scripts.native_owner_target_plan_0056_v1 \
  --inspect-reviewed-owner-target \
  --reviewed-inputs-file "$TARGET_INPUTS_FILE" --reviewed-inputs-sha256 "$TARGET_INPUTS_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE" \
  --private-plan-directory "$PRIVATE_PLAN_DIRECTORY"

python -B -m scripts.native_owner_grant_0056_v2 --apply-reviewed-grant \
  --plan-file "$PLAN_FILE" --plan-file-sha256 "$PLAN_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE" --journal-directory "$JOURNAL_DIRECTORY"
```

The exact terminal acknowledgement, original durable one-shot journal and
independent restricted-login readback remain mandatory. This command explicitly
refuses Windows because its journal durability policy is unsupported there;
that restriction is unchanged. Planner/grant exit2 means inert owner DATA,
not application startup or trading authority. Do not use blind `&&`/automatic
retry around these commands. Uncertain attempts require the existing
`--reconcile-only` route with the same private plan/journal, never reapplication.

## Shared56 ->57 ->58 route

The57 and58 installers are read-only unless their explicit execute flag and
matching phrase are present. First run each without those two arguments and
inspect its genuine source, database, role, local stopped/flat and catalog result.
Then execute that same reviewed stage:

```sh
python -B -m scripts.native_owner_upgrade_0057_v1 \
  --reviewed-pins-file "$PINS57_FILE" --reviewed-pins-sha256 "$PINS57_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE" \
  --execute --confirmation "UPGRADE CTCC OWNER DB0056 TO DB0057"

python -B -m scripts.native_owner_upgrade_0058_v1 \
  --reviewed-pins-file "$PINS58_FILE" --reviewed-pins-sha256 "$PINS58_SHA256" \
  --owner-dsn-file "$OWNER_DSN_FILE" --ca-file "$CA_FILE" \
  --source-archive-file "$SOURCE_ARCHIVE_FILE" \
  --execute --confirmation "UPGRADE CTCC OWNER DB0057 TO DB0058"
```

The57 transaction adds the two fixed G12 grants, reaching44. The58 transaction
installs its exact additive migration and adds no Demo grants. Both retain their
real catalog/row/revision checks, transactional rehearsal and independent
postcommit readback. Unknown commit or late readback failure is terminal and
must not be automatically retried, downgraded, erased or called uncommitted.

Owner SQL acceptance does not prove exchange flatness. Continue only with the
[explicit58 stopped setup](windows_tool0058_stopped_setup.md), genuine signed Demo
identity/current account ingestion, complete preserved-state reconciliation and
the [current58 Windows tool](windows_tool_physical0058_v1.md). Arm stays OFF.
Dedicated Live roles/runtime are separate; an analysis profile or research
PostgreSQL directory is never promoted to a trading ledger.

## Validation scope

The effective-model tests reject `upgrade head`, `upgrade0058`, early/optional
grant dependencies, automatic restarts and API startup dependencies. A source
YAML test checks the actual template and executes only its fixed Python refusal
expression, with no Compose daemon, database, network, credentials or server.
These tests are not host provisioning, a migration execution or provider evidence.
