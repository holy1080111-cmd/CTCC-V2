# Find a native Demo operation after a lost response

On the manual Demo dashboard, enter the local CTCC operator token and choose
**查找本機交易紀錄**. Select the recorded operation to copy its reservation ID
into the reconciliation field, then choose **對帳此預留紀錄**. These actions do
not repeat an entry, Arm the account, cancel protection or release a risk hold.

The authenticated `GET /api/demo-automation/native/journal?limit=100` first uses
one original configured signed Demo account/config GET. The existing selector
pins the exact UID/session, actual physical database head and three restricted
roles. One bounded scoped SQL statement then reads local reservations. Unknown
identity, unreadable data or an unexpected catalog returns a refusal, never an
empty successful list. No owner database connection or new grants are used.

Native reservations are listed with unresolved records first. The response counts
unresolved older-contract records in the exact account and settlement currency
and pending leverage configurations for the exact account. Truncation is
explicit. The API response omits raw UID and credential/session values.

The default response remains v1. The dashboard requests `version=2` to show
the active leverage configuration's instrument, intent ID and durable phase.
One SQL snapshot covers the reservation page, both counts and the configuration
projection. The phase can remain visible after the original execution expiry.
Keep Stop active and retain the configuration intent ID for recovery. Use a
trade reservation ID in the reservation reconciliation field.

This is a local journal, not a fresh position/protection reconciliation. Every
row therefore says `protection_status=NOT_RECHECKED`; account completeness and
all execution/retry authority fields remain false. Even a locally empty list
does not establish exchange flatness. Entry continues to require the original
complete account source, qualification, fresh recheck, reservation and intent.

Read both the current status and the local journal before enabling entry,
leverage configuration, policy counter initialization or Clear Stop. The
dashboard requires the current token's valid journal read to show zero
unresolved records. The count is unknown on startup, after changing the token,
while rereading the journal, and after a failed or malformed response.
Ambiguous submissions and protected positions retain their original latches.
Stop, Emergency Stop and reconciliation remain available when the journal is
unknown, subject to their existing authorization and state checks.

## Cold recovery of an unattempted leverage configuration

DB0061 provides a stopped recovery profile. The owner upgrade preserves all
intent, attempt, result, and ledger history. The original stopped-mode
requirements still apply. The upgrade only carries an unresolved configuration
when the original intent is expired, prepared and has neither an attempt nor
a result, and the immutable Control journal proves a subsequent Stop.

The recovery command takes the full intent ID shown in the journal. On Windows,
use the installed release, its private `demo-recovery` profile, and the trusted
`$Python312` executable from the [Windows setup](windows_tool_physical0058_v1.md#prepare-and-install).

```powershell
.\scripts\Install-CTCC-0058.ps1 -Python $Python312 -Mode RecoverConfiguration -Tool demo-recovery -PackageRoot $ReleaseRoot -PackageIdentitySha256 $PackageIdentity -ProfileFile $DemoRecoveryProfile -ConfigurationIntentId $IntentId
```

This reads back an already committed result. Add `-ResolveConfiguration` to
append one result. Exit code `3` means the outcome requires an independent
readback. Run the command again with `-ResolveConfiguration` omitted. The
launcher verifies the release, its installed dependencies and the private
profile, then holds the runtime lock during recovery.

From an exact source checkout with private Demo settings and the restricted
writer, the same entry is `python -m scripts.recover_native_demo_leverage_0061_v1 --intent-id <id>`.
Its explicit write flag is `--resolve`. Recovery verifies the signed Demo
account identity, the held database role,
the original intent, the absence of an attempt and the persisted Stop before
it appends a result. An independent transaction reads back the committed result.

A cold result records no attempt in the CTCC ledger.
Attempted, verified-pending and unknown configurations remain held. Stop stays
active. Exchange flatness requires its own account reconciliation.

### Stopped database transition after recovery

The explicit DB0062 migration graph extends DB0061. The owner transaction
locks the version and exposure tables, checks both persisted Stop latches and
the Control journal head, and requires the absence of active local exposure,
reservations and configuration intents. It verifies the installed recovery,
protection and reporting definitions. The only data change is the Alembic
revision. Returning to DB0061 has the same stopped-state requirements and
preserves the cold result.

DB0062 identifies a locally reconciled database at the time of migration.
The Windows `demo-recovery` profile can open a stopped observation session on
DB0062. Startup verifies the actual restricted role and signed Demo account,
reads back the account Stop, and checks the independent shared restart latch.
The readiness status is `NATIVE_MANUAL_DEMO_POST_RECOVERY_STOPPED_V1`.
Authenticated status and history are available. **交易所曝險核對** starts a
fresh V7 inventory read for the configured Demo account. The tool measures the
scoped DB0062 ledger and Stop state before and after the exchange read, and
rejects a changed checkpoint or expired data. The verified packet and receipt
are written and read back in the configured private evidence directory. The
response distinguishes items observed empty from observed exposure.

DB0063 extends the stopped observation profile with a pinned PostgreSQL function.
The restricted writer receives only execute permission. The function reports
six exposure flags for the legacy tables in the same database snapshot as the
current ledger. A missing flag or any unresolved exposure refuses the
observation. The receipt records that the owner-only tables were checked.
Account history and execution admission require separate verification.
The `demo` profile and default Alembic graph use DB0058.
