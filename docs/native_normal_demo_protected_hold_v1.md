# Native normal Demo protected holding

This is an engineering implementation, not venue acceptance evidence or a claim
of strategy profitability. Normal entry requires the genuine selected physical
DB0058 profile and its exact installed predicate/trigger bodies. Earlier profiles
refuse this action before Arm; importing the schema specification installs nothing.

`POST /api/demo-automation/native/entry-hold` accepts the original fixed native
entry request plus the exact additional confirmation
`HOLD OKX DEMO POSITION WITH ORIGINAL TP SL`. The operator must also type the
existing Arm and execution phrases. It reuses the original native qualification,
G12 publication, fresh execution recheck, atomic reservation, durable intent and
single-use order transport. It does not enable the legacy scheduler or retry.

After an independently verified full fill and active original protection, the
same authenticated request commits the fill receipt and the unique protected-hold
lineage in one locked database transaction. A separate session verifies both
records, replays the original pages and confirms the reservation is still
`uncertain`, revision 3. The same-request owner then disarms, closes its
HTTP/SDK/read resources, commits and reopens the cleanup journal, and retires the
matching in-memory ownership graph. The result is `protected_hold`, with retained
risk and no execution/retry authority.

The dashboard presents normal holding separately from the explicit acceptance
round trip at `/native/arm-execute`. That acceptance action still immediately
performs its original controlled close after a protected fill. It must not be
described as normal holding.

Both entry routes can return `qualification_no_trade` with `WAIT`, `CANCEL`
or `NO_TRADE` when the verified original qualification stops before G12 and
reservation. The original source is retired and the exact Control owner
commits a release that clears its Arm and expires its lease. An independent
database readback and successful resource cleanup are required before the
response. An uncertain cleanup follows the emergency-stop path. The dashboard
refreshes status and the journal after a confirmed result. Any new attempt
requires a separate manual authorization.

After G12, R7 can return a separate `CANCEL` before the ledger starts. The
supported cases require verified stale source timestamps or an adverse
executable price that fails net R/R while the unchanged candidate passes.
The cancellation binds the original publication, requires independent
readback of the denial evidence and uses the same durable Control release.
An unknown reservation or order result retains its normal recovery path.

`POST /api/demo-automation/native/reconcile` selects the original reservation and
opens a new bounded DATA-only source. Open-position readback requires a distinct
fresh read session after the retained capture. It binds the fresh parent order
and position IDs to the original fill and requires the detail and pending
inventories to agree on the original exchange OCO ID, unchanged mark-price
triggers, covered size and untriggered state. Complete recent and historical
same-instrument fill pages through the observed cutoff must replay the original
entry fills without foreign fills. The cutoff uses the fill record-generation
timestamp. Current position mark must still lie inside the bracket.

An admitted readback is written and independently replayed from the SQL journal.
Risk and the stop remain in force. An incomplete chain, changed identity or
ambiguous position remains unresolved. The general account inventory only
reports structural bracket observations until the original reservation is
verified through this route. This route never recreates Arm, resubmits an entry
or cancels protection.
[OKX order details](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-order-details)
[OKX recent fills](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-days)
[OKX historical fills](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-months)

For a terminal original OCO, the new collector retains the exact algo details,
one child order, original entry order, full entry/exit fills, all-account fill
window, current/archive bill chains, balances, positions, pending orders, algos,
leverage and before/after account identity. The original TP, SL, mark triggers,
side and covered size must still match. Missing fields, partial exits, conflicting
pages, foreign activity, ambiguous children or unresolved chronology refuse
resolution. Funding bill generation time is a cashflow observation and is not
reported as accrual time.

The finite DB0058 original-protective-exit predicate and an independent new-session
raw/SQL readback must both pass before transition to `reconciled_flat`, revision 4.
No owned manual-close intent or old own-close closure proof is fabricated. A
fresh process can verify the durable journal without claiming ownership of the
historical process's sockets. The UI clears its known protected-position latch
only for this exact terminal classification with verified fresh-resource cleanup;
generic successful requests do not unlock another entry.

The original typed request's exact field digest and the normal protected-entry
purpose commit inside the consumed intent before its first possible POST. The
writer and the final transport compare the independent intent readback with the
same request. The purpose is bound to the reservation and the exact existing
inner intent and has no execution or retry authority.

After a restart before the paired commit, recovery can read that purpose from
the committed intent. It must first confirm the absence of an existing HOLD and
controlled-close intent. Fresh account and original order pages must then
prove full fill and working original protection. Recovery can commit the paired
records without claiming the old caller's disarm or resource cleanup. It
preserves risk if the order or original protection cannot be proven. Historical
unmarked intents remain eligible for their original journal and closure checks.
A generic observation alone does not establish normal-entry purpose.

If a marked entry is already flat before the first observed active protection,
recovery can retain retrospective terminal evidence. It re-reads the parent by
order ID, checks its attached protection client ID, and follows that ID to one
effective OCO and its one child. Complete entry and exit fills, account history,
and the flat inventory must corroborate the outcome. The source records this
as terminal evidence with risk retained. DB0058 preserves the distinct raw
manifest and evidence without a flat transition or a claim that protection was
observed active earlier. The DB0059 successor verifies the same raw evidence,
original marked intent, and freshly corroborated flat account under the account
lock before it releases risk. The terminal witness and revision 4 commit together.
A separate transaction reads back and replays both.
[OKX algo order details](https://www.okx.com/docs-v5/en/#order-book-trading-algo-trading-get-algo-order-details)
[OKX order details](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-order-details)

The DB0058 schema and inner intent version are unchanged. Deploy the matching
application reader and writer together. Earlier application builds reject the
extended intent bytes. Preserve the updated reader for account reconciliation
after new marked intents have been committed.

An isolated PostgreSQL 17.11 TLS run at `026dd8d3` exercised the installed DB0058
roles and triggers with a declared synthetic protected short in long/short
position mode. The public original-OCO test resolved the reservation to flat,
appended a subsequent journal record, and independently read back the result
and the same installed catalog. It selected
`test_actual0058_public_original_oco_closure_and_new_postflat_journal_preserve_lineage[_template3]`.

The original-OCO reporting path has separate synthetic raw-journal and spool
checks in [the DB0058 reporting guide](native_original_oco_reporting_0058.md).
MFE, MAE and other unobserved values remain incomplete. Request binding,
refusal ordering and the dashboard latch also have offline tests. Actual venue
OCO semantics and authenticated end-to-end Demo acceptance remain pending.

## DB0059 recovery console

The owner upgrade command `scripts.native_owner_upgrade_0059_v1` defaults to
read-only verification of the reviewed source archive, owner TLS route and
restricted roles. A stopped migration requires `--execute` with the exact
confirmation `UPGRADE CTCC OWNER DB0058 TO DB0059`. It preserves eligible
marked Demo records in `uncertain` with risk retained, verifies the existing
journal, and grants one predicate privilege to the pinned writer. Keep the
reviewed pins and owner connection files private. A commit with an unknown
result requires independent installed-head readback before any further action.

Use the same Windows installer with `-Mode Configure -Tool demo-recovery` to
create a private DB0059 profile, and `-Mode Launch -Tool demo-recovery` with that
profile to open the console. The launcher verifies the exact DB0059 schema and
roles before signed account recovery. Restart confirms the durable account and
shared emergency stops before the console becomes ready. The console provides
authenticated local journal discovery and explicit reservation reconciliation.
Arm, order actions, leverage changes, counter initialization and clearing the
stop are unavailable in this profile.

`reconstruct_native_retrospective_oco_forensics_v59` replays the retained
terminal pages against the original reservation, candidate and intent. It
projects fills, signed fees and rebates, gross realized PnL, and holding time.
It records posted funding cash separately from effective funding accrual.
Full net PnL, price-path metrics and missing quote references remain unknown.
The receipt is private DATA. DB0059 does not grant this receipt eligibility
for the active DB0058 reporting policy or its outbox.

## Local reporting for a retained DB0059 closure

DB0060 is a separate reporting profile for stopped accounts and settled
reservations. Its explicit Alembic entry point verifies the preceding DB0059
definitions, rejects active or unresolved records, and preserves the committed
closure. Generic venue startup and the manual Demo API refuse this head.

From the reviewed source, run the stopped owner tool with private inputs. The
canonical JSON pins bind the commit, source tree, exact archive, manifest,
PostgreSQL TLS route, database and owner identity, and the names and OIDs of the
writer, custody and frame-reader roles. Keep the pins file and owner DSN file
private and supply their paths to the command.

```powershell
$Owner0060Args = @(
    '--reviewed-pins-file', $PinsFile
    '--reviewed-pins-sha256', $PinsSha256
    '--owner-dsn-file', $OwnerDsnFile
    '--ca-file', $CaFile
    '--source-archive-file', $ExactSourceArchive
)
python -B -m scripts.native_owner_upgrade_0060_v1 @Owner0060Args
```

The default run verifies the pinned head, stopped local inventory and role
grants through read-only connections. An authorized DB0059 upgrade uses the
same arguments with the exact confirmation below. The tool rehearses and rolls
back within the locked transaction, then commits the migration and one writer
`EXECUTE` grant together. Independent readback verifies the installed state.

```powershell
python -B -m scripts.native_owner_upgrade_0060_v1 @Owner0060Args --execute --confirmation 'UPGRADE CTCC OWNER DB0059 TO DB0060 REPORT ONLY'
```

If commit or readback is uncertain, leave the database stopped and use
independently reviewed installed-head pins for read-only verification. The tool
does not retry the migration or roll back a committed upgrade. A disposable TLS
fixture can verify this workflow. An existing operator database needs its own
reviewed pins, explicit confirmation and installed-head readback. This workflow
checks local database state and does not contact OKX or Notion.

With the exact source manifest and the private local outbox configured, the
one-shot command takes the reservation digest from a committed retrospective
closure:

```powershell
python -B -m scripts.prepare_native_retrospective_report_0060_v1 --reservation-id <reservation_sha256>
```

The command requires `SUBMISSION_OUTBOX_ENABLED=true` in the reporting
process. Venue flags, venue credentials, and the Notion delivery worker are
disabled in this process. The writer verifies the stopped account and
reconstructs the report from the immutable closure. FORENSICS, READY, and the
spool record commit together. Independent connections verify the report and
the projection receipt. A repeat checks the existing bytes and receipt before
returning success. Oversize or incomplete evidence remains pending. The command
creates a private local queue record.

Run delivery as a separate reporting process with the same private queue and
restricted DB0060 roles. The delivery process additionally requires
`NOTION_OUTBOX_ENABLED=true`, the pinned destination configuration and the
private Notion token file. Both reporting processes use
`PAPER_PERSISTENCE_ENABLED=false`, `PAPER_AUTO_TICKS=false`,
`OKX_DEMO_OBSERVABILITY_ENABLED=false` and `OKX_DEMO_SOAK_ENABLED=false`.
The delivery worker reads the committed spool, projection receipt and local
envelope twice in separate transactions. The process disposes the
SQL engines before it can obtain a one-use delivery capability. Retries use
the existing durable outbox journal.

```powershell
python -B -m scripts.run_native_retrospective_notion_outbox_0060_v1
```

Use `--once` to process one scheduled pass. It can return early when a report
is not due or a previous delivery must be reconciled.
