# Independent Notion outbox runtime

The worker defaults to OFF. The current native DB0058 Demo path requires both
outbox flags, the same pinned private producer and delivery root, and an
eligible issuer-backed submission. Before loading the token or contacting
Notion, it obtains two independent readbacks of the exact outcome, transport
issuer, projection receipt, envelope digest and eligibility. A local
`.json`/`.state` pair alone cannot grant delivery. The Analysis and Paper tools
do not start the reporting worker. Synthetic worker tests exercise downstream
recovery and do not establish real Notion delivery.

When creating a new Windows Demo profile with `Configure -Tool demo`, choose
the reporting mode at the final prompt.

| Choice | Effect on the new profile |
| --- | --- |
| 1 or Enter | Both workers remain off. |
| 2 | Verify and link the local Notion destination and token files. Both workers remain off. |
| 3 | Enable the local submission projector only. No Notion token is required. |
| 4 | Enable the projector and Notion delivery on the same new private queue. |

For 2 or 4, provide the existing private destination file, its reviewed SHA256
and the private token file path. Setup validates those files locally. The
workers start only after successful Demo startup and recovery. Option 4 still
requires fresh Notion schema verification and source admission for delivery.
Existing profiles and their queues retain their own settings and journals.

`SubmissionReportingRepository.inspect_notion_delivery_source(...)` provides a
read-only diagnostic for one exact report ID and envelope hash. It verifies the
local outbox pair, replays the committed private submission/spool lineage, and
compares any database projection receipt to the same queue, report and envelope.
Every result has `delivery_authority=false` and `execution_authority=false`.
Legacy outcome rows with unverified transport authenticity cannot supply
eligible spools or projection receipts. The diagnostic does not perform HTTP,
repair files or create a delivery permit. The native DB0058 route uses its own
restricted source permit and current binding before dispatch.
The diagnostic's file/DB observations are separate reads, not one atomic
snapshot across concurrent publishers; its only safe current use is to locate
missing evidence.

`app.main` owns the default-off `NotionOutboxRuntime` lifecycle. The runtime has
its own thread and event loop. Durable filesystem checks, local token permission
checks, and HTTP do not execute on the API/trading event loop. Reporter startup,
missing configuration, destination mismatch, or Notion failure cannot stop API
startup or invoke an order callback. Core shutdown runs before reporter shutdown;
the latter still runs if a core shutdown operation raises.

The worker uses the existing append-only `outbox` and `NotionDeliveryAdapter`.
It does not construct trading reports from arbitrary data or call exchange code.
Only real, accepted post-submit payloads belong in its trusted queue. Deployment
must bind the producer and worker to the same persistent queue and destination.
An empty queue is not evidence of delivery or Demo acceptance.

For a prepared report, the worker verifies the pinned local destination bytes,
loads a private token, performs authenticated database/data-source GET readback,
and validates all four property IDs, names and types before claiming it. The
database must contain the pinned data source. Membership and schema come from
separate API responses, with direct requests and no hidden HTTP retry. Schema
changes cause the verification to refuse.
[Database retrieval](https://developers.notion.com/reference/retrieve-database),
[data-source retrieval](https://developers.notion.com/reference/retrieve-a-data-source),
[API versioning](https://developers.notion.com/reference/versioning).

Notion can set a cookie in a GET response. Binding requests use explicit
cookie-free `Request` objects, reject a client that already has cookies before
IO, and clear response cookies after each closed response. This allows each
database/data-source readback to start from the same isolated client state
without sending the response cookie on a later request.

Fair passes contain at most 16 reports, processed one at a time under a separate
native process lease and a total async deadline. Each uses the existing durable
lease, dispatch marker, and verified envelope. Delivered/exhausted reports remain
terminal. Expired claimed work can recover; expired dispatching work becomes
uncertain. An ambiguous page create or cancellation never automatically creates
another page. An uncertain or unresolved dispatched report pauses every later
request, including schema GETs after restart. Orphan journals from a late
publication failure are retained. A detected missing envelope or state journal
pauses the whole queue before schema GET; the runtime checks the pairing again after
schema readback, before each dispatch, immediately before a page-create request
after the adapter's remote query, and after each report attempt. It never repairs
or deletes a partial record automatically. These are cooperative observations,
not one atomic exclusion boundary spanning Notion network IO: a different
producer can publish a partial record after the last local check while a request
is in flight. The following check pauses later HTTP, but cannot unsend an earlier
Notion request. Holding the shared queue lock across network IO would reject
concurrent durable producer writes, especially on Windows. This limitation does
not grant order authority; runtime reporting acceptance remains pending until
real delivery and recovery are verified.
If the final local check itself fails before `/v1/pages` is called, the adapter
records a receipted `not_created_retryable` result and the runtime pauses that
pass even if a later root scan succeeds. A genuine ambiguous create remains
`uncertain`; only a fresh explicit pass after the local cause is resolved can
consider the receipted unsent job again.
Unknown work needs explicit outbox reconciliation while workers are quiesced.
Independent queues and external Notion edits do not have an exactly-once guarantee.

Missing/bad configuration reports a static `pending` code and retries with a
bounded delay (up to 300 seconds). A verified rate limit honors `Retry-After`
through append-only, hash-linked cooldown records in `.notion-runtime` beneath
the trusted queue. The cooldown survives worker/process restart and is shared
by cooperating runtimes. Missing or malformed limits remain paused until an
explicit quiesced recovery. The delivery adapter retains uncertain state for a
rate limit after dispatch; expiry of a cooldown cannot resolve that uncertainty.
Arbitrary response
bodies and exception details never enter runtime logs. Current local status is
available at `app.state.notion_outbox_runtime`; it grants no execution authority.
[Rate-limit contract](https://developers.notion.com/reference/request-limits).

## Secure local setup

The packaged setup command takes the runtime REST token through a local
hidden-input prompt, never through chat, command arguments, environment
variables, or a report. The setup command performs GET requests only and leaves
the worker disabled. It
reads actual property IDs from the API and independently reads back the complete
binding. A mismatch fails closed; the tool does not create replacement fields.

The original CTCC destination and verified field names can be supplied without
asking the operator to rediscover them. Run from the installed canonical source,
using its validated Python environment and the real persistent producer queue:

```powershell
python -m scripts.setup_notion_outbox `
  --outbox-root '<absolute existing persistent outbox directory>' `
  --database-id 13d5e61fce534184a42e0b01c4f372d3 `
  --data-source-id cbbdc739-2723-4e07-a5d7-7d4d1395658e `
  --report-id-property-name '報告名稱' `
  --envelope-sha256-property-name 'Outbox Envelope SHA256' `
  --payload-sha256-property-name 'Outbox Payload SHA256' `
  --metadata-json-property-name 'Outbox Metadata JSON'
```

The report-ID property must have `title` type and the other three must have
`rich_text` type, as required by the reviewed adapter. The 2026-09-23 connector
readback identifies `報告名稱` as the title field; `報告編號` is a separate text
field and cannot bind this role. A 2026-10-08 connector readback confirmed the
database/data-source IDs and these four names, but the connector projection
does not provide the four opaque property IDs. The connector's generic
text-field description alone cannot attest those REST types. On 2026-10-11, an
operator-authorized dedicated `CTCC V2 Outbox` connection was limited to this
one report database and to read/insert content. A one-shot loopback password
form supplied its token directly to the packaged setup function; the token was
not put in chat, an environment variable, a command argument, or a report.
Authenticated GET-only readback pinned the four actual property IDs and types
in a user-only local private file. The worker remains disabled and no Notion
page was created by setup; automatic delivery and Demo acceptance are still
unverified.
On 2026-10-13, the existing private token and pinned destination passed a new
authenticated GET-only database/data-source schema readback. The nonsecret
receipt is `../validation-results/notion-binding-readback-20261013.json` outside
the source tree. This confirms the binding at that observation time, not a
Notion page write, outbox delivery, or Demo acceptance. The reviewed setup
left the worker disabled; this readback did not enable it.
On 2026-10-18, the existing user-only token and the same pinned destination
passed another authenticated GET-only database/data-source schema readback.
The nonsecret receipt and its scope addendum are
`../validation-results/notion-binding-readback-20261018.json` and
`../validation-results/notion-binding-readback-20261018.addendum.json`.
The developer portal also showed that this connection already shares exactly
the CTCC single-trade report database and has read/insert content capabilities.
The local source worktree had an unrelated uncommitted V7 diagnostic at the
readback time; the receipt is a Notion binding observation, not an exact-source
CI result. No Notion page was created and the worker remains blocked by the
submission-source authority guard.
Generic interactive database/source/property selection is available when
nonsecret options are omitted.

### Verify the existing private binding

Use the existing absolute file paths and destination SHA256 recorded by setup.
Pass the token file path and keep the token bytes private. This mode requires no
outbox root or password prompt.

```powershell
python -B -m scripts.setup_notion_outbox --verify-existing `
  --token-file '<existing owner-private token file>' `
  --destination-file '<existing owner-private destination file>' `
  --destination-sha256 '<recorded destination SHA256>'
```

The command verifies local permissions and the destination digest, then performs
exactly one database and one data-source GET on success. It verifies the pinned
membership and all four property IDs, names and types, and rereads the private
files before printing a redacted result. It leaves the files, queue, Notion
database and worker unchanged. `EXISTING_BINDING_VERIFIED` records read-only
schema access at that observation time. A failure returns a fixed refusal.

### Inspect the local queue

From the installed source directory, use the packaged Python to verify the
existing private queue and count its durable states.

```powershell
python -B -m scripts.setup_notion_outbox --inspect-local `
  --outbox-root '<absolute private outbox root>'
```

`LOCAL_OUTBOX_STATUS_VERIFIED` includes the total number of verified jobs and a
count for every outbox state. A total of zero identifies an empty queue.
An incomplete pair, broken journal, busy queue, or more than 64 jobs returns
`LOCAL_OUTBOX_STATUS_REFUSED` and exit code 1. The command publishes no partial
counts. Inspection leaves queue bytes intact and makes no PostgreSQL or Notion
request. An uncertain job remains uncertain, including after restart. These
counts record local journal state and grant no delivery or order authority.

### Check or reconcile an uncertain delivery

Use the report ID, the envelope SHA256 and the current uncertain event SHA256
from the existing outbox job. Both operations take the same process lease as
the reporting worker and honor the stored provider cooldown. Inspection
performs two schema GETs and an exact-title data-source query. It verifies the
active page's parent and all four pinned values, then rereads the local job
and destination configuration.

```powershell
python -B -m scripts.setup_notion_outbox --inspect-uncertain '<report ID>' `
  --outbox-root '<absolute private outbox root>' `
  --envelope-sha256 '<recorded envelope SHA256>' `
  --uncertain-event-sha256 '<current uncertain event SHA256>' `
  --token-file '<existing owner-private token file>' `
  --destination-file '<existing owner-private destination file>' `
  --destination-sha256 '<recorded destination SHA256>'
```

An empty query leaves the job uncertain. Duplicate pages, incomplete results,
a content mismatch or a changed local job also leave the job uncertain. Query
absence never authorizes a retry after an ambiguous create. The
[Notion query contract](https://developers.notion.com/reference/query-a-data-source)
defines the read-only POST endpoint.

To record an exact match, replace `--inspect-uncertain` with
`--reconcile-delivered` and add `--receipt-file '<new absolute private file>'`.
The command verifies the match again. It writes and rereads the new private
receipt before appending a delivered event referencing that receipt's SHA256.
An existing receipt is preserved. A late local failure can leave the receipt
saved, so verify the current journal before running the command again. Both
operations leave Notion pages unchanged and grant zero order authority.

Setup defaults to `%LOCALAPPDATA%\CTCC\private-notion` on Windows and
`~/.local/share/CTCC/private-notion` on POSIX. Token files are created exclusively,
with a protected current-user-only Windows DACL or POSIX mode `0600`, before
token bytes are written. Parent directories and the exact native file handle are
pinned during permission/owner/identity validation, IO and readback. Windows
denies replacement while the handle is open; POSIX uses relative no-follow open
and checks descriptor identity/owner/mode/link count before and after IO. Existing
files are never overwritten. The tool rejects
Git/source/workspace paths, evidence and release-archive directories, queue
paths and reparse paths. A managed checkout's sibling validation workspace is
excluded when identified; named validation, checkpoint and final-evidence
directories are excluded even without that workspace marker.
Only the exact new file's Windows permissions change, never machine policy or
directory ACLs. Token files must be excluded from every source/archive/evidence
bundle and build context. In containers, provision the private token read-only
outside the image and maintain ownership/permissions for the runtime identity.

Successful setup prints only nonsecret paths and the destination-file SHA256:

| Runtime setting | Meaning |
| --- | --- |
| `NOTION_OUTBOX_ENABLED` | Defaults to `false`; delivery also requires an eligible source-backed report and the configured producer on the same private root |
| `NOTION_OUTBOX_ROOT` | Absolute, existing persistent producer queue |
| `NOTION_OUTBOX_TOKEN_FILE` | Private external token file |
| `NOTION_OUTBOX_DESTINATION_FILE` | Four actual property pins from setup |
| `NOTION_OUTBOX_DESTINATION_SHA256` | Exact destination-file digest |
| `NOTION_OUTBOX_POLL_SECONDS` | 1–300, default 30 |
| `NOTION_OUTBOX_PASS_TIMEOUT_SECONDS` | 1–300, default 30 |
| `NOTION_OUTBOX_BATCH_SIZE` | 1–16, default 16 |

The setup receipt contains binding hashes, time and GET-only status, no token.
Restarting the API starts only the reporting worker when configured; it does not
restore trading Arm. Reporter failures leave accepted trading evidence intact.

For an unknown rate-limit duration, stop every reporting worker, preserve the
entire control directory and outbox journals, and obtain an operator-reviewed
external confirmation that the rate limit has cleared. Record that confirmation
with the preserved control-directory hash before archiving the control directory
outside the active queue. Only then may the runtime create a new control history.
Do not delete or edit individual cooldown records to remove a pause. Any uncertain
report must separately use the existing explicit outbox reconciliation with
verified remote page state; resetting cooldown history does not make it retryable.

### Retained reports after a DB0064 maintenance upgrade

The standalone DB0064 reporter reads an existing v60 report, its committed
projection receipt and the matching local outbox files. It verifies the
current DB0064 role and catalog, including both durable Stop latches and the
legacy exposure check, in each of two independent database readbacks. The
Stop evidence is re-read under the same lock before each transaction commits.
The reads must agree before issuing one-use delivery permission. The reporter
preserves the existing report and journal bytes and requires a report-only
process with empty Demo and Live credential fields.

The DB0063 entry supports role and catalog compatibility checks. Retained v60
report delivery requires DB0064. Report generation uses the reviewed DB0060
flow. Run the isolated upgrade-and-readback integration case before activating
the DB0064 worker.

DB0063 and DB0064 role admission use a separate 30-second deadline. The
30-second source lifetime starts after the destination, role, and factory
checks succeed and before either report readback begins. Both deadlines are checked against UTC
and a monotonic clock. A refusal leaves the report pending for the outbox.

On Windows, use the verified package and its `Install-CTCC-0058.ps1` with
`-Python $Python312` for Configure, Check, and Launch. Use the trusted executable
from the [Windows setup](windows_tool_physical0058_v1.md#prepare-and-install).
To configure `-Tool report-0064`, supply the three existing restricted DB0064
role connections, the independently identified PostgreSQL CA and its SHA256,
the retained private queue directory, and the existing private Notion
destination and token file paths. The wizard hides the role connection values
and stores them outside source. It neither connects to PostgreSQL nor starts
delivery. A report profile has no dashboard token or OKX credentials.

With the same package identity, run `-Mode Check -Tool report-0064 -ProfileFile`
with the new private profile path. `REPORTING_DB0064_ROLES_VERIFIED` means the
local configuration and the three SQL roles and DB0064 catalog were read back.
Check closes the SQL connections and makes no Notion request. It does not
attest that a report is due or eligible. `-Mode Launch -Tool report-0064` with
that profile explicitly starts the isolated worker. Each delivery still
requires the retained report and account-specific stopped readbacks. The
worker holds the package runtime lock while running. In the foreground, press
Ctrl+C and wait for the worker to stop before launching another tool or
reinstalling. A successful exit requires confirmed worker shutdown.

## Acceptance boundary

The targeted tests use native durable files and synthetic HTTP: successful page
readback, restart idempotency, crashed dispatch recovery, cancellation during
create, retry timing, fair scheduling, preserved orphan journals, exact schema
binding, private-file permissions and API lifecycle isolation. They do not claim
real Notion delivery. A real token, verified production schema and real accepted
trade payload are still required for actual delivery acceptance.
The cross-layer runtime regression additionally simulates a successful page
create and readback followed by refusal to publish the final local journal. It
checks that the earlier journal bytes survive and that a restarted worker moves
to uncertain reconciliation without another page-create request. This is a
synthetic failure test, not a real Notion delivery receipt.

For a deployed DB0056 database, a separate command can verify an eligible
terminal spool and any existing PostgreSQL projection receipt. Run it from
the exact installed release with the administrator reference described in
[DB0056 administrator startup reference](db0056_admin_startup_trust.md).
Supply the exact spool digest from the private reconciliation tools.

    python -B -m scripts.native_report_lineage_status_0056_v1 \
      --descriptor-file /path/to/private/db0056-deployment-descriptor.json \
      --source-archive-file /path/to/exact-release.tar \
      --spool-sha256 <spool-digest>

The command reads the original lineage under the restricted writer's
transaction and rolls the transaction back. Its output records PostgreSQL
verification. The local outbox and Notion delivery retain their own checks.

To project that same eligible DB0056 spool to the local outbox, run the
explicit projector from the exact installed release. Set
`submission_outbox_root` to an existing owner-private directory and use the
spool's configured `submission_outbox_queue_namespace`. A configured
`notion_outbox_root` must point to the same directory.

    python -B -m scripts.project_native_terminal_report_0056_v1 \
      --descriptor-file /path/to/private/db0056-deployment-descriptor.json \
      --source-archive-file /path/to/exact-release.tar \
      --spool-sha256 <spool-digest>

`LOCAL_PROJECTION_VERIFIED` means the command committed or found the immutable
PostgreSQL receipt and verified it in a fresh transaction against the exact
durable local envelope and journal. For `PROJECTION_UNCONFIRMED`, preserve the
queue files and retry the same spool after investigating the failure. The
projector can adopt a matching durable pair left before receipt confirmation.
If a committed receipt exists and its local pair is missing or invalid, preserve
the remaining files and reconcile the missing evidence before proceeding.
The projector has no Notion delivery or order execution authority.

If the process stopped after committing the owned close cleanup but before
committing the report-ready outcome and spool, use that exact cleanup digest:

    python -B -m scripts.resume_native_terminal_report_0056_v1 \
      --descriptor-file /path/to/private/db0056-deployment-descriptor.json \
      --source-archive-file /path/to/exact-release.tar \
      --cleanup-sha256 <cleanup-outcome-digest>

This explicit command uses the administrator startup reference to identify the
installed deployment and the pinned, restricted PostgreSQL writer. Eligibility
comes from the original committed filled-flat closure, owned resource cleanup,
forensics, and the database's terminal reporting policy. Current Arm and stop
state remain untouched. The report outcome and spool commit together and the
command verifies them in a separate transaction before printing
`REPORT_SPOOL_VERIFIED`. Keep the same cleanup digest for an unconfirmed attempt.
The command does not write queue files, contact Notion, or access the exchange.
