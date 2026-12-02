# Explicit Live read-only restart recovery

The existing local Live page's reconcile action calls
`POST /api/live-tool/reconcile`, then the fixed
`owned_lifecycle_v1.reconcile_pending_owned_live_intent_v1` delegate. Only the
original reservation digest is accepted. No entry request, Arm, submit retry,
leverage change, protection cancellation or close permission is accepted here.

Recovery opens the genuine private runtime and restricted reconciler, verifies
its actual catalog/key identity, commits a negative stop, and independently
reads the stopped Control and durable original intent before creating an HTTP
client. Missing or contradictory local state refuses recovery. A previously
resolved journal returns its historical result without claiming current
protection or opening a source session.

An unresolved intent gets a **new** GET-only credential lease in the current
task/process. Current settings must pin its exact Live UID/mainUid, region and
origin. The first signed account/config response verifies identity, Read+Trade
only, IP binding and current account modes before order reads. The original
private raw custody retains each request's bytes and measured causal stamps.
The existing full current-account collector and exact order/protection readers
then run; order-specific fills use `/api/v5/trade/fills-history`, with `billId`
pagination through an explicit empty terminal page. The original fixed entry,
SL, TP, client IDs, contracts, leverage and margin mode remain unchanged.

`native_live_intents_v1.created_at` is read as `intent_recorded_at`. It is a
historical lower bound, **not** an original HTTP request start. If a signed
prior lifecycle proof retained an original submission UTC, that UTC remains a
separate historical value. Old process monotonic clocks are never compared to
or relabelled as current clocks. The original order creation must still fit the
immutable intent deadline. Every new GET and validation uses the new measured
barrier and unchanged current freshness/causality checks.

A fresh exact exchange order can establish that the original client order
exists. This is retained as a distinct `recovery_submission_observation`, never
a fabricated original HTTP response/header/start. Missing orders, timeouts,
missing fill terminals and unknown exposure retain the reservation. Exact
canceled zero-fill FOK plus complete fresh fills/account evidence can resolve
the original hold through the existing signed SQL protocol. An exact protected
position is recognized as `PROTECTED_HOLD` after replaying a complete signed
same-instrument fill window. Reopen the first retained protected position
against the current-account custody digest in the signed Live journal. Compare
its exchange position ID and creation time to fresh inventory. The fresh
position's mark must stay inside the original TP and SL. The history window
starts at the durable intent time and ends at the last complete millisecond
before the measured cutoff. Its exact entry and any original OCO child fills
must account for every same-instrument row. It uses bounded, explicitly
terminated SWAP history partitions within the existing retention horizon.

The private locator indexes the original verified archive by the custody
digest. For an older hold, custody replay requires a unique retained attempt
matching that exact digest. A locator supplies only an archive name. The
account capture, tenant and original journal are each read back before use.
After history, capture fresh complete account inventory and the exact original
algo once more. The open-position path requires the same position and last
update, with no change after the history cutoff. For an original OCO exit, the
new inventory must still be flat and the algo must still match the verified
terminal order. The signer independently replays both windows, checks retained
raw transport receipts and binds their digest and final measured time to the
protected/terminal proof. New protected proofs also include the exact original
entry-fill rows digest. Risk remains reserved for an open position,
economic qualification is not reestablished, and missing or changed evidence
keeps the outcome `UNCERTAIN`. A filled-flat original OCO without verified
exit lineage remains `UNCERTAIN`. The dedicated
[original OCO terminal collector](live_original_oco_restart_recovery_v1.md)
can establish that lineage using retained authenticated original IDs and new
complete raw entry/algo/child/fill/global-flat observations.

A persisted controlled-close claim selects the separate
[controlled-close restart recovery](live_controlled_close_restart_recovery_v1.md)
source. It verifies retained claim HMACs and complete unique archive lineage,
then only reads exact orders, fills, protection and global current state. It
never falls back to original OCO after a close claim or repeats a close/cancel.

The existing source-owned HMAC boundary independently reopens raw custody,
replays current source and history operands, and binds the new proof to the
original journal/intent before SQL append and committed readback. The public
result retains only the existing nine safe fields. It never exposes private
routes, credential material, UID, historical raw pages or execution authority.

Validation: synthetic UTC/new-process-clock and malformed-source cases,
orchestration ordering/cancellation/foreign-task tests, real local HTTP routing
over explicitly synthetic SQL/source handoffs, and unchanged raw-reader,
private-custody/runtime and manual-page tests. A new actual-PostgreSQL test is
authored and collection-checked only; it measures the genuine restricted query
and two committed reads of `i.created_at` with a declared synthetic key-file
handoff. No venue, installed credentials, Arm, order or Micro Live acceptance
was performed by this slice.

Official parameter contract checked 2026-11-21:
[OKX transaction details documentation](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-months).
