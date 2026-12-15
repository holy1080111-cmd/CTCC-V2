# Native Live callgraph to a synthetic loopback peer

This is an engineering regression harness, not configured-runtime, account,
database, venue, fill, protection, profitability, or Live acceptance evidence.

`tests/unit/test_native_live_physical_callgraph_v1.py` runs the original owned
worker through its raw public producer, G1–G11, G12 publication/readback, original
candidate R7, intent construction, and original physical submit function. It
retains the original HTTPX/HTTPCore/AnyIO/native socket/TLS implementations.
There is no artificial 32-iteration guard replay loop.

The following admission boundaries are deliberately synthetic:

- Operator/runtime/account/source ownership and complete account facts.
- SQL role/catalog admission and declared rows, using a real AsyncEngine,
  AsyncSession transaction and independent-session control readback shape.
- Dummy signing material and a fresh pytest-private test CA.
- A DNS seam accepting only `openapi.okx.com:443` and returning `127.0.0.1` at
  the same port. A temporary loopback-only TLS listener binds directly to 443;
  an unavailable or unauthorized bind fails without stopping another process,
  changing routing, or changing privileges. The original client still uses
  hostname verification.

Every attempted actual database connection is positively rejected. The harness
does not load configured credentials, establish a real Arm, or contact OKX. Its
local synthetic HTTP POST count and zero venue-write count are separate fields.
Successful synthetic acknowledgments would still retain risk: no reconciliation
or resolution API is exercised.

Historical synthetic UTC advances by at least actual native elapsed time. All
phase measurements use separate actual native timestamps. The original five
second data/cash bounds, candidate, event, SL/TP, policy and Arm expiry remain
unchanged. The stale-instrument negative waits six real seconds before its new
account refresh and retains the original spec; it never retimes old data.

The original coordinator completes one full replay of the committed intent
before the physical submitter opens its first SQL transaction. The submitter
checks the same call stack, owner, intent, current time, quote and Control,
then consumes the one-use handoff. The complete proof is reopened under
the SQL fence after the first await.

At gate creation the physical submitter verifies the unique held SQL transaction
before spending the qualification. It replays the current qualification once
and checks the exact intent, deadline, account source and micro limits in the
same synchronous call. It verifies the held transaction again before creating
the TLS context. Credential admission, the held readback after TLS setup, and
the plaintext and socket writes each still require fresh authority.

The normal timing case has no global profiler. The observation case uses CPython
3.12 local LINE events at the original refusal helper's raise line, and starts
local PY_START guard counts only after the synthetic committed-intent readback.
Coroutine resumes are not counted as fresh calls. Native socket-write return
and server first-byte observation are separate measurements; the server
observation includes event-loop scheduling delay. No function wrapper replaces
the original worker, guard, transport or native write body.

## Retained baseline, before the reader optimization

`N319/N377_PHYSICAL_EXACT_SQL.xml` has two failing normal-path budget cases and
one passing stale-instrument refusal. Its SHA256 is
`072b388b7f32d84a5ff1120ccaa849566856aabe7a188a10cc40170717bcbb56`.
This is a DENY baseline, not an acceptance result.

The corrected declared account response reaches durable intent and the actual
physical held-session readback. In the observed case, real native time after the
earliest new mutable quote was:

| Original code entry | Seconds |
| --- | ---: |
| First `_qualified` | 4.014 |
| First physical `_facts` | 4.137 |
| First `_held_readback` | 4.227 |
| First transport/physical gate | 4.509 |
| Later transport/physical gates | 4.602 / 4.695 / 4.786 |

The first actual refusal is `entry_owned_seal_v1._time`, at the unchanged
`expires_at` / `cash_cutoff` check. The fresh account observation predates the
quote by approximately 0.17 seconds. The physical record remains `prepared`,
with `attempted=false`, zero local TLS connections and zero local POSTs.
Observed counts are nine `_qualified`, seven `_facts`, four physical-gate,
three final-clock and one held-readback calls. These are actual normal-path
entries, not the earlier artificial stress-loop counts.

Earlier retained diagnostics are not budget results: the first fixture nested
`asyncio.run`, a whole-worker global profiler distorted initial capture, the
inherited account seam retained a stale initial instrument spec, and a synthetic
SQL substring matcher incorrectly classified the legacy negative predicate as a
clock query. The harness fixes only those declared test ingress defects; the
production negative fence and freshness checks remain intact.

The current baseline therefore establishes a real normal-path latency refusal,
even with synthetic account/SQL admission. A faster producer must pass the same
unchanged harness and complete the native path before any readiness claim.

## Reader comparison and narrowed session admission

The follow-up restores the original coordinator `_task` and `_session` bodies.
Their actual task, loop, PID, thread and closed-state checks run. Environment,
settings-pin, runtime, source lease and SQL admission remain explicitly inert.
Local monitoring observes calls to the actual fixture `_NATIVE_GUARD` stub after
intent readback; it does not estimate that count from `_qualified` calls.

The first reader comparison exposed an ingress-only error: AnyIO's original
`connect_tcp` uses only the IP from `getaddrinfo` and retains the original remote
port. The old DNS fixture therefore could not redirect 443 to an ephemeral port.
The corrected temporary 443 listener preserves every native/vendor method.
Only the faithful 443 run can establish native connection progress.

With reader commit `b3c30af970cb4996bbafcb0f262f18f9e6845458`, the faithful
`N319/N377_PHYSICAL_LOOPBACK443.xml` still records two failing normal-path cases
and one passing stale-instrument refusal. The original native TCP connection
succeeds. The first remaining refusal is again `_time` at the unchanged cash
cutoff, before TLS begins. Observed native time after the new mutable quote:

| Original code entry | Seconds |
| --- | ---: |
| First held readback | 3.495 |
| HTTP transport | 4.217 |
| TCP connect | 4.397 |
| Later transport gates | 4.583 / 4.674 / 4.766 |

The observed post-intent entries are seventeen `_qualified`, fifteen `_facts`,
twelve physical-gate, eleven final-clock, one held-readback and forty-seven
actual inert source-guard calls. Counts exclude coroutine resumes. No TLS
handshake or HTTP POST occurs; the record remains unattempted with risk held.

The reader improvement is real but insufficient for the full normal route.
These are optimistic measurements: real source guards, account/credential
admission, SQL round trips and venue latency are still outside this synthetic
harness. No whole-route or configured-runtime PASS is inferred.

## December 12 Windows repeat

Entry proof replay verifies the current account bank once per guard and then
independently opens every original account-custody file. Initial and current
public-journal replays compute the canonical inventory digest on their first
read. The second read enumerates the exact filenames and compares every
freshly opened file byte for byte. The initial seal, each independent guard,
and the five-second freshness checks still run.

The Windows loopback repeat refused both fresh-data cases before opening TCP.
The observed case reached the original proof clock check and finished 5.211
seconds after the fresh account observation. The stale-instrument case passed
its expected cancellation. All three cases recorded zero venue writes and
zero actual database connections. The fresh-route timing result remains FAIL.

A separate diagnostic observed eight complete exact input DAG traversals
taking about 1.03 seconds in total. In-memory byte comparison of a retained
210-file public journal took a median 0.068 milliseconds per second readback
comparison. That measurement excludes filesystem I/O and the submit path.
