# Exact-source0058 parallel validation

The source0058 full suite has five independent Docker PostgreSQL/Redis
components, eight non-DB shards and one Linux native job for the fresh
DB0017-to-DB0055 acceptance case. Source0056 and source0057 retain their
original topologies. The final union independently requires the same full
collection in every Docker component, disjoint selected node IDs, original
passed JUnit identities, every mandatory case exactly once, matching
source/tree/manifest/dependencies/migrations and complete cleanup evidence.

Components0 and1 retain their original migration/restart anchor and historical
receipt producer modules respectively. Component2 owns all actual0058 and0057
successor modules, including the genuine0058 stopped-state setup. Components3
and4 take deterministic module halves of the remaining older suites.
Component3 delegates only
`test_actual0017_upgrade0055_genuine_outer_rehearsal_commit_and_two_readbacks`
to the native job. Its Docker selection retains all other cases from the
module. The native job publishes the original single-case JUnit and the
fresh PostgreSQL custody receipt from the same invocation. The union binds
this job to the same exact archive, GitHub run and attempt and verifies
that the combined selections cover the full collection. A CI rerun must
produce a native artifact for the current attempt.

This follows run44746035781 on source9df7553, where component1 reached564 of570
tests but exhausted the unchanged7200-second stage budget before final JUnit
publication. That run remains FAIL. Its partial progress is not acceptance.
Parallelization does not extend a market/account/request expiry, increase the
stage timeout, skip failures or turn missing reports into successful results.
The final modified source still requires a new complete CI union.
