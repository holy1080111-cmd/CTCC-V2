"""Additive DB0061 cold terminal for an unattempted Demo leverage intent.

This is a database definition, not an issuer or a physical no-send receipt.
The original v55 transitions remain available.  Only a newly observed,
expired ``prepared`` SET intent with no attempt can take the separate cold
``not_sent`` branch.  The active-account interlock stays until the result and
its ledger CAS commit in the same transaction.  This module grants no role,
starts no service, and makes no exchange request.
"""

from __future__ import annotations

from hashlib import sha256

from app.domain import native_leverage_configuration_schema_v55 as v55

ORIGINAL_GUARD_SHA256 = (
    "80300362296d09a63c3f2d8f758ddf7f7cf456d62d4701a7ec5a9a866f1b88ff"
)
ORIGINAL_GUARD_BODY_SHA256 = (
    "bc7727a1355e4919d83567287c83113cda53bb0819339f1123f4089c95ca8d20"
)
COLD_RECOVERY_SCHEMA = "ctcc.native_leverage_configuration.prepared_cold_no_attempt.v61"
MAX_CONTROL_REVISIONS = 64
COLD_RESULT_KEYS = tuple(
    sorted(
        (
            "schema_version",
            "intent_id",
            "attempt_id",
            "request_sha256",
            "classification",
            "account_revision",
            "previous_ledger_revision",
            "ledger_revision",
            "result_sequence",
            "previous_phase",
            "execution_authority",
            "order_retry_authority",
            "cold_recovery_schema",
            "source_sha256",
            "plan_sha256",
            "original_control_event_sha256",
            "current_control_revision",
            "current_control_event_sha256",
            "current_control_state_sha256",
            "original_writer_role_oid",
        )
    )
)


def _once(source: str, old: str, new: str) -> str:
    if source.count(old) != 1:
        raise ValueError("native_configuration_v61_original_guard_changed") from None
    return source.replace(old, new, 1)


def _original_guard() -> str:
    source = v55.GUARD_SQL
    if (
        sha256(source.encode("ascii")).hexdigest() != ORIGINAL_GUARD_SHA256
        or _body_sha256(source) != ORIGINAL_GUARD_BODY_SHA256
    ):
        raise ValueError("native_configuration_v61_original_guard_changed") from None
    return source


def _body_sha256(source: str) -> str:
    parts = source.split("$f$")
    if len(parts) != 3:
        raise ValueError("native_configuration_v61_guard_delimiter_changed") from None
    return sha256(parts[1].encode("ascii")).hexdigest()


_COLD_KEY_ARRAY = (
    "ARRAY[" + ",".join("'" + key + "'" for key in COLD_RESULT_KEYS) + "]::text[]"
)

_COLD_BRANCH = f"""   ELSIF NEW.phase='not_sent' AND i.phase='prepared' THEN
    -- This branch is exclusively DB-observed cold retirement.  An attempted
    -- intent continues to require the original physical Root no-send path.
    IF NEW.attempt_id IS NOT NULL OR i.latest_result_sequence<>0
     OR i.original_expires_at>=n OR c.lease_until>=n
     OR c.emergency_stop IS DISTINCT FROM true OR c.arm_request_id IS NOT NULL
     OR c.arm_expires_at IS NOT NULL OR c.control_revision<=i.control_revision
     OR c.control_revision-i.control_revision>{MAX_CONTROL_REVISIONS}
     OR ro.oid IS DISTINCT FROM i.db_role_oid
     OR c.owner_sha256 IS DISTINCT FROM (i.core_json::jsonb)->>'owner_sha256'
     OR to_jsonb(c.owner_epoch) IS DISTINCT FROM (i.core_json::jsonb)->'owner_epoch'
     OR (i.plan_json::jsonb)->>'action' IS DISTINCT FROM 'SET_LEVERAGE'
     OR (i.plan_json::jsonb)->'configured_leverage' IS NOT DISTINCT FROM (i.plan_json::jsonb)->'target_leverage'
     OR EXISTS(SELECT 1 FROM public.qualification_leverage_configuration_attempts_v1 a WHERE a.intent_id=i.intent_id)
     OR EXISTS(SELECT 1 FROM public.qualification_leverage_configuration_results_v1 r WHERE r.intent_id=i.intent_id)
     OR p->>'cold_recovery_schema' IS DISTINCT FROM '{COLD_RECOVERY_SCHEMA}'
     OR p->>'source_sha256' IS DISTINCT FROM i.source_sha256
     OR p->>'plan_sha256' IS DISTINCT FROM i.plan_sha256
     OR p->>'original_control_event_sha256' IS DISTINCT FROM i.control_event_sha256
     OR p->'current_control_revision' IS DISTINCT FROM to_jsonb(c.control_revision)
     OR p->>'current_control_event_sha256' IS DISTINCT FROM (
       SELECT h.event_sha256 FROM public.demo_control_journal h
       WHERE h.environment=i.environment AND h.account_id=i.account_id
         AND h.control_revision=c.control_revision)
     OR p->>'current_control_state_sha256' IS DISTINCT FROM c.state_sha256
     OR p->'original_writer_role_oid' IS DISTINCT FROM to_jsonb(i.db_role_oid::bigint)
     OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(p) AS k)
        IS DISTINCT FROM {_COLD_KEY_ARRAY}
     OR (SELECT h.event_sha256 FROM public.demo_control_journal h
         WHERE h.environment=i.environment AND h.account_id=i.account_id
           AND h.control_revision=i.control_revision) IS DISTINCT FROM i.control_event_sha256
     OR (SELECT h.state_sha256 FROM public.demo_control_journal h
         WHERE h.environment=i.environment AND h.account_id=i.account_id
           AND h.control_revision=c.control_revision) IS DISTINCT FROM c.state_sha256
     OR (SELECT count(*) FROM public.demo_control_journal h
         WHERE h.environment=i.environment AND h.account_id=i.account_id
           AND h.control_revision BETWEEN i.control_revision AND c.control_revision)
        IS DISTINCT FROM c.control_revision-i.control_revision+1
     OR NOT EXISTS(SELECT 1 FROM public.demo_control_journal h
         WHERE h.environment=i.environment AND h.account_id=i.account_id
           AND h.control_revision>i.control_revision
           AND h.control_revision<=c.control_revision AND h.action='estop')
     OR EXISTS(SELECT 1 FROM (
         SELECT h.control_revision,h.action,h.previous_sha256,
                lag(h.event_sha256) OVER (ORDER BY h.control_revision) AS prior_event
         FROM public.demo_control_journal h
         WHERE h.environment=i.environment AND h.account_id=i.account_id
           AND h.control_revision BETWEEN i.control_revision AND c.control_revision
       ) AS chain WHERE chain.control_revision>i.control_revision
         AND (chain.action NOT IN ('estop','disarm')
              OR chain.previous_sha256 IS DISTINCT FROM chain.prior_event))
    THEN RAISE EXCEPTION 'native_configuration_cold_prepared_refused'; END IF;
"""


def _make_guard() -> str:
    source = _original_guard()
    source = _once(
        source,
        "CREATE FUNCTION public.qualification_leverage_configuration_guard_v55()",
        "CREATE OR REPLACE FUNCTION public.qualification_leverage_configuration_guard_v55()",
    )
    source = _once(
        source,
        "   ELSE\n    IF NEW.attempt_id IS NULL OR NOT EXISTS(SELECT 1 FROM public.qualification_leverage_configuration_attempts_v1 WHERE intent_id=i.intent_id AND attempt_id=NEW.attempt_id)",
        _COLD_BRANCH
        + "   ELSE\n    IF NEW.attempt_id IS NULL OR NOT EXISTS(SELECT 1 FROM public.qualification_leverage_configuration_attempts_v1 WHERE intent_id=i.intent_id AND attempt_id=NEW.attempt_id)",
    )
    source = _once(
        source,
        "IF NEW.phase IN ('settled','no_change','not_sent') AND (jsonb_typeof(p->'source_cleanup_receipt_json')",
        "IF NEW.phase IN ('settled','no_change','not_sent') AND NOT (NEW.phase='not_sent' AND i.phase='prepared') AND (jsonb_typeof(p->'source_cleanup_receipt_json')",
    )
    source = _once(
        source,
        "IF NEW.phase='not_sent' AND (i.phase<>'attempted' OR p->>'physical_no_send_schema'",
        "IF NEW.phase='not_sent' AND i.phase<>'prepared' AND (i.phase<>'attempted' OR p->>'physical_no_send_schema'",
    )
    return source


GUARD_SHA256_V61 = "414166465a51bbb5180c07b169f30f21a3edfa706c43c5fac594fd7bc0fd8128"
GUARD_BODY_SHA256_V61 = (
    "bd4a567210f014d5d1e4f60fc055950eb9790874395f9146f0c527e25b7a0c73"
)
GUARD_SQL_V61 = _make_guard()


def upgrade_statements() -> tuple[str, ...]:
    _original_guard()
    if (
        sha256(GUARD_SQL_V61.encode("ascii")).hexdigest() != GUARD_SHA256_V61
        or _body_sha256(GUARD_SQL_V61) != GUARD_BODY_SHA256_V61
    ):
        raise ValueError("native_configuration_v61_guard_changed") from None
    return (GUARD_SQL_V61,)


def downgrade_statements() -> tuple[str, ...]:
    return (
        _once(
            _original_guard(),
            "CREATE FUNCTION public.qualification_leverage_configuration_guard_v55()",
            "CREATE OR REPLACE FUNCTION public.qualification_leverage_configuration_guard_v55()",
        ),
    )
