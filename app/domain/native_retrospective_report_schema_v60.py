"""Physical DB0060 report eligibility for an already committed DB0059 closure."""

import json
from hashlib import sha256
from re import subn

from app.domain import native_protective_report_schema_v58 as inherited
from app.domain import native_retrospective_oco_schema_v59 as closure

FUNCTION = "qualification_native_retrospective_report_eligible_v60"
FUNCTION_IDENTITY = "text, text, text, text"
FORENSICS_VERSION = "ctcc.native_retrospective_oco_forensics_readback.v60"
READY_VERSION = "ctcc.native_retrospective_oco_report_ready.v60"
REPORT_POLICY_VERSION = "ctcc.native_retrospective_oco_observed_unknowns.v60"
REPORT_MAX_BYTES = 32768

_policy = json.loads(inherited.REPORT_POLICY_JSON)
_policy.update(
    version=REPORT_POLICY_VERSION,
    eligibility="committed_retrospective_flat_and_exact_forensic_replay",
    retained_post_response_custody="committed_retrospective_raw_source_graph_required",
)
REPORT_POLICY_JSON = json.dumps(
    _policy, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
)
REPORT_POLICY_SHA256 = sha256(REPORT_POLICY_JSON.encode("ascii")).hexdigest()
del _policy


def _once(source, old, new):
    if source.count(old) != 1:
        raise ValueError("retrospective60_sql_predecessor_changed") from None
    return source.replace(old, new, 1)


_EXTRA = """  closing_at timestamptz; report_ready record; report_forensic record;
  report_document jsonb; forensic_document jsonb; data jsonb; analysis jsonb; costs jsonb;
  qualified jsonb; candidate jsonb; receipt jsonb; final_pages jsonb;
  fill_source jsonb; raw_row jsonb; evidence jsonb; fee_row jsonb; fill_data jsonb := '{}'::jsonb;
  receipt_name text; metric_name text; metric jsonb; expected_metric jsonb; expected_metrics jsonb;
  entry_average numeric; close_average numeric; quantity numeric; contract_value numeric;
  sign_value numeric; fee_total numeric := 0; planned_entry numeric; stop_price numeric;
  known_fills integer := 0; first_fill_ms numeric; fees_debited numeric; rebates_credited numeric;
  metric_value numeric; scaled_numerator numeric; scaled_denominator numeric;
  rounded_units numeric; scale_remainder numeric; adjusted_exponent integer; scale_exponent integer;
"""

_REPORT_LINEAGE = r"""
  SELECT item.*,item.xmin AS insert_xid INTO report_ready FROM public.qualification_submission_outcomes item
    WHERE item.reservation_id=rid AND item.outcome_id=oid;
  report_document := public.qualification_native_plain_v55(report_ready.capture_json);
  SELECT item.*,item.xmin AS insert_xid INTO report_forensic FROM public.qualification_submission_outcomes item
    WHERE item.reservation_id=rid AND item.outcome_id=report_document->>'forensics_outcome_id';
  forensic_document := public.qualification_native_plain_v55(report_forensic.capture_json);
  IF report_ready.outcome_id IS NULL OR report_forensic.outcome_id IS NULL
     OR report_forensic.sequence IS DISTINCT FROM o.sequence+1
     OR report_ready.sequence IS DISTINCT FROM report_forensic.sequence+1
     OR report_forensic.previous_sha256 IS DISTINCT FROM o.outcome_id
     OR report_ready.previous_sha256 IS DISTINCT FROM report_forensic.outcome_id
     OR report_forensic.recorded_at<o.recorded_at OR report_ready.recorded_at<report_forensic.recorded_at
     OR report_forensic.ledger_revision<=o.ledger_revision OR report_ready.ledger_revision<=report_forensic.ledger_revision
     OR report_ready.insert_xid IS DISTINCT FROM report_forensic.insert_xid
     OR report_forensic.insert_xid IS NOT DISTINCT FROM (
       SELECT item.xmin FROM public.qualification_submission_outcomes item WHERE item.outcome_id=o.outcome_id)
     OR (SELECT count(*) FROM public.qualification_submission_outcomes x WHERE x.reservation_id=rid
         AND x.capture_json::jsonb->>'version'='__READY_VERSION__')<>1
     OR EXISTS(SELECT 1 FROM public.qualification_submission_outcomes x
         WHERE x.reservation_id=rid AND x.sequence IN (report_forensic.sequence,report_ready.sequence)
           AND (x.observation_kind IS DISTINCT FROM 'reconciliation' OR x.status IS DISTINCT FROM 'acknowledged'
             OR x.intent_transition_id IS DISTINCT FROM o.intent_transition_id OR x.intent_sha256 IS DISTINCT FROM o.intent_sha256
             OR x.exchange_request_sha256 IS DISTINCT FROM o.exchange_request_sha256
             OR encode(sha256(convert_to(x.capture_json,'UTF8')),'hex') IS DISTINCT FROM x.capture_sha256
             OR encode(sha256(convert_to(x.outcome_json,'UTF8')),'hex') IS DISTINCT FROM x.outcome_id
             OR public.qualification_native_canonical_v55(x.outcome_json::jsonb) IS DISTINCT FROM x.outcome_json
             OR public.qualification_native_plain_v55(x.outcome_json)-ARRAY['observed_at','recorded_at']
               IS DISTINCT FROM jsonb_build_object('version','ctcc.native_submission_outcome.v1',
                 'reservation_id',rid,'intent_transition_id',x.intent_transition_id,'intent_sha256',x.intent_sha256,
                 'exchange_request_sha256',x.exchange_request_sha256,'request_sha256',r.request_sha256,
                 'sequence',x.sequence,'previous_sha256',x.previous_sha256,'observation_kind',x.observation_kind,
                 'status',x.status,'capture_sha256',x.capture_sha256,'ledger_revision',x.ledger_revision,
                 'execution_authority',false,'order_retry_authority',false)
             OR (x.outcome_json::jsonb->>'observed_at')::timestamptz IS DISTINCT FROM x.observed_at
             OR (x.outcome_json::jsonb->>'recorded_at')::timestamptz IS DISTINCT FROM x.recorded_at
             OR x.observed_at IS DISTINCT FROM x.recorded_at))
     OR public.qualification_native_canonical_v55(report_document) IS DISTINCT FROM report_ready.capture_json
     OR public.qualification_native_canonical_v55(forensic_document) IS DISTINCT FROM report_forensic.capture_json
     OR report_document IS DISTINCT FROM jsonb_build_object(
       'version','__READY_VERSION__','reservation_id',rid,'request_sha256',r.request_sha256,'intent_sha256',o.intent_sha256,
       'closure_outcome_id',o.outcome_id,'terminal_data_outcome_id',d.outcome_id,'manifest_outcome_id',evaluated.outcome_id,
       'terminal_assessment_sha256',witness->>'assessment_sha256','forensics_outcome_id',report_forensic.outcome_id,
       'report_sha256',report_sha,'policy_sha256',policy_sha,'report_policy_version','__POLICY_VERSION__',
       'report_policy_sha256','__POLICY_SHA__','execution_authority',false,'order_retry_authority',false)
     OR forensic_document IS DISTINCT FROM jsonb_build_object(
       'version','__FORENSICS_VERSION__','reservation_id',rid,'request_sha256',r.request_sha256,'intent_sha256',o.intent_sha256,
       'closure_outcome_id',o.outcome_id,'terminal_data_outcome_id',d.outcome_id,'manifest_outcome_id',evaluated.outcome_id,
       'terminal_assessment_sha256',witness->>'assessment_sha256','forensics_sha256',report_sha,
       'forensics_json',forensic_document->>'forensics_json','execution_authority',false,'order_retry_authority',false)
     OR jsonb_typeof(forensic_document->'forensics_json') IS DISTINCT FROM 'string'
     OR octet_length(forensic_document->>'forensics_json') NOT BETWEEN 1 AND __REPORT_MAX__
     OR encode(sha256(convert_to(forensic_document->>'forensics_json','UTF8')),'hex') IS DISTINCT FROM report_sha
  THEN RETURN false; END IF;
  data := public.qualification_native_plain_v55(forensic_document->>'forensics_json');
  analysis := data->'analysis'; costs := data->'execution_costs';
  qualified := (request->'origin'->>'original_candidate_json')::jsonb->'result';
  candidate := analysis->'inputs'->'candidate'; final_pages := pages;
  IF public.qualification_native_canonical_v55(data) IS DISTINCT FROM forensic_document->>'forensics_json'
     OR jsonb_typeof(data) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(data))<>40
     OR data->>'terminal_assessment_json' IS DISTINCT FROM terminal->>'assessment_json'
     OR data->'original_entry_forensics_sha256' IS DISTINCT FROM 'null'::jsonb
     OR data->'prior_active_protection_state' IS DISTINCT FROM 'null'::jsonb
     OR data->>'report_id' IS DISTINCT FROM r.report_id
     OR data->>'g12_report_sha256' IS DISTINCT FROM request->'origin'->>'report_sha256'
     OR data->>'r7_proof_sha256' IS DISTINCT FROM request->>'r7_proof_sha256'
     OR data->>'strategy' IS DISTINCT FROM qualified->>'strategy'
     OR data->>'regime' IS DISTINCT FROM qualified->>'market_regime'
     OR data->'raw_score' IS DISTINCT FROM qualified->'raw_score'
     OR data->'effective_score' IS DISTINCT FROM qualified->'effective_score'
     OR data->'leverage' IS DISTINCT FROM request->'risk_inputs'->'requested_leverage'
     OR data->'posted_funding_cash_signed' IS DISTINCT FROM assessment->'funding_cash_signed'
     OR data->>'posted_funding_basis' IS DISTINCT FROM assessment->>'funding_semantics'
     OR data->>'holding_duration_basis' IS DISTINCT FROM 'first_entry_fill_to_final_exit_fill'
     OR (analysis->'inputs'->>'observed_at')::timestamptz IS DISTINCT FROM (proof_group->>'last_at')::timestamptz
     OR (candidate->>'entry_deadline')::timestamptz IS DISTINCT FROM (request->'origin'->>'deadline')::timestamptz
     OR candidate->'max_adverse_slippage_bps' IS DISTINCT FROM 'null'::jsonb
     OR (candidate->>'entry_window_start')::timestamptz IS DISTINCT FROM greatest(
       (qualified->>'evaluated_at')::timestamptz,(qualified->'trigger'->>'trigger_time')::timestamptz)
     OR public.qualification_native_number_v55(candidate->'entry_zone_low') IS DISTINCT FROM public.qualification_native_number_v55(qualified->'entry_zone'->'zone_low')
     OR public.qualification_native_number_v55(candidate->'entry_zone_high') IS DISTINCT FROM public.qualification_native_number_v55(qualified->'entry_zone'->'zone_high')
  THEN RETURN false; END IF;
"""


def _report_math():
    common = inherited._common_checks()
    common = _once(
        common,
        "ctcc.native_original_oco_forensics.v1",
        "ctcc.native_retrospective_oco_forensics.v59",
    )
    common = _once(common, "o.intent_sha256", "report_forensic.intent_sha256")
    common = _once(
        common, "c->>'closure_receipt_sha256'", "witness->>'assessment_sha256'"
    )
    common = _once(
        common, "f->'execution_authority'", "forensic_document->'execution_authority'"
    )
    common = _once(
        common,
        "f->'order_retry_authority'",
        "forensic_document->'order_retry_authority'",
    )
    common = _once(common, "terminal->>'trigger_side'", "assessment->>'trigger_side'")

    math = inherited._common_math()
    start = "  IF encode(sha256(convert_to(data->>'terminal_assessment_json','UTF8'))"
    if math.count(start) != 1:
        raise ValueError("retrospective60_report_math_predecessor_changed") from None
    math = math[math.index(start) :]
    if math.count("c->>'closure_receipt_sha256'") != 2:
        raise ValueError("retrospective60_report_math_predecessor_changed") from None
    math = math.replace("c->>'closure_receipt_sha256'", "witness->>'assessment_sha256'")
    math = _once(
        math, "(closed.capture_json::jsonb->>'exact_order_json')::jsonb", "expected"
    )
    math = _once(math, "final_group->>'last_at'", "proof_group->>'last_at'")
    for old, new, count in (
        ("entry_fills_recent", "fills_recent", 3),
        ("entry_fills_history", "fills_history", 3),
        ("terminal->>'entry_order_id'", "entry_id", 2),
        ("terminal->>'trigger_side'", "assessment->>'trigger_side'", 1),
    ):
        if math.count(old) != count:
            raise ValueError(
                "retrospective60_report_math_predecessor_changed"
            ) from None
        math = math.replace(old, new)
    math = _once(
        math, "value->>'role'='entry_order_after'", "value->>'role'='order_after'"
    )
    math = _once(
        math,
        "    SELECT value INTO receipt FROM jsonb_array_elements(data->'source_links')",
        """    SELECT value INTO fill_source FROM jsonb_array_elements(final_pages) WITH ORDINALITY x(value,ord)
      WHERE value->>'role'=ANY(CASE WHEN evidence->>'role'='entry' THEN ARRAY['fills_recent','fills_history']
        ELSE ARRAY['exit_fills_recent','exit_fills_history'] END)
        AND value->'data' @> jsonb_build_array(raw_row) ORDER BY ord LIMIT 1;
    IF fill_source->'meta'->>'body_sha256' IS DISTINCT FROM evidence->>'source_sha256'
       OR (fill_source->'meta'->>'eof_at')::timestamptz IS DISTINCT FROM (evidence->>'recorded_at')::timestamptz
    THEN RETURN false; END IF;
    SELECT value INTO receipt FROM jsonb_array_elements(data->'source_links')""",
    )
    # These table aliases came from the standalone report predicate. Their
    # short names conflict with closure records in the combined SQL body.
    for alias, qualified, table, relations, references in (
        ("p", "source_page", "jsonb_array_elements(final_pages)", 3, 8),
        ("s", "linked_page", "jsonb_array_elements(receipt->'source_pages')", 1, 2),
    ):
        prior = f"{table} {alias} WHERE"
        if math.count(prior) != relations:
            raise ValueError("retrospective60_source_page_alias_changed") from None
        math = math.replace(prior, f"{table} AS {qualified}(page_data) WHERE")
        math, count = subn(rf"\b{alias}(?=->)", f"{qualified}.page_data", math)
        if count != references:
            raise ValueError("retrospective60_source_page_alias_changed") from None
    return common + inherited._compiled_numeric_spelling(math)


_RATIONAL_RENDER_CHECK = r"""
    -- Decimal Context(prec=160) uses ROUND_HALF_EVEN. Derive the exact scale
    -- from the rational (each component has at most 300 digits). Only integer
    -- quotient and remainder drive rounding, even for a nonterminating ratio.
    IF n=0 THEN
      IF metric_value<>0 THEN RETURN false; END IF;
    ELSE
      adjusted_exponent := length(abs(n)::text)-length(den::text);
      IF abs(n)<den*('1e'||adjusted_exponent::text)::numeric THEN
        adjusted_exponent := adjusted_exponent-1;
      END IF;
      scale_exponent := 159-adjusted_exponent;
      scaled_numerator := abs(n)*('1e'||greatest(scale_exponent,0)::text)::numeric;
      scaled_denominator := den*('1e'||greatest(-scale_exponent,0)::text)::numeric;
      rounded_units := div(scaled_numerator,scaled_denominator);
      scale_remainder := mod(scaled_numerator,scaled_denominator);
      IF 2*scale_remainder>scaled_denominator
         OR (2*scale_remainder=scaled_denominator AND mod(rounded_units,2)<>0) THEN
        rounded_units := rounded_units+1;
      END IF;
      IF metric_value IS DISTINCT FROM sign(n)*rounded_units*('1e'||(-scale_exponent)::text)::numeric
      THEN RETURN false; END IF;
    END IF;
"""

_REPORT_DETAILS = (
    r"""
  FOR metric_name IN SELECT key FROM jsonb_each(expected_metrics) LOOP
    metric := analysis->metric_name;
    IF jsonb_typeof(metric) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(metric))<>5
       OR jsonb_typeof(metric->'numerator') IS DISTINCT FROM 'string' OR jsonb_typeof(metric->'denominator') IS DISTINCT FROM 'string'
       OR NOT coalesce(metric->>'numerator' ~ '^(0|-?[1-9][0-9]{0,254}[0-9]{0,45})$',false)
       OR jsonb_typeof(metric->'value') IS DISTINCT FROM 'string'
       OR octet_length(metric->>'value')>720
       OR NOT coalesce(metric->>'value' ~ '^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]{1,3})?$',false)
    THEN RETURN false; END IF;
    n := (metric->>'numerator')::numeric; den := (metric->>'denominator')::numeric;
    metric_value := (metric->>'value')::numeric;
    IF gcd(abs(n),den)<>1 THEN RETURN false; END IF;
"""
    + _RATIONAL_RENDER_CHECK
    + r"""
  END LOOP;
  SELECT min(public.qualification_native_clock_v55(value->'fillTime')) INTO first_fill_ms
    FROM jsonb_array_elements(entry_fills);
  SELECT coalesce(sum(least(0,fee_signed)),0),coalesce(sum(greatest(0,fee_signed)),0)
    INTO fees_debited,rebates_credited FROM (
      SELECT public.qualification_native_number_v55(item->'fee') AS fee_signed
      FROM (SELECT DISTINCT value AS item FROM jsonb_array_elements(entry_fills||exit_fills)) unique_fills
    ) amounts;
  IF data->'holding_duration_ms' IS DISTINCT FROM to_jsonb((last_exit-first_fill_ms)::bigint)
     OR costs->>'schema_version' IS DISTINCT FROM 'ctcc.execution_forensics.v1'
     OR costs->>'base_payload_sha256' IS DISTINCT FROM encode(sha256(convert_to(public.qualification_native_canonical_v55(analysis),'UTF8')),'hex')
     OR costs->>'base_result_sha256' IS DISTINCT FROM analysis->>'result_sha256'
     OR costs->>'candidate_sha256' IS DISTINCT FROM analysis->>'candidate_sha256'
     OR costs->'policy' IS DISTINCT FROM jsonb_build_object(
       'schema_version','ctcc.execution_forensics_policy.v1',
       'policy_id','native_retrospective_oco_references_unknown_v59',
       'maximum_reference_age_ms',5000)
     OR costs->'references' IS DISTINCT FROM '[]'::jsonb
     OR costs->>'cost_identity' IS DISTINCT FROM 'quote_reference_gross-minus-spread-minus-residual_slippage-plus-signed_fees-plus-signed_funding'
     OR costs->'actual_fill_pnl_already_contains_price_friction' IS DISTINCT FROM 'true'::jsonb
     OR costs->'execution_authority' IS DISTINCT FROM 'false'::jsonb
     OR costs->'source_authenticity_verified' IS DISTINCT FROM 'false'::jsonb
     OR jsonb_typeof(costs->'metrics') IS DISTINCT FROM 'object'
     OR (SELECT count(*) FROM jsonb_object_keys(costs->'metrics'))<>16
  THEN RETURN false; END IF;
  expected_metrics := jsonb_build_object(
    'fees_debited_signed',fees_debited,'rebates_credited_signed',rebates_credited,
    'planned_stop_distance',abs(planned_entry-stop_price),
    'planned_target_distance',abs(planned_entry-public.qualification_native_number_v55(candidate->'take_profit')));
  FOR metric_name,expected_metric IN SELECT key,value FROM jsonb_each(expected_metrics) LOOP
    metric := data->metric_name;
    IF jsonb_typeof(metric) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(metric))<>2
       OR jsonb_typeof(metric->'numerator') IS DISTINCT FROM 'string' OR jsonb_typeof(metric->'denominator') IS DISTINCT FROM 'string'
       OR NOT coalesce(metric->>'numerator' ~ '^(0|-?[1-9][0-9]{0,254}[0-9]{0,45})$',false)
       OR NOT coalesce(metric->>'denominator' ~ '^[1-9][0-9]{0,254}[0-9]{0,45}$',false)
       OR gcd(abs((metric->>'numerator')::numeric),(metric->>'denominator')::numeric)<>1
       OR (metric->>'numerator')::numeric IS DISTINCT FROM (metric->>'denominator')::numeric*(expected_metric::numeric)
    THEN RETURN false; END IF;
  END LOOP;
  FOREACH metric_name IN ARRAY ARRAY['net_r_multiple','exit_reference_deviation_cash','entry_spread_cost','entry_residual_slippage',
    'entry_total_price_friction','exit_spread_cost','exit_residual_slippage','exit_total_price_friction',
    'quote_reference_gross_pnl','net_pnl_from_reference_decomposition'] LOOP
    metric := costs->'metrics'->metric_name;
    IF metric->'value' IS DISTINCT FROM 'null'::jsonb OR metric->'numerator' IS DISTINCT FROM 'null'::jsonb
       OR metric->'denominator' IS DISTINCT FROM 'null'::jsonb OR jsonb_typeof(metric->'unknown_reason') IS DISTINCT FROM 'string'
    THEN RETURN false; END IF;
  END LOOP;
  expected_metrics := jsonb_build_object(
    'holding_duration',jsonb_build_array(last_exit-first_fill_ms,1000,'seconds'),
    'fees_paid',jsonb_build_array(-fees_debited,1,r.settlement_currency),
    'rebates_received',jsonb_build_array(rebates_credited,1,r.settlement_currency),
    'entry_plan_deviation_cash',jsonb_build_array(sign_value*(entry_average-planned_entry)*quantity*contract_value,1,r.settlement_currency||'_adverse_positive'),
    'structural_stop_distance',jsonb_build_array(abs(planned_entry-stop_price),1,r.settlement_currency||'_per_base'),
    'structural_target_distance',jsonb_build_array(abs(planned_entry-public.qualification_native_number_v55(candidate->'take_profit')),1,r.settlement_currency||'_per_base'));
  FOR metric_name,expected_metric IN SELECT key,value FROM jsonb_each(expected_metrics) LOOP
    metric := costs->'metrics'->metric_name;
    IF jsonb_typeof(metric) IS DISTINCT FROM 'object' OR (SELECT count(*) FROM jsonb_object_keys(metric))<>5
       OR metric->>'unit' IS DISTINCT FROM expected_metric->>2
       OR metric->'unknown_reason' IS DISTINCT FROM 'null'::jsonb
       OR jsonb_typeof(metric->'numerator') IS DISTINCT FROM 'string' OR jsonb_typeof(metric->'denominator') IS DISTINCT FROM 'string'
       OR NOT coalesce(metric->>'numerator' ~ '^(0|-?[1-9][0-9]{0,254}[0-9]{0,45})$',false)
       OR NOT coalesce(metric->>'denominator' ~ '^[1-9][0-9]{0,254}[0-9]{0,45}$',false)
       OR jsonb_typeof(metric->'value') IS DISTINCT FROM 'string' OR octet_length(metric->>'value')>720
       OR NOT coalesce(metric->>'value' ~ '^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]{1,3})?$',false)
    THEN RETURN false; END IF;
    n := (metric->>'numerator')::numeric; den := (metric->>'denominator')::numeric;
    metric_value := (metric->>'value')::numeric;
    IF gcd(abs(n),den)<>1
       OR n*(expected_metric->>1)::numeric IS DISTINCT FROM den*(expected_metric->>0)::numeric
    THEN RETURN false; END IF;
"""
    + _RATIONAL_RENDER_CHECK
    + r"""
  END LOOP;
  RETURN true;
"""
)

_STOPPED = """      IF c.emergency_stop IS DISTINCT FROM true OR c.arm_request_id IS NOT NULL
         OR c.arm_expires_at IS NOT NULL
         OR encode(sha256(convert_to(c.state_json,'UTF8')),'hex') IS DISTINCT FROM c.state_sha256
      THEN RETURN false; END IF;
"""


def _predicate_sql():
    # Retain the installed v59 proof byte-for-byte where possible. Adapt its
    # closed-state reader, role and return site in a distinct v60 function.
    result = closure.PREDICATE_SQL
    result = _once(
        result,
        f"public.{closure.FUNCTION}(rid text, closing_at timestamptz)",
        f"public.{FUNCTION}(oid text, rid text, report_sha text, policy_sha text)",
    )
    result = _once(result, "DECLARE\n", "DECLARE\n" + _EXTRA)
    result = _once(result, "ARRAY['0059']", "ARRAY['0060']")
    result = _once(
        result,
        "SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()",
        "SELECT db.oid FROM pg_catalog.pg_database AS db WHERE db.datname=current_database()",
    )
    result = _once(
        result,
        f"public.{closure.FUNCTION}(text,timestamptz)",
        f"public.{FUNCTION}(text,text,text,text)",
    )
    result = _once(
        result,
        "  SELECT * INTO r FROM public.qualification_reservations WHERE reservation_id=rid;",
        "  IF NOT coalesce(oid ~ '^[0-9a-f]{64}$',false) OR NOT coalesce(rid ~ '^[0-9a-f]{64}$',false)\n"
        "     OR NOT coalesce(report_sha ~ '^[0-9a-f]{64}$',false)\n"
        "     OR NOT coalesce(policy_sha ~ '^[0-9a-f]{64}$',false) THEN RETURN false; END IF;\n"
        "  SELECT * INTO r FROM public.qualification_reservations WHERE reservation_id=rid;\n"
        "  closing_at := r.updated_at;",
    )
    result = _once(
        result,
        "NOT ((r.state='uncertain' AND r.state_revision=3) OR\n       (r.state='reconciled_flat' AND r.state_revision=4 AND r.updated_at=closing_at))",
        "r.state IS DISTINCT FROM 'reconciled_flat' OR r.state_revision IS DISTINCT FROM 4",
    )
    control_read = "      IF c.account_id IS NULL THEN RAISE EXCEPTION 'native_zero_fok_control_required'; END IF;\n"
    result = _once(result, control_read, control_read + _STOPPED)
    result = _once(
        result,
        "  RETURN true;\nEXCEPTION WHEN OTHERS THEN RETURN false;",
        _REPORT_LINEAGE
        + _report_math()
        + _REPORT_DETAILS
        + "EXCEPTION WHEN OTHERS THEN RETURN false;",
    )
    for placeholder, value in (
        ("__READY_VERSION__", READY_VERSION),
        ("__FORENSICS_VERSION__", FORENSICS_VERSION),
        ("__POLICY_VERSION__", REPORT_POLICY_VERSION),
        ("__POLICY_SHA__", REPORT_POLICY_SHA256),
        ("__REPORT_MAX__", str(REPORT_MAX_BYTES)),
    ):
        result = result.replace(placeholder, value)
    return result


_BEGIN = "\nBEGIN\n"
_DISPATCH = f"""  IF EXISTS(SELECT 1 FROM public.qualification_submission_outcomes item
      WHERE item.outcome_id=oid AND item.reservation_id=rid
        AND item.capture_json::jsonb->>'version'='{READY_VERSION}') THEN
    RETURN public.{FUNCTION}(oid,rid,report_sha,policy_sha);
  END IF;
"""
PREDICATE_SQL = _predicate_sql()
ELIGIBLE_SQL = _once(inherited.ELIGIBLE_SQL, _BEGIN, _BEGIN + _DISPATCH)
PREDICATE_BODY_SHA256 = sha256(PREDICATE_SQL.split("$ctcc$")[1].encode()).hexdigest()
ELIGIBLE_BODY_SHA256 = sha256(ELIGIBLE_SQL.split("$ctcc$")[1].encode()).hexdigest()
REVOKE_PUBLIC_SQL = (
    f"REVOKE EXECUTE ON FUNCTION public.{FUNCTION}({FUNCTION_IDENTITY}) FROM PUBLIC"
)
FUNCTION_IDENTITIES = ((FUNCTION, FUNCTION_IDENTITY, "boolean", PREDICATE_BODY_SHA256),)


def statements():
    closure.statements()
    inherited.statements()
    if _once(ELIGIBLE_SQL, _BEGIN + _DISPATCH, _BEGIN) != inherited.ELIGIBLE_SQL:
        raise ValueError("retrospective60_report_dispatch_changed") from None
    return PREDICATE_SQL, REVOKE_PUBLIC_SQL, ELIGIBLE_SQL


def restore_statements():
    statements()
    return (
        inherited.ELIGIBLE_SQL,
        f"DROP FUNCTION public.{FUNCTION}({FUNCTION_IDENTITY})",
    )
