"""DB0059 terminal Demo OCO predicate over the immutable native raw journal."""

from hashlib import sha256

from app.domain import native_filled_flat_closure_schema_v55 as ancestor
from app.domain import native_protective_hold_schema_v58 as prior

TERMINAL_VERSION = "ctcc.native_retrospective_oco_flat_closure.v1"
TRANSITION_REASON = "post_submit_native_retrospective_oco_flat_v59"
FUNCTION = "qualification_native_retrospective_oco_flat_data_v59"
FUNCTION_IDENTITY = "text, timestamp with time zone"
INDEX_NAME = "qualification_native_retrospective_oco_once_v59"
INDEX_SQL = (
    f"CREATE UNIQUE INDEX {INDEX_NAME} ON public.qualification_submission_outcomes "
    f"(reservation_id) WHERE (capture_json::jsonb ->> 'version') = '{TERMINAL_VERSION}'"
)
REVOKE_PUBLIC_SQL = (
    f"REVOKE EXECUTE ON FUNCTION public.{FUNCTION}({FUNCTION_IDENTITY}) FROM PUBLIC"
)

_BRANCH = f"""  IF NOT native_ok AND OLD.state='uncertain' AND NEW.state='reconciled_flat'
     AND OLD.state_revision=3 AND NEW.state_revision=4 AND OLD.environment='demo'
     AND OLD.request_json::jsonb->>'contract_version'='ctcc-reservation-request-native-v4' THEN
    native_ok := public.{FUNCTION}(OLD.reservation_id,NEW.updated_at);
  END IF;
"""


def trigger_sql(previous_sql=prior.CURRENT_SQL):
    if (
        type(previous_sql) is not str
        or previous_sql != prior.CURRENT_SQL
        or previous_sql.count(prior._ANCHOR) != 1
    ):
        raise ValueError("native_retrospective59_trigger_ancestor_changed")
    return previous_sql.replace(prior._ANCHOR, _BRANCH + prior._ANCHOR, 1)


CURRENT_SQL = trigger_sql()
CURRENT_BODY_SHA256 = sha256(CURRENT_SQL.split("$$")[1].encode()).hexdigest()

_LOCK = ancestor._LOCK.replace(ancestor.WITNESS_VERSION, TERMINAL_VERSION)
_WITNESS = ancestor._FILLED_WITNESS.replace(
    ancestor.WITNESS_VERSION, TERMINAL_VERSION
).replace("__FILLED_TRIGGER_BODY_SHA256__", CURRENT_BODY_SHA256)

_DECLARE = """  r record; d record; evaluated record; raw_manifest_row record; closed record;
  outer_intent jsonb; purpose jsonb; terminal jsonb; raw_manifest jsonb; evaluated_manifest jsonb;
  proof_group jsonb; pages jsonb; entry_order jsonb; child jsonb; algo jsonb; bracket jsonb;
  attachment jsonb; config jsonb; entry_fills jsonb; exit_fills jsonb; merged jsonb;
  positions jsonb; risk jsonb; balance jsonb; detail jsonb; row_value jsonb;
  expected_query jsonb; qty numeric; price numeric; size numeric; total numeric; weighted numeric;
  fee numeric; entry_fee numeric; exit_fee numeric; funding numeric := 0; leverage numeric; order_limit numeric;
  entry_at numeric; entry_updated numeric; last_entry numeric; trigger_at numeric;
  first_exit numeric; last_exit numeric; logged_avg numeric; cutoff numeric; flat_at numeric;
  stop_px numeric; target_px numeric; value_number numeric; n numeric; den numeric;
  numerator text; denominator text; child_id text; entry_id text; algo_id text;
  protection_id text; opposite text; key_name text; prefix text; expected_role text;
  evidence_ratio jsonb; required_roles text[]; actual_roles text[];
"""

_ROLE = r"""
  IF (SELECT array_agg(version_num::text) FROM public.alembic_version) IS DISTINCT FROM ARRAY['0059']
     OR current_user<>session_user OR current_setting('role')<>'none'
     OR NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles actor
       JOIN pg_catalog.pg_proc f ON f.oid=pg_catalog.to_regprocedure(
         'public.qualification_native_retrospective_oco_flat_data_v59(text,timestamptz)')
       WHERE actor.rolname=current_user AND actor.oid<>f.proowner AND actor.rolcanlogin
         AND NOT (actor.rolsuper OR actor.rolbypassrls OR actor.rolcreaterole OR actor.rolcreatedb OR actor.rolreplication)
         AND (SELECT count(*) FROM pg_catalog.aclexplode(f.proacl) a WHERE a.grantee<>f.proowner)=1
         AND EXISTS(SELECT 1 FROM pg_catalog.aclexplode(f.proacl) a
           WHERE a.grantee=actor.oid AND a.grantor=f.proowner AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
     ) THEN RETURN false; END IF;
"""

_BIND_DATA = r"""
  outer_intent := public.qualification_native_plain_v55(t.evidence_json);
  purpose := outer_intent->'normal_protected_entry_purpose';
  IF r.settlement_currency IS DISTINCT FROM 'USDT'
     OR jsonb_typeof(purpose) IS DISTINCT FROM 'object'
     OR jsonb_typeof(purpose->'operator_request_sha256') IS DISTINCT FROM 'string'
     OR NOT coalesce(purpose->>'operator_request_sha256' ~ '^[0-9a-f]{64}$',false)
     OR purpose IS DISTINCT FROM jsonb_build_object(
       'schema','ctcc.demo.normal_protected_entry_intent_purpose.v1','action','entry_hold',
       'operator_request_sha256',purpose->>'operator_request_sha256','reservation_id',rid,
       'reservation_request_sha256',r.request_sha256,'inner_intent_sha256',outer_intent->>'intent_sha256',
       'execution_authority',false,'order_retry_authority',false)
     OR encode(sha256(convert_to(outer_intent->>'intent_json','UTF8')),'hex')
          IS DISTINCT FROM outer_intent->>'intent_sha256'
     OR jsonb_typeof(witness) IS DISTINCT FROM 'object'
     OR (SELECT count(*) FROM jsonb_object_keys(witness))<>17
     OR public.qualification_native_canonical_v55(witness) IS DISTINCT FROM o.capture_json
     OR witness->'risk_hold_retained' IS DISTINCT FROM 'false'::jsonb
     OR witness->'metrics_complete' IS DISTINCT FROM 'false'::jsonb
     OR EXISTS(SELECT 1 FROM public.qualification_submission_outcomes other
          WHERE other.reservation_id=rid AND other.capture_json::jsonb->>'version' IN (
          'ctcc.native_protected_hold.v1','ctcc.native_controlled_close_intent.v1',
          'ctcc.native_protective_flat_closure.v1','ctcc.native_owned_filled_flat_closure.v1',
          'ctcc.native_zero_fok_flat_closure.v1')) THEN RETURN false; END IF;
  SELECT * INTO d FROM public.qualification_submission_outcomes
    WHERE reservation_id=rid AND outcome_id=witness->>'terminal_data_outcome_id';
  terminal := public.qualification_native_plain_v55(d.capture_json);
  assessment := public.qualification_native_plain_v55(terminal->>'assessment_json');
  IF d.outcome_id IS NULL OR d.sequence IS DISTINCT FROM o.sequence-1
     OR d.outcome_id IS DISTINCT FROM o.previous_sha256 OR d.intent_sha256 IS DISTINCT FROM o.intent_sha256
     OR d.observation_kind IS DISTINCT FROM 'reconciliation' OR d.status IS DISTINCT FROM 'uncertain'
     OR (SELECT count(*) FROM jsonb_object_keys(terminal))<>11
     OR public.qualification_native_canonical_v55(terminal) IS DISTINCT FROM d.capture_json
     OR public.qualification_native_canonical_v55(assessment) IS DISTINCT FROM terminal->>'assessment_json'
     OR terminal->>'version' IS DISTINCT FROM 'ctcc.native_retrospective_oco_terminal_journal_data.v1'
     OR terminal->>'reservation_id' IS DISTINCT FROM rid
     OR terminal->>'request_sha256' IS DISTINCT FROM r.request_sha256
     OR terminal->>'intent_sha256' IS DISTINCT FROM o.intent_sha256
     OR terminal->'risk_hold_retained' IS DISTINCT FROM 'true'::jsonb
     OR terminal->'release_authority' IS DISTINCT FROM 'false'::jsonb
     OR terminal->'execution_authority' IS DISTINCT FROM 'false'::jsonb
     OR terminal->'order_retry_authority' IS DISTINCT FROM 'false'::jsonb
     OR terminal->>'manifest_outcome_id' IS DISTINCT FROM witness->>'manifest_outcome_id'
     OR terminal->>'assessment_sha256' IS DISTINCT FROM witness->>'assessment_sha256'
     OR encode(sha256(convert_to(terminal->>'assessment_json','UTF8')),'hex')
          IS DISTINCT FROM witness->>'assessment_sha256' THEN RETURN false; END IF;
  SELECT * INTO evaluated FROM public.qualification_submission_outcomes
    WHERE reservation_id=rid AND outcome_id=witness->>'manifest_outcome_id';
  evaluated_manifest := public.qualification_native_plain_v55(evaluated.capture_json);
  SELECT * INTO raw_manifest_row FROM public.qualification_submission_outcomes
    WHERE reservation_id=rid AND outcome_id=evaluated_manifest->>'raw_manifest_outcome_id';
  raw_manifest := public.qualification_native_plain_v55(raw_manifest_row.capture_json);
  IF evaluated.outcome_id IS NULL OR raw_manifest_row.outcome_id IS NULL
     OR d.previous_sha256 IS DISTINCT FROM evaluated.outcome_id
     OR evaluated.previous_sha256 IS DISTINCT FROM raw_manifest_row.outcome_id
     OR raw_manifest_row.status IS DISTINCT FROM 'uncertain'
     OR raw_manifest_row.observation_kind IS DISTINCT FROM 'reconciliation'
     OR raw_manifest->>'computation' IS DISTINCT FROM 'not_evaluated'
     OR raw_manifest->'assessment_sha256' IS DISTINCT FROM 'null'::jsonb
     OR evaluated_manifest->>'assessment_sha256' IS DISTINCT FROM witness->>'assessment_sha256'
     OR evaluated_manifest - ARRAY['raw_manifest_outcome_id','assessment_sha256','computation']
          IS DISTINCT FROM raw_manifest - ARRAY['assessment_sha256','computation'] THEN RETURN false; END IF;
  IF r.state='reconciled_flat' THEN
    SELECT * INTO closed FROM public.qualification_reservation_transitions
      WHERE reservation_id=rid AND state_revision=4;
    IF closed.id IS NULL OR closed.from_state IS DISTINCT FROM 'uncertain'
       OR closed.to_state IS DISTINCT FROM 'reconciled_flat'
       OR closed.reason_code IS DISTINCT FROM 'post_submit_native_retrospective_oco_flat_v59'
       OR closed.occurred_at IS DISTINCT FROM closing_at
       OR closed.evidence_json::jsonb IS DISTINCT FROM jsonb_build_object(
          'version','ctcc.native_retrospective_oco_flat_closure.v1','outcome_id',o.outcome_id,
          'terminal_data_outcome_id',d.outcome_id,'assessment_sha256',witness->>'assessment_sha256',
          'closure_body_sha256',witness->>'closure_body_sha256',
          'execution_authority',false,'order_retry_authority',false) THEN RETURN false; END IF;
  END IF;
  proof_group := public.qualification_native_manifest_v55(rid,evaluated.outcome_id,
    witness->>'original_origin',request->>'credential_session_sha256',raw_manifest_row.recorded_at);
  IF (proof_group->>'first_at')::timestamptz<t.occurred_at THEN RETURN false; END IF;
  pages := proof_group->'pages';
  required_roles := ARRAY['config_before','order_before','fills_recent','fills_history','balance','positions',
    'account_risk','pending_orders','algo_conditional','algo_oco','algo_chase','algo_trigger',
    'algo_move_order_stop','algo_iceberg','algo_twap','algo_smart_iceberg','leverage','order_after','config_after',
    'retrospective_parent_by_id','retrospective_algo_by_client','exit_order_before','exit_fills_recent',
    'exit_fills_history','exit_all_fills_recent','exit_all_fills_history','exit_bills_recent','exit_bills_archive',
    'exit_order_after','protection_after','retrospective_config_after'];
  SELECT array_agg(role ORDER BY ord) INTO actual_roles FROM (
    SELECT value->>'role' AS role, lag(value->>'role') OVER (ORDER BY ord) AS previous_role, ord
    FROM jsonb_array_elements(pages) WITH ORDINALITY AS x(value,ord)
  ) AS role_groups WHERE role IS DISTINCT FROM previous_role;
  IF actual_roles IS DISTINCT FROM required_roles THEN RETURN false; END IF;
"""

_ORDER_GRAPH = r"""
  config := public.qualification_native_rows_v55(pages,'config_before','/api/v5/account/config','{}',NULL);
  IF jsonb_array_length(config)<>1
     OR config IS DISTINCT FROM public.qualification_native_rows_v55(pages,'config_after','/api/v5/account/config','{}',NULL)
     OR config IS DISTINCT FROM public.qualification_native_rows_v55(pages,'retrospective_config_after','/api/v5/account/config','{}',NULL)
     OR config->0->>'uid' IS DISTINCT FROM r.account_id
     OR config->0->>'mainUid' IS DISTINCT FROM witness->>'original_main_uid'
     OR config->0->>'acctLv' IS DISTINCT FROM '2'
     OR config->0->>'posMode' IS DISTINCT FROM inner_intent->'execution_binding'->>'position_mode' THEN RETURN false; END IF;
  size := public.qualification_native_number_v55(expected->'sz');
  order_limit := public.qualification_native_number_v55(expected->'px');
  IF jsonb_typeof(request->'risk_inputs'->'requested_leverage') IS DISTINCT FROM 'number'
     OR NOT coalesce(request->'risk_inputs'->>'requested_leverage' ~ '^[1-9][0-9]{0,2}$',false)
     THEN RETURN false; END IF;
  leverage := (request->'risk_inputs'->>'requested_leverage')::numeric;
  IF size<=0 OR order_limit<=0 OR leverage<=0 OR leverage>125
     OR size IS DISTINCT FROM public.qualification_native_number_v55(request->'risk_inputs'->'requested_contracts')
     OR order_limit IS DISTINCT FROM public.qualification_native_number_v55(request->'coverage'->'execution'->'entry')
     OR expected->>'instId' IS DISTINCT FROM request->'risk_inputs'->'instrument'->>'instrument_id'
     THEN RETURN false; END IF;
  expected_query := jsonb_build_object('instId',expected->>'instId','clOrdId',expected->>'clOrdId');
  merged := public.qualification_native_rows_v55(pages,'order_before','/api/v5/trade/order',expected_query,NULL);
  IF jsonb_array_length(merged)<>1 OR merged IS DISTINCT FROM
     public.qualification_native_rows_v55(pages,'order_after','/api/v5/trade/order',expected_query,NULL) THEN RETURN false; END IF;
  entry_order := merged->0;
  entry_id := entry_order->>'ordId';
  IF jsonb_typeof(entry_order->'ordId') IS DISTINCT FROM 'string' OR NOT coalesce(entry_id ~ '^[1-9][0-9]{0,39}$',false)
     OR merged IS DISTINCT FROM public.qualification_native_rows_v55(pages,'retrospective_parent_by_id',
        '/api/v5/trade/order',jsonb_build_object('instId',expected->>'instId','ordId',entry_id),NULL)
     OR entry_order->>'instType' IS DISTINCT FROM 'SWAP'
     OR entry_order->>'state' IS DISTINCT FROM 'filled'
     OR entry_order->>'reduceOnly' IS DISTINCT FROM 'false'
     OR public.qualification_native_number_v55(entry_order->'sz')<>size
     OR public.qualification_native_number_v55(entry_order->'accFillSz')<>size
     OR public.qualification_native_number_v55(entry_order->'px')<>order_limit
     OR public.qualification_native_number_v55(entry_order->'lever')<>leverage THEN RETURN false; END IF;
  FOREACH key_name IN ARRAY ARRAY['instId','tdMode','side','posSide','ordType','clOrdId'] LOOP
    IF entry_order->key_name IS DISTINCT FROM expected->key_name THEN RETURN false; END IF;
  END LOOP;
  entry_at := public.qualification_native_clock_v55(entry_order->'cTime');
  entry_updated := public.qualification_native_clock_v55(entry_order->'uTime');
  cutoff := floor(extract(epoch FROM (proof_group->>'first_at')::timestamptz)*1000);
  IF entry_at>entry_updated OR entry_updated>=cutoff
     OR entry_at<floor(extract(epoch FROM t.occurred_at)*1000)
     OR entry_at>=floor(extract(epoch FROM r.deadline)*1000)
     OR entry_at<=floor(extract(epoch FROM greatest(
       (proof_group->>'first_at')::timestamptz-interval '90 days',
       (proof_group->>'first_at')::timestamptz-interval '3 months'))*1000) THEN RETURN false; END IF;
  IF jsonb_typeof(expected->'attachAlgoOrds') IS DISTINCT FROM 'array'
     OR jsonb_array_length(expected->'attachAlgoOrds')<>1
     OR jsonb_typeof(entry_order->'attachAlgoOrds') IS DISTINCT FROM 'array'
     OR jsonb_array_length(entry_order->'attachAlgoOrds')<>1 THEN RETURN false; END IF;
  bracket := expected->'attachAlgoOrds'->0;
  attachment := entry_order->'attachAlgoOrds'->0;
  protection_id := inner_intent->>'protection_client_order_id';
  IF bracket->>'attachAlgoClOrdId' IS DISTINCT FROM protection_id
     OR bracket->>'slOrdPx' IS DISTINCT FROM '-1' OR bracket->>'tpOrdPx' IS DISTINCT FROM '-1'
     OR bracket->>'slTriggerPxType' IS DISTINCT FROM 'mark' OR bracket->>'tpTriggerPxType' IS DISTINCT FROM 'mark'
     OR coalesce(entry_order->>'attachAlgoClOrdId','') NOT IN ('',protection_id)
     OR coalesce(attachment->>'failCode','') NOT IN ('','0') THEN RETURN false; END IF;
  FOREACH key_name IN ARRAY ARRAY['attachAlgoClOrdId','slOrdPx','tpOrdPx','slTriggerPxType','tpTriggerPxType'] LOOP
    IF attachment->key_name IS DISTINCT FROM bracket->key_name THEN RETURN false; END IF;
  END LOOP;
  stop_px := public.qualification_native_number_v55(bracket->'slTriggerPx');
  target_px := public.qualification_native_number_v55(bracket->'tpTriggerPx');
  IF stop_px<=0 OR target_px<=0
     OR stop_px<>public.qualification_native_number_v55(request->'coverage'->'execution'->'stop_loss')
     OR stop_px<>public.qualification_native_number_v55(attachment->'slTriggerPx')
     OR target_px<>public.qualification_native_number_v55(attachment->'tpTriggerPx') THEN RETURN false; END IF;

  merged := public.qualification_native_rows_v55(pages,'retrospective_algo_by_client','/api/v5/trade/order-algo',
     jsonb_build_object('algoClOrdId',protection_id),NULL);
  IF jsonb_array_length(merged)<>1 THEN RETURN false; END IF;
  algo := merged->0;
  algo_id := algo->>'algoId';
  opposite := CASE expected->>'side' WHEN 'buy' THEN 'sell' ELSE 'buy' END;
  IF jsonb_typeof(algo->'algoId') IS DISTINCT FROM 'string' OR NOT coalesce(algo_id ~ '^[1-9][0-9]{0,39}$',false)
     OR merged IS DISTINCT FROM public.qualification_native_rows_v55(pages,'protection_after','/api/v5/trade/order-algo',
       jsonb_build_object('algoId',algo_id),NULL)
     OR algo->>'algoClOrdId' IS DISTINCT FROM protection_id
     OR algo->>'instId' IS DISTINCT FROM expected->>'instId' OR algo->>'instType' IS DISTINCT FROM 'SWAP'
     OR algo->>'tdMode' IS DISTINCT FROM 'isolated' OR algo->>'posSide' IS DISTINCT FROM expected->>'posSide'
     OR algo->>'side' IS DISTINCT FROM opposite OR algo->>'ordType' IS DISTINCT FROM 'oco'
     OR algo->>'state' IS DISTINCT FROM 'effective' OR NOT coalesce(algo->>'actualSide' IN ('tp','sl'),false)
     OR NOT coalesce(algo->>'failCode' IN ('','0'),false) OR algo->'subAlgoIdList' IS DISTINCT FROM '[]'::jsonb
     OR jsonb_typeof(algo->'ordIdList') IS DISTINCT FROM 'array' OR jsonb_array_length(algo->'ordIdList')<>1
     OR jsonb_typeof(algo->'ordIdList'->0) IS DISTINCT FROM 'string'
     OR (expected->>'posSide'='net' AND algo->>'reduceOnly' IS DISTINCT FROM 'true')
     OR public.qualification_native_number_v55(algo->'sz')<>size
     OR public.qualification_native_number_v55(algo->'actualSz')<>size
     OR public.qualification_native_number_v55(algo->'lever')<>leverage
     OR public.qualification_native_number_v55(algo->'slTriggerPx')<>stop_px
     OR public.qualification_native_number_v55(algo->'tpTriggerPx')<>target_px THEN RETURN false; END IF;
  FOREACH key_name IN ARRAY ARRAY['slOrdPx','tpOrdPx','slTriggerPxType','tpTriggerPxType'] LOOP
    IF algo->key_name IS DISTINCT FROM bracket->key_name THEN RETURN false; END IF;
  END LOOP;
  IF coalesce(algo->>'actualPx','')<>'' THEN PERFORM public.qualification_native_number_v55(algo->'actualPx'); END IF;
  trigger_at := public.qualification_native_clock_v55(algo->'triggerTime');
  IF public.qualification_native_clock_v55(algo->'cTime')>trigger_at
     OR trigger_at>public.qualification_native_clock_v55(algo->'uTime') THEN RETURN false; END IF;
  child_id := algo->'ordIdList'->>0;
  IF NOT coalesce(child_id ~ '^[1-9][0-9]{0,39}$',false) OR child_id=entry_id
     OR coalesce(algo->>'ordId','') NOT IN ('',child_id) THEN RETURN false; END IF;
  expected_query := jsonb_build_object('instId',expected->>'instId','ordId',child_id);
  merged := public.qualification_native_rows_v55(pages,'exit_order_before','/api/v5/trade/order',expected_query,NULL);
  IF jsonb_array_length(merged)<>1 OR merged IS DISTINCT FROM
     public.qualification_native_rows_v55(pages,'exit_order_after','/api/v5/trade/order',expected_query,NULL) THEN RETURN false; END IF;
  child := merged->0;
  IF child->'ordId' IS DISTINCT FROM to_jsonb(child_id) OR child->'algoId' IS DISTINCT FROM to_jsonb(algo_id)
     OR child->>'algoClOrdId' IS DISTINCT FROM protection_id
     OR child->>'instId' IS DISTINCT FROM expected->>'instId' OR child->>'instType' IS DISTINCT FROM 'SWAP'
     OR child->>'tdMode' IS DISTINCT FROM 'isolated' OR child->>'posSide' IS DISTINCT FROM expected->>'posSide'
     OR child->>'side' IS DISTINCT FROM opposite OR child->>'ordType' IS DISTINCT FROM 'market'
     OR child->>'state' IS DISTINCT FROM 'filled'
     OR (expected->>'posSide'='net' AND child->>'reduceOnly' IS DISTINCT FROM 'true')
     OR public.qualification_native_number_v55(child->'sz')<>size
     OR public.qualification_native_number_v55(child->'accFillSz')<>size
     OR public.qualification_native_number_v55(child->'lever')<>leverage
     OR public.qualification_native_clock_v55(child->'cTime')<trigger_at THEN RETURN false; END IF;
"""

_FILLS = r"""
  FOREACH prefix IN ARRAY ARRAY['','exit_'] LOOP
    expected_query := jsonb_build_object('instType','SWAP','instId',expected->>'instId',
      'ordId',CASE prefix WHEN '' THEN entry_id ELSE child_id END);
    merged := public.qualification_native_rows_v55(pages,prefix||'fills_recent','/api/v5/trade/fills',expected_query,'billId')
      ||public.qualification_native_rows_v55(pages,prefix||'fills_history','/api/v5/trade/fills-history',expected_query,'billId');
    IF jsonb_array_length(merged)=0
       OR EXISTS(SELECT 1 FROM jsonb_array_elements(merged) x GROUP BY x->>'tradeId' HAVING count(DISTINCT x)>1)
       OR EXISTS(SELECT 1 FROM jsonb_array_elements(merged) x GROUP BY x->>'billId' HAVING count(DISTINCT x)>1) THEN RETURN false; END IF;
    total := 0; weighted := 0; fee := 0;
    FOR row_value IN SELECT DISTINCT value FROM jsonb_array_elements(merged) LOOP
      IF row_value->'ordId' IS DISTINCT FROM expected_query->'ordId'
         OR row_value->>'instId' IS DISTINCT FROM expected->>'instId'
         OR row_value->>'instType' IS DISTINCT FROM 'SWAP'
         OR row_value->>'posSide' IS DISTINCT FROM expected->>'posSide'
         OR row_value->>'side' IS DISTINCT FROM (CASE prefix WHEN '' THEN expected->>'side' ELSE opposite END)
         OR row_value->>'feeCcy' IS DISTINCT FROM r.settlement_currency
         OR jsonb_typeof(row_value->'tradeId') IS DISTINCT FROM 'string'
         OR NOT coalesce(row_value->>'tradeId' ~ '^[1-9][0-9]{0,39}$',false)
         OR NOT coalesce(row_value->>'billId' ~ '^[1-9][0-9]{0,39}$',false) THEN RETURN false; END IF;
      qty := public.qualification_native_number_v55(row_value->'fillSz');
      price := public.qualification_native_number_v55(row_value->'fillPx');
      value_number := public.qualification_native_clock_v55(row_value->'fillTime');
      IF qty<=0 OR price<=0 OR public.qualification_native_clock_v55(row_value->'ts')<value_number THEN RETURN false; END IF;
      IF prefix='' THEN
        IF value_number NOT BETWEEN entry_at AND entry_updated
           OR (expected->>'side'='buy' AND price>order_limit)
           OR (expected->>'side'='sell' AND price<order_limit) THEN RETURN false; END IF;
        last_entry := greatest(last_entry,value_number);
      ELSE
        first_exit := least(first_exit,value_number);
        last_exit := greatest(last_exit,value_number);
      END IF;
      total := total+qty; weighted := weighted+qty*price;
      fee := fee+public.qualification_native_number_v55(row_value->'fee');
    END LOOP;
    logged_avg := public.qualification_native_number_v55(CASE prefix WHEN '' THEN entry_order->'avgPx' ELSE child->'avgPx' END);
    IF total<>size OR logged_avg<=0 OR logged_avg*total<>weighted THEN RETURN false; END IF;
    IF prefix='' THEN entry_fills := merged; entry_fee := fee;
    ELSE exit_fills := merged; exit_fee := fee; END IF;
  END LOOP;
  IF last_entry>public.qualification_native_clock_v55(algo->'cTime')
     OR first_exit<public.qualification_native_clock_v55(child->'cTime')
     OR last_exit>public.qualification_native_clock_v55(child->'uTime') OR last_exit>=cutoff
     OR EXISTS(SELECT 1 FROM jsonb_array_elements(entry_fills) e
       JOIN jsonb_array_elements(exit_fills) x ON e->>'tradeId'=x->>'tradeId' OR e->>'billId'=x->>'billId') THEN RETURN false; END IF;
  logged_avg := public.qualification_native_number_v55(entry_order->'avgPx');
  IF NOT (CASE expected->>'side' WHEN 'buy' THEN stop_px<logged_avg AND logged_avg<target_px
       ELSE target_px<logged_avg AND logged_avg<stop_px END) THEN RETURN false; END IF;

  expected_query := jsonb_build_object('begin',entry_at::bigint::text,'end',cutoff::bigint::text);
  merged := public.qualification_native_rows_v55(pages,'exit_all_fills_recent','/api/v5/trade/fills',expected_query||'{"instType":"SWAP"}','billId')
    ||public.qualification_native_rows_v55(pages,'exit_all_fills_history','/api/v5/trade/fills-history',expected_query||'{"instType":"SWAP"}','billId');
  IF EXISTS(SELECT 1 FROM jsonb_array_elements(merged) x GROUP BY x->>'tradeId' HAVING count(DISTINCT x)>1)
     OR EXISTS(SELECT 1 FROM jsonb_array_elements(merged) x WHERE
       public.qualification_native_clock_v55(x->'ts') NOT BETWEEN entry_at AND cutoff)
     OR EXISTS((SELECT value FROM jsonb_array_elements(merged) EXCEPT SELECT value FROM jsonb_array_elements(entry_fills||exit_fills))
       UNION ALL (SELECT value FROM jsonb_array_elements(entry_fills||exit_fills) EXCEPT SELECT value FROM jsonb_array_elements(merged))) THEN RETURN false; END IF;
  merged := public.qualification_native_rows_v55(pages,'exit_bills_recent','/api/v5/account/bills',expected_query,'billId')
    ||public.qualification_native_rows_v55(pages,'exit_bills_archive','/api/v5/account/bills-archive',expected_query,'billId');
  IF EXISTS(SELECT 1 FROM jsonb_array_elements(merged) x GROUP BY x->>'billId' HAVING count(DISTINCT x)>1) THEN RETURN false; END IF;
  FOR row_value IN SELECT DISTINCT value FROM jsonb_array_elements(merged) LOOP
    value_number := public.qualification_native_clock_v55(row_value->'ts');
    IF row_value->>'instId' IS DISTINCT FROM expected->>'instId' OR row_value->>'ccy' IS DISTINCT FROM 'USDT'
       OR value_number NOT BETWEEN entry_at AND cutoff OR NOT coalesce(row_value->>'type' IN ('2','8'),false)
       OR (row_value->>'type'='2' AND NOT coalesce(row_value->>'ordId' IN (entry_id,child_id),false))
       OR (row_value->>'type'='8' AND value_number>last_exit) THEN RETURN false; END IF;
    value_number := public.qualification_native_number_v55(row_value->'balChg');
    IF row_value->>'type'='8' THEN funding := funding+value_number; END IF;
  END LOOP;
"""

_ACCOUNT = r"""
  positions := public.qualification_native_rows_v55(pages,'positions','/api/v5/account/positions','{}',NULL);
  risk := public.qualification_native_rows_v55(pages,'account_risk','/api/v5/account/account-position-risk','{}',NULL);
  balance := public.qualification_native_rows_v55(pages,'balance','/api/v5/account/balance','{}',NULL);
  IF jsonb_array_length(risk)<>1 OR jsonb_typeof(risk->0->'posData') IS DISTINCT FROM 'array'
     OR jsonb_typeof(risk->0->'balData') IS DISTINCT FROM 'array' OR jsonb_array_length(risk->0->'balData')<>1
     OR risk->0->'balData'->0->>'ccy' IS DISTINCT FROM r.settlement_currency
     OR public.qualification_native_number_v55(risk->0->'balData'->0->'eq')<=0
     OR jsonb_array_length(balance)<>1 OR jsonb_typeof(balance->0->'details') IS DISTINCT FROM 'array'
     OR jsonb_array_length(balance->0->'details')<>1 THEN RETURN false; END IF;
  flat_at := public.qualification_native_clock_v55(risk->0->'ts');
  detail := balance->0->'details'->0;
  IF detail->>'ccy' IS DISTINCT FROM r.settlement_currency
     OR public.qualification_native_number_v55(detail->'eq')<=0
     OR public.qualification_native_number_v55(detail->'availEq')<0
     OR public.qualification_native_number_v55(detail->'availEq')>public.qualification_native_number_v55(detail->'eq')
     OR public.qualification_native_number_v55(detail->'liab')<>0
     OR public.qualification_native_number_v55(detail->'borrowFroz')<>0
     OR public.qualification_native_clock_v55(balance->0->'uTime') NOT BETWEEN last_exit AND flat_at
     OR public.qualification_native_clock_v55(detail->'uTime')>flat_at
     OR EXISTS(SELECT 1 FROM jsonb_array_elements(positions) x
         WHERE public.qualification_native_number_v55(x->'pos')<>0 OR public.qualification_native_clock_v55(x->'uTime')>flat_at)
     OR EXISTS(SELECT 1 FROM jsonb_array_elements(risk->0->'posData') x
         WHERE public.qualification_native_number_v55(x->'pos')<>0)
     OR public.qualification_native_rows_v55(pages,'pending_orders','/api/v5/trade/orders-pending','{}','ordId')<>'[]'::jsonb THEN RETURN false; END IF;
  FOREACH expected_role IN ARRAY ARRAY['conditional','oco','chase','trigger','move_order_stop','iceberg','twap','smart_iceberg'] LOOP
    IF public.qualification_native_rows_v55(pages,'algo_'||expected_role,'/api/v5/trade/orders-algo-pending',
       jsonb_build_object('ordType',expected_role),'algoId')<>'[]'::jsonb THEN RETURN false; END IF;
  END LOOP;
  merged := public.qualification_native_rows_v55(pages,'leverage','/api/v5/account/leverage-info',
     jsonb_build_object('instId',expected->>'instId','mgnMode','isolated'),NULL);
  SELECT coalesce(jsonb_agg(value),'[]'::jsonb) INTO merged FROM jsonb_array_elements(merged)
    WHERE value->>'instId'=expected->>'instId' AND value->>'mgnMode'='isolated' AND value->>'posSide'=expected->>'posSide';
  IF jsonb_array_length(merged)<>1 OR public.qualification_native_number_v55(merged->0->'lever')<>leverage THEN RETURN false; END IF;
"""

_ASSESSMENT = r"""
  IF NOT coalesce(evaluated_manifest->>'durable_lineage_sha256' ~ '^[0-9a-f]{64}$',false)
     OR assessment - ARRAY['contracts','entry_price','exit_price','entry_fees_signed','exit_fees_signed','funding_cash_signed']
       IS DISTINCT FROM jsonb_build_object(
        'version','ctcc.native_retrospective_original_oco_exit_data.v1',
        'classification','retrospective_original_oco_full_exit_flat',
        'reservation_id',rid,'reservation_request_sha256',r.request_sha256,'intent_sha256',o.intent_sha256,
        'durable_lineage_sha256',evaluated_manifest->>'durable_lineage_sha256',
        'operator_request_sha256',purpose->>'operator_request_sha256',
        'entry_order_id',entry_id,'protection_client_order_id',protection_id,
        'protection_algo_id',algo_id,'child_order_id',child_id,'trigger_side',algo->>'actualSide',
        'flat_account_source_ms',risk->0->>'ts',
        'funding_semantics','bill_generation_cashflow_not_accrual_time',
        'evidence_basis','retrospective_terminal_exchange_records',
        'prior_active_protection_state',NULL,'mfe',NULL,'mae',NULL,'metrics_complete',false,
        'source_authenticity_verified',false,'release_authority',false,
        'execution_authority',false,'order_retry_authority',false) THEN RETURN false; END IF;
  FOREACH key_name IN ARRAY ARRAY['contracts','entry_price','exit_price','entry_fees_signed','exit_fees_signed','funding_cash_signed'] LOOP
    evidence_ratio := assessment->key_name;
    IF jsonb_typeof(evidence_ratio) IS DISTINCT FROM 'object'
       OR (SELECT count(*) FROM jsonb_object_keys(evidence_ratio))<>2
       OR jsonb_typeof(evidence_ratio->'numerator') IS DISTINCT FROM 'string'
       OR jsonb_typeof(evidence_ratio->'denominator') IS DISTINCT FROM 'string' THEN RETURN false; END IF;
    numerator := evidence_ratio->>'numerator'; denominator := evidence_ratio->>'denominator';
    IF length(ltrim(numerator,'-'))>300 OR length(denominator)>300
       OR numerator !~ '^(0|-?[1-9][0-9]*)$' OR denominator !~ '^[1-9][0-9]*$'
       THEN RETURN false; END IF;
    n := numerator::numeric; den := denominator::numeric;
    value_number := CASE key_name
      WHEN 'contracts' THEN size
      WHEN 'entry_price' THEN public.qualification_native_number_v55(entry_order->'avgPx')
      WHEN 'exit_price' THEN public.qualification_native_number_v55(child->'avgPx')
      WHEN 'entry_fees_signed' THEN entry_fee
      WHEN 'exit_fees_signed' THEN exit_fee
      WHEN 'funding_cash_signed' THEN funding
    END;
    IF gcd(abs(n),den)<>1 OR n IS DISTINCT FROM value_number*den THEN RETURN false; END IF;
  END LOOP;
  RETURN true;
EXCEPTION WHEN OTHERS THEN RETURN false;
END; $ctcc$ LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp;
"""

PREDICATE_SQL = (
    f"CREATE FUNCTION public.{FUNCTION}(rid text, closing_at timestamptz) "
    "RETURNS boolean AS $ctcc$\nDECLARE\n"
    + ancestor._DECLARATIONS
    + _DECLARE
    + "BEGIN\n"
    + _ROLE
    + ancestor._FILLED_START
    + _LOCK
    + _WITNESS
    + "      SELECT * INTO issued FROM"
    + ancestor._original(ancestor._ORIGINAL_IDENTITY)
    + "      FOR q IN SELECT * FROM public.qualification_submission_outcomes"
    + ancestor._CHAIN
    + _BIND_DATA
    + _ORDER_GRAPH
    + _FILLS
    + _ACCOUNT
    + _ASSESSMENT
)
PREDICATE_BODY_SHA256 = sha256(PREDICATE_SQL.split("$ctcc$")[1].encode()).hexdigest()
FUNCTION_IDENTITIES = ((FUNCTION, FUNCTION_IDENTITY, "boolean", PREDICATE_BODY_SHA256),)


def statements():
    prior.statements()
    if (
        CURRENT_SQL.replace(_BRANCH, "", 1) != prior.CURRENT_SQL
        or PREDICATE_SQL.count("$ctcc$") != 2
        or PREDICATE_SQL.count(TERMINAL_VERSION) != 3
        or sha256(PREDICATE_SQL.split("$ctcc$")[1].encode()).hexdigest()
        != PREDICATE_BODY_SHA256
    ):
        raise ValueError("native_retrospective59_schema_changed")
    return INDEX_SQL, PREDICATE_SQL, REVOKE_PUBLIC_SQL


def restore_statements():
    """The owner must first prove no v59 history or deployment grants exist."""
    statements()
    return (
        f"DROP INDEX public.{INDEX_NAME}",
        f"DROP FUNCTION public.{FUNCTION}({FUNCTION_IDENTITY})",
    )
