"""Reviewed source58 may inspect the unchanged physical56 portable owner baseline.

These historical references never admit a physical57 catalog, add a grant,
seal a native reference or issue startup/trading authority.
"""

from __future__ import annotations

import io
from contextlib import redirect_stdout
from pathlib import Path

from app.domain.source_primitives import canonical, sha
from scripts import current0056_reviewed_owner_portable_v1 as previous
from scripts import current0058_migration_pin as current
from scripts import current_contract_source_scopes_v1 as scopes
from scripts.evidence_json import read_evidence_json

_SOURCE = Path(__file__).resolve().parents[1]
# Explicitly reviewed source58 observer files. Runtime owner catalogs
# must still match both original independently measured physical56 references.
_REVIEWED_SOURCE58_FILES = {
    "app/core/native_role_identity_0056_v2.py": "bb126e2ca8683be56c6912e94765c6f21815ef7f6e8be2d1df3431ac9f17a3a3",
    "app/core/native_role_preflight_0056_full_diagnostic_v1.py": "ed230a4a839874bbcba846856ecfd7626990e844af162a82d523da6b74932116",
    "app/core/native_role_preflight_v1.py": "1ba3931e8cf2e81c712592834de37da900a86bc8cf2499b22cf9eca230fccb9d",
    "app/core/native_role_witness_0056_v1.py": "3f7f5c3139e2c2e0a2574779560c48b579e62c793d39ad8962ef9f3bdb3baed7",
    "app/core/native_startup_candidate_0056_v1.py": "69458555dea8f36c6b7773dfe86fd7598222b69220c1b6a6a64bc8ca632eef48",
    "app/domain/collector_current_0055_catalog_v1.py": "fa7e80105102a9eca72176c7c9243c604d275020fae37dd4fbd12f7a81d28652",
    "app/domain/collector_current_0056_inherited_catalog_v1.py": "d2a489a59510e684b8b2efeea84929aacdd4f3b328a9678fffca78d9b94ea1ca",
    "app/domain/g12_custody_catalog_0057_v1.py": "6e6526b52387e618e3135150ee1a9891036529a834006001c1bfd833fc11f786",
    "app/domain/native_database_profile_v1.py": "666db38b70051332e9a8cc6b3d3409d4f468c1ab17f115faab687dfeab5570b1",
    "app/domain/native_protective_catalog_0058_v1.py": "7525ba790818211ee3b7398f29ce27cc67493575b41733454ed58c3f11dc7c3f",
    "app/domain/native_protective_hold_schema_v58.py": "e2ce5b6ec653f0708d7dca2da7d0a5bb433d49bdacb1ca545a3593da8c4f480b",
    "app/domain/native_submission_binding_schema_v58.py": "dc90a059dedac7355dde66de212fc568bf6d7e3c720c1602bc42aa39bfe4cff1",
    "pyproject.toml": "aa387d04aad4e5a07538a40615cb98cf7550db5e3d8df83d7e4c795f9fdbaa2a",
    "requirements/validation-linux-py312.json": "fb6a8895dcec10ffc85ae2a12e5038ecc6a54afbf4e7d0b2370346c8258faa2d",
    "requirements/validation-linux-py312.lock": "a44e649cb1d21d3790e132c21699cc172e77ed87682929320cf8f6190fe014e4",
    "scripts/current0055_native_account_source_acl_v1.py": "6a8cbe69bcddd47b3d1ea005e1914403c9f18add2f5df077ef80c6284fd672ab",
    "scripts/current0055_native_lifecycle_acl_v1.py": "7505dbc6d5fefa0148a05f30fa16d7a666c7f8c3c3473a1645403724648be795",
    "scripts/current0055_runtime_grants.py": "19f26c51146b564b830641a2e37227225e8b5484e75ce2a79620666656679ed8",
    "scripts/current0056_fitted_catalog_measurement_v1.py": "83a991ce55c313acf43f9f132531cee0a9e0174403b73b5d596da9d318048ab1",
    "scripts/current0056_fitted_catalog_pair_v1.py": "74abcc03b4c19f8d0d65c57e723ae6ea673ab1c619bcdd30d66c299c0ff52ac8",
    "scripts/current0056_fitted_delta_catalog_v1.py": "2b91b135ba24345628649d491d3c829664f2c7320c59c197f30dac5c7af2dceb",
    "scripts/current0056_native_owner_pregrant_v1.py": "cf36f15a2e54df40ea1e232651a10fdbb0432304ff4cc3b8c1bf11ddcf805833",
    "scripts/current0056_reviewed_owner_portable_v1.py": "745dfb240fdc5e163044a6725d32ae6b71aa8a7efb7655e105d99fc61e8b7388",
    "scripts/current0057_native_g12_acl_v1.py": "67ac11bb11f601c43efaf36a977954d3216d0fa30959f90c5179b0ea5e70ec14",
}
_OWNER_READER_PATHS = (
    "app/domain/collector_current_0055_catalog_v1.py",
    "app/domain/collector_current_0056_inherited_catalog_v1.py",
)
_REVIEWED_OWNER_READER_PAIR58_V2 = (
    "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "7ef3e52af3eefd006a16ef0bc9d274ebf8d8e81917ad90c48994a78d39f1c3f1",
)
# Run 45851484777 measured the original and revised readers against the same
# actual RC owner/writer catalogs, and independently checked the owner-only RR
# profile on both physical revisions. Artifact 15132414357, ZIP SHA256
# 2aa98eb879ac0e9220896c9e182d0462ec7ecdf8dd59512bdc95f8014c1107c1.
_OWNER_READER_PAIR58_V2_MEASUREMENT = (
    "scripts/db0056_owner_reference_43465801180/source58-reader-isolation-45851484777.json",
    "0498c16366661410e7ca821464e76f62da99f2723434e1c364b592a0f30edab8",
)


_REVIEWED_OWNER_READER_PAIR58_V3 = (
    "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "ccea25a760b02705c41c2f3d1c6f4beee89d3dc136abf83c0231724de3e53b42",
)
# Exact 5716b41c disposable TLS capture, eight read-only sessions on physical
# DB0055/0056. The Windows broker receipt SHA256 binds its source and JUnit:
# 8a032fea31e6b77050b424982442f64eaaf30b80398d724cc1b5513b2378822c.
_OWNER_READER_PAIR58_V3_MEASUREMENT = (
    "scripts/db0056_owner_reference_43465801180/source58-reader-successor-5716b41c.json",
    "2f6bcf50947ba7e883cc5d71d0a32c258c072cdf7eb49c089e52300f033ad45f",
)
_V3_SOURCE_MANIFEST = "1ec4ac32855dc042f49446d8d62553ea2c360b9ed0e2a47c1985111a067cf29c"

_REVIEWED_OWNER_READER_PAIR58_V4 = (
    "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "d4023531e6ad4fb953ca6aa37820c5abe426dac5bf079e92856575b4b412431c",
)
# 22b3bd4a eight-session TLS measurement. Exact broker receipt:
# 1488cefd9908bec57c6fa1cbed8e3c2766f05f99ff8b92e098ac041679934a.
_OWNER_READER_PAIR58_V4_MEASUREMENT = (
    "scripts/db0056_owner_reference_43465801180/source58-reader-successor-22b3bd4a.json",
    "72084eb564abe348e790cb1f854e19ee7bb028fa2b8ace958b6061bcdb19076a",
)
_V4_SOURCE_MANIFEST = "5582fab4b70330fd1702139b56082e369ae35147d764cec285a85fb87c8cd2b0"

_REVIEWED_OWNER_READER_PAIR58_V5 = (
    "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "a89bba7cc6f0917b65f30435f0711d374a8f4ac5be3f73ac97bcc86cdd6cad23",
)
# 0a784db6 measured both physical catalogs across eight isolated TLS sessions.
# Exact broker receipt SHA256: 9aaf48972672a9aa0ced9e99d72bd338d4c8ec7265cf5bf423118329c52c9362.
_OWNER_READER_PAIR58_V5_MEASUREMENT = (
    "scripts/db0056_owner_reference_43465801180/source58-reader-successor-0a784db6.json",
    "40556c517fc0c3b718e9e291e96a31c42b9e0fc0d8663b72379d825d5c3145cd",
)
_V5_SOURCE_MANIFEST = "aa41564d9871ee7b3c1a40432e8b9f8ad07f3c25f2b9571c9da1b88f37411b47"
_REVIEWED_OWNER_READER_PAIR58_V6 = (
    "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "870888037730269c09618116021f0d85ec2ec3b0b6f5c49574a50a4b5f7480ed",
)
# eb98846c measured both physical catalogs across eight isolated TLS sessions.
# Exact broker receipt SHA256: 8dd58e494c990cdae49ed452f3bb3c14133bd3e4f46af3cb58ebb2a314a6e250.
_OWNER_READER_PAIR58_V6_MEASUREMENT = (
    "scripts/db0056_owner_reference_43465801180/source58-reader-successor-eb98846c.json",
    "c68735f7321554fef2d6b95684f847c3deb078f055cc1362eb146b18de0406c1",
)
_V6_SOURCE_MANIFEST = "78d2993d1d54def9a393beda756dd9bc55428c4ce001995046ef57a5e0ee87b5"
_SUCCESSOR_MEASUREMENT_MANIFESTS = {
    _OWNER_READER_PAIR58_V3_MEASUREMENT: _V3_SOURCE_MANIFEST,
    _OWNER_READER_PAIR58_V4_MEASUREMENT: _V4_SOURCE_MANIFEST,
    _OWNER_READER_PAIR58_V5_MEASUREMENT: _V5_SOURCE_MANIFEST,
    _OWNER_READER_PAIR58_V6_MEASUREMENT: _V6_SOURCE_MANIFEST,
}
_V3_CHANGED_OBSERVERS = frozenset(
    {
        "app/core/native_role_preflight_0056_full_diagnostic_v1.py",
        "app/core/native_role_witness_0056_v1.py",
        "app/domain/g12_custody_catalog_0057_v1.py",
        "app/domain/native_database_profile_v1.py",
        "app/domain/native_protective_catalog_0058_v1.py",
        "scripts/current0057_native_g12_acl_v1.py",
    }
)


class HistoricalOwnerSource0058Error(ValueError):
    pass


def _need(value):
    if value is not True:
        raise HistoricalOwnerSource0058Error(
            "historical0056_owner_source0058_refused"
        ) from None


def _owner_reader_measurement58(reader_hashes):
    original = tuple(_REVIEWED_SOURCE58_FILES[name] for name in _OWNER_READER_PATHS)
    if reader_hashes == original:
        return None
    if reader_hashes == _REVIEWED_OWNER_READER_PAIR58_V2:
        return _OWNER_READER_PAIR58_V2_MEASUREMENT
    if reader_hashes == _REVIEWED_OWNER_READER_PAIR58_V3:
        return _OWNER_READER_PAIR58_V3_MEASUREMENT
    if reader_hashes == _REVIEWED_OWNER_READER_PAIR58_V4:
        return _OWNER_READER_PAIR58_V4_MEASUREMENT
    if reader_hashes == _REVIEWED_OWNER_READER_PAIR58_V5:
        return _OWNER_READER_PAIR58_V5_MEASUREMENT
    _need(reader_hashes == _REVIEWED_OWNER_READER_PAIR58_V6)
    return _OWNER_READER_PAIR58_V6_MEASUREMENT


def _read_owner_reader_measurement58(source, measurement):
    name, pin = measurement
    raw = previous._read(source, name, 8192)
    _need(sha(raw) == pin)
    return raw


def _successor_observer_pins(source, reader_hashes):
    measurement = _owner_reader_measurement58(reader_hashes)
    expected_manifest = _SUCCESSOR_MEASUREMENT_MANIFESTS.get(measurement)
    _need(expected_manifest is not None)
    raw = _read_owner_reader_measurement58(source, measurement)
    value = read_evidence_json(raw)
    _need(
        type(value) is dict
        and canonical(value) == raw
        and value["schema"] == "ctcc.source58.owner_reader_isolation_compatibility.v2"
        and value["source_manifest_sha256"] == expected_manifest
        and value["execution_authority"] is False
    )
    pins = value["reviewed_observer_sha256"]
    _need(type(pins) is dict and pins.keys() == _REVIEWED_SOURCE58_FILES.keys())
    _need(tuple(pins[name] for name in _OWNER_READER_PATHS) == reader_hashes)
    _need(
        all(
            pins[name] == digest
            for name, digest in _REVIEWED_SOURCE58_FILES.items()
            if name not in _OWNER_READER_PATHS and name not in _V3_CHANGED_OBSERVERS
        )
    )
    return pins


def _verified_historical_owner_source58(source):
    _need(
        isinstance(source, Path)
        and source == _SOURCE
        and source.resolve(strict=True) == source
    )
    with redirect_stdout(io.StringIO()):
        scope = scopes.database0056_source_scope(source)
    _need(
        type(scope) is scopes.ContractSourceScopeV1
        and scope.actual_source_head == "0058"
        and scope.database_target == "0056"
        and scope.actual_migration_sha256 == current.MIGRATION_INVENTORY_SHA256
        and scope.historical_prefix_sha256 == scopes._PREFIX["0056"][0]
        and scope.account_complete is scope.execution_authority is False
    )
    measured_readers = tuple(
        sha(previous._read(source, name)) for name in _OWNER_READER_PATHS
    )
    measurement = _owner_reader_measurement58(measured_readers)
    pins = (
        _successor_observer_pins(source, measured_readers)
        if measurement in _SUCCESSOR_MEASUREMENT_MANIFESTS
        else _REVIEWED_SOURCE58_FILES
    )
    _need(
        all(
            sha(previous._read(source, name)) == pin
            for name, pin in pins.items()
            if name not in _OWNER_READER_PATHS
        )
    )
    if measurement == _OWNER_READER_PAIR58_V2_MEASUREMENT:
        _read_owner_reader_measurement58(source, measurement)
    return scope, {
        **pins,
        **dict(zip(_OWNER_READER_PATHS, measured_readers, strict=True)),
    }


def require_historical_owner_source58(source):
    scope, _pins = _verified_historical_owner_source58(source)
    return scope


def load_historical_owner56_reference_on_source58(source):
    before = require_historical_owner_source58(source)
    first, second = (
        previous._measurement(source, index, digest)
        for index, (_, digest) in enumerate(previous._MEASUREMENTS, 1)
    )
    _need(
        first["source"] == second["source"]
        and first["run_id"] != second["run_id"]
        and first["cluster_system_identifier_sha256"]
        != second["cluster_system_identifier_sha256"]
        and first["definitions"][previous._RAW] != second["definitions"][previous._RAW]
    )
    inherited = first["definitions"][previous._INHERITED[0]]
    normalized = first["definitions"][previous._NORMALIZED]
    _need(
        all(
            row["definitions"][name] == inherited
            for row in (first, second)
            for name in previous._INHERITED
        )
        and normalized == second["definitions"][previous._NORMALIZED]
    )
    reference = canonical(
        {
            "schema": "ctcc.native_owner_0056.reviewed_portable_reference.v1",
            "run": previous._RUN,
            "measurements": [
                {"artifact_id": artifact, "receipt_sha256": digest}
                for artifact, digest in previous._MEASUREMENTS
            ],
            "inherited_native_definitions_sha256": inherited,
            "fitted_normalized_owner_catalog_sha256": normalized,
        }
    )
    _need(require_historical_owner_source58(source) == before)
    return previous.ReviewedOwnerPortable0056V1(inherited, normalized, sha(reference))


def verify_historical_owner56_reference_on_source58(source, observed):
    reference = load_historical_owner56_reference_on_source58(source)
    _need(
        type(observed) is previous.NativeOwnerPregrant0056Diagnostic
        and observed.database_head == "0056"
        and observed.grant_statements == 42
        and observed.grants_present is observed.native_reference_sealed is False
        and observed.startup_admission is observed.execution_authority is False
        and observed.admission == "DENY"
        and observed.inherited_native_definitions_sha256
        == observed.inherited_readwrite_native_definitions_sha256
        == reference.inherited_native_definitions_sha256
        and observed.fitted_normalized_owner_catalog_sha256
        == reference.fitted_normalized_owner_catalog_sha256
    )
    return reference
