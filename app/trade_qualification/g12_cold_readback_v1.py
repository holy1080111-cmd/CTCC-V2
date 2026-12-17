"""Verify retained Demo G12 custody without recreating an execution owner."""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from app.domain.source_primitives import canonical, decode, sha
from app.trade_evidence import storage
from app.trade_evidence.native_private_root_v2 import require_private_evidence_base_v2
from app.trade_qualification import g12_invocation_custody as custody

_SQL_FIELDS = frozenset(
    (
        "invocation_id",
        "environment",
        "account_uid_sha256",
        "event_key",
        "claim_json",
        "claim_sha256",
        "db_claimed_at",
        "publication_claim_sha256",
        "publication_json",
        "publication_sha256",
        "db_recorded_at",
    )
)
_PRICE_FIELDS = ("entry", "stop_loss", "take_profit")
_CLAIM_DIGESTS = (
    "account_plan_sha256",
    "candidate_sha256",
    "original_run_sha256",
    "original_market_sha256",
    "original_inputs_sha256",
    "evidence_root_sha256",
)
_CLAIM_FIELDS = frozenset(
    (
        "schema_version",
        "invocation_id",
        "environment",
        "account_uid_sha256",
        "event_key",
        "report_id",
        "instrument_id",
        "direction",
        "deadline",
        "admission",
        "source_authenticity_verified",
        "execution_authority",
        *_PRICE_FIELDS,
        *_CLAIM_DIGESTS,
    )
)
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_INVOCATION = re.compile(r"[0-9a-f]{32}\Z")
_INSTRUMENT = re.compile(r"[A-Z0-9]{1,16}-USDT-SWAP\Z")
_PRICE = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]+)?\Z")


class SavedG12ReadbackError(ValueError):
    """A fixed refusal without private SQL, record or path details."""


@dataclass(frozen=True, slots=True)
class SavedG12ReadbackV1:
    """Summary DATA from one observed SQL snapshot, with private file pins."""

    invocation_id: str
    report_id: str
    instrument_id: str
    direction: str
    claimed_at: datetime
    published_at: datetime | None
    publication_sha256: str | None
    report_sha256: str | None
    db_recorded_at: datetime | None
    _root_sha256: str = field(repr=False)
    _file_hashes: tuple[tuple[str, str], ...] = field(repr=False)


def _need(value) -> None:
    if value is not True:
        raise SavedG12ReadbackError("saved_g12_custody_unverified") from None


def _matches(pattern, value) -> bool:
    return type(value) is str and pattern.fullmatch(value) is not None


def _utc(value: datetime) -> datetime:
    _need(type(value) is datetime and value.utcoffset() is not None)
    return value.astimezone(UTC)


def _canonical_document(value, digest, fields):
    _need(
        type(value) is str
        and 0 < len(value) <= custody._MAX_DOCUMENT
        and _matches(_DIGEST, digest)
    )
    raw = value.encode("ascii")
    document = decode(raw, custody._MAX_DOCUMENT)
    _need(set(document) == fields and canonical(document) == raw and sha(raw) == digest)
    return document


def _checked_claim(row, uid_sha256, observed_at):
    _need(
        _matches(_DIGEST, uid_sha256)
        and _matches(_INVOCATION, row["invocation_id"])
        and _matches(_DIGEST, row["event_key"])
        and row["environment"] == "demo"
        and row["account_uid_sha256"] == uid_sha256
    )
    claim = _canonical_document(row["claim_json"], row["claim_sha256"], _CLAIM_FIELDS)
    _need(
        claim["schema_version"] == custody._CLAIM_SCHEMA
        and claim["invocation_id"] == row["invocation_id"]
        and claim["environment"] == "demo"
        and claim["account_uid_sha256"] == uid_sha256
        and claim["event_key"] == row["event_key"]
        and all(_matches(_DIGEST, claim[key]) for key in _CLAIM_DIGESTS)
        and _matches(_INSTRUMENT, claim["instrument_id"])
        and claim["direction"] in ("long", "short")
        and claim["admission"] == "DENY"
        and claim["source_authenticity_verified"] is False
        and claim["execution_authority"] is False
    )
    storage._report_name(claim["report_id"])
    _need(
        all(
            _matches(_PRICE, claim[key]) and len(claim[key]) <= 128
            for key in _PRICE_FIELDS
        )
    )
    entry, stop, target = (Decimal(claim[key]) for key in _PRICE_FIELDS)
    _need(min(entry, stop, target) > 0)
    _need(
        stop < entry < target if claim["direction"] == "long" else target < entry < stop
    )
    claimed_at = _utc(row["db_claimed_at"])
    deadline = _utc(datetime.fromisoformat(claim["deadline"]))
    _need(claimed_at <= observed_at and claimed_at < deadline)
    return claim, claimed_at, deadline


def _checked_publication(row, claim, claimed_at, deadline, observed_at):
    if all(
        row[key] is None
        for key in (
            "publication_claim_sha256",
            "publication_json",
            "publication_sha256",
            "db_recorded_at",
        )
    ):
        return None, None, None, ()
    publication = _canonical_document(
        row["publication_json"], row["publication_sha256"], custody._PUBLICATION_FIELDS
    )
    _need(
        row["publication_claim_sha256"] == row["claim_sha256"]
        and publication["schema_version"] == custody._PUBLICATION_SCHEMA
        and publication["claim_sha256"] == row["claim_sha256"]
        and all(
            publication[key] == claim[key]
            for key in (
                "invocation_id",
                "candidate_sha256",
                "event_key",
                "evidence_root_sha256",
            )
        )
        and _matches(_DIGEST, publication["evidence_sha256"])
        and _matches(_DIGEST, publication["report_sha256"])
        and publication["admission"] == "DENY"
        and publication["publication_provenance_verified"] is False
        and publication["execution_authority"] is False
    )
    files = publication["file_sha256"]
    _need(
        type(files) is dict
        and set(files) == custody._FILES
        and all(_matches(_DIGEST, digest) for digest in files.values())
        and publication["report_sha256"] == files["report.json"]
    )
    published_at = _utc(datetime.fromisoformat(publication["publication_completed_at"]))
    recorded_at = _utc(row["db_recorded_at"])
    _need(
        claimed_at < published_at <= recorded_at <= observed_at
        and published_at < deadline
    )
    hashes = tuple((name, files[name]) for name in storage.FILE_NAMES)
    return published_at, publication["report_sha256"], recorded_at, hashes


def project_saved_g12(
    row: Mapping, *, uid_sha256: str, observed_at: datetime
) -> SavedG12ReadbackV1:
    """Check claimed and committed records from the same independently held SQL snapshot."""
    try:
        _need(isinstance(row, Mapping) and set(row) == _SQL_FIELDS)
        observed_at = _utc(observed_at)
        claim, claimed_at, deadline = _checked_claim(row, uid_sha256, observed_at)
        published_at, report_sha256, recorded_at, hashes = _checked_publication(
            row, claim, claimed_at, deadline, observed_at
        )
        return SavedG12ReadbackV1(
            invocation_id=claim["invocation_id"],
            report_id=claim["report_id"],
            instrument_id=claim["instrument_id"],
            direction=claim["direction"],
            claimed_at=claimed_at,
            published_at=published_at,
            publication_sha256=row["publication_sha256"],
            report_sha256=report_sha256,
            db_recorded_at=recorded_at,
            _root_sha256=claim["evidence_root_sha256"],
            _file_hashes=hashes,
        )
    except (ValueError, TypeError, ArithmeticError, storage.EvidencePublicationError):
        raise SavedG12ReadbackError("saved_g12_custody_unverified") from None


def verify_saved_g12_files(
    record: SavedG12ReadbackV1, evidence_base: str | Path, attempt_id: str
) -> bool:
    """Open the saved packet under its original private root and compare all six bytes by digest."""
    if (
        type(record) is not SavedG12ReadbackV1
        or record.published_at is None
        or not _matches(_INVOCATION, attempt_id)
        or not isinstance(evidence_base, (str, Path))
    ):
        return False
    try:
        base = require_private_evidence_base_v2(str(evidence_base))
        attempt = require_private_evidence_base_v2(str(base / attempt_id))
        root = require_private_evidence_base_v2(str(attempt / "g12-evidence"))
        return custody._read_bound_six(
            root,
            record.report_id,
            record._root_sha256,
            record._file_hashes,
            read_only=True,
        )
    except (ValueError, OSError):
        return False
