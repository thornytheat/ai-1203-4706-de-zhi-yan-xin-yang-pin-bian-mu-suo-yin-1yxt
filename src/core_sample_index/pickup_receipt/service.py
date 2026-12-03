"""M8 领样回执服务：幂等签发、冻结孔深与命中顺序、回查漂移与归档中断恢复。"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable, Mapping, NamedTuple, Sequence

from core_sample_index.archive_lineage_log import compute_payload_sha256
from core_sample_index.borehole_record_clean import parse_numeric_with_unit
from core_sample_index.core_repository import CoreCatalogStore, now_utc_stamp, write_json_atomically
from core_sample_index.depth_interval_search import DepthIntervalQuery
from core_sample_index.lithology_manifest import ManifestSampleRow, LithologyManifestService
from core_sample_index.pickup_receipt.contracts import (
    DISPOSITION_BLOCKED_UNVERIFIED,
    DISPOSITION_CONTINUE_PICKUP,
    DISPOSITION_CONTINUE_WITH_EXCEPTIONS,
    DISPOSITION_LABELS,
    DISPOSITION_REDO_REQUIRED,
    EvidenceCheck,
    LiveDriftEntry,
    PickupReceiptRecord,
    ReceiptItem,
    RECEIPT_STATUS_ARCHIVE_PENDING,
    RECEIPT_STATUS_BLOCKED_UNVERIFIED,
    RECEIPT_STATUS_REDO_REQUIRED,
    RECEIPT_STATUS_SIGNED,
)

RECEIPT_SCHEMA = "pickup-receipt/v1"
PICKUP_RECEIPT_DDL = """
CREATE TABLE IF NOT EXISTS pickup_receipts (
    receipt_id TEXT PRIMARY KEY,
    ticket_id TEXT NOT NULL UNIQUE,
    request_fingerprint TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    config_digest TEXT NOT NULL,
    revert_seq INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    snapshot_file TEXT NOT NULL,
    status TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


class PickupRequest(NamedTuple):
    """一张查样单：单据号 + 半开孔深区间与岩性检索条件。"""

    ticket_id: str
    query: DepthIntervalQuery
    issued_by: str
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "query": self.query.as_dict(),
            "issued_by": self.issued_by,
            "note": self.note,
        }


def _parse_depth(raw: Any, field: str) -> float | None:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, (int, float)):
        value = float(raw)
    else:
        outcome = parse_numeric_with_unit(raw, min_val=0.0)
        if not outcome.ok or outcome.value is None:
            raise ValueError(f"INVALID_PICKUP_DEPTH:{field}:{outcome.error_reason}")
        value = float(outcome.value)
    if value < 0.0:
        raise ValueError(f"NEGATIVE_PICKUP_DEPTH:{field}")
    return value


def normalize_pickup_request(payload: Mapping[str, Any]) -> PickupRequest:
    """把 HTTP/CLI/JSON 载荷归一为查样单，强制单据号与非空检索条件。"""
    ticket_id = str(payload.get("ticket_id") or "").strip()
    if not ticket_id:
        raise ValueError("PICKUP_TICKET_ID_REQUIRED")
    query_text = str(payload.get("query_text") or payload.get("query") or "").strip()
    borehole_id = str(payload["borehole_id"]).strip().upper() if payload.get("borehole_id") else None
    top_m = _parse_depth(payload.get("top_m"), "top_m")
    bottom_m = _parse_depth(payload.get("bottom_m"), "bottom_m")
    required_minerals = tuple(str(item).strip() for item in payload.get("required_minerals", ()) if str(item).strip())
    if not query_text and not required_minerals and not borehole_id and top_m is None and bottom_m is None:
        raise ValueError("PICKUP_QUERY_CRITERIA_REQUIRED")
    top_k = max(1, int(payload.get("top_k", 6)))
    return PickupRequest(
        ticket_id=ticket_id,
        query=DepthIntervalQuery(
            query_id=ticket_id,
            query_text=query_text,
            borehole_id=borehole_id,
            top_m=top_m,
            bottom_m=bottom_m,
            required_minerals=required_minerals,
            top_k=top_k,
        ),
        issued_by=str(payload.get("issued_by") or payload.get("engineer") or "领样员").strip(),
        note=str(payload.get("note") or "").strip(),
    )


def fingerprint_from_query_doc(query_doc: Mapping[str, Any]) -> str:
    """对冻结的检索条件文档生成稳定指纹。"""
    canonical = {
        "query_text": str(query_doc.get("query_text") or ""),
        "borehole_id": query_doc.get("borehole_id") or None,
        "top_m": query_doc.get("top_m"),
        "bottom_m": query_doc.get("bottom_m"),
        "required_minerals": list(query_doc.get("required_minerals") or ()),
        "top_k": int(query_doc.get("top_k", 6)),
    }
    encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def pickup_request_fingerprint(request: PickupRequest) -> str:
    """对检索条件（不含单据号与经办人）生成稳定指纹，用于识别同一单据被改写。"""
    return fingerprint_from_query_doc(
        {
            "query_text": request.query.query_text,
            "borehole_id": request.query.borehole_id,
            "top_m": request.query.top_m,
            "bottom_m": request.query.bottom_m,
            "required_minerals": list(request.query.required_minerals),
            "top_k": request.query.top_k,
        }
    )


def derive_receipt_id(ticket_id: str, fingerprint: str) -> str:
    """由单据号与检索条件派生确定性回执号，重试同一单据必然落到同一主键。"""
    seed = hashlib.sha256(f"{ticket_id}|{fingerprint}".encode("utf-8")).hexdigest()[:16]
    return f"RCT-{seed}"


def _frozen_items(reranked_items: Sequence[Mapping[str, Any]]) -> tuple[ReceiptItem, ...]:
    return tuple(
        ReceiptItem(
            rank=int(item["rank"]),
            sample_id=str(item["sample_id"]),
            borehole_id=str(item["borehole_id"]),
            top_m=float(item["top_m"]),
            bottom_m=float(item["bottom_m"]),
            lithology=str(item.get("lithology", "")),
            minerals=tuple(str(mineral) for mineral in item.get("minerals", ())),
            batch_code=str(item.get("batch_code", "")),
            overlap_m=float(item.get("overlap_m", 0.0)),
            overlap_ratio=float(item.get("overlap_ratio", 0.0)),
            confidence=float(item.get("confidence", 0.0)),
            state_at_issue=str(item.get("state_at_issue", "unknown")),
            row_version_at_issue=int(item.get("row_version_at_issue", 0)),
        )
        for item in reranked_items
    )


def build_receipt_payload(
    request: PickupRequest,
    reranked_items: Sequence[Mapping[str, Any]],
    epoch_id: int,
    config_digest: str,
    revert_seq: int,
    profile: Mapping[str, Any],
    issued_at: str,
    lineage_event_id: str,
    manifest: LithologyManifestService,
) -> dict[str, Any]:
    """构造签发时冻结的载荷：孔深、命中顺序、当时状态与重排配置一并固化。"""
    enriched: list[dict[str, Any]] = []
    for item in reranked_items:
        row: ManifestSampleRow | None = manifest.fetch_sample(str(item["sample_id"]))
        enriched.append(
            {
                **dict(item),
                "batch_code": row.batch_code if row is not None else str(item.get("batch_code", "")),
                "state_at_issue": row.state if row is not None else "unknown",
                "row_version_at_issue": row.row_version if row is not None else 0,
            }
        )
    return {
        "schema": RECEIPT_SCHEMA,
        "ticket_id": request.ticket_id,
        "query": request.query.as_dict(),
        "profile": dict(profile),
        "epoch_id": int(epoch_id),
        "config_digest": str(config_digest),
        "revert_seq": int(revert_seq),
        "issued_at": issued_at,
        "issued_by": request.issued_by,
        "note": request.note,
        "lineage_event_id": lineage_event_id,
        "items": enriched,
    }


class PickupReceiptRepository:
    """领样回执的 SQLite 持久层；ticket_id 唯一约束保证一单至多一张回执。"""

    def __init__(self, store: CoreCatalogStore) -> None:
        self.store = store
        with self.store.write_session() as conn:
            conn.executescript(PICKUP_RECEIPT_DDL)

    def _row_to_record(self, row: Mapping[str, Any]) -> PickupReceiptRecord:
        stored = json.loads(str(row["payload_json"]))
        if isinstance(stored, dict) and "payload" in stored and "payload_sha256" in stored:
            payload = dict(stored["payload"])
        else:  # 兼容直接存裸 payload 的历史行
            payload = dict(stored) if isinstance(stored, dict) else {}
        return PickupReceiptRecord(
            receipt_id=str(row["receipt_id"]),
            ticket_id=str(row["ticket_id"]),
            request_fingerprint=str(row["request_fingerprint"]),
            epoch_id=int(row["epoch_id"]),
            config_digest=str(row["config_digest"]),
            revert_seq=int(row["revert_seq"]),
            payload=payload,
            payload_sha256=str(row["payload_sha256"]),
            snapshot_file=str(row["snapshot_file"]),
            status=str(row["status"]),
            issued_at=str(row["issued_at"]),
        )

    def fetch_by_ticket(self, ticket_id: str) -> PickupReceiptRecord | None:
        row = self.store.query_single(
            "SELECT * FROM pickup_receipts WHERE ticket_id = ?",
            (ticket_id.strip(),),
        )
        return self._row_to_record(row) if row is not None else None

    def fetch_by_receipt_id(self, receipt_id: str) -> PickupReceiptRecord | None:
        row = self.store.query_single(
            "SELECT * FROM pickup_receipts WHERE receipt_id = ?",
            (receipt_id.strip(),),
        )
        return self._row_to_record(row) if row is not None else None

    def list_receipts(self, limit: int = 50) -> list[PickupReceiptRecord]:
        rows = self.store.query_rows(
            "SELECT * FROM pickup_receipts ORDER BY rowid DESC LIMIT ?",
            (max(1, int(limit)),),
        )
        return [self._row_to_record(row) for row in rows]

    def save(self, record: PickupReceiptRecord) -> PickupReceiptRecord:
        """以单据号为唯一键写入；若已存在则读取既有行，绝不静默新增第二张回执。"""
        db_payload = {
            "payload_sha256": record.payload_sha256,
            "payload": record.payload,
        }
        stamp = now_utc_stamp()
        with self.store.write_session() as conn:
            existing = conn.execute(
                "SELECT * FROM pickup_receipts WHERE ticket_id = ? OR receipt_id = ?",
                (record.ticket_id, record.receipt_id),
            ).fetchone()
            if existing is not None:
                return self._row_to_record(dict(existing))
            try:
                conn.execute(
                    """
                    INSERT INTO pickup_receipts
                    (receipt_id, ticket_id, request_fingerprint, epoch_id, config_digest,
                     revert_seq, payload_json, payload_sha256, snapshot_file, status,
                     issued_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.receipt_id,
                        record.ticket_id,
                        record.request_fingerprint,
                        record.epoch_id,
                        record.config_digest,
                        record.revert_seq,
                        json.dumps(db_payload, ensure_ascii=False, sort_keys=True),
                        record.payload_sha256,
                        record.snapshot_file,
                        record.status,
                        record.issued_at,
                        stamp,
                    ),
                )
            except sqlite3.IntegrityError:
                # 并发重试抢先写入同一单据：读取先到的那张，绝不再插第二张
                row = conn.execute(
                    "SELECT * FROM pickup_receipts WHERE ticket_id = ? OR receipt_id = ?",
                    (record.ticket_id, record.receipt_id),
                ).fetchone()
                if row is None:
                    raise
                return self._row_to_record(dict(row))
        return record

    def update_status(self, receipt_id: str, status: str, snapshot_file: str | None = None) -> None:
        stamp = now_utc_stamp()
        with self.store.write_session() as conn:
            if snapshot_file is None:
                conn.execute(
                    "UPDATE pickup_receipts SET status = ?, updated_at = ? WHERE receipt_id = ?",
                    (status, stamp, receipt_id),
                )
            else:
                conn.execute(
                    "UPDATE pickup_receipts SET status = ?, snapshot_file = ?, updated_at = ? WHERE receipt_id = ?",
                    (status, snapshot_file, stamp, receipt_id),
                )


def receipt_snapshot_envelope(record: PickupReceiptRecord) -> dict[str, Any]:
    """生成落盘快照的加封信封，绑定回执号、单据号、世代与载荷摘要。"""
    return {
        "receipt_id": record.receipt_id,
        "ticket_id": record.ticket_id,
        "request_fingerprint": record.request_fingerprint,
        "epoch_id": record.epoch_id,
        "config_digest": record.config_digest,
        "revert_seq": record.revert_seq,
        "status": record.status,
        "issued_at": record.issued_at,
        "payload_sha256": record.payload_sha256,
        "payload": record.payload,
    }


def write_receipt_snapshot(archive_dir: str | Path, record: PickupReceiptRecord) -> Path:
    """原子写入回执快照；归档中断时由调用方将回执标记为 ARCHIVE_PENDING。"""
    path = Path(archive_dir) / f"pickup_{record.receipt_id}.json"
    return write_json_atomically(path, receipt_snapshot_envelope(record))


def verify_receipt_snapshot(record: PickupReceiptRecord) -> tuple[bool, str]:
    """核验回执快照存在性、JSON 完整性、载荷摘要与信封字段一致性。"""
    path = Path(record.snapshot_file) if record.snapshot_file else None
    if path is None or not path.is_file():
        return False, "PICKUP_SNAPSHOT_MISSING"
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return False, f"PICKUP_SNAPSHOT_CORRUPT:{exc}"
    if not isinstance(doc, dict) or not isinstance(doc.get("payload"), dict):
        return False, "PICKUP_SNAPSHOT_PAYLOAD_MISSING"
    payload = doc["payload"]
    if compute_payload_sha256(payload) != record.payload_sha256:
        return False, "PICKUP_SNAPSHOT_DIGEST_MISMATCH"
    if str(doc.get("payload_sha256", "")) != record.payload_sha256:
        return False, "PICKUP_SNAPSHOT_ENVELOPE_DIGEST_MISMATCH"
    for key in ("receipt_id", "ticket_id", "request_fingerprint"):
        if str(doc.get(key, "")) != str(getattr(record, key)):
            return False, f"PICKUP_SNAPSHOT_{key.upper()}_MISMATCH"
    if int(doc.get("epoch_id", -1)) != record.epoch_id:
        return False, "PICKUP_SNAPSHOT_EPOCH_MISMATCH"
    if str(doc.get("config_digest", "")) != record.config_digest:
        return False, "PICKUP_SNAPSHOT_CONFIG_DIGEST_MISMATCH"
    return True, "OK"


def compute_drift(
    items: Iterable[ReceiptItem],
    manifest: LithologyManifestService,
) -> tuple[LiveDriftEntry, ...]:
    """把签发时冻结的孔深/岩性/批次与当前账本对比，列出签发后才发生的勘误或改版。"""
    entries: list[LiveDriftEntry] = []
    for item in items:
        row = manifest.fetch_sample(item.sample_id)
        if row is None:
            entries.append(
                LiveDriftEntry(
                    sample_id=item.sample_id,
                    change_kind="MISSING_FROM_CATALOG",
                    frozen_top_m=item.top_m,
                    frozen_bottom_m=item.bottom_m,
                    frozen_lithology=item.lithology,
                    frozen_batch_code=item.batch_code,
                    current_state="missing",
                    current_top_m=None,
                    current_bottom_m=None,
                    current_lithology="",
                    current_batch_code="",
                )
            )
            continue
        kinds: list[str] = []
        if row.state != "active":
            kinds.append(f"STATE_{row.state.upper()}_AFTER_ISSUE")
        revised = (
            abs(row.top_m - item.top_m) > 1e-9
            or abs(row.bottom_m - item.bottom_m) > 1e-9
            or row.lithology != item.lithology
            or row.batch_code != item.batch_code
            or tuple(row.minerals) != tuple(item.minerals)
        )
        if revised:
            kinds.append("CATALOG_REVISED_AFTER_ISSUE")
        if not kinds:
            continue
        entries.append(
            LiveDriftEntry(
                sample_id=item.sample_id,
                change_kind="+".join(kinds),
                frozen_top_m=item.top_m,
                frozen_bottom_m=item.bottom_m,
                frozen_lithology=item.lithology,
                frozen_batch_code=item.batch_code,
                current_state=row.state,
                current_top_m=row.top_m,
                current_bottom_m=row.bottom_m,
                current_lithology=row.lithology,
                current_batch_code=row.batch_code,
            )
        )
    return tuple(entries)


def disposition_for(verified: bool, drift: Sequence[LiveDriftEntry], redo: bool = False) -> str:
    """由核验结论与漂移清单确定处置码。"""
    if redo:
        return DISPOSITION_REDO_REQUIRED
    if not verified:
        return DISPOSITION_BLOCKED_UNVERIFIED
    if drift:
        return DISPOSITION_CONTINUE_WITH_EXCEPTIONS
    return DISPOSITION_CONTINUE_PICKUP


def disposition_label(disposition: str) -> str:
    return DISPOSITION_LABELS.get(disposition, disposition)


def verify_frozen_query(record: PickupReceiptRecord) -> tuple[bool, str]:
    """核验冻结检索条件与回执指纹一致，防止单据被改写后仍复用旧回执。"""
    query_doc = record.payload.get("query")
    if not isinstance(query_doc, dict):
        return False, "PICKUP_FROZEN_QUERY_MISSING"
    if fingerprint_from_query_doc(query_doc) != record.request_fingerprint:
        return False, "PICKUP_FROZEN_QUERY_FINGERPRINT_MISMATCH"
    return True, "OK"


def receipt_status_for(disposition: str, archive_ok: bool) -> str:
    if disposition == DISPOSITION_REDO_REQUIRED:
        return RECEIPT_STATUS_REDO_REQUIRED
    if disposition == DISPOSITION_BLOCKED_UNVERIFIED:
        return RECEIPT_STATUS_BLOCKED_UNVERIFIED
    return RECEIPT_STATUS_SIGNED if archive_ok else RECEIPT_STATUS_ARCHIVE_PENDING


def evidence(code: str, ok: bool, detail: str) -> EvidenceCheck:
    return EvidenceCheck(code=code, ok=ok, detail=detail)
