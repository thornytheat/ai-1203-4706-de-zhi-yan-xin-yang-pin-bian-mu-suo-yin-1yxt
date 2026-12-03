"""M8 领样回执数据契约：冻结签发时的孔深与命中顺序，并携带中断恢复的处置与依据。"""

from __future__ import annotations

from typing import Any, NamedTuple

RECEIPT_STATUS_SIGNED = "SIGNED"
RECEIPT_STATUS_ARCHIVE_PENDING = "ARCHIVE_PENDING"
RECEIPT_STATUS_RECOVERED = "RECOVERED"
RECEIPT_STATUS_BLOCKED_UNVERIFIED = "BLOCKED_UNVERIFIED"
RECEIPT_STATUS_REDO_REQUIRED = "REDO_REQUIRED"

DISPOSITION_CONTINUE_PICKUP = "CONTINUE_PICKUP"
DISPOSITION_CONTINUE_WITH_EXCEPTIONS = "CONTINUE_WITH_EXCEPTIONS"
DISPOSITION_BLOCKED_UNVERIFIED = "BLOCKED_UNVERIFIED"
DISPOSITION_REDO_REQUIRED = "REDO_REQUIRED"

DISPOSITION_LABELS: dict[str, str] = {
    DISPOSITION_CONTINUE_PICKUP: "原榜单已核实，可按签发时的孔深与命中顺序继续领样",
    DISPOSITION_CONTINUE_WITH_EXCEPTIONS: "原榜单已核实，可继续领样；但列出的受勘误/改版影响样品须人工复核，不得当作原单结果直接领取",
    DISPOSITION_BLOCKED_UNVERIFIED: "原榜单尚未核实（归档缺失、损坏或证据互相矛盾），不得按它领样",
    DISPOSITION_REDO_REQUIRED: "剩余证据无法还原原榜单的孔深与命中顺序，须整单重查并重新签发回执",
}


class ReceiptItem(NamedTuple):
    """回执中冻结的单条岩芯命中，按签发时的孔深与重排顺序固化。"""

    rank: int
    sample_id: str
    borehole_id: str
    top_m: float
    bottom_m: float
    lithology: str
    minerals: tuple[str, ...]
    batch_code: str
    overlap_m: float
    overlap_ratio: float
    confidence: float
    state_at_issue: str
    row_version_at_issue: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "sample_id": self.sample_id,
            "borehole_id": self.borehole_id,
            "top_m": self.top_m,
            "bottom_m": self.bottom_m,
            "lithology": self.lithology,
            "minerals": list(self.minerals),
            "batch_code": self.batch_code,
            "overlap_m": round(self.overlap_m, 6),
            "overlap_ratio": round(self.overlap_ratio, 6),
            "confidence": round(self.confidence, 6),
            "state_at_issue": self.state_at_issue,
            "row_version_at_issue": self.row_version_at_issue,
        }

    @classmethod
    def from_dict(cls, doc: dict[str, Any]) -> "ReceiptItem":
        return cls(
            rank=int(doc["rank"]),
            sample_id=str(doc["sample_id"]),
            borehole_id=str(doc["borehole_id"]),
            top_m=float(doc["top_m"]),
            bottom_m=float(doc["bottom_m"]),
            lithology=str(doc.get("lithology", "")),
            minerals=tuple(str(item) for item in doc.get("minerals", ())),
            batch_code=str(doc.get("batch_code", "")),
            overlap_m=float(doc.get("overlap_m", 0.0)),
            overlap_ratio=float(doc.get("overlap_ratio", 0.0)),
            confidence=float(doc.get("confidence", 0.0)),
            state_at_issue=str(doc.get("state_at_issue", "unknown")),
            row_version_at_issue=int(doc.get("row_version_at_issue", 0)),
        )


class LiveDriftEntry(NamedTuple):
    """回查时发现的、签发之后才发生的勘误或改版差异。"""

    sample_id: str
    change_kind: str
    frozen_top_m: float
    frozen_bottom_m: float
    frozen_lithology: str
    frozen_batch_code: str
    current_state: str
    current_top_m: float | None
    current_bottom_m: float | None
    current_lithology: str
    current_batch_code: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "change_kind": self.change_kind,
            "frozen_top_m": self.frozen_top_m,
            "frozen_bottom_m": self.frozen_bottom_m,
            "frozen_lithology": self.frozen_lithology,
            "frozen_batch_code": self.frozen_batch_code,
            "current_state": self.current_state,
            "current_top_m": self.current_top_m,
            "current_bottom_m": self.current_bottom_m,
            "current_lithology": self.current_lithology,
            "current_batch_code": self.current_batch_code,
        }


class EvidenceCheck(NamedTuple):
    """一条可回查的证据核对结论。"""

    code: str
    ok: bool
    detail: str

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "ok": self.ok, "detail": self.detail}


class PickupReceiptRecord(NamedTuple):
    """持久化的领样回执：payload 为签发时冻结的原始载荷。"""

    receipt_id: str
    ticket_id: str
    request_fingerprint: str
    epoch_id: int
    config_digest: str
    revert_seq: int
    payload: dict[str, Any]
    payload_sha256: str
    snapshot_file: str
    status: str
    issued_at: str

    @property
    def items(self) -> tuple[ReceiptItem, ...]:
        return tuple(ReceiptItem.from_dict(item) for item in self.payload.get("items", ()))

    def as_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "ticket_id": self.ticket_id,
            "request_fingerprint": self.request_fingerprint,
            "epoch_id": self.epoch_id,
            "config_digest": self.config_digest,
            "revert_seq": self.revert_seq,
            "status": self.status,
            "issued_at": self.issued_at,
            "snapshot_file": self.snapshot_file,
            "payload_sha256": self.payload_sha256,
            "query": self.payload.get("query"),
            "issued_by": self.payload.get("issued_by", ""),
            "note": self.payload.get("note", ""),
            "item_count": len(self.items),
            "items": [item.as_dict() for item in self.items],
        }


class PickupIssueResult(NamedTuple):
    """签发或重试同一查样单的结果。"""

    receipt: PickupReceiptRecord
    replayed: bool
    archive_ok: bool
    pickup_allowed: bool
    disposition: str
    disposition_label: str
    drift: tuple[LiveDriftEntry, ...]
    evidence: tuple[EvidenceCheck, ...]
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "receipt": self.receipt.as_dict(),
            "replayed": self.replayed,
            "archive_ok": self.archive_ok,
            "pickup_allowed": self.pickup_allowed,
            "disposition": self.disposition,
            "disposition_label": self.disposition_label,
            "drift": [entry.as_dict() for entry in self.drift],
            "evidence": [check.as_dict() for check in self.evidence],
            "note": self.note,
        }


class PickupRecallResult(NamedTuple):
    """回查结果：始终返回签发时冻结的孔深与命中顺序，并附带当前账本漂移。"""

    receipt: PickupReceiptRecord
    verified: bool
    pickup_allowed: bool
    disposition: str
    disposition_label: str
    drift: tuple[LiveDriftEntry, ...]
    evidence: tuple[EvidenceCheck, ...]
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "receipt": self.receipt.as_dict(),
            "verified": self.verified,
            "pickup_allowed": self.pickup_allowed,
            "disposition": self.disposition,
            "disposition_label": self.disposition_label,
            "drift": [entry.as_dict() for entry in self.drift],
            "evidence": [check.as_dict() for check in self.evidence],
            "note": self.note,
        }


class PickupResumeResult(NamedTuple):
    """归档中断后的恢复结论：处置、依据与是否允许继续领样。"""

    receipt: PickupReceiptRecord | None
    disposition: str
    disposition_label: str
    pickup_allowed: bool
    recovered: bool
    archive_rebuilt: bool
    db_row_restored: bool
    drift: tuple[LiveDriftEntry, ...]
    evidence: tuple[EvidenceCheck, ...]
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "receipt": None if self.receipt is None else self.receipt.as_dict(),
            "disposition": self.disposition,
            "disposition_label": self.disposition_label,
            "pickup_allowed": self.pickup_allowed,
            "recovered": self.recovered,
            "archive_rebuilt": self.archive_rebuilt,
            "db_row_restored": self.db_row_restored,
            "drift": [entry.as_dict() for entry in self.drift],
            "evidence": [check.as_dict() for check in self.evidence],
            "note": self.note,
        }
