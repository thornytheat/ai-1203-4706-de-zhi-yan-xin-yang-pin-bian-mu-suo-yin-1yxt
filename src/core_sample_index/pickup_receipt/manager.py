"""M8 领样回执编排：基于现有孔深检索冻结原榜单，支持幂等重试、回查与归档中断恢复。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping

from core_sample_index.archive_lineage_log import compute_payload_sha256
from core_sample_index.pickup_receipt.contracts import (
    DISPOSITION_BLOCKED_UNVERIFIED,
    DISPOSITION_CONTINUE_PICKUP,
    DISPOSITION_LABELS,
    DISPOSITION_REDO_REQUIRED,
    EvidenceCheck,
    PickupIssueResult,
    PickupRecallResult,
    PickupReceiptRecord,
    PickupResumeResult,
)
from core_sample_index.pickup_receipt.service import (
    PickupReceiptRepository,
    PickupRequest,
    build_receipt_payload,
    compute_drift,
    derive_receipt_id,
    disposition_for,
    disposition_label,
    normalize_pickup_request,
    pickup_request_fingerprint,
    receipt_status_for,
    verify_frozen_query,
    verify_receipt_snapshot,
    write_receipt_snapshot,
)
from core_sample_index.pickup_receipt.contracts import (
    RECEIPT_STATUS_ARCHIVE_PENDING,
    RECEIPT_STATUS_RECOVERED,
)

if TYPE_CHECKING:  # pragma: no cover - 仅用于类型标注，避免运行时循环导入
    from core_sample_index.catalog_orchestrator import CoreCatalogOrchestrator


class PickupReceiptManager:
    """领样回执业务门面：签发、回查、归档中断恢复，全部以签发时冻结载荷为准。"""

    def __init__(self, orchestrator: "CoreCatalogOrchestrator") -> None:
        self.orch = orchestrator
        self.repo = PickupReceiptRepository(orchestrator.store)

    # ------------------------------------------------------------------ 签发
    def issue(self, payload: Mapping[str, Any]) -> PickupIssueResult:
        """签发回执；同一查样单重试（含超时重试）只回放既有回执，绝不新增第二张。"""
        request = normalize_pickup_request(payload)
        fingerprint = pickup_request_fingerprint(request)

        existing = self.repo.fetch_by_ticket(request.ticket_id)
        if existing is not None:
            if existing.request_fingerprint != fingerprint:
                raise ValueError(
                    f"TICKET_REQUEST_MISMATCH:{request.ticket_id}"
                    "（同一查样单已签发回执，检索条件不得改写；如需改条件请开新单据号）"
                )
            return self._replay(request, existing)

        if self.orch.postings.get_live_epoch() is None:
            raise ValueError(
                "PICKUP_NO_LIVE_EPOCH:岩芯清单尚未发布任何检索世代，无法按孔深检索签发回执；请先入库发布"
            )

        search_out = self.orch.search_single(request.query, record_lineage=True)
        reranked_items = search_out["reranked"]["items"]
        epoch_id = int(search_out["reranked"]["epoch_id"])
        config_digest = str(search_out["reranked"]["config_digest"])
        revert_seq = int(self.orch.revert_ctl.current_revert_seq())
        issued_at = self._now()

        frozen_payload = build_receipt_payload(
            request=request,
            reranked_items=reranked_items,
            epoch_id=epoch_id,
            config_digest=config_digest,
            revert_seq=revert_seq,
            profile=self.orch.rerank_profile,
            issued_at=issued_at,
            lineage_event_id=str(search_out["lineage_event_id"]),
            manifest=self.orch.manifest,
        )
        digest = compute_payload_sha256(frozen_payload)
        receipt_id = derive_receipt_id(request.ticket_id, fingerprint)
        snapshot_path = str(Path(self.orch.lineage.archive_dir) / f"pickup_{receipt_id}.json")

        record = PickupReceiptRecord(
            receipt_id=receipt_id,
            ticket_id=request.ticket_id,
            request_fingerprint=fingerprint,
            epoch_id=epoch_id,
            config_digest=config_digest,
            revert_seq=revert_seq,
            payload=frozen_payload,
            payload_sha256=digest,
            snapshot_file=snapshot_path,
            status=RECEIPT_STATUS_ARCHIVE_PENDING,
            issued_at=issued_at,
        )
        # 先落库（冻结载荷与摘要先持久化），再落盘快照；快照失败只标记待补写。
        saved = self.repo.save(record)
        if saved.payload_sha256 != record.payload_sha256:
            # 并发/竞态下另一个请求抢先为同一查样单签发了回执：回放它，不再新增。
            return self._replay(request, saved)
        archive_ok, archive_detail = True, "PICKUP_SNAPSHOT_WRITTEN"
        try:
            write_receipt_snapshot(self.orch.lineage.archive_dir, saved)
        except OSError as exc:  # 磁盘/权限中断：回执仍在库中，可恢复
            archive_ok = False
            archive_detail = f"PICKUP_SNAPSHOT_WRITE_FAILED:{exc}"

        status = receipt_status_for(DISPOSITION_CONTINUE_PICKUP, archive_ok)
        if archive_ok:
            self.repo.update_status(saved.receipt_id, status, saved.snapshot_file)
        else:
            self.repo.update_status(saved.receipt_id, RECEIPT_STATUS_ARCHIVE_PENDING)
        saved = saved._replace(status=status)
        drift = compute_drift(saved.items, self.orch.manifest)

        self._log_event(
            event_kind="PICKUP_ISSUE",
            record=saved,
            summary=f"pickup_issue ticket={saved.ticket_id} receipt={saved.receipt_id}",
        )
        return PickupIssueResult(
            receipt=saved,
            replayed=False,
            archive_ok=archive_ok,
            pickup_allowed=archive_ok,
            disposition=DISPOSITION_CONTINUE_PICKUP if archive_ok else DISPOSITION_BLOCKED_UNVERIFIED,
            disposition_label=(
                DISPOSITION_LABELS[DISPOSITION_CONTINUE_PICKUP]
                if archive_ok
                else DISPOSITION_LABELS[DISPOSITION_BLOCKED_UNVERIFIED]
            ),
            drift=drift,
            evidence=(EvidenceCheck("ARCHIVE_WRITE", archive_ok, archive_detail),),
            note=(
                "回执已按签发时的孔深与命中顺序冻结"
                if archive_ok
                else "回执已冻结但归档快照未落盘，须先执行恢复补写归档，核验通过后方可领样"
            ),
        )

    def _replay(self, request: PickupRequest, existing: PickupReceiptRecord) -> PickupIssueResult:
        """超时重试同一查样单：回放既有回执；若归档曾中断则顺带补写并核验。"""
        record, archive_ok, detail = self._repair_archive_if_possible(existing)
        drift = compute_drift(record.items, self.orch.manifest)
        disposition = disposition_for(archive_ok, drift)
        self._log_event(
            event_kind="PICKUP_ISSUE_REPLAY",
            record=record,
            summary=f"pickup_replay ticket={record.ticket_id} receipt={record.receipt_id}",
        )
        return PickupIssueResult(
            receipt=record,
            replayed=True,
            archive_ok=archive_ok,
            pickup_allowed=archive_ok,
            disposition=disposition if archive_ok else DISPOSITION_BLOCKED_UNVERIFIED,
            disposition_label=(
                disposition_label(disposition) if archive_ok else DISPOSITION_LABELS[DISPOSITION_BLOCKED_UNVERIFIED]
            ),
            drift=drift,
            evidence=(
                EvidenceCheck("REPLAY_IDEMPOTENT", True, "同一查样单已存在，未新增回执"),
                EvidenceCheck("ARCHIVE_RECOVER", archive_ok, detail),
            ),
            note=(
                "同一查样单重试，回放签发时冻结的原榜单（未新增回执）"
                if archive_ok
                else "同一查样单重试，原榜单尚未核实，暂不可按它领样"
            ),
        )

    # ------------------------------------------------------------------ 回查
    def recall(self, ticket_id: str = "", receipt_id: str = "") -> PickupRecallResult:
        """按单据号或回执号回查：始终返回签发时冻结的孔深与命中顺序，并附当前漂移。"""
        record = self._lookup(ticket_id=ticket_id, receipt_id=receipt_id)
        snapshot_ok, snapshot_detail = verify_receipt_snapshot(record)
        db_ok, db_detail = self._verify_db_payload(record)
        query_ok, query_detail = verify_frozen_query(record)
        lineage_ok, lineage_detail = self._corroborate_lineage(record)
        lineage_conflict = not lineage_ok and (
            lineage_detail.startswith("LINEAGE_ITEMS_MISMATCH")
            or lineage_detail.startswith("LINEAGE_EVENT_KIND_MISMATCH")
            or lineage_detail == "LINEAGE_EVENT_EPOCH_OR_CONFIG_MISMATCH"
        )
        verified = (snapshot_ok or db_ok) and query_ok and not lineage_conflict
        evidence = (
            EvidenceCheck("SNAPSHOT", snapshot_ok, snapshot_detail),
            EvidenceCheck("DB_ROW", db_ok, db_detail),
            EvidenceCheck("FROZEN_QUERY", query_ok, query_detail),
            EvidenceCheck("LINEAGE_SEARCH", lineage_ok, lineage_detail),
        )
        drift = compute_drift(record.items, self.orch.manifest)
        disposition = disposition_for(verified, drift)
        result = PickupRecallResult(
            receipt=record,
            verified=verified,
            pickup_allowed=verified,
            disposition=disposition,
            disposition_label=disposition_label(disposition),
            drift=drift,
            evidence=evidence,
            note=(
                "回查按签发时冻结的孔深与命中顺序返回，不按当前世代重新检索；"
                "漂移项仅提示事后勘误/改版，须人工复核"
                if verified
                else "回执证据未通过核验，冻结榜单不可作为领样依据"
            ),
        )
        self._log_event(
            event_kind="PICKUP_RECALL",
            record=record,
            summary=f"pickup_recall ticket={record.ticket_id} disposition={disposition}",
        )
        return result

    # ------------------------------------------------------------------ 恢复
    def resume(self, ticket_id: str = "", receipt_id: str = "") -> PickupResumeResult:
        """归档中断后按剩余证据判断能否继续办：能补写则恢复原榜单，无证据才判整单重查。"""
        db_record = self._lookup_optional(ticket_id=ticket_id, receipt_id=receipt_id)
        snap_doc, snap_path = self._find_snapshot(ticket_id=ticket_id, receipt_id=receipt_id)

        evidence: list[EvidenceCheck] = []
        db_ok = False
        if db_record is not None:
            db_ok, db_detail = self._verify_db_payload(db_record)
            evidence.append(EvidenceCheck("DB_ROW", db_ok, db_detail))
        else:
            evidence.append(EvidenceCheck("DB_ROW", False, "PICKUP_DB_ROW_MISSING"))

        snap_ok = False
        snap_record: PickupReceiptRecord | None = None
        if snap_doc is not None and snap_path is not None:
            snap_ok, snap_detail, snap_record = self._verify_snapshot_doc(snap_doc, snap_path)
            evidence.append(EvidenceCheck("SNAPSHOT", snap_ok, snap_detail))
        else:
            evidence.append(EvidenceCheck("SNAPSHOT", False, "PICKUP_SNAPSHOT_MISSING"))

        if db_ok and snap_ok and db_record is not None and snap_record is not None:
            if db_record.payload_sha256 != snap_record.payload_sha256:
                evidence.append(
                    EvidenceCheck("CROSS_CHECK", False, "DB_ROW_AND_SNAPSHOT_PAYLOAD_CONFLICT")
                )
                return self._blocked_result(
                    receipt=db_record,
                    evidence=evidence,
                    note="数据库记录与归档快照的冻结载荷互相矛盾，无法核实原榜单，暂不可按它领样",
                )
            record = db_record
        elif db_ok and db_record is not None:
            record = db_record
        elif snap_ok and snap_record is not None:
            record = snap_record
        elif db_record is not None or snap_doc is not None:
            # 有残留证据但无法核验（摘要不符/截断/互相矛盾）：原榜单没核实，不得领样。
            queued = db_record or snap_record
            evidence.append(EvidenceCheck("EVIDENCE_VERIFIABLE", False, "PICKUP_EVIDENCE_UNVERIFIABLE"))
            return self._blocked_result(
                receipt=queued,
                evidence=evidence,
                note=(
                    "仍有回执残留证据但载荷摘要/信封无法核验，原榜单尚未核实；"
                    "暂不可按它领样，需人工比对后再决定是否重查"
                ),
            )
        else:
            return self._redo_result(receipt=None, evidence=evidence)

        lineage_ok, lineage_detail = self._corroborate_lineage(record)
        evidence.append(EvidenceCheck("LINEAGE_SEARCH", lineage_ok, lineage_detail))
        if not lineage_ok and (
            lineage_detail.startswith("LINEAGE_ITEMS_MISMATCH")
            or lineage_detail.startswith("LINEAGE_EVENT_KIND_MISMATCH")
            or lineage_detail == "LINEAGE_EVENT_EPOCH_OR_CONFIG_MISMATCH"
        ):
            return self._blocked_result(
                receipt=record,
                evidence=evidence,
                note="冻结榜单与谱系检索证据不一致，无法核实原榜单，暂不可按它领样",
            )

        query_ok, query_detail = verify_frozen_query(record)
        evidence.append(EvidenceCheck("FROZEN_QUERY", query_ok, query_detail))
        if not query_ok:
            return self._blocked_result(
                receipt=record,
                evidence=evidence,
                note="冻结检索条件与回执指纹不一致，原榜单没核实，暂不可按它领样",
            )

        archive_rebuilt = False
        db_row_restored = False
        if db_record is None:
            record = self.repo.save(
                PickupReceiptRecord(
                    receipt_id=record.receipt_id,
                    ticket_id=record.ticket_id,
                    request_fingerprint=record.request_fingerprint,
                    epoch_id=record.epoch_id,
                    config_digest=record.config_digest,
                    revert_seq=record.revert_seq,
                    payload=record.payload,
                    payload_sha256=record.payload_sha256,
                    snapshot_file=str(snap_path),
                    status=RECEIPT_STATUS_RECOVERED,
                    issued_at=record.issued_at,
                )
            )
            db_row_restored = True
        if not snap_ok:
            try:
                path = write_receipt_snapshot(
                    self.orch.lineage.archive_dir,
                    record._replace(status=RECEIPT_STATUS_RECOVERED),
                )
                archive_rebuilt = True
                self.repo.update_status(record.receipt_id, RECEIPT_STATUS_RECOVERED, str(path))
                record = record._replace(snapshot_file=str(path), status=RECEIPT_STATUS_RECOVERED)
            except OSError as exc:
                evidence.append(EvidenceCheck("ARCHIVE_REBUILD", False, f"ARCHIVE_REBUILD_FAILED:{exc}"))
                return self._blocked_result(
                    receipt=record,
                    evidence=evidence,
                    note="原榜单可核实，但归档快照缺失且补写失败；核验恢复前不得按它领样",
                )
        else:
            evidence.append(
                EvidenceCheck("ARCHIVE_CROSS_CHECK", True, "DB_ROW_RESTORED_FROM_SNAPSHOT" if db_row_restored else "SNAPSHOT_OK")
            )
            if db_row_restored or record.status in {RECEIPT_STATUS_ARCHIVE_PENDING, "BLOCKED_UNVERIFIED"}:
                record = self.repo.fetch_by_receipt_id(record.receipt_id) or record._replace(
                    status=RECEIPT_STATUS_RECOVERED
                )
                self.repo.update_status(record.receipt_id, RECEIPT_STATUS_RECOVERED)
                record = record._replace(status=RECEIPT_STATUS_RECOVERED)

        drift = compute_drift(record.items, self.orch.manifest)
        disposition = disposition_for(True, drift)
        note_parts = ["原榜单已按剩余证据核实，无需整单重查"]
        if archive_rebuilt:
            note_parts.append("已用数据库冻结载荷补写归档快照")
        if db_row_restored:
            note_parts.append("已用归档快照恢复数据库回执行")
        if drift:
            note_parts.append("存在事后勘误/改版样品，须按漂移清单人工复核后再领取")
        result = PickupResumeResult(
            receipt=record,
            disposition=disposition,
            disposition_label=disposition_label(disposition),
            pickup_allowed=True,
            recovered=True,
            archive_rebuilt=archive_rebuilt,
            db_row_restored=db_row_restored,
            drift=drift,
            evidence=tuple(evidence),
            note="；".join(note_parts),
        )
        self._log_event(
            event_kind="PICKUP_RESUME",
            record=record,
            summary=f"pickup_resume ticket={record.ticket_id} disposition={disposition}",
        )
        return result

    # ------------------------------------------------------------------ 内部
    def _lookup(self, ticket_id: str = "", receipt_id: str = "") -> PickupReceiptRecord:
        record = self._lookup_optional(ticket_id=ticket_id, receipt_id=receipt_id)
        if record is None:
            raise ValueError("PICKUP_RECEIPT_NOT_FOUND")
        return record

    def _lookup_optional(self, ticket_id: str = "", receipt_id: str = "") -> PickupReceiptRecord | None:
        if receipt_id.strip():
            return self.repo.fetch_by_receipt_id(receipt_id)
        if ticket_id.strip():
            return self.repo.fetch_by_ticket(ticket_id)
        raise ValueError("PICKUP_TICKET_ID_OR_RECEIPT_ID_REQUIRED")

    def _find_snapshot(
        self,
        ticket_id: str = "",
        receipt_id: str = "",
    ) -> tuple[dict[str, Any] | None, Path | None]:
        """在归档目录中按回执号或单据号查找快照文件。"""
        base = Path(self.orch.lineage.archive_dir)
        if receipt_id.strip():
            candidate = base / f"pickup_{receipt_id.strip()}.json"
            if candidate.is_file():
                return self._load_json(candidate), candidate
        if ticket_id.strip():
            for path in sorted(base.glob("pickup_*.json")):
                doc = self._load_json(path)
                if doc is not None and str(doc.get("ticket_id", "")) == ticket_id.strip():
                    return doc, path
        return None, None

    @staticmethod
    def _load_json(path: Path) -> dict[str, Any] | None:
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        return doc if isinstance(doc, dict) else None

    def _verify_db_payload(self, record: PickupReceiptRecord) -> tuple[bool, str]:
        """核验数据库冻结载荷的自摘要与回执身份字段。"""
        if not isinstance(record.payload, dict) or not record.payload:
            return False, "PICKUP_DB_PAYLOAD_MISSING"
        actual = compute_payload_sha256(record.payload)
        if actual != record.payload_sha256:
            return False, "PICKUP_DB_PAYLOAD_DIGEST_MISMATCH"
        if str(record.payload.get("ticket_id", "")) != record.ticket_id:
            return False, "PICKUP_DB_TICKET_MISMATCH"
        if not record.request_fingerprint:
            return False, "PICKUP_DB_FINGERPRINT_MISSING"
        if not record.payload.get("items"):
            return False, "PICKUP_DB_ITEM_LIST_EMPTY"
        return True, "OK"

    @staticmethod
    def _verify_snapshot_doc(
        doc: dict[str, Any],
        path: Path,
    ) -> tuple[bool, str, PickupReceiptRecord | None]:
        """核验快照信封自摘要并重建回执记录（不依赖数据库行）。"""
        payload = doc.get("payload")
        if not isinstance(payload, dict):
            return False, "PICKUP_SNAPSHOT_PAYLOAD_MISSING", None
        digest = compute_payload_sha256(payload)
        if digest != str(doc.get("payload_sha256", "")):
            return False, "PICKUP_SNAPSHOT_DIGEST_MISMATCH", None
        receipt_id = str(doc.get("receipt_id", ""))
        ticket_id = str(doc.get("ticket_id", ""))
        if not receipt_id or not ticket_id:
            return False, "PICKUP_SNAPSHOT_IDENTITY_MISSING", None
        if str(payload.get("ticket_id", "")) != ticket_id:
            return False, "PICKUP_SNAPSHOT_TICKET_MISMATCH", None
        if not payload.get("items"):
            return False, "PICKUP_SNAPSHOT_ITEM_LIST_EMPTY", None
        record = PickupReceiptRecord(
            receipt_id=receipt_id,
            ticket_id=ticket_id,
            request_fingerprint=str(doc.get("request_fingerprint", "")),
            epoch_id=int(doc.get("epoch_id", -1)),
            config_digest=str(doc.get("config_digest", "")),
            revert_seq=int(doc.get("revert_seq", 0)),
            payload=payload,
            payload_sha256=digest,
            snapshot_file=str(path),
            status=str(doc.get("status", RECEIPT_STATUS_RECOVERED)),
            issued_at=str(doc.get("issued_at", "")),
        )
        return True, "OK", record

    def _corroborate_lineage(self, record: PickupReceiptRecord) -> tuple[bool, str]:
        """用签发时登记的谱系检索事件交叉核验冻结的命中顺序与孔深。"""
        event_id = str(record.payload.get("lineage_event_id", ""))
        if not event_id:
            return False, "LINEAGE_EVENT_REFERENCE_MISSING"
        entry = self.orch.lineage.fetch_event(event_id)
        if entry is None:
            return False, "LINEAGE_EVENT_NOT_FOUND"
        if entry.event_kind != "SEARCH":
            return False, f"LINEAGE_EVENT_KIND_MISMATCH:{entry.event_kind}"
        if entry.epoch_id != record.epoch_id or entry.config_digest != record.config_digest:
            return False, "LINEAGE_EVENT_EPOCH_OR_CONFIG_MISMATCH"
        event_items = ((entry.payload.get("result") or {}).get("items")) or []
        frozen_items = record.payload.get("items") or []
        if not event_items:
            return False, "LINEAGE_ITEMS_MISSING"
        if len(event_items) != len(frozen_items):
            return False, "LINEAGE_ITEMS_MISMATCH:LEN"
        for event_item, frozen in zip(event_items, frozen_items):
            if str(event_item.get("sample_id")) != str(frozen.get("sample_id")):
                return False, "LINEAGE_ITEMS_MISMATCH:SAMPLE_ID"
            if int(event_item.get("rank", -1)) != int(frozen.get("rank", -1)):
                return False, "LINEAGE_ITEMS_MISMATCH:RANK"
            if abs(float(event_item.get("top_m", -1.0)) - float(frozen.get("top_m", 0.0))) > 1e-9:
                return False, "LINEAGE_ITEMS_MISMATCH:TOP_M"
            if abs(float(event_item.get("bottom_m", -1.0)) - float(frozen.get("bottom_m", 0.0))) > 1e-9:
                return False, "LINEAGE_ITEMS_MISMATCH:BOTTOM_M"
        return True, "OK"

    def _repair_archive_if_possible(
        self,
        record: PickupReceiptRecord,
    ) -> tuple[PickupReceiptRecord, bool, str]:
        """重试时若归档缺失，尝试用数据库冻结载荷补写并核验。"""
        ok, detail = verify_receipt_snapshot(record)
        if ok:
            return record, True, detail
        db_ok, db_detail = self._verify_db_payload(record)
        if not db_ok:
            return record, False, f"{detail}|{db_detail}"
        try:
            path = write_receipt_snapshot(self.orch.lineage.archive_dir, record._replace(status=RECEIPT_STATUS_RECOVERED))
        except OSError as exc:
            return record, False, f"ARCHIVE_REBUILD_FAILED:{exc}"
        self.repo.update_status(record.receipt_id, RECEIPT_STATUS_RECOVERED, str(path))
        return record._replace(snapshot_file=str(path), status=RECEIPT_STATUS_RECOVERED), True, "ARCHIVE_REBUILT"

    def _blocked_result(
        self,
        receipt: PickupReceiptRecord | None,
        evidence: list[EvidenceCheck],
        note: str,
    ) -> PickupResumeResult:
        if receipt is not None:
            self.repo.update_status(receipt.receipt_id, "BLOCKED_UNVERIFIED")
            self._log_event(
                event_kind="PICKUP_BLOCKED",
                record=receipt,
                summary=f"pickup_blocked ticket={receipt.ticket_id}",
            )
        return PickupResumeResult(
            receipt=receipt,
            disposition=DISPOSITION_BLOCKED_UNVERIFIED,
            disposition_label=disposition_label(DISPOSITION_BLOCKED_UNVERIFIED),
            pickup_allowed=False,
            recovered=False,
            archive_rebuilt=False,
            db_row_restored=False,
            drift=(),
            evidence=tuple(evidence),
            note=note,
        )

    def _redo_result(
        self,
        receipt: PickupReceiptRecord | None,
        evidence: list[EvidenceCheck],
    ) -> PickupResumeResult:
        """没有任何可用证据还原原榜单：只能整单重查，并明确提示不得把新版结果当原单。"""
        if receipt is not None:
            self.repo.update_status(receipt.receipt_id, "REDO_REQUIRED")
        evidence.append(EvidenceCheck("EVIDENCE_SUFFICIENCY", False, "PICKUP_NO_VERIFIABLE_EVIDENCE"))
        result = PickupResumeResult(
            receipt=receipt,
            disposition=DISPOSITION_REDO_REQUIRED,
            disposition_label=disposition_label(DISPOSITION_REDO_REQUIRED),
            pickup_allowed=False,
            recovered=False,
            archive_rebuilt=False,
            db_row_restored=False,
            drift=(),
            evidence=tuple(evidence),
            note=(
                "数据库回执行与归档快照均不可用，无法还原签发时的孔深与命中顺序；"
                "须整单重查并重新签发。注意重查结果属于新榜单，不得当作原单结果领取"
            ),
        )
        if receipt is not None:
            self._log_event(
                event_kind="PICKUP_REDO",
                record=receipt,
                summary=f"pickup_redo ticket={receipt.ticket_id}",
            )
        return result

    def _log_event(self, event_kind: str, record: PickupReceiptRecord, summary: str) -> None:
        self.orch.lineage.record_audit_event(
            event_kind=event_kind,
            epoch_id=record.epoch_id,
            revert_seq=record.revert_seq,
            config_digest=record.config_digest,
            query_summary=summary,
            payload={
                "receipt_id": record.receipt_id,
                "ticket_id": record.ticket_id,
                "status": record.status,
                "payload_sha256": record.payload_sha256,
                "item_count": len(record.items),
            },
            hit_count=len(record.items),
        )

    @staticmethod
    def _now() -> str:
        from core_sample_index.core_repository import now_utc_stamp

        return now_utc_stamp()


def dispatch_pickup(
    orchestrator: "CoreCatalogOrchestrator",
    action: str,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """HTTP/CLI 共用分派：issue / recall / resume。"""
    manager = PickupReceiptManager(orchestrator)
    normalized = action.strip().lower()
    if normalized == "issue":
        return manager.issue(payload).as_dict()
    if normalized == "recall":
        return manager.recall(
            ticket_id=str(payload.get("ticket_id") or ""),
            receipt_id=str(payload.get("receipt_id") or ""),
        ).as_dict()
    if normalized == "resume":
        return manager.resume(
            ticket_id=str(payload.get("ticket_id") or ""),
            receipt_id=str(payload.get("receipt_id") or ""),
        ).as_dict()
    raise ValueError(f"UNKNOWN_PICKUP_ACTION:{action}")
