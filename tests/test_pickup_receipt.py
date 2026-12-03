"""M8 领样回执单元测试：幂等重试、冻结孔深/命中顺序、勘误回查与归档中断恢复。"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from core_sample_index.catalog_orchestrator import CoreCatalogOrchestrator
from core_sample_index.console_app import run_entrypoint
from core_sample_index.errata_revert_ctl import ErrataRevertCommand
from core_sample_index.http_service import CoreIndexHTTPServer
from core_sample_index.pickup_receipt import PickupReceiptManager

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CONFIG_DIR = PROJECT_ROOT / "configs"

TICKET = "PT-2026-0001"


class TestPickupReceipt(unittest.TestCase):
    """验证领样回执的可回查性与中断恢复处置。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.db_path = root / "pickup.sqlite3"
        self.archive_dir = root / "snaps"
        self.orch = CoreCatalogOrchestrator(
            db_file=self.db_path,
            archive_dir=self.archive_dir,
            stratigraphy_cfg_path=CONFIG_DIR / "stratigraphy_rules.json",
            rerank_cfg_path=CONFIG_DIR / "rerank_profile.json",
        )
        self.orch.ingest_tsv(SAMPLE_DIR / "zk204_core_baseline.tsv")
        self.orch.ingest_tsv(SAMPLE_DIR / "zk204_delta_batch.tsv")
        self.manager = PickupReceiptManager(self.orch)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _request(self, ticket_id: str = TICKET) -> dict[str, object]:
        return {
            "ticket_id": ticket_id,
            "query": "黄铜矿 斑铜矿 石英脉",
            "borehole_id": "ZK-204",
            "top_m": 120.0,
            "bottom_m": 590.0,
            "top_k": 6,
            "issued_by": "领样员-li",
        }

    def test_issue_freezes_depth_and_rank_order(self) -> None:
        result = self.manager.issue(self._request())
        self.assertTrue(result.archive_ok)
        self.assertTrue(result.pickup_allowed)
        self.assertEqual(result.disposition, "CONTINUE_PICKUP")
        items = result.receipt.as_dict()["items"]
        self.assertTrue(items)
        self.assertEqual([item["rank"] for item in items], list(range(1, len(items) + 1)))
        self.assertEqual(items[0]["sample_id"], "CORE-ZK204-006")
        self.assertEqual((items[0]["top_m"], items[0]["bottom_m"]), (468.5, 590.0))
        self.assertEqual(result.receipt.payload_sha256, result.receipt.payload_sha256)
        self.assertTrue(Path(result.receipt.snapshot_file).is_file())

    def test_retry_same_ticket_does_not_create_second_receipt(self) -> None:
        first = self.manager.issue(self._request())
        second = self.manager.issue(self._request())
        self.assertTrue(second.replayed)
        self.assertEqual(first.receipt.receipt_id, second.receipt.receipt_id)
        self.assertEqual(
            len([r for r in self.manager.repo.list_receipts(limit=100) if r.ticket_id == TICKET]),
            1,
        )
        # 冻结榜单在重试时不得被重新检索改写
        self.assertEqual(
            first.receipt.payload_sha256,
            second.receipt.payload_sha256,
        )

    def test_retry_after_epoch_change_still_returns_original_board(self) -> None:
        first = self.manager.issue(self._request())
        self.orch.ingest_records(
            [
                {
                    "sample_id": "CORE-ZK204-007",
                    "borehole_id": "ZK-204",
                    "top_m": "590.0 m",
                    "bottom_m": "640.0 m",
                    "lithology": "含铜石英脉",
                    "minerals": "黄铜矿,石英",
                    "bulk_density": "3.05 g/cm³",
                    "recovery_pct": "94.0%",
                    "description": "新增后段矿化样品",
                    "batch_code": "B-2026-03",
                }
            ],
            summary_note="pickup_retry_epoch",
        )
        retried = self.manager.issue(self._request())
        self.assertTrue(retried.replayed)
        self.assertEqual(first.receipt.receipt_id, retried.receipt.receipt_id)
        self.assertEqual(
            [item["sample_id"] for item in retried.receipt.as_dict()["items"]],
            [item["sample_id"] for item in first.receipt.as_dict()["items"]],
        )
        self.assertEqual(retried.receipt.epoch_id, first.receipt.epoch_id)

    def test_retry_with_rewritten_criteria_is_rejected(self) -> None:
        self.manager.issue(self._request())
        changed = self._request()
        changed["top_m"] = 340.0
        with self.assertRaises(ValueError) as ctx:
            self.manager.issue(changed)
        self.assertIn("TICKET_REQUEST_MISMATCH", str(ctx.exception))

    def test_recall_after_errata_returns_frozen_depth_and_order(self) -> None:
        issued = self.manager.issue(self._request())
        self.orch.revert_errata(
            ErrataRevertCommand(
                errata_id="ERR-2026-0418",
                engineer="geologist_chen",
                reason="ZK-204 深部岩芯箱号登记串行，撤回异常编目",
                retracted_sample_ids=("CORE-ZK204-006",),
                target_epoch=1,
            )
        )
        recall = self.manager.recall(ticket_id=TICKET)
        self.assertTrue(recall.verified)
        self.assertEqual(recall.receipt.receipt_id, issued.receipt.receipt_id)
        frozen_ids = [item["sample_id"] for item in recall.receipt.as_dict()["items"]]
        # 回查仍按签发时的命中顺序给出原始榜单（含已被勘误撤回的样品）
        self.assertEqual(frozen_ids, [item["sample_id"] for item in issued.receipt.as_dict()["items"]])
        self.assertEqual(frozen_ids[0], "CORE-ZK204-006")
        drifted = {entry.sample_id: entry.change_kind for entry in recall.drift}
        self.assertTrue(any("RETRACTED" in kind for kind in drifted.values()))
        self.assertEqual(recall.disposition, "CONTINUE_WITH_EXCEPTIONS")
        self.assertTrue(recall.pickup_allowed)

    def test_catalog_correction_after_signature_keeps_original_depth(self) -> None:
        issued = self.manager.issue(self._request())
        # 编目勘误：修改已签回执内样品的底深（使用乐观锁正确版本）
        current = self.orch.manifest.fetch_sample("CORE-ZK204-003")
        assert current is not None
        self.orch.ingest_records(
            [
                {
                    "sample_id": "CORE-ZK204-003",
                    "borehole_id": "ZK-204",
                    "top_m": "120.0 m",
                    "bottom_m": "214.0 m",
                    "lithology": "硅化蚀变花岗闪长岩",
                    "minerals": "黄铜矿,辉钼矿,石英",
                    "bulk_density": "2.79 g/cm³",
                    "recovery_pct": "98.8%",
                    "description": "网脉状石英-黄铜矿细脉发育",
                    "batch_code": "B-2026-01",
                }
            ],
            expected_versions={"CORE-ZK204-003": current.row_version},
            summary_note="catalog_correction",
        )
        recall = self.manager.recall(ticket_id=TICKET)
        item = next(i for i in recall.receipt.as_dict()["items"] if i["sample_id"] == "CORE-ZK204-003")
        self.assertEqual(item["bottom_m"], 215.0)
        drift = next(d for d in recall.drift if d.sample_id == "CORE-ZK204-003")
        self.assertEqual(drift.current_bottom_m, 214.0)
        self.assertIn("CATALOG_REVISED_AFTER_ISSUE", drift.change_kind)

    def test_archive_interruption_resumes_from_db_frozen_payload(self) -> None:
        issued = self.manager.issue(self._request())
        Path(issued.receipt.snapshot_file).unlink()
        resumed = self.manager.resume(ticket_id=TICKET)
        self.assertTrue(resumed.recovered)
        self.assertTrue(resumed.archive_rebuilt)
        self.assertTrue(resumed.pickup_allowed)
        self.assertEqual(resumed.disposition, "CONTINUE_PICKUP")
        self.assertTrue(Path(resumed.receipt.snapshot_file).is_file())
        recall = self.manager.recall(ticket_id=TICKET)
        self.assertTrue(recall.verified)

    def test_archive_interruption_retry_issue_repairs_archive(self) -> None:
        issued = self.manager.issue(self._request())
        Path(issued.receipt.snapshot_file).unlink()
        replayed = self.manager.issue(self._request())
        self.assertTrue(replayed.replayed)
        self.assertTrue(replayed.archive_ok)
        self.assertTrue(replayed.pickup_allowed)
        self.assertTrue(replayed.evidence[1].ok)

    def test_resume_restores_db_row_from_snapshot(self) -> None:
        issued = self.manager.issue(self._request())
        with self.orch.store.write_session() as conn:
            conn.execute("DELETE FROM pickup_receipts WHERE ticket_id = ?", (TICKET,))
        resumed = self.manager.resume(ticket_id=TICKET)
        self.assertTrue(resumed.recovered)
        self.assertTrue(resumed.db_row_restored)
        self.assertTrue(resumed.pickup_allowed)
        recalled = self.manager.recall(ticket_id=TICKET)
        self.assertTrue(recalled.verified)

    def test_no_evidence_anywhere_requires_redo_and_blocks_pickup(self) -> None:
        issued = self.manager.issue(self._request())
        Path(issued.receipt.snapshot_file).unlink()
        with self.orch.store.write_session() as conn:
            conn.execute("DELETE FROM pickup_receipts WHERE ticket_id = ?", (TICKET,))
        resumed = self.manager.resume(ticket_id=TICKET)
        self.assertFalse(resumed.recovered)
        self.assertFalse(resumed.pickup_allowed)
        self.assertEqual(resumed.disposition, "REDO_REQUIRED")
        self.assertIn("不得当作原单结果领取", resumed.note)

    def test_tampered_snapshot_blocks_pickup(self) -> None:
        issued = self.manager.issue(self._request())
        snap = Path(issued.receipt.snapshot_file)
        doc = json.loads(snap.read_text(encoding="utf-8"))
        doc["payload"]["items"][0]["top_m"] = 400.0
        snap.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
        recalled = self.manager.recall(ticket_id=TICKET)
        # 数据库冻结载荷仍可核验，回查返回冻结值而非被篡改值
        self.assertTrue(recalled.verified)
        self.assertEqual(recalled.receipt.as_dict()["items"][0]["top_m"], 468.5)
        self.assertFalse(recalled.evidence[0].ok)
        self.assertTrue(recalled.evidence[1].ok)

    def test_resume_rebuilds_corrupt_snapshot_from_verified_db_and_lineage(self) -> None:
        issued = self.manager.issue(self._request())
        snap = Path(issued.receipt.snapshot_file)
        doc = json.loads(snap.read_text(encoding="utf-8"))
        doc["payload"]["items"][0]["top_m"] = 400.0
        snap.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
        resumed = self.manager.resume(ticket_id=TICKET)
        # 数据库冻结载荷自摘要完好且与谱系检索事件一致，故可核实并重建被篡改的归档快照
        self.assertTrue(resumed.recovered)
        self.assertTrue(resumed.archive_rebuilt)
        self.assertFalse(resumed.evidence[1].ok)
        self.assertTrue(resumed.pickup_allowed)
        recalled = self.manager.recall(ticket_id=TICKET)
        self.assertEqual(recalled.receipt.as_dict()["items"][0]["top_m"], 468.5)

    def test_lineage_records_pickup_events(self) -> None:
        self.manager.issue(self._request())
        kinds = {event.event_kind for event in self.orch.lineage.list_events(limit=100)}
        self.assertIn("PICKUP_ISSUE", kinds)
        self.manager.recall(ticket_id=TICKET)
        kinds = {event.event_kind for event in self.orch.lineage.list_events(limit=100)}
        self.assertIn("PICKUP_RECALL", kinds)

    def test_cli_pickup_issue_recall_and_resume_commands(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = run_entrypoint(
                [
                    "--db",
                    str(self.db_path),
                    "--archive-dir",
                    str(self.archive_dir),
                    "--stratigraphy-cfg",
                    str(CONFIG_DIR / "stratigraphy_rules.json"),
                    "--rerank-cfg",
                    str(CONFIG_DIR / "rerank_profile.json"),
                    "pickup",
                    "--action",
                    "issue",
                    "--ticket-id",
                    TICKET,
                    "--query",
                    "黄铜矿 斑铜矿 石英脉",
                    "--borehole",
                    "ZK-204",
                    "--top",
                    "120",
                    "--bottom",
                    "590",
                ]
            )
        self.assertEqual(code, 0)
        issued = json.loads(buf.getvalue())
        self.assertEqual(issued["disposition"], "CONTINUE_PICKUP")
        receipt_id = issued["receipt"]["receipt_id"]

        buf = io.StringIO()
        with redirect_stdout(buf):
            code = run_entrypoint(
                [
                    "--db",
                    str(self.db_path),
                    "--archive-dir",
                    str(self.archive_dir),
                    "--stratigraphy-cfg",
                    str(CONFIG_DIR / "stratigraphy_rules.json"),
                    "--rerank-cfg",
                    str(CONFIG_DIR / "rerank_profile.json"),
                    "pickup",
                    "--action",
                    "recall",
                    "--receipt-id",
                    receipt_id,
                ]
            )
        self.assertEqual(code, 0)
        recalled = json.loads(buf.getvalue())
        self.assertTrue(recalled["verified"])
        self.assertEqual(
            [item["sample_id"] for item in recalled["receipt"]["items"]],
            [item["sample_id"] for item in issued["receipt"]["items"]],
        )

    def test_http_pickup_routes_are_idempotent(self) -> None:
        server = CoreIndexHTTPServer(("127.0.0.1", 0), self.orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            body = json.dumps(self._request()).encode("utf-8")
            outputs = []
            for _ in range(2):
                req = urllib.request.Request(
                    f"{base_url}/api/pickup/issue",
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    outputs.append(json.loads(resp.read().decode("utf-8")))
            self.assertFalse(outputs[0]["replayed"])
            self.assertTrue(outputs[1]["replayed"])
            self.assertEqual(outputs[0]["receipt"]["receipt_id"], outputs[1]["receipt"]["receipt_id"])

            with urllib.request.urlopen(f"{base_url}/routes", timeout=3) as resp:
                paths = {item["path"] for item in json.loads(resp.read().decode("utf-8"))["routes"]}
            self.assertIn("/api/pickup/issue", paths)
            self.assertIn("/api/pickup/recall", paths)
            self.assertIn("/api/pickup/resume", paths)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
