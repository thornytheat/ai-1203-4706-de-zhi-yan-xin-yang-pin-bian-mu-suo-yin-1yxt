"""M8 领样回执模块：幂等签发、冻结原榜单、勘误后回查与归档中断恢复。"""

from core_sample_index.pickup_receipt.contracts import (
    DISPOSITION_BLOCKED_UNVERIFIED,
    DISPOSITION_CONTINUE_PICKUP,
    DISPOSITION_CONTINUE_WITH_EXCEPTIONS,
    DISPOSITION_LABELS,
    DISPOSITION_REDO_REQUIRED,
    EvidenceCheck,
    LiveDriftEntry,
    PickupIssueResult,
    PickupReceiptRecord,
    PickupRecallResult,
    PickupResumeResult,
    ReceiptItem,
)
from core_sample_index.pickup_receipt.service import (
    PickupReceiptRepository,
    PickupRequest,
    compute_drift,
    derive_receipt_id,
    normalize_pickup_request,
    pickup_request_fingerprint,
    receipt_status_for,
    verify_receipt_snapshot,
)
from core_sample_index.pickup_receipt.manager import (
    PickupReceiptManager,
    dispatch_pickup,
)

__all__ = [
    "DISPOSITION_BLOCKED_UNVERIFIED",
    "DISPOSITION_CONTINUE_PICKUP",
    "DISPOSITION_CONTINUE_WITH_EXCEPTIONS",
    "DISPOSITION_LABELS",
    "DISPOSITION_REDO_REQUIRED",
    "EvidenceCheck",
    "LiveDriftEntry",
    "PickupIssueResult",
    "PickupReceiptManager",
    "PickupReceiptRecord",
    "PickupRecallResult",
    "PickupReceiptRepository",
    "PickupRequest",
    "PickupResumeResult",
    "ReceiptItem",
    "compute_drift",
    "derive_receipt_id",
    "dispatch_pickup",
    "normalize_pickup_request",
    "pickup_request_fingerprint",
    "receipt_status_for",
    "verify_receipt_snapshot",
]
