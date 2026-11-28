"""测试公共工具：构造快照、日志与规划器。"""

import os
import shutil
import tempfile

from csi_recovery.ingest import ingest_snapshot
from csi_recovery.logstore import OperationLog, PlanStore
from csi_recovery.models import (
    ClusterSnapshot,
    ControllerPublishRecord,
    FaultEvent,
    MountPoint,
    Node,
    Pod,
    VolumeAttachment,
    FAULT_NODE_DOWN,
    NODE_NOT_READY,
    NODE_READY,
)
from csi_recovery.planner import Planner
from csi_recovery.reconciler import Reconciler
from csi_recovery.report import SafetyReport


class Harness(object):
    """每个用例一个独立临时目录，模拟持久化存储。"""

    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="csi-recovery-")
        self.op_log = OperationLog(os.path.join(self.dir, "op-log.jsonl"))
        self.plan_store = PlanStore(os.path.join(self.dir, "plan.json"))
        self.planner = Planner(self.op_log, self.plan_store)
        self.reconciler = Reconciler(self.op_log)
        self._seq = 1

    def cleanup(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def ingest(self, snapshot):
        self._seq = ingest_snapshot(snapshot, self.op_log, self._seq)

    def append(self, **record):
        record.setdefault("seq", self._seq)
        self._seq = max(self._seq, record["seq"] + 1)
        record.setdefault("kind", "mount")
        record.setdefault("volume_id", "vol-1")
        record.setdefault("node_id", "")
        record.setdefault("token", 0)
        record.setdefault("stage_id", "")
        self.op_log.append(record)

    def reconcile_report(self, plan):
        result = self.reconciler.reconcile(plan)
        self.planner.save(plan)
        return SafetyReport(plan, result), result


def migration_snapshot(
    old_status=NODE_NOT_READY,
    residual_mount=True,
    controller_detached=True,
    faults=(),
):
    """Pod 迁移后的典型快照：控制面认为已 detach，旧节点仍有挂载。"""
    publishes = [
        ControllerPublishRecord(
            volume_id="vol-1", node_id="node-a", fencing_token=1, seq=1
        )
    ]
    if controller_detached:
        publishes.append(
            ControllerPublishRecord(
                volume_id="vol-1",
                node_id="node-a",
                fencing_token=1,
                seq=2,
                op="unpublish",
            )
        )
    mounts = []
    if residual_mount:
        mounts.append(
            MountPoint(
                volume_id="vol-1",
                node_id="node-a",
                mount_path="/var/lib/kubelet/pods/p1/volumes/vol-1",
            )
        )
    return ClusterSnapshot(
        attachments=(
            VolumeAttachment(
                name="va-1",
                volume_id="vol-1",
                node_id="node-b",
                state="attaching",
                generation=2,
            ),
        ),
        pods=(Pod(pod_id="pod-1", node_id="node-b", volume_ids=("vol-1",)),),
        nodes=(
            Node(node_id="node-a", status=old_status),
            Node(node_id="node-b", status=NODE_READY),
        ),
        controller_publishes=tuple(publishes),
        mount_points=tuple(mounts),
        faults=tuple(faults),
    )
