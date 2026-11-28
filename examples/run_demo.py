"""离线演示：Pod 迁移后旧节点残留挂载的规划与对账。

运行：python examples/run_demo.py
不连接任何 Kubernetes 集群，全部状态来自内存快照与本地临时文件。
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from csi_recovery import (
    ClusterSnapshot,
    ControllerPublishRecord,
    MountPoint,
    Node,
    Planner,
    Pod,
    Reconciler,
    SafetyReport,
    VolumeAttachment,
    ingest_snapshot,
)
from csi_recovery.logstore import OperationLog, PlanStore


def main():
    workdir = tempfile.mkdtemp(prefix="csi-recovery-demo-")
    try:
        op_log = OperationLog(os.path.join(workdir, "op-log.jsonl"))
        planner = Planner(op_log, PlanStore(os.path.join(workdir, "plan.json")))
        reconciler = Reconciler(op_log)
        # 控制面认为卷已 detach（unpublish 已记录），
        # 但 node-a 上仍残留挂载点，Pod 已被调度到 node-b。
        snapshot = ClusterSnapshot(
            attachments=(
                VolumeAttachment(
                    name="va-1", volume_id="vol-1", node_id="node-b",
                    state="attaching", generation=2,
                ),
            ),
            pods=(Pod(pod_id="pod-1", node_id="node-b", volume_ids=("vol-1",)),),
            nodes=(Node(node_id="node-a", status="NotReady"),
                   Node(node_id="node-b", status="Ready")),
            controller_publishes=(
                ControllerPublishRecord(volume_id="vol-1", node_id="node-a",
                                        fencing_token=1, seq=1),
                ControllerPublishRecord(volume_id="vol-1", node_id="node-a",
                                        fencing_token=1, seq=2, op="unpublish"),
            ),
            mount_points=(
                MountPoint(volume_id="vol-1", node_id="node-a",
                           mount_path="/var/lib/kubelet/pods/p1/volumes/vol-1"),
            ),
        )
        ingest_snapshot(snapshot, op_log)
        plan = planner.build_plan(snapshot, "vol-1")
        report = SafetyReport(plan, reconciler.reconcile(plan))
        print("== 初始对账（旧节点残留挂载，新 attach 必须阻塞）==")
        print(report.summary())
        print()
        # 补采旧节点证据：fencing + 卸载 + unstage，然后完成新 attach
        token = plan.fencing_token
        seq = 10
        for record in (
            {"kind": "fence", "node_id": "node-a", "token": token,
             "stage_id": "fence-old", "volume_id": ""},
            {"kind": "unmount", "node_id": "node-a", "token": 0,
             "volume_id": "vol-1"},
            {"kind": "node_unstage", "node_id": "node-a", "token": 0,
             "volume_id": "vol-1"},
            {"kind": "controller_publish", "node_id": "node-b", "token": token,
             "volume_id": "vol-1"},
            {"kind": "node_stage", "node_id": "node-b", "token": token,
             "volume_id": "vol-1"},
            {"kind": "mount", "node_id": "node-b", "token": token,
             "volume_id": "vol-1"},
        ):
            record.setdefault("stage_id", "")
            record["seq"] = seq
            seq += 1
            op_log.append(record)
        # 旧节点晚到操作（token=1）必须被拒绝
        op_log.append({"seq": seq, "kind": "controller_publish",
                       "node_id": "node-a", "token": 1, "volume_id": "vol-1",
                       "stage_id": ""})
        result = reconciler.reconcile(plan)
        report = SafetyReport(plan, result)
        print("== 证据齐备后（晚到操作被拒绝，迁移完成）==")
        print(report.summary())
        print("rejected_late=%d" % len(result.rejected_records))
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
