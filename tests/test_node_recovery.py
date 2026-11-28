"""场景三：节点恢复。

节点故障恢复后，恢复之前采集的节点证据可能已失效
（节点可能重新挂载了卷），必须标记过期并重新采集。
"""

import unittest

from csi_recovery.models import FaultEvent, FAULT_NODE_DOWN, FAULT_NODE_RECOVERED
from csi_recovery.planner import STAGE_BLOCKED, STAGE_DONE
from tests.helpers import Harness, migration_snapshot


class NodeRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.harness = Harness()

    def tearDown(self):
        self.harness.cleanup()

    def _plan_with_detach_evidence(self):
        snapshot = migration_snapshot(
            faults=(FaultEvent(fault_type=FAULT_NODE_DOWN, node_id="node-a"),)
        )
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        token = plan.fencing_token
        self.harness.append(
            kind="fence", node_id="node-a", token=token,
            stage_id="fence-old", volume_id="",
        )
        self.harness.append(kind="unmount", node_id="node-a")
        self.harness.append(kind="node_unstage", node_id="node-a")
        return plan, token

    def test_recovery_invalidates_pre_recovery_evidence(self):
        plan, token = self._plan_with_detach_evidence()
        # 节点恢复事件晚于卸载证据：证据过期
        self.harness.append(
            kind="fault", fault=FAULT_NODE_RECOVERED, node_id="node-a", volume_id=""
        )
        report, result = self.harness.reconcile_report(plan)
        stale_kinds = {kind for _, kind, _ in result.stale_evidence}
        self.assertIn("unmount", stale_kinds)
        self.assertIn("node_unstage", stale_kinds)
        # detach 不得视为完成，attach 不得放行：保留可恢复中间态
        self.assertNotEqual(plan.stage("detach-old").state, STAGE_DONE)
        self.assertNotEqual(plan.stage("attach-new").state, STAGE_DONE)
        # 恢复后旧节点状态未知，挂载证据已过期，无安全节点
        self.assertIsNone(report.safe_node)
        # 需要重新采集旧节点的卸载证据
        recollect = {
            (e["node_id"], e["evidence"]) for e in report.evidence_to_recollection
        }
        self.assertIn(("node-a", "unmount"), recollect)

    def test_fresh_evidence_after_recovery_resumes_plan(self):
        plan, token = self._plan_with_detach_evidence()
        self.harness.append(
            kind="fault", fault=FAULT_NODE_RECOVERED, node_id="node-a", volume_id=""
        )
        self.harness.reconcile_report(plan)
        self.assertNotEqual(plan.stage("detach-old").state, STAGE_DONE)
        # 恢复后重新采集的卸载证据（seq 更晚）可被接受
        self.harness.append(kind="unmount", node_id="node-a")
        self.harness.append(kind="node_unstage", node_id="node-a")
        report, _ = self.harness.reconcile_report(plan)
        self.assertEqual(plan.stage("detach-old").state, STAGE_DONE)
        self.assertIn("detach-old", report.rollback_points)

    def test_recovery_without_residual_mount_still_recollects(self):
        # 恢复前的 mount 记录过期，不计入挂载视图
        plan, token = self._plan_with_detach_evidence()
        self.harness.append(kind="mount", node_id="node-a", token=token)
        self.harness.append(
            kind="fault", fault=FAULT_NODE_RECOVERED, node_id="node-a", volume_id=""
        )
        report, result = self.harness.reconcile_report(plan)
        self.assertNotIn("node-a", result.mounted_nodes)


if __name__ == "__main__":
    unittest.main()
