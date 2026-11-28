"""场景一：旧挂载残留。

Controller 认为卷已 detach（有 ControllerUnpublish 记录），
但旧节点上仍有挂载点。规划器必须阻塞新 attach，直到拿到
旧节点的卸载证据。
"""

import unittest

from csi_recovery.planner import (
    PLAN_COMPLETED,
    STAGE_BLOCKED,
    STAGE_DONE,
    STAGE_WAITING_EVIDENCE,
)

from tests.helpers import Harness, migration_snapshot


class StaleMountTest(unittest.TestCase):
    def setUp(self):
        self.harness = Harness()

    def tearDown(self):
        self.harness.cleanup()

    def test_detach_blocked_without_unmount_evidence(self):
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        # 旧节点不可达，计划应包含 fencing 阶段
        self.assertIsNotNone(plan.stage("fence-old"))
        self.assertEqual(plan.old_node, "node-a")
        self.assertEqual(plan.new_node, "node-b")
        # fencing token 必须大于历史 publish token 1
        self.assertGreater(plan.fencing_token, 1)
        report, result = self.harness.reconcile_report(plan)
        # detach 缺少卸载证据且未 fencing：必须阻塞
        detach = plan.stage("detach-old")
        self.assertEqual(detach.state, STAGE_BLOCKED)
        # 下游 attach 不得放行，避免双写
        self.assertEqual(plan.stage("attach-new").state, STAGE_BLOCKED)
        # 唯一挂载节点是当前唯一安全写入者
        self.assertEqual(report.safe_node, "node-a")
        self.assertEqual(result.mounted_nodes, ["node-a"])
        # 需要重新采集旧节点的卸载证据
        recollect = {
            (e["node_id"], e["evidence"]) for e in report.evidence_to_recollection
        }
        self.assertIn(("node-a", "unmount"), recollect)
        # 尚未完成任何回滚点
        self.assertEqual(report.rollback_points, [])

    def test_unmount_evidence_unblocks_migration(self):
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        token = plan.fencing_token
        # 旧节点 fencing + 完整卸载证据（unmount/unstage/已 ingest 的 unpublish）
        self.harness.append(
            kind="fence", node_id="node-a", token=token,
            stage_id="fence-old", volume_id="",
        )
        self.harness.append(kind="unmount", node_id="node-a")
        self.harness.append(kind="node_unstage", node_id="node-a")
        report, _ = self.harness.reconcile_report(plan)
        self.assertEqual(plan.stage("fence-old").state, STAGE_DONE)
        self.assertEqual(plan.stage("detach-old").state, STAGE_DONE)
        # detach 完成是安全回滚点
        self.assertIn("detach-old", report.rollback_points)
        # attach 等待新 token 的 ControllerPublish 证据
        self.assertEqual(plan.stage("attach-new").state, STAGE_WAITING_EVIDENCE)
        # 新 attach 证据齐备后迁移完成
        self.harness.append(kind="controller_publish", node_id="node-b", token=token)
        self.harness.append(kind="node_stage", node_id="node-b", token=token)
        self.harness.append(kind="mount", node_id="node-b", token=token)
        report, _ = self.harness.reconcile_report(plan)
        self.assertEqual(plan.status, PLAN_COMPLETED)
        self.assertEqual(report.safe_node, "node-b")

    def test_controller_unpublish_alone_is_not_detach_evidence(self):
        # 控制面已有 unpublish 记录，但没有任何节点侧卸载证据
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        self.harness.reconcile_report(plan)
        detach = plan.stage("detach-old")
        self.assertNotEqual(detach.state, STAGE_DONE)
        self.assertEqual(plan.stage("attach-new").state, STAGE_BLOCKED)


if __name__ == "__main__":
    unittest.main()
