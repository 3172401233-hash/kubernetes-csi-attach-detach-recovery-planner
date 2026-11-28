"""场景二：并发迁移与旧节点晚到操作。

旧节点（或陈旧控制器实例）在新 attach 生效后才送达的操作，
携带过期 fencing token，必须被拒绝，不能覆盖新 attach。
"""

import unittest

from csi_recovery.models import ClusterSnapshot, ControllerPublishRecord, VolumeAttachment
from csi_recovery.planner import PLAN_COMPLETED
from tests.helpers import Harness, migration_snapshot


class ConcurrentMigrationTest(unittest.TestCase):
    def setUp(self):
        self.harness = Harness()

    def tearDown(self):
        self.harness.cleanup()

    def _complete_migration(self):
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        token = plan.fencing_token
        self.harness.append(
            kind="fence", node_id="node-a", token=token,
            stage_id="fence-old", volume_id="",
        )
        self.harness.append(kind="unmount", node_id="node-a")
        self.harness.append(kind="node_unstage", node_id="node-a")
        self.harness.append(kind="controller_publish", node_id="node-b", token=token)
        self.harness.append(kind="node_stage", node_id="node-b", token=token)
        self.harness.append(kind="mount", node_id="node-b", token=token)
        return plan, token

    def test_late_old_node_ops_cannot_override_new_attach(self):
        plan, token = self._complete_migration()
        report, _ = self.harness.reconcile_report(plan)
        self.assertEqual(plan.status, PLAN_COMPLETED)
        self.assertEqual(report.safe_node, "node-b")
        # 旧节点晚到操作：token=1 < 当前 token，全部应被拒绝
        self.harness.append(kind="controller_publish", node_id="node-a", token=1)
        self.harness.append(kind="node_stage", node_id="node-a", token=1)
        self.harness.append(kind="mount", node_id="node-a", token=1)
        report, result = self.harness.reconcile_report(plan)
        self.assertEqual(len(result.rejected_records), 3)
        for record in result.rejected_records:
            self.assertIn("stale token", record["reject_reason"])
        # 生效 attach 仍是 node-b，挂载视图不被污染
        self.assertEqual(result.effective_attach["node_id"], "node-b")
        self.assertEqual(result.mounted_nodes, ["node-b"])
        self.assertEqual(report.safe_node, "node-b")

    def test_fence_violation_yields_no_safe_node(self):
        plan, token = self._complete_migration()
        self.harness.reconcile_report(plan)
        # fencing 失效：旧节点用当前 token 重新挂载（隔离未真正生效）
        self.harness.append(kind="mount", node_id="node-a", token=token)
        report, result = self.harness.reconcile_report(plan)
        # 两个节点同时持有挂载：双写风险，无安全节点
        self.assertEqual(sorted(result.mounted_nodes), ["node-a", "node-b"])
        self.assertIsNone(report.safe_node)
        self.assertTrue(report.to_dict()["double_write_risk"])

    def test_fencing_token_monotonic_across_migrations(self):
        plan, first_token = self._complete_migration()
        self.harness.reconcile_report(plan)
        # 第二次迁移：node-b -> node-c，token 必须继续递增
        snapshot = migration_snapshot()
        moved = ClusterSnapshot(
            attachments=(
                VolumeAttachment(
                    name="va-2", volume_id="vol-1", node_id="node-c",
                    state="attaching", generation=3,
                ),
            ),
            pods=snapshot.pods,
            nodes=snapshot.nodes,
            controller_publishes=snapshot.controller_publishes
            + (
                ControllerPublishRecord(
                    volume_id="vol-1", node_id="node-b",
                    fencing_token=first_token, seq=9,
                ),
            ),
            mount_points=(),
        )
        plan2 = self.harness.planner.build_plan(moved, "vol-1")
        self.assertGreater(plan2.fencing_token, first_token)
        self.assertEqual(plan2.old_node, "node-b")
        self.assertEqual(plan2.new_node, "node-c")


if __name__ == "__main__":
    unittest.main()
