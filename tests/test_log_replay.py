"""场景四：操作日志重放与崩溃恢复。

持久化操作日志是唯一事实来源：乱序写入重放后得到确定顺序；
部分失败后计划中间态可从 PlanStore 恢复，并从断点继续。
"""

import os
import unittest

from csi_recovery.logstore import OperationLog, PlanStore
from csi_recovery.planner import (
    PLAN_BLOCKED,
    STAGE_DONE,
    STAGE_FAILED,
    STAGE_ROLLED_BACK,
    Planner,
)
from csi_recovery.reconciler import Reconciler
from tests.helpers import Harness, migration_snapshot


class LogReplayTest(unittest.TestCase):
    def setUp(self):
        self.harness = Harness()

    def tearDown(self):
        self.harness.cleanup()

    def test_replay_sorts_out_of_order_writes(self):
        log = self.harness.op_log
        log.append({"seq": 7, "kind": "mount", "volume_id": "vol-1",
                    "node_id": "node-b", "token": 2})
        log.append({"seq": 3, "kind": "controller_publish", "volume_id": "vol-1",
                    "node_id": "node-a", "token": 1})
        log.append({"seq": 5, "kind": "unmount", "volume_id": "vol-1",
                    "node_id": "node-a", "token": 0})
        replayed = log.replay(volume_id="vol-1")
        self.assertEqual([r["seq"] for r in replayed], [3, 5, 7])

    def test_replay_is_deterministic_across_reconciliations(self):
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        report1, result1 = self.harness.reconcile_report(plan)
        report2, result2 = self.harness.reconcile_report(plan)
        self.assertEqual(report1.to_dict()["stages"], report2.to_dict()["stages"])
        self.assertEqual(result1.mounted_nodes, result2.mounted_nodes)

    def test_crash_resume_restores_intermediate_state(self):
        snapshot = migration_snapshot()
        self.harness.ingest(snapshot)
        plan = self.harness.planner.build_plan(snapshot, "vol-1")
        token = plan.fencing_token
        self.harness.append(
            kind="fence", node_id="node-a", token=token,
            stage_id="fence-old", volume_id="",
        )
        self.harness.reconcile_report(plan)
        self.assertEqual(plan.stage("fence-old").state, STAGE_DONE)
        # 模拟控制面崩溃：用同一存储目录重建全部组件
        log = OperationLog(os.path.join(self.harness.dir, "op-log.jsonl"))
        store = PlanStore(os.path.join(self.harness.dir, "plan.json"))
        planner2 = Planner(log, store)
        resumed = planner2.resume()
        self.assertIsNotNone(resumed)
        self.assertEqual(resumed.stage("fence-old").state, STAGE_DONE)
        self.assertEqual(resumed.fencing_token, token)
        # 恢复后继续对账，可从断点推进而非重来
        reconciler2 = Reconciler(log)
        reconciler2.reconcile(resumed)
        self.assertEqual(resumed.stage("fence-old").state, STAGE_DONE)
        # fence 已完成但缺少卸载证据：detach 处于等待证据的可恢复中间态
        self.assertEqual(resumed.stage("detach-old").state, "waiting_evidence")

    def test_partial_failure_keeps_rollback_point(self):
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
        self.harness.reconcile_report(plan)
        self.assertEqual(plan.stage("detach-old").state, STAGE_DONE)
        # attach 阶段部分失败：中间态持久化，计划进入 blocked
        self.harness.planner.mark_stage(
            plan, "attach-new", STAGE_FAILED, failure="ControllerPublish timeout"
        )
        self.assertEqual(plan.status, PLAN_BLOCKED)
        # 崩溃恢复后失败现场仍在
        store = PlanStore(os.path.join(self.harness.dir, "plan.json"))
        resumed = Planner(self.harness.op_log, store).resume()
        self.assertEqual(resumed.stage("attach-new").state, STAGE_FAILED)
        self.assertEqual(resumed.stage("attach-new").failure,
                         "ControllerPublish timeout")
        self.assertIn("detach-old", [s.stage_id for s in resumed.rollback_points()])
        # 回滚到 detach 完成点：其后阶段标记 rolled_back，可重新规划
        self.harness.planner.rollback_to(resumed, "detach-old")
        self.assertEqual(resumed.stage("attach-new").state, STAGE_ROLLED_BACK)
        self.assertEqual(resumed.stage("stage-new").state, STAGE_ROLLED_BACK)

    def test_resume_without_prior_plan_returns_none(self):
        self.assertIsNone(self.harness.planner.resume())


if __name__ == "__main__":
    unittest.main()
