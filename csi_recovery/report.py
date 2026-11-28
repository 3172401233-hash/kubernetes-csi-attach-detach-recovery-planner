"""安全报告：汇总规划与对账结果。

输出四个核心结论：
  safe_node                 当前唯一允许写入该卷的节点（双写风险时为 None）
  blocked_stages            被阻塞的阶段及原因
  rollback_points           可安全回滚到的阶段
  evidence_to_recollection  需要重新采集的节点证据
"""

from typing import Dict, List, Optional

from .planner import PLAN_COMPLETED, STAGE_BLOCKED, STAGE_FAILED


class SafetyReport(object):
    def __init__(self, plan, reconciliation):
        self.plan = plan
        self.reconciliation = reconciliation
        self.safe_node = self._compute_safe_node()
        self.blocked_stages = self._compute_blocked()
        self.rollback_points = [s.stage_id for s in plan.rollback_points()]
        self.evidence_to_recollection = self._compute_recollection()

    def _compute_safe_node(self):
        # type: () -> Optional[str]
        mounted = self.reconciliation.mounted_nodes
        if len(mounted) > 1:
            # 多节点同时持有挂载：双写风险，无安全节点
            return None
        attach = self.reconciliation.effective_attach
        if attach is None:
            # 无生效 attach 记录时，唯一挂载节点是当前唯一已知写入者
            return mounted[0] if mounted else None
        attach_node = attach.get("node_id")
        if mounted and mounted[0] != attach_node:
            # 挂载点与生效 attach 不一致：状态不明，拒绝给出安全节点
            return None
        if attach.get("token", 0) < self.plan.fencing_token:
            # 新 attach 未生效：只有仍挂载的旧节点是已知安全写入者
            return attach_node if mounted else None
        if self.plan.old_node and self.plan.old_node in mounted:
            # 新 attach 已生效但旧节点残留挂载：双写风险
            return None
        return attach_node

    def _compute_blocked(self):
        # type: () -> List[Dict]
        blocked = []
        for stage in self.plan.stages:
            if stage.state in (STAGE_BLOCKED, STAGE_FAILED):
                blocked.append(
                    {
                        "stage_id": stage.stage_id,
                        "kind": stage.kind,
                        "state": stage.state,
                        "reason": stage.failure,
                    }
                )
        return blocked

    def _compute_recollection(self):
        # type: () -> List[Dict]
        seen = set()
        items = []
        for node, kind, reason in self.reconciliation.evidence_to_recollection:
            key = (node, kind)
            if key in seen:
                continue
            seen.add(key)
            items.append({"node_id": node, "evidence": kind, "reason": reason})
        return items

    def to_dict(self):
        return {
            "plan_id": self.plan.plan_id,
            "volume_id": self.plan.volume_id,
            "plan_status": self.plan.status,
            "safe_node": self.safe_node,
            "double_write_risk": self.safe_node is None
            and len(self.reconciliation.mounted_nodes) > 1,
            "mounted_nodes": list(self.reconciliation.mounted_nodes),
            "rejected_late_records": len(self.reconciliation.rejected_records),
            "blocked_stages": self.blocked_stages,
            "rollback_points": self.rollback_points,
            "evidence_to_recollection": self.evidence_to_recollection,
            "stages": [
                {"stage_id": s.stage_id, "state": s.state} for s in self.plan.stages
            ],
        }

    def summary(self):
        # type: () -> str
        lines = [
            "plan=%s volume=%s status=%s"
            % (self.plan.plan_id, self.plan.volume_id, self.plan.status),
            "safe_node=%s" % (self.safe_node or "NONE"),
            "blocked=%s" % ",".join(b["stage_id"] for b in self.blocked_stages),
            "rollback_points=%s" % ",".join(self.rollback_points),
            "recollect=%s"
            % ",".join(
                "%s:%s" % (e["node_id"], e["evidence"])
                for e in self.evidence_to_recollection
            ),
        ]
        if self.plan.status == PLAN_COMPLETED:
            lines.append("migration complete")
        return "\n".join(lines)
