"""节点证据对账器。

读取持久化操作日志，判断计划中的每个阶段是否已有真实节点证据，
并执行两条安全不变量：

1. 晚到操作不覆盖新 attach：携带小于当前计划 fencing token 的
   publish/stage/mount 记录被拒绝，只计入 rejected 列表。
2. 故障恢复后证据失效：节点 node_recovered 事件序号晚于证据序号
   时，该证据视为过期，需要重新采集。
"""

from typing import Dict, List, Optional, Tuple

from .logstore import OperationLog
from .models import ClusterSnapshot, FAULT_NODE_RECOVERED
from .planner import (
    Plan,
    STAGE_BLOCKED,
    STAGE_DONE,
    STAGE_PENDING,
    STAGE_WAITING_EVIDENCE,
)

# 节点侧产生的证据类型（token 校验对它们生效）
_NODE_EVIDENCE_KINDS = ("mount", "unmount", "node_stage", "node_unstage")
# 会被晚到拒绝规则覆盖的"占位"类记录
_OVERRIDE_KINDS = ("controller_publish", "node_stage", "mount")


class ReconciliationResult(object):
    def __init__(self):
        # stage_id -> {evidence_kind: record}
        self.stage_evidence = {}  # type: Dict[str, Dict[str, Dict]]
        # 被拒绝的晚到记录（token 过期）
        self.rejected_records = []  # type: List[Dict]
        # 过期证据：(node_id, kind, record)
        self.stale_evidence = []  # type: List[Tuple[str, str, Dict]]
        # 当前生效的 attach（最高 token 的已接受 publish）
        self.effective_attach = None  # type: Optional[Dict]
        # 仍持有挂载的节点集合（已接受 mount 且无对应 unmount）
        self.mounted_nodes = []  # type: List[str]
        # 需要重新采集的证据：(node_id, kind, reason)
        self.evidence_to_recollection = []  # type: List[Tuple[str, str, str]]


class Reconciler(object):
    def __init__(self, op_log):
        # type: (OperationLog) -> None
        self.op_log = op_log

    def reconcile(self, plan, snapshot=None):
        # type: (Plan, Optional[ClusterSnapshot]) -> ReconciliationResult
        records = self.op_log.replay(volume_id=plan.volume_id)
        result = ReconciliationResult()

        accepted = self._filter_late_records(plan, records, result)
        recovery_seq = self._recovery_points(records)
        fresh = self._filter_stale(accepted, recovery_seq, result)

        result.effective_attach = self._effective_attach(fresh)
        result.mounted_nodes = self._mounted_nodes(fresh)

        for stage in plan.stages:
            if stage.state == STAGE_DONE:
                continue
            evidence = self._match_stage_evidence(stage, fresh)
            result.stage_evidence[stage.stage_id] = evidence
            missing = [kind for kind in stage.required_evidence if kind not in evidence]
            if not missing:
                stage.state = STAGE_DONE
            elif stage.state == STAGE_PENDING:
                stage.state = STAGE_WAITING_EVIDENCE
            for kind in missing:
                node = stage.required_evidence.get(kind) or stage.node_id or ""
                result.evidence_to_recollection.append(
                    (node, kind, "missing for stage %s" % stage.stage_id)
                )

        self._apply_blocking_rules(plan, result)
        self._refresh_plan_status(plan)
        return result

    def _refresh_plan_status(self, plan):
        from .planner import PLAN_ACTIVE, PLAN_BLOCKED, PLAN_COMPLETED

        if all(s.state == STAGE_DONE for s in plan.stages):
            plan.status = PLAN_COMPLETED
        elif any(s.state == STAGE_BLOCKED for s in plan.stages):
            plan.status = PLAN_BLOCKED
        else:
            plan.status = PLAN_ACTIVE

    def _filter_late_records(self, plan, records, result):
        # 新 attach 生效点：首个 token 达到计划 token 的 ControllerPublish。
        # 只有生效点之后到达的旧 token 记录才算"晚到"；生效点之前的
        # 历史记录是迁移前的真实状态，必须保留用于对账。
        attach_seq = None
        for record in records:
            if (
                record.get("kind") == "controller_publish"
                and record.get("token", 0) >= plan.fencing_token
            ):
                seq = record.get("seq", 0)
                attach_seq = seq if attach_seq is None else min(attach_seq, seq)
        accepted = []
        for record in records:
            kind = record.get("kind", "")
            token = record.get("token", 0)
            node = record.get("node_id", "")
            if (
                attach_seq is not None
                and record.get("seq", 0) > attach_seq
                and
                kind in _OVERRIDE_KINDS
                and node
                and node != plan.new_node
                and token < plan.fencing_token
            ):
                # 旧节点的晚到操作：拒绝，绝不覆盖新 attach
                rejected = dict(record)
                rejected["reject_reason"] = "stale token %d < plan token %d" % (
                    token,
                    plan.fencing_token,
                )
                result.rejected_records.append(rejected)
                continue
            accepted.append(record)
        return accepted

    def _recovery_points(self, records):
        """每个节点最后一次 node_recovered 的 seq。"""
        points = {}
        for record in records:
            if (
                record.get("kind") == "fault"
                and record.get("fault") == FAULT_NODE_RECOVERED
            ):
                node = record.get("node_id", "")
                points[node] = max(points.get(node, 0), record.get("seq", 0))
        return points

    def _filter_stale(self, records, recovery_seq, result):
        fresh = []
        for record in records:
            kind = record.get("kind", "")
            node = record.get("node_id", "")
            if (
                kind in _NODE_EVIDENCE_KINDS
                and node in recovery_seq
                and record.get("seq", 0) < recovery_seq[node]
            ):
                result.stale_evidence.append((node, kind, record))
                result.evidence_to_recollection.append(
                    (node, kind, "predates node recovery seq %d" % recovery_seq[node])
                )
                continue
            fresh.append(record)
        return fresh

    def _match_stage_evidence(self, stage, records):
        matched = {}
        for kind, node in stage.required_evidence.items():
            for record in records:
                if record.get("kind") != kind:
                    continue
                if node is not None and record.get("node_id") != node:
                    continue
                if stage.required_token and record.get("token", 0) < stage.required_token:
                    continue
                matched[kind] = record
                break
        return matched

    def _effective_attach(self, records):
        publishes = [r for r in records if r.get("kind") == "controller_publish"]
        unpublish_seqs = [
            (r.get("seq", 0), r.get("token", 0))
            for r in records
            if r.get("kind") == "controller_unpublish"
        ]
        effective = None
        for record in sorted(publishes, key=lambda r: r.get("seq", 0)):
            token = record.get("token", 0)
            seq = record.get("seq", 0)
            revoked = any(
                useq > seq and utoken == token for useq, utoken in unpublish_seqs
            )
            if not revoked:
                if effective is None or token >= effective.get("token", 0):
                    effective = record
        return effective

    def _mounted_nodes(self, records):
        mounted = {}
        for record in sorted(records, key=lambda r: r.get("seq", 0)):
            node = record.get("node_id", "")
            kind = record.get("kind", "")
            if kind == "mount":
                mounted[node] = record.get("seq", 0)
            elif kind == "unmount" and node in mounted:
                del mounted[node]
        return sorted(mounted)

    def _apply_blocking_rules(self, plan, result):
        detach = plan.stage("detach-old")
        if detach is None or detach.state == STAGE_DONE:
            return
        evidence = result.stage_evidence.get(detach.stage_id, {})
        has_unmount = "unmount" in evidence
        fence_stage = plan.stage("fence-old")
        fenced = fence_stage is not None and fence_stage.state == STAGE_DONE
        if not has_unmount and not fenced:
            # detach 必须包含卸载证据；既无卸载证据又未 fencing 则阻塞
            detach.state = STAGE_BLOCKED
            detach.failure = "missing unmount evidence from old node"
            for stage in plan.stages:
                if stage.stage_id in ("attach-new", "stage-new", "verify"):
                    if stage.state != STAGE_DONE:
                        stage.state = STAGE_BLOCKED
                        stage.failure = "upstream detach-old blocked"
