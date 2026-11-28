"""控制面规划器。

根据集群快照为单个卷生成 attach/detach 阶段计划。核心安全规则：

1. detach 阶段必须包含旧节点的卸载（unmount）证据，仅有控制面
   ControllerUnpublish 记录不足以放行新 attach。
2. 每次新 attach 分配单调递增的 fencing token；旧节点携带更小
   token 的晚到操作一律拒绝，不能覆盖新 attach。
3. 任何阶段失败都保留可恢复的中间态（计划持久化 + 操作日志），
   恢复后从断点继续，而不是从头重放破坏性操作。
"""

import itertools
from typing import Dict, List, Optional

from .logstore import OperationLog, PlanStore
from .models import ClusterSnapshot, NODE_READY


# 阶段状态
STAGE_PENDING = "pending"
STAGE_WAITING_EVIDENCE = "waiting_evidence"
STAGE_DONE = "done"
STAGE_BLOCKED = "blocked"
STAGE_FAILED = "failed"
STAGE_ROLLED_BACK = "rolled_back"

# 计划状态
PLAN_ACTIVE = "active"
PLAN_COMPLETED = "completed"
PLAN_BLOCKED = "blocked"

# 阶段类型
STAGE_FENCE_OLD = "fence_old_node"
STAGE_DETACH_OLD = "detach_old_node"
STAGE_ATTACH_NEW = "attach_new_node"
STAGE_STAGE_NEW = "stage_new_node"
STAGE_VERIFY = "verify_single_writer"

_plan_ids = itertools.count(1)


class Stage(object):
    """计划中的一个阶段。

    required_evidence: kind -> 必须来自哪个节点（None 表示控制面）。
    rollback_point: 该阶段完成后是否为安全回滚点。
    """

    def __init__(
        self,
        stage_id,
        kind,
        node_id=None,
        required_evidence=None,
        required_token=0,
        rollback_point=False,
        description="",
    ):
        self.stage_id = stage_id
        self.kind = kind
        self.node_id = node_id
        self.required_evidence = dict(required_evidence or {})
        self.required_token = required_token
        self.rollback_point = rollback_point
        self.description = description
        self.state = STAGE_PENDING
        self.failure = ""

    def to_dict(self):
        return {
            "stage_id": self.stage_id,
            "kind": self.kind,
            "node_id": self.node_id,
            "required_evidence": self.required_evidence,
            "required_token": self.required_token,
            "rollback_point": self.rollback_point,
            "description": self.description,
            "state": self.state,
            "failure": self.failure,
        }

    @classmethod
    def from_dict(cls, data):
        stage = cls(
            stage_id=data["stage_id"],
            kind=data["kind"],
            node_id=data.get("node_id"),
            required_evidence=data.get("required_evidence"),
            required_token=data.get("required_token", 0),
            rollback_point=data.get("rollback_point", False),
            description=data.get("description", ""),
        )
        stage.state = data.get("state", STAGE_PENDING)
        stage.failure = data.get("failure", "")
        return stage


class Plan(object):
    """一个卷的迁移计划，可持久化、可恢复。"""

    def __init__(self, plan_id, volume_id, old_node, new_node, fencing_token):
        self.plan_id = plan_id
        self.volume_id = volume_id
        self.old_node = old_node
        self.new_node = new_node
        # 本次迁移生效的 fencing token；旧节点更小的 token 均为晚到
        self.fencing_token = fencing_token
        self.stages = []  # type: List[Stage]
        self.status = PLAN_ACTIVE

    def stage(self, stage_id):
        for stage in self.stages:
            if stage.stage_id == stage_id:
                return stage
        return None

    def blocked_stages(self):
        return [s for s in self.stages if s.state == STAGE_BLOCKED]

    def rollback_points(self):
        return [s for s in self.stages if s.rollback_point and s.state == STAGE_DONE]

    def to_dict(self):
        return {
            "plan_id": self.plan_id,
            "volume_id": self.volume_id,
            "old_node": self.old_node,
            "new_node": self.new_node,
            "fencing_token": self.fencing_token,
            "status": self.status,
            "stages": [s.to_dict() for s in self.stages],
        }

    @classmethod
    def from_dict(cls, data):
        plan = cls(
            plan_id=data["plan_id"],
            volume_id=data["volume_id"],
            old_node=data.get("old_node"),
            new_node=data["new_node"],
            fencing_token=data["fencing_token"],
        )
        plan.status = data.get("status", PLAN_ACTIVE)
        plan.stages = [Stage.from_dict(s) for s in data.get("stages", [])]
        return plan


class Planner(object):
    """根据快照生成/恢复迁移计划，并把中间态持久化。"""

    def __init__(self, op_log=None, plan_store=None):
        self.op_log = op_log or OperationLog("operation-log.jsonl")
        self.plan_store = plan_store or PlanStore("plan-state.json")

    # ------------------------------------------------------------------
    # 规划
    # ------------------------------------------------------------------
    def build_plan(self, snapshot, volume_id):
        # type: (ClusterSnapshot, str) -> Plan
        """为卷生成 attach/detach 阶段计划并持久化初始状态。"""
        attachments = snapshot.attachments_for(volume_id)
        if not attachments:
            raise ValueError("volume %s has no VolumeAttachment" % volume_id)
        target = max(attachments, key=lambda a: a.generation)
        new_node = target.node_id

        old_node = self._find_old_node(snapshot, volume_id, new_node)
        fencing_token = self._next_fencing_token(snapshot, volume_id)

        plan = Plan(
            plan_id="plan-%d" % next(_plan_ids),
            volume_id=volume_id,
            old_node=old_node,
            new_node=new_node,
            fencing_token=fencing_token,
        )

        if old_node is not None and old_node != new_node:
            plan.stages.extend(self._detach_stages(snapshot, plan, old_node))
        plan.stages.extend(self._attach_stages(plan, new_node))
        plan.stages.append(
            Stage(
                stage_id="verify",
                kind=STAGE_VERIFY,
                required_evidence={"mount": new_node},
                required_token=fencing_token,
                description="确认卷只挂载在新节点，无双写风险",
            )
        )

        self._persist(plan)
        return plan

    def resume(self):
        # type: () -> Optional[Plan]
        """崩溃/部分失败后恢复上次持久化的计划中间态。"""
        state = self.plan_store.load()
        if state is None:
            return None
        return Plan.from_dict(state)

    def save(self, plan):
        self._persist(plan)

    # ------------------------------------------------------------------
    # 阶段推进（由对账结果驱动）
    # ------------------------------------------------------------------
    def mark_stage(self, plan, stage_id, state, failure=""):
        """更新阶段状态并持久化，保证部分失败后中间态不丢失。"""
        stage = plan.stage(stage_id)
        if stage is None:
            raise KeyError("unknown stage %s" % stage_id)
        stage.state = state
        stage.failure = failure
        if state == STAGE_FAILED or state == STAGE_BLOCKED:
            plan.status = PLAN_BLOCKED
        elif all(s.state == STAGE_DONE for s in plan.stages):
            plan.status = PLAN_COMPLETED
        self._persist(plan)
        self.op_log.append(
            {
                "seq": self._next_seq(),
                "kind": "stage_transition",
                "volume_id": plan.volume_id,
                "node_id": "",
                "token": plan.fencing_token,
                "stage_id": stage_id,
                "state": state,
                "failure": failure,
            }
        )

    def rollback_to(self, plan, stage_id):
        """回滚到指定回滚点：其后的阶段标记为 rolled_back，可重新规划。"""
        target = plan.stage(stage_id)
        if target is None or not target.rollback_point:
            raise ValueError("stage %s is not a rollback point" % stage_id)
        seen = False
        for stage in plan.stages:
            if stage.stage_id == stage_id:
                seen = True
                continue
            if seen and stage.state in (STAGE_DONE, STAGE_WAITING_EVIDENCE, STAGE_FAILED):
                stage.state = STAGE_ROLLED_BACK
        plan.status = PLAN_ACTIVE
        self._persist(plan)

    # ------------------------------------------------------------------
    # 内部
    # ------------------------------------------------------------------
    def _find_old_node(self, snapshot, volume_id, new_node):
        """定位仍持有卷的旧节点：残留挂载、未完成的 publish 或 stage 记录。"""
        candidates = set()
        for mount in snapshot.mount_points:
            if mount.volume_id == volume_id and mount.node_id != new_node:
                candidates.add(mount.node_id)
        for pub in snapshot.controller_publishes:
            if (
                pub.volume_id == volume_id
                and pub.op == "publish"
                and pub.node_id != new_node
            ):
                candidates.add(pub.node_id)
        for staged in snapshot.node_stages:
            if (
                staged.volume_id == volume_id
                and staged.op == "stage"
                and staged.node_id != new_node
            ):
                candidates.add(staged.node_id)
        if not candidates:
            return None
        # 多旧节点时取记录中 fencing token 最大者（最近持有者），
        # 同分时按节点 ID 排序保证确定性，其余候选在对账中暴露
        def score(node_id):
            tokens = [snapshot.fencing_token_for(node_id)]
            tokens.extend(
                p.fencing_token
                for p in snapshot.controller_publishes
                if p.volume_id == volume_id and p.node_id == node_id
            )
            tokens.extend(
                s.fencing_token
                for s in snapshot.node_stages
                if s.volume_id == volume_id and s.node_id == node_id
            )
            return max(tokens)

        return max(candidates, key=lambda n: (score(n), n))

    def _next_fencing_token(self, snapshot, volume_id):
        tokens = [f.token for f in snapshot.fencing]
        tokens.extend(
            p.fencing_token
            for p in snapshot.controller_publishes
            if p.volume_id == volume_id
        )
        tokens.extend(
            s.fencing_token for s in snapshot.node_stages if s.volume_id == volume_id
        )
        return (max(tokens) if tokens else 0) + 1

    def _detach_stages(self, snapshot, plan, old_node):
        node = snapshot.node(old_node)
        stages = []
        # 旧节点不可达时必须显式 fencing，才能在没有卸载证据的情况下继续
        needs_fence = node is None or node.status != NODE_READY or node.fenced
        if needs_fence:
            stages.append(
                Stage(
                    stage_id="fence-old",
                    kind=STAGE_FENCE_OLD,
                    node_id=old_node,
                    required_evidence={"fence": old_node},
                    required_token=plan.fencing_token,
                    description="旧节点不可达，先 fencing 隔离后再放行 detach",
                )
            )
        # detach 必须包含旧节点的卸载证据：unmount + node_unstage +
        # controller_unpublish 三者齐备才算完成
        stages.append(
            Stage(
                stage_id="detach-old",
                kind=STAGE_DETACH_OLD,
                node_id=old_node,
                required_evidence={
                    "unmount": old_node,
                    "node_unstage": old_node,
                    "controller_unpublish": None,
                },
                required_token=0,  # 旧操作 token 必然小于新 token，按节点身份校验
                rollback_point=True,
                description="旧节点卸载并解除 publish；缺少卸载证据则阻塞",
            )
        )
        return stages

    def _attach_stages(self, plan, new_node):
        return [
            Stage(
                stage_id="attach-new",
                kind=STAGE_ATTACH_NEW,
                node_id=new_node,
                required_evidence={"controller_publish": None},
                required_token=plan.fencing_token,
                rollback_point=True,
                description="ControllerPublish 到新节点，分配新 fencing token",
            ),
            Stage(
                stage_id="stage-new",
                kind=STAGE_STAGE_NEW,
                node_id=new_node,
                required_evidence={"node_stage": new_node},
                required_token=plan.fencing_token,
                description="新节点 NodeStage，证据必须携带新 fencing token",
            ),
        ]

    def _persist(self, plan):
        self.plan_store.save(plan.to_dict())

    def _next_seq(self):
        existing = self.op_log.read_all()
        if not existing:
            return 1
        return max(r.get("seq", 0) for r in existing) + 1
