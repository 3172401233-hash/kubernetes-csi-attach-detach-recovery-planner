"""CSI attach/detach 恢复规划与节点证据对账。

纯离线控制面组件：不连接 Kubernetes API，也不执行真实的
ControllerPublish/NodeStage 调用，只对输入快照做规划、
对持久化操作日志做对账，并输出安全报告。
"""

from .models import (
    VolumeAttachment,
    Pod,
    Node,
    ControllerPublishRecord,
    NodeStageRecord,
    MountPoint,
    FencingRecord,
    FaultEvent,
    ClusterSnapshot,
)
from .planner import Planner, Plan, Stage
from .reconciler import Reconciler
from .report import SafetyReport
from .ingest import ingest_snapshot

__all__ = [
    "VolumeAttachment",
    "Pod",
    "Node",
    "ControllerPublishRecord",
    "NodeStageRecord",
    "MountPoint",
    "FencingRecord",
    "FaultEvent",
    "ClusterSnapshot",
    "Planner",
    "Plan",
    "Stage",
    "Reconciler",
    "SafetyReport",
    "ingest_snapshot",
]
