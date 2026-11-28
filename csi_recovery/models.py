"""输入模型：VolumeAttachment、Pod、节点、CSI 调用记录、挂载点、fencing 与故障事件。

所有模型都是不可变快照数据，规划器不修改它们，只读取。
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


# 节点状态
NODE_READY = "Ready"
NODE_NOT_READY = "NotReady"
NODE_UNKNOWN = "Unknown"

# 故障事件类型
FAULT_NODE_DOWN = "node_down"
FAULT_NODE_RECOVERED = "node_recovered"
FAULT_NETWORK_PARTITION = "network_partition"
FAULT_CONTROLLER_RESTART = "controller_restart"


@dataclass(frozen=True)
class VolumeAttachment:
    """对应 K8s VolumeAttachment 对象：控制面期望的 attach 目标。"""

    name: str
    volume_id: str
    node_id: str
    # 控制面记录的 attach 状态：attached / attaching / detaching / detached
    state: str = "attaching"
    # 每次重新 attach 递增的代际号，用于识别过期对象
    generation: int = 1


@dataclass(frozen=True)
class Pod:
    pod_id: str
    node_id: str
    volume_ids: Tuple[str, ...] = ()
    # running / pending / succeeded / failed / unknown
    phase: str = "running"


@dataclass(frozen=True)
class Node:
    node_id: str
    status: str = NODE_READY
    # 是否已被外部 fencing（电源隔离/存储隔离）
    fenced: bool = False

    @property
    def reachable(self) -> bool:
        return self.status == NODE_READY and not self.fenced


@dataclass(frozen=True)
class ControllerPublishRecord:
    """ControllerPublishVolume 的持久化记录（控制面 -> 存储后端）。"""

    volume_id: str
    node_id: str
    # 单调递增的 fencing token，由控制面在每次 publish 时分配
    fencing_token: int
    # 操作序号，用于日志重放时定序
    seq: int = 0
    # publish / unpublish
    op: str = "publish"


@dataclass(frozen=True)
class NodeStageRecord:
    """NodeStageVolume / NodeUnstageVolume 的节点侧记录。"""

    volume_id: str
    node_id: str
    fencing_token: int
    seq: int = 0
    # stage / unstage
    op: str = "stage"


@dataclass(frozen=True)
class MountPoint:
    """节点上观察到的真实挂载点（节点证据的一种）。"""

    volume_id: str
    node_id: str
    mount_path: str
    device_path: str = ""


@dataclass(frozen=True)
class FencingRecord:
    """对节点执行的 fencing 记录。token 之后的旧 token 操作一律视为晚到。"""

    node_id: str
    token: int
    reason: str = ""


@dataclass(frozen=True)
class FaultEvent:
    fault_type: str
    node_id: str = ""
    # 事件序号，用于日志重放定序
    seq: int = 0
    detail: str = ""


@dataclass(frozen=True)
class ClusterSnapshot:
    """一次规划所需的全部输入快照。"""

    attachments: Tuple[VolumeAttachment, ...] = ()
    pods: Tuple[Pod, ...] = ()
    nodes: Tuple[Node, ...] = ()
    controller_publishes: Tuple[ControllerPublishRecord, ...] = ()
    node_stages: Tuple[NodeStageRecord, ...] = ()
    mount_points: Tuple[MountPoint, ...] = ()
    fencing: Tuple[FencingRecord, ...] = ()
    faults: Tuple[FaultEvent, ...] = ()

    def node(self, node_id: str) -> Optional[Node]:
        for n in self.nodes:
            if n.node_id == node_id:
                return n
        return None

    def attachments_for(self, volume_id: str) -> List[VolumeAttachment]:
        return [a for a in self.attachments if a.volume_id == volume_id]

    def mounts_on(self, node_id: str, volume_id: str) -> List[MountPoint]:
        return [
            m
            for m in self.mount_points
            if m.node_id == node_id and m.volume_id == volume_id
        ]

    def fencing_token_for(self, node_id: str) -> int:
        """节点当前生效的 fencing token，无记录时为 0。"""
        tokens = [f.token for f in self.fencing if f.node_id == node_id]
        return max(tokens) if tokens else 0

    def latest_publish(self, volume_id: str) -> Optional[ControllerPublishRecord]:
        pubs = [p for p in self.controller_publishes if p.volume_id == volume_id]
        if not pubs:
            return None
        return max(pubs, key=lambda p: (p.seq, p.fencing_token))

    def faults_for(self, node_id: str) -> List[FaultEvent]:
        return [f for f in self.faults if f.node_id == node_id]
