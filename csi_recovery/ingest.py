"""把集群快照转换为操作日志记录。

规划器/对账器只读持久化日志；该模块负责把一次性输入快照
（ControllerPublish、NodeStage、挂载点、fencing、故障事件）
翻译成日志记录追加进去，保证崩溃重放与首次规划走同一条路径。
"""

from .logstore import OperationLog
from .models import ClusterSnapshot


def ingest_snapshot(snapshot, op_log, seq_start=1):
    # type: (ClusterSnapshot, OperationLog, int) -> int
    """把快照写入操作日志，返回下一个可用 seq。"""
    seq = seq_start

    def next_seq():
        nonlocal seq
        current = seq
        seq += 1
        return current

    for pub in snapshot.controller_publishes:
        op_log.append(
            {
                "seq": next_seq(),
                "kind": "controller_publish"
                if pub.op == "publish"
                else "controller_unpublish",
                "volume_id": pub.volume_id,
                "node_id": pub.node_id,
                "token": pub.fencing_token,
                "stage_id": "",
            }
        )
    for staged in snapshot.node_stages:
        op_log.append(
            {
                "seq": next_seq(),
                "kind": "node_stage" if staged.op == "stage" else "node_unstage",
                "volume_id": staged.volume_id,
                "node_id": staged.node_id,
                "token": staged.fencing_token,
                "stage_id": "",
            }
        )
    for mount in snapshot.mount_points:
        op_log.append(
            {
                "seq": next_seq(),
                "kind": "mount",
                "volume_id": mount.volume_id,
                "node_id": mount.node_id,
                "token": 0,
                "stage_id": "",
                "mount_path": mount.mount_path,
            }
        )
    for fence in snapshot.fencing:
        op_log.append(
            {
                "seq": next_seq(),
                "kind": "fence",
                "volume_id": "",
                "node_id": fence.node_id,
                "token": fence.token,
                "stage_id": "fence-old",
                "reason": fence.reason,
            }
        )
    for fault in snapshot.faults:
        op_log.append(
            {
                "seq": next_seq(),
                "kind": "fault",
                "volume_id": "",
                "node_id": fault.node_id,
                "token": 0,
                "stage_id": "",
                "fault": fault.fault_type,
                "detail": fault.detail,
            }
        )
    return seq
