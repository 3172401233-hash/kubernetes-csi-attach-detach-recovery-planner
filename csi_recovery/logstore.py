"""持久化操作日志与计划状态存储。

操作日志为 JSONL 追加写，模拟控制面/节点 agent 上报的
不可变操作记录；计划状态为单个 JSON 文件，支持崩溃后
重放日志恢复中间态。
"""

import json
import os
from typing import Dict, Iterable, List, Optional


class OperationLog:
    """JSONL 操作日志。

    每条记录至少包含：
      seq       全局单调序号（写入方分配）
      kind      记录类型：controller_publish / controller_unpublish /
                node_stage / node_unstage / mount / unmount /
                fence / fault / stage_transition
      volume_id 卷 ID
      node_id   产生证据的节点
      token     该操作携带的 fencing token
      stage_id  该证据对应的计划阶段（可为空）
    """

    def __init__(self, path: str):
        self.path = path

    def append(self, record: Dict) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, sort_keys=True))
            fh.write("\n")

    def extend(self, records: Iterable[Dict]) -> None:
        for record in records:
            self.append(record)

    def read_all(self) -> List[Dict]:
        if not os.path.exists(self.path):
            return []
        records = []
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
        return records

    def replay(self, volume_id: Optional[str] = None) -> List[Dict]:
        """按 seq 重放日志，可选按卷过滤。乱序写入也能得到确定顺序。"""
        records = self.read_all()
        if volume_id is not None:
            # 全局记录（fence / fault，volume_id 为空）对所有卷可见
            records = [
                r
                for r in records
                if r.get("volume_id") in (volume_id, "", None)
            ]
        return sorted(records, key=lambda r: r.get("seq", 0))


class PlanStore:
    """计划中间态的持久化，保证部分失败后可以从断点恢复。"""

    def __init__(self, path: str):
        self.path = path

    def save(self, state: Dict) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(state, fh, indent=2, sort_keys=True)
        os.replace(tmp_path, self.path)

    def load(self) -> Optional[Dict]:
        if not os.path.exists(self.path):
            return None
        with open(self.path, "r", encoding="utf-8") as fh:
            return json.load(fh)
