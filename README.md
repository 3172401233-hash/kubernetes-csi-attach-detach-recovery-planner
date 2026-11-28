# kubernetes-csi-attach-detach-recovery-planner

规划 CSI attach/detach、节点证据对账和故障恢复。

针对的场景：Pod 迁移后，Controller 认为卷已经 detach，但旧节点上仍有
挂载残留；此时新节点申请 attach 就会形成双写。本项目提供两个离线组件：

- **控制面规划器**（`csi_recovery/planner.py`）：输入 VolumeAttachment、
  Pod、节点、ControllerPublish、NodeStage、挂载点、fencing 和故障事件
  快照，为卷生成 `fence-old -> detach-old -> attach-new -> stage-new ->
  verify` 阶段计划，并把中间态持久化，部分失败后可从断点恢复。
- **节点证据对账器**（`csi_recovery/reconciler.py`）：重放持久化操作日志
  （JSONL），判断计划的每个阶段是否已有真实节点证据，而不是仅凭控制面
  记录放行。

## 安全规则

- **detach 必须包含卸载证据**：仅有 ControllerUnpublish 记录不足以完成
  detach；必须同时拿到旧节点的 `unmount` + `node_unstage` 证据，否则
  detach 阻塞，下游 attach 一律不放行。
- **晚到操作不能覆盖新 attach**：每次新 attach 分配单调递增的 fencing
  token；新 attach 生效之后到达的、携带更小 token 的旧节点
  publish/stage/mount 记录一律拒绝。
- **故障恢复使证据过期**：节点 `node_recovered` 事件之后，恢复前采集的
  节点证据视为过期，必须重新采集。
- **部分失败保留可恢复中间态**：计划状态持久化在 `PlanStore`，操作记录
  追加在 `OperationLog`，崩溃后 `Planner.resume()` 恢复断点；
  `detach-old` / `attach-new` 是安全回滚点。

## 输出

`SafetyReport`（`csi_recovery/report.py`）汇总：

- `safe_node`：当前唯一允许写入该卷的节点；存在双写风险时为 `None`
- `blocked_stages`：被阻塞的阶段及原因
- `rollback_points`：可安全回滚到的阶段
- `evidence_to_recollection`：需要重新采集的节点证据（节点 + 证据类型）

## 不连接 Kubernetes

本项目是**纯离线**组件：不创建 Kubernetes client、不读写任何 API
对象、不执行真实的 ControllerPublish/NodeStage 调用。所有输入都是
内存中的快照 dataclass，所有持久化都是本地 JSONL/JSON 文件，可以
在单测和仿真环境中确定性地重放故障序列。

## 运行

兼容 Python 3.8.2+，仅使用标准库。

```bash
python -m unittest        # 运行全部测试
python examples/run_demo.py   # 离线演示一次完整迁移对账
```

## 测试覆盖

- `tests/test_stale_mount.py`：旧挂载残留——控制面已 unpublish 但旧节点
  仍有挂载点，新 attach 必须阻塞直到卸载证据齐备
- `tests/test_concurrent_migration.py`：并发迁移——旧节点晚到操作被拒绝、
  fencing token 单调递增、fencing 失效时无安全节点
- `tests/test_node_recovery.py`：节点恢复——恢复前的证据过期、重新采集
  后计划从断点继续
- `tests/test_log_replay.py`：操作日志重放——乱序写入定序、崩溃恢复
  中间态、部分失败后的回滚点

## 目录结构

```
csi_recovery/
  models.py      输入快照模型（VolumeAttachment/Pod/Node/挂载点/fencing/故障）
  logstore.py    JSONL 操作日志 + 计划状态持久化
  ingest.py      快照 -> 操作日志的转换
  planner.py     阶段规划、fencing token、回滚、断点恢复
  reconciler.py  日志重放、晚到拒绝、证据过期、阶段对账
  report.py      安全报告（safe_node / 阻塞阶段 / 回滚点 / 待重采证据）
examples/run_demo.py  离线演示
tests/                unittest 测试
```
