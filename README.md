# Flink 高难度测试用例集

本项目包含一组针对 Apache Flink 的高难度测试用例，专门测试 Job failover、TaskExecutor 异常断连、checkpoint 和动态资源变化等复杂场景。

## 文件清单

1. **Flink_Test_Coverage_Analysis.md** - 测试覆盖分析文档
   - 现有测试覆盖情况分析
   - 薄弱环节识别
   - 测试设计目标说明

2. **MultiJobConcurrentFailoverTest.java** - 多 Job 并发 failover + checkpoint 测试
   - 验证多 Job 并发运行时的资源隔离
   - 测试任务失败和独立 failover
   - 确保 checkpoint 回退和状态一致性

3. **TaskExecutorDisconnectSlotRecoveryTest.java** - TaskExecutor 异常断连 + slot 回收测试
   - 验证调度器正确检测 TaskExecutor 断连
   - 测试 ExecutionVertex 状态更新
   - 确保 slot 正确回收和重新分配

4. **DynamicResourceChangeTest.java** - 动态资源变化场景测试
   - 验证动态扩缩容（增加/减少任务）
   - 测试状态一致性保持
   - 验证动态操作期间的 failover 行为

5. **CombinedExceptionScenarioTest.java** - 组合异常场景测试
   - 同时触发任务失败、checkpoint 超时、TaskExecutor 断连
   - 验证复杂异常情况下的系统行为
   - 确保最终作业稳定性和状态一致性

## 测试设计目标

### ExecutionGraph 状态流转完整性
- 覆盖所有状态转换路径
- 包括动态任务调整场景
- 验证异常情况下的状态一致性

### Scheduler 调度正确性
- 任务部署、failover 和动态扩缩容
- 多 Job 并发调度隔离
- 资源分配公平性

### SlotManager Slot 管理
- Slot 分配、释放与隔离
- TaskExecutor 断连后的 Slot 回收
- 动态 Slot 调整

### JobMaster failover 与 Checkpoint 恢复一致性
- 多种 failover 场景的 Checkpoint 恢复
- 状态一致性保证
- 资源恢复正确性

## 使用方法

### 将测试添加到 Flink 项目

将这些 Java 测试文件放置到 Flink 源代码树的以下位置：

```
flink-runtime/src/test/java/org/apache/flink/runtime/scheduler/
```

### 运行测试

使用 Maven 运行测试：

```bash
# 运行单个测试
mvn test -Dtest=MultiJobConcurrentFailoverTest -pl flink-runtime

# 运行所有相关测试
mvn test -Dtest="*Failover*Test,*Disconnect*Test,*Dynamic*Test,*Combined*Test" -pl flink-runtime

# 运行测试并生成报告
mvn test -Dtest=MultiJobConcurrentFailoverTest -pl flink-runtime -Djacoco.skip=false
```

### 测试要求

- Java 8 或更高版本
- Maven 3.6+
- 足够的内存（建议至少 4GB）
- 网络访问权限（用于下载依赖）

## 测试场景详细说明

### 1. 多 Job 并发 failover + checkpoint

**场景**：
- 同时启动 3 个流处理 Job
- 每个 Job 有 2 个并发任务
- 触发定期 checkpoint
- 在 checkpoint 进行中同时让每个 Job 的部分任务失败

**验证点**：
- 每个 Job 独立执行 failover
- Checkpoint 正确回退到最近完成的状态
- Slot 资源被正确隔离和分配
- 所有 Job 最终都能恢复正常运行

### 2. TaskExecutor 异常断连 + slot 回收

**场景**：
- 启动 Job 并让任务运行在多个 TaskExecutor 上
- 模拟网络抖动或 TaskExecutor 进程崩溃
- 包括多次断连和重连的测试

**验证点**：
- 调度器正确检测 TaskExecutor 断连
- 相关 ExecutionVertex 状态正确更新
- Slot 被正确回收并标记为可用
- 任务能够在其他可用的 Slot 上重新部署

### 3. 动态资源变化场景

**场景**：
- 启动 Job 并正常运行
- 执行动态增加并行度（从 2 增加到 4）
- 执行动态减少并行度（从 4 减少到 2）
- 在动态操作期间触发 failover

**验证点**：
- 新任务被正确调度
- 状态一致性保持
- 多余任务被优雅停止
- Failover 后状态和调度正确性

### 4. 组合异常场景

**场景**：
- 启动有状态的流处理 Job
- 同时触发：任务执行失败、checkpoint 超时、TaskExecutor 断连
- 多轮次的组合故障测试

**验证点**：
- ExecutionGraph 正确处理所有异常
- 调度器能够正确协调恢复
- Slot 正确回收并重新分配
- Job 能够从最近完成的 Checkpoint 恢复
- 最终 Job 能稳定运行

## 预期输出

### 日志信息
所有测试都包含详细的日志记录，包括：
- Job 状态变化
- Task 执行状态
- Checkpoint 事件
- Failover 计数
- Slot 分配情况

### 断言验证
- Job 最终成功完成或稳定运行
- 状态一致性检查
- 资源正确释放
- 多次重复执行的稳定性

## 可扩展性

这些测试可以进一步扩展以覆盖更多场景：
- 不同的调度器类型（Default、Adaptive）
- 不同的重启策略
- 不同的状态后端（Memory、RocksDB）
- 高可用性配置
- 更大规模的集群测试

## 注意事项

1. 这些测试是高难度测试，运行时间可能较长
2. 确保有足够的系统资源
3. 部分测试涉及网络和进程管理，需要相应的权限
4. 建议在隔离的测试环境中运行
