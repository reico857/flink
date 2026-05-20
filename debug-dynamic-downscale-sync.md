[OPEN] Dynamic downscale scheduler/execution graph state sync investigation

Session ID: dynamic-downscale-sync
Date: 2026-05-20

Problem statement:
- In some concurrent multi-job scenarios, dynamic rescale/downscale can leave Scheduler and ExecutionGraph out of sync.
- Symptoms include incorrect task states, incorrect slot release/allocation, and downstream scheduling stalls.

Initial hypotheses:
1. During dynamic downscale, some removed executions are transitioned in ExecutionGraph without a corresponding Scheduler-side cancellation/deployment reconciliation, leaving stale RUNNING or DEPLOYING state.
2. Slot release on removed/downscaled executions races with failover or retry handling, causing duplicate release or missed release in SlotManager.
3. SchedulerBase keeps pending deployment or resource-assignment bookkeeping for executions that are removed from the ExecutionGraph, so later callbacks mutate stale state.
4. JobMaster/ExecutionVertex acknowledge terminal or deployment events for superseded executions after rescale, re-introducing inconsistent execution state.
5. Multi-job concurrency amplifies ordering issues in slot ownership updates, so one job can observe slots as available/unavailable incorrectly after another job downscales.

Planned evidence collection:
- Inspect dynamic rescale/downscale entry points and state transitions in JobMaster, SchedulerBase, ExecutionGraph, and ExecutionVertex.
- Add targeted instrumentation around execution removal, deployment reconciliation, and slot release paths.
- Reproduce with focused runtime tests/MiniCluster-style tests.
- Implement the smallest fix that preserves failover, checkpointing, and retry semantics.

Evidence gathered:
- AdaptiveScheduler routes task state updates only to the current StateWithExecutionGraph, so updates for attempts from a previous execution graph after a rescale return false.
- DefaultExecutionGraphFactory stops deployment tracking only when terminal state transitions are applied to the owning ExecutionGraph.
- JobMaster heartbeat reconciliation previously used all entries from ExecutionDeploymentTracker as expected deployments, even when the scheduler no longer owned those attempts.
- This can leave stale pending/deployed attempts in the tracker after downscale, causing false missing/unknown deployment reconciliation and subsequent slot/accounting inconsistencies.

Implemented fix:
- Added scheduler-side containsExecution lookup so JobMaster can filter expected deployments to only the current scheduler-owned attempts.
- Pruned stale deployment-tracker entries during heartbeat reconciliation and cleaned up stale task updates that arrive after downscale.
- Added focused regression tests for host lookup and deployment-tracker pruning behavior.
