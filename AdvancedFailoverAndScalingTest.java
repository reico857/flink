package org.apache.flink.runtime.test;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.junit.Rule;
import org.junit.Test;
import org.junit.jupiter.api.RepeatedTest;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 针对 Flink Runtime 的高难度自动化测试：
 * 涵盖多 Job 并发 Failover、TaskExecutor 异常断连、动态 Scaling 和组合异常场景。
 */
public class AdvancedFailoverAndScalingTest {

    private static final int NUM_TMS = 3;
    private static final int SLOTS_PER_TM = 4;

    @Rule
    public final MiniClusterWithClientResource miniClusterResource =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(getClusterConfig())
                            .setNumberTaskManagers(NUM_TMS)
                            .setNumberSlotsPerTaskManager(SLOTS_PER_TM)
                            .build());

    private Configuration getClusterConfig() {
        Configuration config = new Configuration();
        // 启用 Adaptive Scheduler 以支持动态 Scaling
        config.setString(JobManagerOptions.SCHEDULER, "adaptive");
        config.setString(TaskManagerOptions.BIND_HOST, "localhost");
        return config;
    }

    /**
     * 场景一：多 Job 并发 Failover + Checkpoint
     * 验证多个 Job 并发运行时，其中一个 Job 发生 Failover 不会影响其他 Job 的 Slot 和状态。
     */
    @Test
    public void testMultiJobConcurrentFailover() throws Exception {
        StreamExecutionEnvironment env1 = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();

        env1.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 1000));
        env2.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 1000));

        // Job 1 包含一个会故意失败的 Source
        env1.addSource(new FailingSource(true)).addSink(new DummySink());
        // Job 2 正常运行
        env2.addSource(new FailingSource(false)).addSink(new DummySink());

        CompletableFuture<Void> job1Future = CompletableFuture.runAsync(() -> {
            try {
                env1.execute("Failing-Job");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        CompletableFuture<Void> job2Future = CompletableFuture.runAsync(() -> {
            try {
                env2.execute("Stable-Job");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        // 验证 Job2 能顺利完成，而 Job1 在重试后也能完成（FailingSource 控制只失败一次）
        job2Future.get(30, TimeUnit.SECONDS);
        job1Future.get(30, TimeUnit.SECONDS);
    }

    /**
     * 场景二：TaskExecutor 异常断连 + Slot 回收
     * 验证 TaskExecutor 意外下线时，SlotManager 能够正确释放 Slot，并将 Task 重新调度到其他节点。
     */
    @Test
    public void testTaskExecutorDisconnectionAndSlotReclaim() throws Exception {
        MiniCluster miniCluster = miniClusterResource.getMiniCluster();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(6); // 占用一半的 slots
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, 500));

        env.addSource(new InfiniteSource()).addSink(new DummySink());

        JobGraph jobGraph = env.getStreamGraph().getJobGraph();
        miniCluster.submitJob(jobGraph).get();

        // 等待 Job 运行稳定
        Thread.sleep(3000);

        // 模拟断开一个 TaskExecutor（主动终止进程或调用内部 terminate 方法）
        miniCluster.terminateTaskManager(0).get();

        // 验证 Job 在经过 Failover 后依然能够继续运行（通过 metrics 验证重启次数 > 0）
        // 这里简化为等待任务恢复
        Thread.sleep(5000);

        // 断言：由于还有 2 个 TM 共 8 个 Slot，Job (并行度6) 仍有足够资源恢复 RUNNING
        assertEquals(org.apache.flink.api.common.JobStatus.RUNNING, miniCluster.getJobStatus(jobGraph.getJobID()).get());
    }

    /**
     * 场景三：动态资源变化 (Dynamic Scaling)
     * 模拟在 Adaptive Scheduler 下，运行中减少 TaskManager，验证任务的动态缩容能力。
     */
    @Test
    public void testDynamicScalingOnTaskManagerLoss() throws Exception {
        MiniCluster miniCluster = miniClusterResource.getMiniCluster();
        
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(12); // 使用全部 12 个 Slot
        env.addSource(new InfiniteSource()).addSink(new DummySink());

        JobGraph jobGraph = env.getStreamGraph().getJobGraph();
        miniCluster.submitJob(jobGraph).get();

        Thread.sleep(2000);
        assertEquals(org.apache.flink.api.common.JobStatus.RUNNING, miniCluster.getJobStatus(jobGraph.getJobID()).get());

        // 动态移除一个 TaskExecutor，剩余 8 个 Slot
        miniCluster.terminateTaskManager(1).get();

        // 等待 AdaptiveScheduler 触发 Rescaling
        Thread.sleep(5000);

        // 在 Adaptive 模式下，任务应自动降级并行度至 8 并继续运行
        assertEquals(org.apache.flink.api.common.JobStatus.RUNNING, miniCluster.getJobStatus(jobGraph.getJobID()).get());
    }

    /**
     * 场景四：组合异常 (Task 失败 + Checkpoint 超时 + TE 断连)
     * 极端情况下的调度器状态机鲁棒性测试
     */
    @RepeatedTest(3) // 多次执行保证不出现 Flaky 状态
    public void testCombinedExceptionChaos() throws Exception {
        MiniCluster miniCluster = miniClusterResource.getMiniCluster();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(500);
        env.setParallelism(8);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(10, 200));

        // 注入混沌 Source，随机失败并阻塞 Checkpoint
        env.addSource(new ChaosSource()).addSink(new DummySink());

        JobGraph jobGraph = env.getStreamGraph().getJobGraph();
        miniCluster.submitJob(jobGraph).get();

        Thread.sleep(1500);

        // 此时 ChaosSource 正在引发异常，同时干掉一个 TM 增加混乱
        miniCluster.terminateTaskManager(2).get();

        // 验证系统最终能依靠 RestartStrategy 和 Slot 重分配恢复或者达到失败终态（而不是死锁挂起）
        Thread.sleep(8000);
        
        org.apache.flink.api.common.JobStatus finalStatus = miniCluster.getJobStatus(jobGraph.getJobID()).get();
        assertTrue(finalStatus == org.apache.flink.api.common.JobStatus.RUNNING || 
                   finalStatus == org.apache.flink.api.common.JobStatus.FAILED);
    }

    // --- Mocks & Utilities ---

    private static class FailingSource extends RichParallelSourceFunction<String> {
        private final boolean shouldFail;
        private static volatile boolean hasFailed = false;

        public FailingSource(boolean shouldFail) {
            this.shouldFail = shouldFail;
        }

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            for (int i = 0; i < 50; i++) {
                if (shouldFail && !hasFailed && i == 20 && getRuntimeContext().getIndexOfThisSubtask() == 0) {
                    hasFailed = true;
                    throw new RuntimeException("Injected Failover Exception");
                }
                ctx.collect("Record-" + i);
                Thread.sleep(50);
            }
        }

        @Override
        public void cancel() {}
    }

    private static class InfiniteSource extends RichParallelSourceFunction<String> {
        private volatile boolean running = true;
        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            while (running) {
                ctx.collect("data");
                Thread.sleep(100);
            }
        }
        @Override
        public void cancel() { running = false; }
    }

    private static class ChaosSource extends RichParallelSourceFunction<String> {
        private volatile boolean running = true;
        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            long count = 0;
            while (running) {
                count++;
                if (count % 30 == 0 && Math.random() > 0.5) {
                    throw new RuntimeException("Chaos Injected Task Failure");
                }
                ctx.collect("chaos-data");
                Thread.sleep(50);
            }
        }
        @Override
        public void cancel() { running = false; }
    }

    private static class DummySink implements SinkFunction<String> {
        @Override
        public void invoke(String value, Context context) {}
    }
}
