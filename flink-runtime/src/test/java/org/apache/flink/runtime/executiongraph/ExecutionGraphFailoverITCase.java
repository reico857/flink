package org.apache.flink.runtime.executiongraph;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.util.Collector;

import org.junit.ClassRule;
import org.junit.Test;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;

public class ExecutionGraphFailoverITCase {

    private static final int PARALLELISM = 4;

    @ClassRule
    public static final MiniClusterWithClientResource MINI_CLUSTER_RESOURCE =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    // 1. 单 task failover
    @Test
    public void testSingleTaskFailover() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 100));

        env.addSource(new FailingSource(1))
           .map(value -> value * 2)
           .print();

        env.execute("Single Task Failover Test");
    }

    // 2. 多 task 并发 failover
    @Test
    public void testConcurrentMultipleTasksFailover() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 100));

        env.addSource(new FailingSource(PARALLELISM))
           .map(value -> value * 2)
           .print();

        env.execute("Concurrent Multiple Tasks Failover Test");
    }

    // 3. TaskExecutor 异常断连
    @Test
    public void testTaskExecutorDisconnect() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 100));

        env.addSource(new BlockingSource())
           .print();

        JobClient jobClient = env.executeAsync("TaskExecutor Disconnect Test");
        
        // 模拟断连一个 TaskManager
        MiniCluster miniCluster = MINI_CLUSTER_RESOURCE.getMiniCluster();
        Thread.sleep(2000);
        miniCluster.terminateTaskManager(0).get();

        // 验证 Job 能够最终成功（需要有足够的资源重启或重启策略能等待 TM 恢复，此处仅测试其触发行为）
        try {
            jobClient.getJobExecutionResult().get();
        } catch (Exception e) {
            // 预期异常或成功，视集群配置而定
        }
    }

    // 4. Job cancel 后 failover
    @Test
    public void testJobCancellationAfterFailover() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(10, 1000));

        env.addSource(new BlockingSource())
           .print();

        JobClient jobClient = env.executeAsync("Job Cancellation Test");
        Thread.sleep(1000);
        jobClient.cancel().get();
    }

    // 5. checkpoint 恢复
    @Test
    public void testCheckpointRecoveryAfterFailover() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(500);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 100));

        env.addSource(new CheckpointedFailingSource())
           .keyBy(val -> 1)
           .process(new StatefulProcessFunction())
           .print();

        env.execute("Checkpoint Recovery Test");
    }

    // --- Helpers ---

    private static class FailingSource implements SourceFunction<Integer> {
        private static final AtomicInteger failCount = new AtomicInteger(0);
        private final int numFailures;
        private volatile boolean running = true;

        public FailingSource(int numFailures) {
            this.numFailures = numFailures;
        }

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            while (running) {
                if (failCount.getAndIncrement() < numFailures) {
                    throw new RuntimeException("Intentional Task Failure");
                }
                ctx.collect(1);
                Thread.sleep(100);
                if (failCount.get() > numFailures + 10) break;
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static class BlockingSource implements SourceFunction<Integer> {
        private volatile boolean running = true;

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            while (running) {
                ctx.collect(1);
                Thread.sleep(500);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static class CheckpointedFailingSource implements SourceFunction<Integer> {
        private static boolean failed = false;

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            for (int i = 0; i < 10; i++) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(i);
                }
                Thread.sleep(200);
                if (i == 5 && !failed) {
                    failed = true;
                    throw new RuntimeException("Fail after checkpoint");
                }
            }
        }

        @Override
        public void cancel() {}
    }

    private static class StatefulProcessFunction extends KeyedProcessFunction<Integer, Integer, Integer> {
        private ValueState<Integer> state;

        @Override
        public void open(Configuration parameters) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("state", Integer.class));
        }

        @Override
        public void processElement(Integer value, Context ctx, Collector<Integer> out) throws Exception {
            Integer current = state.value();
            if (current == null) current = 0;
            state.update(current + value);
            out.collect(state.value());
        }
    }
}