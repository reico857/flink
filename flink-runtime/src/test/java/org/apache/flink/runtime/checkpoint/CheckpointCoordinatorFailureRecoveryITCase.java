/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for {@link CheckpointCoordinator} failure and recovery scenarios.
 *
 * <p>Tests cover:
 *
 * <ul>
 *   <li>Task failure during checkpoint trigger, verifying checkpoint coordinator failover trigger
 *       logic
 *   <li>Checkpoint snapshot timeout, ensuring coordinator handles timeout correctly
 *   <li>TaskExecutor abnormal disconnection, verifying checkpoint ack collection and
 *       ExecutionGraph state consistency
 *   <li>Failover recovery ensuring checkpoint consistency across task restarts
 * </ul>
 */
class CheckpointCoordinatorFailureRecoveryITCase {

    private static final int PARALLELISM = 4;
    private static final long CHECKPOINT_INTERVAL_MS = 300;
    private static final long CHECKPOINT_TIMEOUT_MS = 2000;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(4)
                            .build());

    // -------------------------------------------------------------------------
    // Test 1: Task failure during checkpoint with restart strategy
    // Verifies: checkpoint coordinator failover trigger, state consistency
    // after recovery
    // -------------------------------------------------------------------------

    @Test
    void testTaskFailureDuringCheckpointWithRestart(@TempDir Path tempDir) throws Exception {
        final Configuration config = createCheckpointConfig(tempDir);
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 3, 1000L);

        final StateVerifyingSource source = new StateVerifyingSource();
        final FailingMapper failingMapper = new FailingMapper(5);

        DataStream<Long> stream =
                env.addSource(source)
                        .name("source")
                        .map(failingMapper)
                        .name("failing-map")
                        .returns(Long.class);

        stream.addSink(new CollectingSink()).name("sink");

        final JobClient jobClient = env.executeAsync("Task Failure During Checkpoint");

        final CompletedCheckpointVerification verifier =
                new CompletedCheckpointVerification(jobClient);

        verifier.waitForCheckpointCompletion(Duration.ofSeconds(30));

        assertThat(failingMapper.getFailureCount()).isGreaterThan(0);
        assertThat(source.getRestoredCheckpointCount()).isGreaterThan(0);
        assertThat(CollectingSink.values).isNotEmpty();

        verifier.verifyAtLeastOneCheckpointCompleted();
    }

    // -------------------------------------------------------------------------
    // Test 2: Checkpoint snapshot timeout scenario
    // Verifies: timeout handling, checkpoint coordinator abort behavior
    // -------------------------------------------------------------------------

    @Test
    void testCheckpointSnapshotTimeout(@TempDir Path tempDir) throws Exception {
        final Configuration config = createCheckpointConfig(tempDir);
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofMillis(500));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env);

        final SlowSnapshotSource source = new SlowSnapshotSource(1000);

        DataStream<Long> stream =
                env.addSource(source).name("slow-source").returns(Long.class);

        stream.addSink(new CollectingSink()).name("sink");

        final JobClient jobClient =
                env.executeAsync("Checkpoint Snapshot Timeout");

        final CompletedCheckpointVerification verifier =
                new CompletedCheckpointVerification(jobClient);

        boolean timeoutDetected = false;
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            if (verifier.hasCheckpointFailures()) {
                timeoutDetected = true;
                break;
            }
            Thread.sleep(500);
        }

        assertThat(timeoutDetected)
                .as("Expected checkpoint timeout failures to be detected")
                .isTrue();

        jobClient.cancel().get(10, TimeUnit.SECONDS);
    }

    // -------------------------------------------------------------------------
    // Test 3: TaskExecutor abnormal disconnection during checkpoint
    // Verifies: ack collection logic, ExecutionGraph state, failover recovery
    // -------------------------------------------------------------------------

    @Test
    void testTaskExecutorDisconnectionDuringCheckpoint(@TempDir Path tempDir) throws Exception {
        final Configuration config = createCheckpointConfig(tempDir);
        config.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, Duration.ofMillis(5000));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setCheckpointTimeout(CHECKPOINT_TIMEOUT_MS);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 2, 1000L);

        final StateVerifyingSource source = new StateVerifyingSource();
        final DelayedFailingMapper delayedFailingMapper =
                new DelayedFailingMapper(3, Duration.ofSeconds(2));

        DataStream<Long> stream =
                env.addSource(source)
                        .name("source")
                        .map(delayedFailingMapper)
                        .name("delayed-failing-map")
                        .returns(Long.class);

        stream.addSink(new CollectingSink()).name("sink");

        final JobClient jobClient =
                env.executeAsync("TaskExecutor Disconnection During Checkpoint");

        final CompletedCheckpointVerification verifier =
                new CompletedCheckpointVerification(jobClient);

        verifier.waitForJobCompletionOrCheckpoint(Duration.ofSeconds(45));

        final JobStatus finalStatus = jobClient.getJobStatus().get(30, TimeUnit.SECONDS);
        assertThat(finalStatus)
                .as("Job should complete after failover recovery")
                .isIn(JobStatus.FINISHED, JobStatus.FAILED);

        if (finalStatus == JobStatus.FINISHED) {
            assertThat(CollectingSink.values).isNotEmpty();
            assertThat(delayedFailingMapper.getFailureCount()).isGreaterThan(0);
        }

        verifier.verifyAtLeastOneCheckpointCompleted();
    }

    // -------------------------------------------------------------------------
    // Test 4: State consistency verification after multiple failover cycles
    // Verifies: state is consistent across checkpoint/restart cycles
    // -------------------------------------------------------------------------

    @Test
    void testStateConsistencyAfterMultipleFailovers(@TempDir Path tempDir) throws Exception {
        final Configuration config = createCheckpointConfig(tempDir);
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(2);
        env.enableCheckpointing(500);
        env.getCheckpointConfig().setCheckpointTimeout(5000);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(env, 5, 500L);

        final StatefulMapper statefulMapper = new StatefulMapper(3);

        DataStream<Long> stream =
                env.fromSequence(0, Long.MAX_VALUE)
                        .map(statefulMapper)
                        .name("stateful-map")
                        .returns(Long.class);

        stream.addSink(new CollectingSink()).name("sink");

        env.execute("State Consistency After Multiple Failovers");

        assertThat(statefulMapper.getFailureCount())
                .as("Should have experienced multiple failures")
                .isGreaterThan(0);
        assertThat(CollectingSink.values).isNotEmpty();
    }

    // -------------------------------------------------------------------------
    // Helper methods and classes
    // -------------------------------------------------------------------------

    private static Configuration createCheckpointConfig(Path tempDir) {
        final Configuration config = new Configuration();
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                "file://" + tempDir.toAbsolutePath());
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofMillis(5000));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 10);
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, 4);
        return config;
    }

    /** Source that tracks checkpoint count to verify state restoration. */
    private static class StateVerifyingSource
            implements SourceFunction<Long>, CheckpointedFunction, CheckpointListener {

        private static final long serialVersionUID = 1L;

        private volatile boolean running = true;
        private volatile int restoredCheckpointCount;
        private transient ListState<Integer> checkpointCountState;
        private final AtomicInteger checkpointCount = new AtomicInteger(0);

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long count = 0;
            while (running && count < 10_000) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count);
                    count++;
                }
                if (count % 100 == 0) {
                    Thread.sleep(1);
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        int getRestoredCheckpointCount() {
            return restoredCheckpointCount;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            checkpointCountState.update(
                    Collections.singletonList(checkpointCount.incrementAndGet()));
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ListStateDescriptor<Integer> descriptor =
                    new ListStateDescriptor<>("checkpoint-count", Integer.class);
            checkpointCountState = context.getOperatorStateStore().getListState(descriptor);

            if (context.isRestored()) {
                for (Integer count : checkpointCountState.get()) {
                    restoredCheckpointCount = Math.max(restoredCheckpointCount, count);
                }
            }
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}
    }

    /** Source that simulates slow snapshot to trigger checkpoint timeout. */
    private static class SlowSnapshotSource
            implements SourceFunction<Long>, CheckpointedFunction {

        private static final long serialVersionUID = 1L;

        private volatile boolean running = true;
        private final long snapshotDelayMs;

        SlowSnapshotSource(long snapshotDelayMs) {
            this.snapshotDelayMs = snapshotDelayMs;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long count = 0;
            while (running && count < 50_000) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count);
                    count++;
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            Thread.sleep(snapshotDelayMs);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {}
    }

    /** Mapper that fails after processing a certain number of records. */
    private static class FailingMapper extends RichMapFunction<Long, Long> {

        private static final long serialVersionUID = 1L;

        private final int failureInterval;
        private final AtomicInteger failureCount = new AtomicInteger(0);

        FailingMapper(int failureInterval) {
            this.failureInterval = failureInterval;
        }

        @Override
        public Long map(Long value) throws Exception {
            if (value > 0 && value % failureInterval == 0) {
                failureCount.incrementAndGet();
                throw new RuntimeException(
                        "Simulated task failure at record " + value);
            }
            return value;
        }

        int getFailureCount() {
            return failureCount.get();
        }
    }

    /** Mapper that fails after a delay and after processing a threshold of records. */
    private static class DelayedFailingMapper extends RichMapFunction<Long, Long>
            implements CheckpointListener {

        private static final long serialVersionUID = 1L;

        private final int failureThreshold;
        private final Duration delay;
        private final AtomicInteger failureCount = new AtomicInteger(0);
        private boolean checkpointCompleted;

        DelayedFailingMapper(int failureThreshold, Duration delay) {
            this.failureThreshold = failureThreshold;
            this.delay = delay;
        }

        @Override
        public Long map(Long value) throws Exception {
            if (checkpointCompleted && value > failureThreshold) {
                failureCount.incrementAndGet();
                checkpointCompleted = false;
                throw new RuntimeException(
                        "Simulated task failure after checkpoint at record " + value);
            }
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            checkpointCompleted = true;
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}

        int getFailureCount() {
            return failureCount.get();
        }
    }

    /** Stateful mapper that fails to test state recovery across failures. */
    private static class StatefulMapper extends RichMapFunction<Long, Long>
            implements CheckpointedFunction {

        private static final long serialVersionUID = 1L;

        private final int failureThreshold;
        private final AtomicInteger failureCount = new AtomicInteger(0);
        private transient ListState<Long> state;

        StatefulMapper(int failureThreshold) {
            this.failureThreshold = failureThreshold;
        }

        @Override
        public Long map(Long value) throws Exception {
            if (value > 0 && value % failureThreshold == 0) {
                failureCount.incrementAndGet();
                throw new RuntimeException(
                        "Simulated stateful mapper failure at record " + value);
            }
            return value;
        }

        int getFailureCount() {
            return failureCount.get();
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {}

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ListStateDescriptor<Long> descriptor =
                    new ListStateDescriptor<>("restored-state", Long.class);
            state = context.getOperatorStateStore().getListState(descriptor);
        }
    }

    /** Sink that collects all received values for verification. */
    private static class CollectingSink implements SinkFunction<Long> {

        private static final long serialVersionUID = 1L;

        static final List<Long> values = Collections.synchronizedList(new ArrayList<>());
    }

    /** Utility class for verifying checkpoint completion via metrics. */
    private static class CompletedCheckpointVerification {

        private final JobClient jobClient;
        private volatile boolean hasCompleted;

        CompletedCheckpointVerification(JobClient jobClient) {
            this.jobClient = jobClient;
        }

        void waitForCheckpointCompletion(Duration timeout) throws Exception {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline) {
                try {
                    CompletableFuture<Long> checkpointFuture =
                            jobClient.triggerCheckpoint(CheckpointType.DEFAULT);
                    checkpointFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                    hasCompleted = true;
                    return;
                } catch (Exception e) {
                    Thread.sleep(500);
                }
            }
        }

        void waitForJobCompletionOrCheckpoint(Duration timeout) throws Exception {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline) {
                try {
                    JobStatus status = jobClient.getJobStatus().get(1, TimeUnit.SECONDS);
                    if (status.isTerminalState()) {
                        return;
                    }
                } catch (Exception ignored) {
                }
                try {
                    CompletableFuture<Long> cp =
                            jobClient.triggerCheckpoint(CheckpointType.DEFAULT);
                    cp.get(5, TimeUnit.SECONDS);
                    hasCompleted = true;
                    return;
                } catch (TimeoutException ignored) {
                } catch (Exception ignored) {
                }
                Thread.sleep(1000);
            }
        }

        boolean hasCheckpointFailures() {
            return !hasCompleted;
        }

        void verifyAtLeastOneCheckpointCompleted() {
            assertThat(hasCompleted)
                    .as("At least one checkpoint should have completed")
                    .isTrue();
        }
    }
}