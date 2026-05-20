/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.messages.webmonitor.ClusterOverview;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.checkpoint.FunctionInitializationContext;
import org.apache.flink.streaming.api.checkpoint.FunctionSnapshotContext;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.legacy.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.RichMapFunction;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class CheckpointCoordinatorExecutionGraphRecoveryITCase {

    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CHECKPOINT_INTERVAL = Duration.ofMinutes(1);
    private static final Duration CHECKPOINT_TIMEOUT = Duration.ofMillis(200);

    private static final ConcurrentHashMap<String, TestController> CONTROLLERS =
            new ConcurrentHashMap<>();

    @AfterEach
    void clearControllers() {
        CONTROLLERS.clear();
    }

    @Test
    void testTaskFailureWithCheckpointTimeoutRestoresConsistentTaskState() throws Exception {
        final String controlId = newControlId();
        final TestController controller = registerController(controlId);

        try (MiniCluster miniCluster = createMiniCluster(2, 1)) {
            miniCluster.start();

            final JobID jobId = submitJob(miniCluster, createJobGraph(controlId, 2));
            waitForRunningJob(miniCluster, jobId);

            triggerCheckpointAndWaitForCompletion(miniCluster, jobId, 1L);

            controller.prepareBlockingSnapshot();
            miniCluster.triggerCheckpoint(jobId, CheckpointType.CHECKPOINT).get();
            assertThat(controller.awaitBlockingSnapshotStarted()).isTrue();

            waitUntil(
                    "checkpoint timeout",
                    () -> getFailedCheckpointCount(miniCluster, jobId) >= 1L);

            controller.failProcessing.set(true);

            waitUntil(
                    "job restore after task failure",
                    () -> hasRestoredCheckpoint(miniCluster, jobId) && allVerticesRunning(miniCluster, jobId));

            assertThat(getCompletedCheckpointCount(miniCluster, jobId)).isEqualTo(1L);
            assertThat(getFailedCheckpointCount(miniCluster, jobId)).isGreaterThanOrEqualTo(1L);
            assertThat(getRestoredCheckpointCount(miniCluster, jobId)).isGreaterThanOrEqualTo(1L);
            assertThat(controller.restoredSubtasks.get()).isGreaterThan(0L);
        }
    }

    @Test
    void testTaskExecutorDisconnectRestoresCheckpointAndTaskState() throws Exception {
        final String controlId = newControlId();
        registerController(controlId);

        try (MiniCluster miniCluster = createMiniCluster(2, 1)) {
            miniCluster.start();

            final JobID jobId = submitJob(miniCluster, createJobGraph(controlId, 2));
            waitForRunningJob(miniCluster, jobId);

            triggerCheckpointAndWaitForCompletion(miniCluster, jobId, 1L);

            miniCluster.terminateTaskManager(0).get();
            miniCluster.startTaskManager();

            waitUntil(
                    "job restore after TaskExecutor disconnect",
                    () -> hasRestoredCheckpoint(miniCluster, jobId) && allVerticesRunning(miniCluster, jobId));

            triggerCheckpointAndWaitForCompletion(miniCluster, jobId, 2L);

            assertThat(getRestoredCheckpointCount(miniCluster, jobId)).isGreaterThanOrEqualTo(1L);
            assertThat(getCompletedCheckpointCount(miniCluster, jobId)).isEqualTo(2L);
        }
    }

    @Test
    void testConcurrentJobsMaintainCheckpointIsolationAndSlotAccounting() throws Exception {
        final String firstControlId = newControlId();
        final String secondControlId = newControlId();
        registerController(firstControlId);
        registerController(secondControlId);

        try (MiniCluster miniCluster = createMiniCluster(2, 2)) {
            miniCluster.start();

            final JobID firstJobId = submitJob(miniCluster, createJobGraph(firstControlId, 2));
            final JobID secondJobId = submitJob(miniCluster, createJobGraph(secondControlId, 2));

            waitForRunningJob(miniCluster, firstJobId);
            waitForRunningJob(miniCluster, secondJobId);

            CompletableFuture.allOf(
                            miniCluster.triggerCheckpoint(firstJobId, CheckpointType.CHECKPOINT),
                            miniCluster.triggerCheckpoint(secondJobId, CheckpointType.CHECKPOINT))
                    .get();

            waitUntil(
                    "first job checkpoint completion",
                    () -> getCompletedCheckpointCount(miniCluster, firstJobId) == 1L);
            waitUntil(
                    "second job checkpoint completion",
                    () -> getCompletedCheckpointCount(miniCluster, secondJobId) == 1L);

            final ClusterOverview clusterOverview = miniCluster.requestClusterOverview().get();
            assertThat(clusterOverview.getNumJobsRunningOrPending()).isEqualTo(2);
            assertThat(clusterOverview.getNumSlotsTotal()).isEqualTo(4);
            assertThat(clusterOverview.getNumSlotsAvailable()).isZero();

            assertThat(getFailedCheckpointCount(miniCluster, firstJobId)).isZero();
            assertThat(getFailedCheckpointCount(miniCluster, secondJobId)).isZero();
            assertThat(getRestoredCheckpointCount(miniCluster, firstJobId)).isZero();
            assertThat(getRestoredCheckpointCount(miniCluster, secondJobId)).isZero();
            assertThat(allVerticesRunning(miniCluster, firstJobId)).isTrue();
            assertThat(allVerticesRunning(miniCluster, secondJobId)).isTrue();

            cancelJob(miniCluster, firstJobId);
            cancelJob(miniCluster, secondJobId);

            waitUntil(
                    "slot recovery after canceling concurrent jobs",
                    () -> {
                        final ClusterOverview recoveredOverview =
                                miniCluster.requestClusterOverview().get();
                        return recoveredOverview.getNumJobsRunningOrPending() == 0
                                && recoveredOverview.getNumSlotsAvailable() == 4;
                    });
        }
    }

    @Test
    void testCheckpointingRecoversAfterDynamicSlotAdjustment() throws Exception {
        final String controlId = newControlId();
        registerController(controlId);

        try (MiniCluster miniCluster = createMiniCluster(1, 1)) {
            miniCluster.start();

            final JobID jobId = submitJob(miniCluster, createJobGraph(controlId, 2));

            miniCluster.startTaskManager();
            waitForRunningJob(miniCluster, jobId);

            triggerCheckpointAndWaitForCompletion(miniCluster, jobId, 1L);

            miniCluster.terminateTaskManager(1).get();
            miniCluster.startTaskManager();

            waitUntil(
                    "job restore after slot shrink and expansion",
                    () -> hasRestoredCheckpoint(miniCluster, jobId) && allVerticesRunning(miniCluster, jobId));

            triggerCheckpointAndWaitForCompletion(miniCluster, jobId, 2L);

            assertThat(getCompletedCheckpointCount(miniCluster, jobId)).isEqualTo(2L);
            assertThat(getRestoredCheckpointCount(miniCluster, jobId)).isGreaterThanOrEqualTo(1L);
        }
    }

    private static MiniCluster createMiniCluster(int taskManagers, int slotsPerTaskManager) {
        final Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        configuration.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
                Duration.ofMillis(50));
        configuration.set(HeartbeatManagerOptions.HEARTBEAT_INTERVAL, Duration.ofMillis(50));
        configuration.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, Duration.ofMillis(200));

        return new MiniCluster(
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(configuration)
                        .setNumTaskManagers(taskManagers)
                        .setNumSlotsPerTaskManager(slotsPerTaskManager)
                        .withRandomPorts()
                        .build());
    }

    private static JobGraph createJobGraph(String controlId, int parallelism) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(new Configuration());
        env.enableCheckpointing(CHECKPOINT_INTERVAL.toMillis());
        env.getCheckpointConfig().setCheckpointTimeout(CHECKPOINT_TIMEOUT.toMillis());
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.setParallelism(parallelism);

        env.addSource(new ControlledSource(controlId))
                .name("controlled-source")
                .uid("controlled-source")
                .map(new ControlledMap(controlId))
                .name("checkpoint-map")
                .uid("checkpoint-map")
                .map(new IdentityMap())
                .name("identity-map")
                .uid("identity-map")
                .sinkTo(new DiscardingSink<>())
                .name("discarding-sink")
                .uid("discarding-sink");

        return env.getStreamGraph().getJobGraph();
    }

    private static JobID submitJob(MiniCluster miniCluster, JobGraph jobGraph) throws Exception {
        return miniCluster.submitJob(jobGraph).get().getJobID();
    }

    private static void triggerCheckpointAndWaitForCompletion(
            MiniCluster miniCluster, JobID jobId, long expectedCompletedCheckpoints) throws Exception {
        miniCluster.triggerCheckpoint(jobId, CheckpointType.CHECKPOINT).get();
        waitUntil(
                "checkpoint completion",
                () -> getCompletedCheckpointCount(miniCluster, jobId) == expectedCompletedCheckpoints);
    }

    private static void waitForRunningJob(MiniCluster miniCluster, JobID jobId) throws Exception {
        waitUntil(
                "job running state",
                () -> miniCluster.getJobStatus(jobId).get().isGloballyTerminalState()
                                ? false
                                : allVerticesRunning(miniCluster, jobId));
    }

    private static boolean allVerticesRunning(MiniCluster miniCluster, JobID jobId) throws Exception {
        final ArchivedExecutionGraph executionGraph =
                miniCluster.getExecutionGraphInfo(jobId).get().getArchivedExecutionGraph();
        boolean hasVertices = false;
        for (AccessExecutionVertex executionVertex : executionGraph.getAllExecutionVertices()) {
            hasVertices = true;
            if (executionVertex.getExecutionState() != ExecutionState.RUNNING) {
                return false;
            }
        }
        return hasVertices;
    }

    private static boolean hasRestoredCheckpoint(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        final ArchivedExecutionGraph executionGraph =
                miniCluster.getExecutionGraphInfo(jobId).get().getArchivedExecutionGraph();
        return executionGraph.getCheckpointStatsSnapshot().getLatestRestoredCheckpoint() != null;
    }

    private static long getCompletedCheckpointCount(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        return getExecutionGraph(miniCluster, jobId)
                .getCheckpointStatsSnapshot()
                .getCounts()
                .getNumberOfCompletedCheckpoints();
    }

    private static long getFailedCheckpointCount(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        return getExecutionGraph(miniCluster, jobId)
                .getCheckpointStatsSnapshot()
                .getCounts()
                .getNumberOfFailedCheckpoints();
    }

    private static long getRestoredCheckpointCount(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        return getExecutionGraph(miniCluster, jobId)
                .getCheckpointStatsSnapshot()
                .getCounts()
                .getNumberOfRestoredCheckpoints();
    }

    private static ArchivedExecutionGraph getExecutionGraph(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        return miniCluster.getExecutionGraphInfo(jobId).get().getArchivedExecutionGraph();
    }

    private static void cancelJob(MiniCluster miniCluster, JobID jobId) throws Exception {
        miniCluster.cancelJob(jobId).get();
        waitUntil(
                "job cancellation",
                () -> miniCluster.getJobStatus(jobId).get().isGloballyTerminalState());
    }

    private static void waitUntil(String description, CheckedBooleanSupplier condition)
            throws Exception {
        final long deadline = System.nanoTime() + TEST_TIMEOUT.toNanos();
        Throwable lastError = null;

        while (System.nanoTime() < deadline) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (Throwable throwable) {
                lastError = throwable;
            }

            Thread.sleep(50L);
        }

        if (lastError == null) {
            throw new AssertionError("Timed out waiting for " + description);
        }

        throw new AssertionError("Timed out waiting for " + description, lastError);
    }

    private static String newControlId() {
        return UUID.randomUUID().toString();
    }

    private static TestController registerController(String controlId) {
        final TestController controller = new TestController();
        CONTROLLERS.put(controlId, controller);
        return controller;
    }

    private static TestController controller(String controlId) {
        final TestController controller = CONTROLLERS.get(controlId);
        if (controller == null) {
            throw new IllegalStateException("Unknown controller " + controlId);
        }
        return controller;
    }

    private interface CheckedBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }

    private static final class TestController {
        private final AtomicBoolean blockNextSnapshot = new AtomicBoolean(false);
        private final AtomicBoolean failProcessing = new AtomicBoolean(false);
        private final AtomicBoolean failureTriggered = new AtomicBoolean(false);
        private final AtomicLong restoredSubtasks = new AtomicLong();
        private volatile CountDownLatch blockingSnapshotStarted = new CountDownLatch(0);

        private void prepareBlockingSnapshot() {
            blockingSnapshotStarted = new CountDownLatch(1);
            blockNextSnapshot.set(true);
        }

        private boolean awaitBlockingSnapshotStarted() throws InterruptedException {
            return blockingSnapshotStarted.await(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private static final class ControlledSource extends RichParallelSourceFunction<Long> {

        private volatile boolean running = true;

        private ControlledSource(String controlId) {}

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long nextValue = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            final long increment = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();

            while (running) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(nextValue);
                    nextValue += increment;
                }
                Thread.sleep(1L);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static final class ControlledMap extends RichMapFunction<Long, Long>
            implements CheckpointedFunction, CheckpointListener {

        private final String controlId;
        private transient ListState<Long> operatorState;
        private long latestValue;

        private ControlledMap(String controlId) {
            this.controlId = controlId;
        }

        @Override
        public Long map(Long value) {
            latestValue = value;

            final TestController controller = controller(controlId);
            if (controller.failProcessing.get()
                    && getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() == 0
                    && getRuntimeContext().getAttemptNumber() == 0
                    && controller.failureTriggered.compareAndSet(false, true)) {
                throw new RuntimeException("Synthetic task failure after checkpoint timeout");
            }

            return value;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            operatorState.clear();
            operatorState.add(latestValue);

            final TestController controller = controller(controlId);
            if (controller.blockNextSnapshot.compareAndSet(true, false)
                    && getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() == 1) {
                controller.blockingSnapshotStarted.countDown();
                Thread.sleep(CHECKPOINT_TIMEOUT.toMillis() * 2);
            }
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            operatorState =
                    context.getOperatorStateStore()
                            .getListState(new ListStateDescriptor<>("latest-value", Long.class));

            if (context.isRestored()) {
                controller(controlId).restoredSubtasks.incrementAndGet();
            }

            for (Long value : operatorState.get()) {
                latestValue = value;
            }
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class IdentityMap implements MapFunction<Long, Long> {
        @Override
        public Long map(Long value) {
            return value;
        }
    }
}
