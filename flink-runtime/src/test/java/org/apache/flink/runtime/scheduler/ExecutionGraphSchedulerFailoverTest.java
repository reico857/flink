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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecution;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecution;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.resourcemanager.ResourceOverview;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.checkpoint.FunctionInitializationContext;
import org.apache.flink.streaming.api.checkpoint.FunctionSnapshotContext;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.RichMapFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.legacy.StatefulSequenceSource;
import org.apache.flink.streaming.api.graph.StreamGraph;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class ExecutionGraphSchedulerFailoverTest {

    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(60);

    private MiniCluster miniCluster;

    @BeforeEach
    void setUp() {
        SingleFailingInvokable.reset();
        ConcurrentFailingInvokable.reset();
        BlockingInvokable.reset();
        CheckpointFailingMapFunction.reset();
        CollectingSink.reset();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (miniCluster != null) {
            miniCluster.closeAsync().get(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            miniCluster = null;
        }
    }

    @Test
    void testSingleTaskFailoverUpdatesExecutionGraphAndReleasesSlot() throws Exception {
        startMiniCluster(1, 1, 2, Duration.ofMillis(200));

        final JobID jobId =
                submitJob(createJobGraph("single-task-failover", SingleFailingInvokable.class, 1));

        waitUntil(() -> miniCluster.getJobStatus(jobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(1, 1, 1);

        final AccessExecutionGraph archivedGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        final AccessExecutionVertex executionVertex = getSingleExecutionVertex(archivedGraph);
        final ArchivedExecution failedExecution = getOnlyHistoricalExecution(executionVertex);
        final AccessExecution finishedExecution = getCurrentExecution(executionVertex);

        assertThat(archivedGraph.getState()).isEqualTo(JobStatus.FINISHED);
        assertThat(failedExecution.getState()).isEqualTo(ExecutionState.FAILED);
        assertThat(finishedExecution.getState()).isEqualTo(ExecutionState.FINISHED);
        assertThat(failedExecution.getFailureInfo()).isPresent();
        assertThat(finishedExecution.getAttemptNumber()).isEqualTo(1);
        assertStateTransition(
                failedExecution,
                ExecutionState.CREATED,
                ExecutionState.SCHEDULED,
                ExecutionState.DEPLOYING,
                ExecutionState.RUNNING,
                ExecutionState.FAILED);
        assertStateTransition(
                finishedExecution,
                ExecutionState.CREATED,
                ExecutionState.SCHEDULED,
                ExecutionState.DEPLOYING,
                ExecutionState.RUNNING,
                ExecutionState.FINISHED);
    }

    @Test
    void testConcurrentTaskFailoverRedeploysAllFailedTasks() throws Exception {
        startMiniCluster(1, 2, 2, Duration.ofMillis(200));
        ConcurrentFailingInvokable.prepare(2);

        final JobID jobId =
                submitJob(
                        createJobGraph(
                                "concurrent-task-failover", ConcurrentFailingInvokable.class, 2));

        waitUntil(() -> miniCluster.getJobStatus(jobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(1, 2, 2);

        final AccessExecutionGraph archivedGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        final List<AccessExecutionVertex> executionVertices = getExecutionVertices(archivedGraph);

        assertThat(executionVertices).hasSize(2);
        for (AccessExecutionVertex executionVertex : executionVertices) {
            final ArchivedExecution failedExecution = getOnlyHistoricalExecution(executionVertex);
            final AccessExecution finishedExecution = getCurrentExecution(executionVertex);

            assertThat(failedExecution.getState()).isEqualTo(ExecutionState.FAILED);
            assertThat(finishedExecution.getState()).isEqualTo(ExecutionState.FINISHED);
            assertThat(finishedExecution.getAttemptNumber()).isEqualTo(1);
            assertStateTransition(
                    failedExecution,
                    ExecutionState.CREATED,
                    ExecutionState.SCHEDULED,
                    ExecutionState.DEPLOYING,
                    ExecutionState.RUNNING,
                    ExecutionState.FAILED);
            assertStateTransition(
                    finishedExecution,
                    ExecutionState.CREATED,
                    ExecutionState.SCHEDULED,
                    ExecutionState.DEPLOYING,
                    ExecutionState.RUNNING,
                    ExecutionState.FINISHED);
        }
    }

    @Test
    void testTaskExecutorDisconnectReleasesSlotsAndRedeploysTasks() throws Exception {
        startMiniCluster(2, 1, 3, Duration.ofMillis(100));
        BlockingInvokable.prepare();

        final JobID jobId =
                submitJob(createJobGraph("taskexecutor-disconnect", BlockingInvokable.class, 2));

        waitUntil(() -> allCurrentExecutionsInState(jobId, ExecutionState.RUNNING));
        waitForResourceOverview(2, 2, 0);

        miniCluster.terminateTaskManager(0).get(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        waitUntil(() -> miniCluster.getResourceOverview().get().getNumberTaskManagers() == 1);
        waitUntil(() -> totalHistoricalExecutionCount(jobId) > 0);

        miniCluster.startTaskManager();
        waitUntil(() -> miniCluster.getResourceOverview().get().getNumberTaskManagers() == 2);
        waitUntil(() -> allCurrentExecutionsInState(jobId, ExecutionState.RUNNING));

        BlockingInvokable.release();

        waitUntil(() -> miniCluster.getJobStatus(jobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(2, 2, 2);

        final AccessExecutionGraph archivedGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        final List<AccessExecutionVertex> executionVertices = getExecutionVertices(archivedGraph);

        assertThat(totalHistoricalExecutionCount(archivedGraph)).isGreaterThan(0);
        assertThat(executionVertices)
                .anySatisfy(
                        executionVertex ->
                                assertThat(getCurrentExecution(executionVertex).getAttemptNumber())
                                        .isGreaterThan(0));
    }

    @Test
    void testCancelDuringFailoverPreventsFurtherDeploymentAndRecoversSlots() throws Exception {
        startMiniCluster(1, 1, 10, Duration.ofSeconds(5));

        final JobID jobId =
                submitJob(createJobGraph("cancel-during-failover", SingleFailingInvokable.class, 1));

        waitUntil(() -> totalHistoricalExecutionCount(jobId) == 1);
        miniCluster.cancelJob(jobId).get(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        waitUntil(() -> miniCluster.getJobStatus(jobId).get() == JobStatus.CANCELED);
        waitForResourceOverview(1, 1, 1);

        final AccessExecutionGraph archivedGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        final AccessExecution currentExecution =
                getCurrentExecution(getSingleExecutionVertex(archivedGraph));

        assertThat(archivedGraph.getState()).isEqualTo(JobStatus.CANCELED);
        assertThat(totalHistoricalExecutionCount(archivedGraph)).isEqualTo(1);
        assertThat(currentExecution.getState()).isEqualTo(ExecutionState.CANCELED);
        assertThat(currentExecution.getStateTimestamp(ExecutionState.RUNNING)).isZero();
        assertThat(currentExecution.getStateTimestamp(ExecutionState.FINISHED)).isZero();
    }

    @Test
    void testCheckpointStateRemainsConsistentAfterFailover() throws Exception {
        startMiniCluster(1, 1, 2, Duration.ofMillis(100));

        final JobID jobId = submitJob(createCheckpointingJobGraph());

        waitUntil(() -> miniCluster.getJobStatus(jobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(1, 1, 1);

        final AccessExecutionGraph archivedGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        final CheckpointStatsSnapshot checkpointStatsSnapshot = archivedGraph.getCheckpointStatsSnapshot();

        assertThat(CollectingSink.values())
                .isEqualTo(LongStream.rangeClosed(0, 49).boxed().collect(Collectors.toList()));
        assertThat(CheckpointFailingMapFunction.restoredCounts())
                .isNotEmpty()
                .allMatch(restoredCount -> restoredCount > 0L);
        assertThat(checkpointStatsSnapshot).isNotNull();
        assertThat(checkpointStatsSnapshot.getCounts().getNumberOfCompletedCheckpoints())
                .isGreaterThan(0L);
        assertThat(checkpointStatsSnapshot.getCounts().getNumberOfRestoredCheckpoints())
                .isGreaterThan(0L);
    }

    @Test
    void testFailoverDoesNotLeakAcrossConcurrentJobs() throws Exception {
        startMiniCluster(2, 2, 3, Duration.ofMillis(200));
        ConcurrentFailingInvokable.prepare(2);
        BlockingInvokable.prepare();

        final JobID failoverJobId =
                submitJob(createJobGraph("failover-job", ConcurrentFailingInvokable.class, 2));
        final JobID isolatedJobId =
                submitJob(createJobGraph("isolated-job", BlockingInvokable.class, 2));

        waitUntil(() -> allCurrentExecutionsInState(isolatedJobId, ExecutionState.RUNNING));
        waitForResourceOverview(2, 4, 0);
        waitUntil(() -> miniCluster.getJobStatus(failoverJobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(2, 4, 2);

        final AccessExecutionGraph isolatedGraph = miniCluster.getExecutionGraph(isolatedJobId).get();

        assertThat(isolatedGraph.getState()).isEqualTo(JobStatus.RUNNING);
        assertThat(totalHistoricalExecutionCount(isolatedGraph)).isZero();
        assertThat(getExecutionVertices(isolatedGraph))
                .allSatisfy(
                        executionVertex ->
                                assertThat(getCurrentExecution(executionVertex).getAttemptNumber())
                                        .isZero());

        BlockingInvokable.release();

        waitUntil(() -> miniCluster.getJobStatus(isolatedJobId).get() == JobStatus.FINISHED);
        waitForResourceOverview(2, 4, 4);
    }

    private void startMiniCluster(
            int numberTaskManagers,
            int slotsPerTaskManager,
            int restartAttempts,
            Duration restartDelay)
            throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, restartAttempts);
        configuration.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, restartDelay);
        configuration.set(HeartbeatManagerOptions.HEARTBEAT_INTERVAL, Duration.ofMillis(100));
        configuration.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, Duration.ofSeconds(1));

        miniCluster =
                new MiniCluster(
                        new MiniClusterConfiguration.Builder()
                                .setConfiguration(configuration)
                                .setNumTaskManagers(numberTaskManagers)
                                .setNumSlotsPerTaskManager(slotsPerTaskManager)
                                .build());
        miniCluster.start();
        waitForResourceOverview(
                numberTaskManagers,
                numberTaskManagers * slotsPerTaskManager,
                numberTaskManagers * slotsPerTaskManager);
    }

    private JobID submitJob(JobGraph jobGraph) throws Exception {
        return miniCluster
                .submitJob(jobGraph)
                .get(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                .getJobID();
    }

    private JobID submitJob(StreamGraph streamGraph) throws Exception {
        return miniCluster
                .submitJob(streamGraph)
                .get(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                .getJobID();
    }

    private JobGraph createJobGraph(
            String jobName, Class<? extends AbstractInvokable> invokableClass, int parallelism) {
        final JobVertex jobVertex = new JobVertex(jobName);
        jobVertex.setInvokableClass(invokableClass);
        jobVertex.setParallelism(parallelism);
        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName(jobName)
                .addJobVertex(jobVertex)
                .build();
    }

    private StreamGraph createCheckpointingJobGraph() {
        final StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment(new Configuration());
        environment.enableCheckpointing(100L);
        environment.setParallelism(1);
        environment
                .addSource(new StatefulSequenceSource(0L, 49L))
                .map(new CheckpointFailingMapFunction())
                .addSink(new CollectingSink());
        return environment.getStreamGraph();
    }

    private void waitForResourceOverview(int taskManagers, int registeredSlots, int freeSlots)
            throws Exception {
        waitUntil(
                () -> {
                    final ResourceOverview resourceOverview = miniCluster.getResourceOverview().get();
                    return resourceOverview.getNumberTaskManagers() == taskManagers
                            && resourceOverview.getNumberRegisteredSlots() == registeredSlots
                            && resourceOverview.getNumberFreeSlots() == freeSlots;
                });
    }

    private boolean allCurrentExecutionsInState(JobID jobId, ExecutionState expectedState)
            throws Exception {
        final AccessExecutionGraph executionGraph = miniCluster.getExecutionGraph(jobId).get();
        if (executionGraph.getState() == JobStatus.FAILED
                || executionGraph.getState() == JobStatus.CANCELED) {
            return false;
        }

        final List<AccessExecutionVertex> executionVertices = getExecutionVertices(executionGraph);
        return !executionVertices.isEmpty()
                && executionVertices.stream()
                        .map(ExecutionGraphSchedulerFailoverTest::getCurrentExecution)
                        .allMatch(execution -> execution.getState() == expectedState);
    }

    private int totalHistoricalExecutionCount(JobID jobId) throws Exception {
        return totalHistoricalExecutionCount(miniCluster.getExecutionGraph(jobId).get());
    }

    private static int totalHistoricalExecutionCount(AccessExecutionGraph executionGraph) {
        return getExecutionVertices(executionGraph).stream()
                .mapToInt(vertex -> vertex.getExecutionHistory().getHistoricalExecutions().size())
                .sum();
    }

    private static void assertStateTransition(
            AccessExecution execution, ExecutionState... expectedStates) {
        for (ExecutionState expectedState : expectedStates) {
            assertThat(execution.getStateTimestamp(expectedState)).isPositive();
        }
    }

    private static AccessExecutionVertex getSingleExecutionVertex(AccessExecutionGraph executionGraph) {
        return getExecutionVertices(executionGraph).get(0);
    }

    private static List<AccessExecutionVertex> getExecutionVertices(
            AccessExecutionGraph executionGraph) {
        final List<AccessExecutionVertex> executionVertices = new ArrayList<>();
        executionGraph.getAllExecutionVertices().forEach(executionVertices::add);
        return executionVertices;
    }

    private static ArchivedExecution getOnlyHistoricalExecution(AccessExecutionVertex executionVertex) {
        final Collection<ArchivedExecution> historicalExecutions =
                executionVertex.getExecutionHistory().getHistoricalExecutions();
        assertThat(historicalExecutions).hasSize(1);
        return historicalExecutions.iterator().next();
    }

    private static AccessExecution getCurrentExecution(AccessExecutionVertex executionVertex) {
        return executionVertex.getCurrentExecutions().iterator().next();
    }

    private static void waitUntil(CheckedCondition condition) throws Exception {
        final long deadline = System.nanoTime() + TEST_TIMEOUT.toNanos();
        Throwable lastFailure = null;
        while (System.nanoTime() < deadline) {
            try {
                if (condition.get()) {
                    return;
                }
                lastFailure = null;
            } catch (Throwable throwable) {
                lastFailure = throwable;
            }
            Thread.sleep(50L);
        }

        if (lastFailure != null) {
            throw new AssertionError("Condition was not met before timeout", lastFailure);
        }

        throw new AssertionError("Condition was not met before timeout");
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean get() throws Exception;
    }

    public static final class SingleFailingInvokable extends AbstractInvokable {

        private static final AtomicBoolean FAILED = new AtomicBoolean(false);

        public SingleFailingInvokable(org.apache.flink.runtime.execution.Environment environment) {
            super(environment);
        }

        static void reset() {
            FAILED.set(false);
        }

        @Override
        public void invoke() throws Exception {
            Thread.sleep(100L);
            if (FAILED.compareAndSet(false, true)) {
                throw new RuntimeException("expected single-task failure");
            }
        }
    }

    public static final class ConcurrentFailingInvokable extends AbstractInvokable {

        private static volatile CountDownLatch runningLatch = new CountDownLatch(0);
        private static final ConcurrentHashMap<Integer, AtomicBoolean> FAILED_BY_SUBTASK =
                new ConcurrentHashMap<>();

        public ConcurrentFailingInvokable(org.apache.flink.runtime.execution.Environment environment) {
            super(environment);
        }

        static void prepare(int parallelism) {
            runningLatch = new CountDownLatch(parallelism);
            FAILED_BY_SUBTASK.clear();
            for (int subtaskIndex = 0; subtaskIndex < parallelism; subtaskIndex++) {
                FAILED_BY_SUBTASK.put(subtaskIndex, new AtomicBoolean(false));
            }
        }

        static void reset() {
            runningLatch = new CountDownLatch(0);
            FAILED_BY_SUBTASK.clear();
        }

        @Override
        public void invoke() throws Exception {
            final int subtaskIndex = getIndexInSubtaskGroup();
            final AtomicBoolean failed =
                    FAILED_BY_SUBTASK.computeIfAbsent(
                            subtaskIndex, ignored -> new AtomicBoolean(false));
            if (failed.compareAndSet(false, true)) {
                runningLatch.countDown();
                if (!runningLatch.await(TEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new RuntimeException("timed out while waiting for concurrent failures");
                }
                throw new RuntimeException(
                        "expected concurrent failure for subtask " + subtaskIndex);
            }
        }
    }

    public static final class BlockingInvokable extends AbstractInvokable {

        private static final AtomicBoolean RELEASED = new AtomicBoolean(false);
        private volatile boolean canceled;

        public BlockingInvokable(org.apache.flink.runtime.execution.Environment environment) {
            super(environment);
        }

        static void prepare() {
            RELEASED.set(false);
        }

        static void release() {
            RELEASED.set(true);
        }

        static void reset() {
            RELEASED.set(false);
        }

        @Override
        public void invoke() throws Exception {
            while (!RELEASED.get() && !canceled) {
                Thread.sleep(20L);
            }
        }

        @Override
        public void cancel() {
            canceled = true;
        }
    }

    public static final class CheckpointFailingMapFunction extends RichMapFunction<Long, Long>
            implements CheckpointedFunction, CheckpointListener {

        private static final AtomicBoolean FAILED_AFTER_COMPLETED_CHECKPOINT =
                new AtomicBoolean(false);
        private static final CopyOnWriteArrayList<Long> RESTORED_COUNTS =
                new CopyOnWriteArrayList<>();

        private transient ListState<Long> processedCountState;
        private long processedCount;

        static void reset() {
            FAILED_AFTER_COMPLETED_CHECKPOINT.set(false);
            RESTORED_COUNTS.clear();
        }

        static List<Long> restoredCounts() {
            return new ArrayList<>(RESTORED_COUNTS);
        }

        @Override
        public Long map(Long value) throws Exception {
            processedCount++;
            Thread.sleep(20L);
            return value;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            processedCountState =
                    context.getOperatorStateStore()
                            .getListState(new ListStateDescriptor<>("processed-count", Long.class));
            if (context.isRestored()) {
                for (Long restoredCount : processedCountState.get()) {
                    processedCount = restoredCount;
                    RESTORED_COUNTS.add(restoredCount);
                }
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            processedCountState.update(Collections.singletonList(processedCount));
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (FAILED_AFTER_COMPLETED_CHECKPOINT.compareAndSet(false, true)) {
                throw new RuntimeException("expected checkpoint-complete failure");
            }
        }
    }

    public static final class CollectingSink extends RichSinkFunction<Long> {

        private static final Set<Long> VALUES = ConcurrentHashMap.newKeySet();

        static void reset() {
            VALUES.clear();
        }

        static List<Long> values() {
            final List<Long> values = new ArrayList<>(VALUES);
            Collections.sort(values);
            return values;
        }

        @Override
        public void invoke(Long value, Context context) {
            VALUES.add(value);
        }
    }
}
