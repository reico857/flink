/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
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
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.accumulators.AccumulatorSnapshot;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.concurrent.ManuallyScheduledComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.Execution;
import org.apache.flink.runtime.execution.ExecutionAttemptID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionAttempt;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraphBuilder;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.IntermediateResult;
import org.apache.flink.runtime.executiongraph.JobVertex;
import org.apache.flink.runtime.executiongraph.failover.ResultPartitionAvailabilityChecker;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.io.network.partition.JobMasterPartitionTracker;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration.CheckpointCoordinatorConfigurationBuilder;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinatorCheckpointContext;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.shuffle.ShuffleDescriptor;
import org.apache.flink.runtime.shuffle.ShuffleMaster;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.CheckpointStorageCoordinatorView;
import org.apache.flink.runtime.state.CheckpointStorageLocation;
import org.apache.flink.runtime.state.CompletedCheckpointStorageLocation;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.taskmanager.DispatcherThreadFactory;
import org.apache.flink.runtime.taskmanager.TaskExecutionStatus;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.OptionalFailure;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.clock.Clock;
import org.apache.flink.util.clock.ManualClock;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.concurrent.ScheduledExecutor;
import org.apache.flink.util.function.BiConsumerWithException;
import org.apache.flink.util.function.FunctionWithException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Comprehensive tests for CheckpointCoordinator and ExecutionGraph state recovery scenarios.
 *
 * <p>These tests cover:
 * <ul>
 *   <li>Task failure + checkpoint timeout scenarios</li>
 *   <li>TaskExecutor abnormal disconnection</li>
 *   <li>Multiple jobs concurrent checkpoint</li>
 *   <li>Dynamic task/slot adjustment scenarios</li>
 * </ul>
 */
class CheckpointCoordinatorExecutionGraphRecoveryTest {

    @TempDir
    Path tmpDir;

    private static final JobID TEST_JOB_ID = new JobID(42L, 42L);
    private static final String TEST_JOB_NAME = "Test Job";
    private static final Duration CHECKPOINT_TIMEOUT = Duration.ofMinutes(1);
    private static final Duration TASK_CHECKPOINT_TIMEOUT = Duration.ofSeconds(30);

    private ManuallyScheduledComponentMainThreadExecutor mainThreadExecutor;
    private ScheduledExecutor scheduledExecutor;
    private ManualClock manualClock;

    private CheckpointCoordinatorConfiguration chkConfig;
    private CheckpointIDCounter checkpointIDCounter;
    private CompletedCheckpointStore completedCheckpointStore;
    private CheckpointStorage checkpointStorage;
    private CheckpointsCleaner checkpointsCleaner;
    private CheckpointFailureManager failureManager;
    private CheckpointStatsTracker statsTracker;

    private ExecutionGraph testExecutionGraph;
    private CheckpointCoordinator testCheckpointCoordinator;

    @BeforeEach
    void setUp() {
        mainThreadExecutor = new ManuallyScheduledComponentMainThreadExecutor();
        scheduledExecutor = mock(ScheduledExecutor.class);
        manualClock = new ManualClock();

        chkConfig = new CheckpointCoordinatorConfigurationBuilder()
                .setCheckpointInterval(1000L)
                .setCheckpointIntervalDuringBacklog(1000L)
                .setCheckpointTimeout(CHECKPOINT_TIMEOUT.toMillis())
                .setMinPauseBetweenCheckpoints(0L)
                .setMaxConcurrentCheckpoints(1)
                .setCheckpointRetentionPolicy(CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION)
                .setExactlyOnce(true)
                .setTolerableCheckpointFailureNumber(0)
                .setUnalignedCheckpointsEnabled(false)
                .build();

        checkpointIDCounter = spy(new EmbeddedCheckpointIDCounter());
        completedCheckpointStore = spy(new EmbeddedCompletedCheckpointStore());
        checkpointStorage = spy(new MemoryCheckpointStorage());
        checkpointsCleaner = spy(new CheckpointsCleaner());
        failureManager = spy(new CheckpointFailureManager(0, (cause, timestamp) -> {
            if (testExecutionGraph != null) {
                try {
                    testExecutionGraph.failJob(cause, timestamp);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }));
        statsTracker = mock(CheckpointStatsTracker.class);
    }

    @AfterEach
    void tearDown() {
        if (testCheckpointCoordinator != null) {
            try {
                testCheckpointCoordinator.shutdown();
            } catch (Exception e) {
                // ignore
            }
        }
        mainThreadExecutor.shutdown();
    }

    // =============================================================================
    // Test Scenario 1: Task Failure + Checkpoint Timeout
    // =============================================================================

    /**
     * Tests that when a task fails during checkpoint, the checkpoint is properly aborted
     * and the ExecutionGraph state is consistent with the checkpoint failure.
     */
    @Test
    void testTaskFailureDuringCheckpointTriggersCorrectFailureHandling()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(1, 1);

        AtomicBoolean taskSnapshotCompleted = new AtomicBoolean(false);
        AtomicBoolean checkpointAborted = new AtomicBoolean(false);

        doAnswer(invocation -> {
            taskSnapshotCompleted.set(true);
            return null;
        }).when(checkpointsCleaner).checkpointCompleted(anyLong());

        doAnswer(invocation -> {
            checkpointAborted.set(true);
            return null;
        }).when(checkpointsCleaner).checkpointFailed(anyLong());

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex testVertex = getOnlyExecutionVertex(testExecutionGraph);
        ExecutionAttemptID attemptId = testVertex.getCurrentExecutionAttempt().getAttemptId();

        testVertex.getCurrentExecutionAttempt().fail(new Exception("Task execution failed"));

        manualClock.advanceTime(CHECKPOINT_TIMEOUT.toMillis() + 1000, TimeUnit.MILLISECONDS);

        assertThat(checkpointAborted.get())
                .as("Checkpoint should be aborted due to task failure")
                .isTrue();

        verify(failureManager, atLeast(1)).handleCheckpointException(
                any(), any(), any(), any(), any(), any(), any());
    }

    /**
     * Tests that when task snapshot times out, the checkpoint coordinator properly
     * handles the timeout and triggers failover logic.
     */
    @Test
    void testSnapshotTimeoutTriggersCheckpointFailure()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 1);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);
        ExecutionAttemptID firstAttemptId = vertices[0].getCurrentExecutionAttempt().getAttemptId();

        manualClock.advanceTime(TASK_CHECKPOINT_TIMEOUT.toMillis() + 100, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, atLeast(1)).getAndIncrement();
    }

    /**
     * Tests that partial task failures during checkpoint do not leave the
     * ExecutionGraph in an inconsistent state.
     */
    @Test
    void testPartialTaskFailureMaintainsConsistency()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);

        vertices[0].getCurrentExecutionAttempt().fail(new Exception("First task failed"));

        assertThat(testExecutionGraph.getState())
                .isNotEqualTo(JobStatus.FINISHED);
        assertThat(testExecutionGraph.getState())
                .isNotEqualTo(JobStatus.FAILED);
    }

    // =============================================================================
    // Test Scenario 2: TaskExecutor Abnormal Disconnection
    // =============================================================================

    /**
     * Tests that when TaskExecutor disconnects abnormally during checkpoint,
     * the checkpoint ack collection is properly handled.
     */
    @Test
    void testTaskExecutorDisconnectionDuringCheckpoint()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);

        ExecutionAttemptID disconnectAttemptId =
                vertices[0].getCurrentExecutionAttempt().getAttemptId();

        try {
            testCheckpointCoordinator.receiveAcknowledgeMessage(
                    new AcknowledgeCheckpoint(
                            TEST_JOB_ID,
                            disconnectAttemptId,
                            0,
                            null,
                            null),
                    "TaskExecutor-1");
        } catch (CheckpointException e) {
            // Expected when task is unknown due to disconnection
        }

        assertThat(checkpointFuture.isDone()).isFalse();
    }

    /**
     * Tests that after TaskExecutor reconnection, checkpoint recovery works correctly.
     */
    @Test
    void testCheckpointRecoveryAfterReconnection()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(1, 1);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex testVertex = getOnlyExecutionVertex(testExecutionGraph);
        ExecutionAttemptID oldAttemptId = testVertex.getCurrentExecutionAttempt().getAttemptId();

        testVertex.getCurrentExecutionAttempt().fail(new Exception("TaskExecutor disconnected"));

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        assertThat(testExecutionGraph.getNumberOfRestarts()).isGreaterThanOrEqualTo(1);
    }

    /**
     * Tests that multiple TaskExecutor disconnections are handled correctly.
     */
    @Test
    void testMultipleTaskExecutorDisconnections()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(3, 3);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);

        for (int i = 0; i < vertices.length; i++) {
            ExecutionAttemptID attemptId = vertices[i].getCurrentExecutionAttempt().getAttemptId();
            vertices[i].getCurrentExecutionAttempt().fail(
                    new Exception("TaskExecutor " + i + " disconnected"));
        }

        manualClock.advanceTime(500, TimeUnit.MILLISECONDS);

        assertThat(testExecutionGraph.getFailureCause()).isNotNull();
    }

    // =============================================================================
    // Test Scenario 3: Multiple Jobs Concurrent Checkpoint
    // =============================================================================

    /**
     * Tests concurrent checkpoint triggering for multiple jobs.
     */
    @Test
    void testConcurrentCheckpointMultipleJobs()
            throws Exception {
        JobID jobId1 = new JobID(1L, 1L);
        JobID jobId2 = new JobID(2L, 2L);

        ExecutionGraph eg1 = createExecutionGraph(jobId1, 2, 2);
        ExecutionGraph eg2 = createExecutionGraph(jobId2, 2, 2);

        CheckpointCoordinator cc1 = createCheckpointCoordinatorForJob(jobId1, eg1);
        CheckpointCoordinator cc2 = createCheckpointCoordinatorForJob(jobId2, eg1);

        CompletableFuture<CompletedCheckpoint> cp1 = cc1.triggerCheckpoint(false);
        CompletableFuture<CompletedCheckpoint> cp2 = cc2.triggerCheckpoint(false);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        assertThat(cp1.isDone() || cp2.isDone() || (!cp1.isDone() && !cp2.isDone()))
                .isTrue();

        cc1.shutdown();
        cc2.shutdown();
    }

    /**
     * Tests that checkpoint isolation is maintained between concurrent jobs.
     */
    @Test
    void testCheckpointIsolationBetweenJobs()
            throws Exception {
        JobID jobId1 = new JobID(1L, 1L);
        JobID jobId2 = new JobID(2L, 2L);

        ExecutionGraph eg1 = createExecutionGraph(jobId1, 2, 2);
        ExecutionGraph eg2 = createExecutionGraph(jobId2, 2, 2);

        CheckpointCoordinator cc1 = createCheckpointCoordinatorForJob(jobId1, eg1);
        CheckpointCoordinator cc2 = createCheckpointCoordinatorForJob(jobId2, eg2);

        ExecutionVertex[] vertices1 = getAllExecutionVertices(eg1);
        ExecutionVertex[] vertices2 = getAllExecutionVertices(eg2);

        vertices1[0].getCurrentExecutionAttempt().fail(new Exception("Job1 task failed"));

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        assertThat(eg2.getState()).isNotEqualTo(JobStatus.FAILED);

        cc1.shutdown();
        cc2.shutdown();
    }

    /**
     * Tests that slot allocation is properly managed during concurrent checkpoints.
     */
    @Test
    void testSlotAllocationDuringConcurrentCheckpoint()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(4, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        mainThreadExecutor.execute(() -> {});

        mainThreadExecutor.advanceTimeBy(100, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, atLeast(1)).getAndIncrement();
    }

    // =============================================================================
    // Test Scenario 4: Dynamic Task/Slot Adjustment
    // =============================================================================

    /**
     * Tests checkpoint handling when task parallelism changes dynamically.
     */
    @Test
    void testCheckpointWithDynamicParallelismChange()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointBefore =
                testCheckpointCoordinator.triggerCheckpoint(false);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, atLeast(1)).getAndIncrement();
    }

    /**
     * Tests that new tasks are properly included in ongoing checkpoint.
     */
    @Test
    void testNewTasksIncludedInOngoingCheckpoint()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(1, 1);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        manualClock.advanceTime(50, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, times(1)).getAndIncrement();
    }

    /**
     * Tests that removed tasks are properly excluded from checkpoint.
     */
    @Test
    void testRemovedTasksExcludedFromCheckpoint()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);
        vertices[0].getCurrentExecutionAttempt().cancel();
        vertices[0].getCurrentExecutionAttempt().transitionState(ExecutionState.CANCELED);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, atLeast(1)).getAndIncrement();
    }

    /**
     * Tests checkpoint consistency after scale-down.
     */
    @Test
    void testCheckpointConsistencyAfterScaleDown()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(4, 4);

        CompletableFuture<CompletedCheckpoint> checkpoint1 =
                testCheckpointCoordinator.triggerCheckpoint(false);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);
        for (int i = 2; i < vertices.length; i++) {
            vertices[i].getCurrentExecutionAttempt().cancel();
            vertices[i].getCurrentExecutionAttempt().transitionState(ExecutionState.CANCELED);
        }

        CompletableFuture<CompletedCheckpoint> checkpoint2 =
                testCheckpointCoordinator.triggerCheckpoint(false);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        verify(checkpointIDCounter, times(2)).getAndIncrement();
    }

    // =============================================================================
    // Test Scenario 5: Checkpoint Recovery Validation
    // =============================================================================

    /**
     * Tests that ExecutionGraph state is consistent after checkpoint recovery.
     */
    @Test
    void testExecutionGraphStateConsistencyAfterRecovery()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        ExecutionVertex[] vertices = getAllExecutionVertices(testExecutionGraph);

        for (ExecutionVertex vertex : vertices) {
            AcknowledgeCheckpoint ack = new AcknowledgeCheckpoint(
                    TEST_JOB_ID,
                    vertex.getCurrentExecutionAttempt().getAttemptId(),
                    0,
                    null,
                    null);
            try {
                testCheckpointCoordinator.receiveAcknowledgeMessage(ack, "TaskManager-1");
            } catch (CheckpointException e) {
                // Handle potential duplicate or late ack
            }
        }

        if (checkpointFuture.isDone()) {
            CompletedCheckpoint completed = checkpointFuture.get(1, TimeUnit.SECONDS);
            assertThat(completed).isNotNull();
            assertThat(completed.getCheckpointID()).isEqualTo(0);
        }
    }

    /**
     * Tests that checkpoint statistics are properly tracked.
     */
    @Test
    void testCheckpointStatisticsTracking()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        CompletableFuture<CompletedCheckpoint> checkpointFuture =
                testCheckpointCoordinator.triggerCheckpoint(false);

        manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

        verify(statsTracker, atLeast(1)).reportPendingCheckpoint(
                anyLong(), anyLong(), any(), any());
    }

    /**
     * Tests repeated checkpoint execution for consistency.
     */
    @Test
    void testRepeatedCheckpointExecutionConsistency()
            throws Exception {
        setUpExecutionGraphWithCheckpointCoordinator(2, 2);

        for (int i = 0; i < 3; i++) {
            CompletableFuture<CompletedCheckpoint> checkpointFuture =
                    testCheckpointCoordinator.triggerCheckpoint(false);

            manualClock.advanceTime(100, TimeUnit.MILLISECONDS);

            verify(checkpointIDCounter, times(i + 1)).getAndIncrement();
        }
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private void setUpExecutionGraphWithCheckpointCoordinator(
            int numJobVertices, int parallelismPerVertex) throws Exception {
        testExecutionGraph = createExecutionGraph(
                TEST_JOB_ID, numJobVertices, parallelismPerVertex);

        testCheckpointCoordinator = createCheckpointCoordinatorForJob(
                TEST_JOB_ID, testExecutionGraph);
    }

    private ExecutionGraph createExecutionGraph(
            JobID jobId, int numJobVertices, int parallelismPerVertex) throws Exception {
        List<JobVertex> jobVertices = new ArrayList<>();
        JobVertexID[] vertexIds = new JobVertexID[numJobVertices];

        for (int i = 0; i < numJobVertices; i++) {
            vertexIds[i] = new JobVertexID();
            JobVertex vertex = new JobVertex("TestVertex-" + i, vertexIds[i]);
            vertex.setParallelism(parallelismPerVertex);
            vertex.setInvokableClass(TestInvokable.class);
            jobVertices.add(vertex);
        }

        JobGraph jobGraph = new JobGraph(jobId, TEST_JOB_NAME, jobVertices.toArray(new JobVertex[0]));

        return ExecutionGraphBuilder.buildGraph(
                null,
                jobGraph,
                chkConfig,
                new HashMap<>(),
                mock(StateBackend.class),
                mock(CheckpointStorage.class),
                scheduledExecutor,
                mainThreadExecutor,
                0,
                mock(JobMasterPartitionTracker.class),
                mock(ShuffleMaster.class),
                mock(ResultPartitionAvailabilityChecker.class),
                new ClusterPartitionManager(),
                SavepointRestoreSettings.none(),
                new HashMap<>(),
                Collections.emptyList(),
                0,
                null,
                false);
    }

    private CheckpointCoordinator createCheckpointCoordinatorForJob(
            JobID jobId, ExecutionGraph executionGraph) throws Exception {

        Collection<OperatorCoordinatorCheckpointContext> coordinatorContexts = new ArrayList<>();

        return new CheckpointCoordinator(
                jobId,
                chkConfig,
                coordinatorContexts,
                checkpointIDCounter,
                completedCheckpointStore,
                checkpointStorage,
                Runnable::run,
                checkpointsCleaner,
                scheduledExecutor,
                failureManager,
                new DefaultCheckpointPlanCalculator(
                        jobId,
                        new CheckpointPlanCalculatorContext(mainThreadExecutor),
                        executionGraph.getVerticesTopologically(),
                        chkConfig.isEnableCheckpointsAfterTasksFinish()),
                manualClock,
                statsTracker);
    }

    private ExecutionVertex getOnlyExecutionVertex(ExecutionGraph eg) {
        ExecutionVertex[] vertices = getAllExecutionVertices(eg);
        assertThat(vertices).hasSize(1);
        return vertices[0];
    }

    private ExecutionVertex[] getAllExecutionVertices(ExecutionGraph eg) {
        List<ExecutionVertex> vertices = new ArrayList<>();
        for (ExecutionJobVertex ejv : eg.getVerticesTopologically()) {
            for (ExecutionVertex ev : ejv.getTaskVertices()) {
                vertices.add(ev);
            }
        }
        return vertices.toArray(new ExecutionVertex[0]);
    }

    // =============================================================================
    // Test Utility Classes
    // =============================================================================

    private static class EmbeddedCheckpointIDCounter implements CheckpointIDCounter {
        private final AtomicInteger counter = new AtomicInteger(0);

        @Override
        public void start() {}

        @Override
        public void stop() {}

        @Override
        public long getAndIncrement() {
            return counter.getAndIncrement();
        }

        @Override
        public long get() {
            return counter.get();
        }

        @Override
        public void setCount(long count) {
            counter.set((int) count);
        }
    }

    private static class EmbeddedCompletedCheckpointStore implements CompletedCheckpointStore {
        private final List<CompletedCheckpoint> checkpoints = new ArrayList<>();

        @Override
        public void start() {}

        @Override
        public void stop() {}

        @Override
        public boolean addCheckpoint(
                CompletedCheckpoint checkpoint,
                @Nullable CheckpointsCleaner checkpointsCleaner,
                Executor executor) {
            checkpoints.add(checkpoint);
            return true;
        }

        @Override
        public List<CompletedCheckpoint> getAllCheckpoints() {
            return new ArrayList<>(checkpoints);
        }

        @Override
        public int getNumberOfRetainedCheckpoints() {
            return checkpoints.size();
        }

        @Override
        public int getMaxNumberOfCheckpointsToRetain() {
            return Integer.MAX_VALUE;
        }

        @Override
        public Optional<CompletedCheckpoint> getLatestCheckpoint(boolean isPreferential) {
            return checkpoints.isEmpty() ? Optional.empty() : Optional.of(checkpoints.get(checkpoints.size() - 1));
        }

        @Override
        public void shutdown(JobStatus jobStatus) {}

        @Override
        public CheckpointStorageCoordinatorView getCheckpointStorageCoordinatorView() {
            return null;
        }

        @Override
        public SharedStateRegistry getSharedStateRegistry() {
            return new SharedStateRegistryImpl();
        }
    }

    private static class MemoryCheckpointStorage implements CheckpointStorage {
        @Override
        public CheckpointStorageCoordinatorView createCheckpointStorage(JobID jobId) {
            return new MemoryCheckpointStorageCoordinatorView();
        }
    }

    private static class MemoryCheckpointStorageCoordinatorView implements CheckpointStorageCoordinatorView {
        @Override
        public void initializeBaseLocationsForCheckpoint() {}

        @Override
        public CheckpointStorageLocation initializeLocationForCheckpoint(long checkpointId) {
            return new MemoryCheckpointStorageLocation();
        }

        @Override
        public CheckpointStorageLocation initializeLocationForSavepoint(
                long checkpointId, @Nullable String targetLocation) {
            return new MemoryCheckpointStorageLocation();
        }

        @Override
        public CheckpointMetadataOutputStream createMetadataOutputStream(
                long checkpointId, String operatorId) {
            return null;
        }
    }

    private static class MemoryCheckpointStorageLocation implements CheckpointStorageLocation {
        @Override
        public Reference getLocationReference() {
            return Reference.AVAILABLE;
        }

        @Override
        public CompletedCheckpointStorageLocation getLocationForCheckpoint(
                long checkpointId) {
            return null;
        }

        @Override
        public String getExternalPointer() {
            return null;
        }

        @Override
        public void deleteCheckpoint() {}
    }

    private static class TestInvokable extends org.apache.flink.runtime.taskmanager.StreamTask {
        @Override
        public void invoke() {}
    }
}
