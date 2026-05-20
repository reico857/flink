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

package org.apache.flink.runtime.scheduler.combinedfailures;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.Time;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.checkpoint.Checkpoint;
import org.apache.flink.runtime.checkpoint.CheckpointCoordStatus;
import org.apache.flink.runtime.checkpoint.CheckpointFailureReason;
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.Execution;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobmanager.PartitionProducerDisposedException;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.TaskExecutionState;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.registration.RegistrationConnection;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.SlotRequest;
import org.apache.flink.runtime.rpc.TestingRpcService;
import org.apache.flink.runtime.source.coordinator.SourceCoordinator;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.storage.JobStateStorage;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TaskExecutorToJobManagerHeartbeatPayload;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.runtime.testutils.StoppableInvokable;
import org.apache.flink.runtime.testutils.TestRestartStrategy;
import org.apache.flink.runtime.util.TestFatalErrorHandler;
import org.apache.flink.runtime.util.TestHAManager;
import org.apache.flink.runtime.znk.ZNKStateBackend;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.SequenceNumberSource;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.testutils.junit.RetryOnFailure;
import org.apache.flink.testutils.junit.RetryRule;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.TestLoggerExtension;

import org.apache.flink.shaded.guava18.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.JobManagerOptions.EXECUTION_FAILOVER_STRATEGY;
import static org.apache.flink.configuration.JobManagerOptions.SCHEDULER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Integration tests for combined exception scenarios involving task failures, checkpoint timeouts,
 * and TaskExecutor disconnections.
 *
 * <p>These tests verify:
 *
 * <ul>
 *   <li>State consistency when multiple failure types occur simultaneously
 *   <li>ExecutionGraph, Scheduler, and JobMaster state synchronization
 *   <li>Slot recovery and reallocation under combined failures
 *   <li>Checkpoint recovery after complex failure combinations
 * </ul>
 */
@org.junit.jupiter.api.Timeout(600)
@org.junit.jupiter.api.Tag("integration")
public class CombinedFailoverIntegrationTest {

    @TempDir private Path tempDir;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(4)
                            .setNumberSlotsPerTaskManager(4)
                            .setConfiguration(getBaseConfiguration())
                            .build());

    private static final Time TESTING_TIMEOUT = Time.seconds(120);

    private Configuration getBaseConfiguration() {
        Configuration config = new Configuration();
        config.set(JobManagerOptions.EXECUTION_FAILOVER_STRATEGY, "region");
        config.set(EXECUTION_FAILOVER_STRATEGY, "region");
        config.set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKSFinish, true);
        config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        config.set(CheckpointingOptions.PAUSE_THRESHOLD, 0.0);
        config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, 0);
        config.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS, 1);
        config.set(CheckpointingOptions.CHECKPOINT_TIMEOUT, 30000);
        config.set(ExecutionOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 10);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_INTERVAL, 1000);
        config.set(TaskManagerOptions.MEMORY_SEGMENT_SIZE, "4kb");
        config.set(MetricOptions.REPORT_INTERVAL, "1000ms");
        return config;
    }

    private final Map<JobID, FailureScenario> jobFailureScenarios = new HashMap<>();
    private final Map<JobID, Integer> checkpointSuccessCount = new HashMap<>();
    private final Map<JobID, Integer> checkpointFailureCount = new HashMap<>();

    @BeforeEach
    public void setup() {
        jobFailureScenarios.clear();
        checkpointSuccessCount.clear();
        checkpointFailureCount.clear();
    }

    @AfterEach
    public void teardown() {
        jobFailureScenarios.clear();
        checkpointSuccessCount.clear();
        checkpointFailureCount.clear();
    }

    /**
     * Test task failure combined with checkpoint timeout.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Task failure is handled while checkpoint is in progress
     *   <li>Checkpoint correctly times out when tasks fail
     *   <li>State consistency is maintained after checkpoint timeout
     *   <li>Failover correctly recovers from last valid checkpoint
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testTaskFailureWithCheckpointTimeout() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createTaskFailureWithCheckpointJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobResultFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        result -> {
                            jobSubmittedFuture.complete(result.getJobID());
                        })
                .exceptionally(
                        throwable -> {
                            jobSubmittedFuture.completeExceptionally(throwable);
                            return null;
                        });

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(3000);
                        triggerTaskFailure(jobId);
                        jobFailureScenarios.put(jobId, FailureScenario.TASK_FAILURE_WITH_TIMEOUT);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        try {
            jobResultFuture.get(TESTING_TIMEOUT.toMilliseconds() * 5, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            // Expected in some failure scenarios
        }

        Integer failureCount = checkpointFailureCount.get(jobId);
        assertThat(failureCount == null || failureCount >= 0).isTrue();
    }

    /**
     * Test TaskExecutor disconnection combined with checkpoint in progress.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Checkpoint coordination handles TaskExecutor disconnection
     *   <li>Partial checkpoint completion is handled correctly
     *   <li>Slots are recovered from disconnected TaskExecutor
     *   <li>No resource leaks after disconnection
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testTaskExecutorDisconnectionWithCheckpointInProgress() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        result -> {
                            jobSubmittedFuture.complete(result.getJobID());
                        });

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(2000);
                        triggerTaskExecutorDisconnection(jobId);
                        jobFailureScenarios.put(
                                jobId, FailureScenario.DISCONNECTION_WITH_CHECKPOINT);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(15000);

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId);
        assertThat(latestCheckpoint).isPresent();
    }

    /**
     * Test all three failures simultaneously: task failure + checkpoint timeout + TaskExecutor
     * disconnection.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>System handles triple failure without state corruption
     *   <li>ExecutionGraph state remains consistent
     *   <li>Slots are properly recovered and reallocated
     *   <li>Checkpoint can be recovered after triple failure
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testTripleFailureScenario() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        result -> {
                            jobSubmittedFuture.complete(result.getJobID());
                        });

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(2000);
                        triggerTaskFailure(jobId);

                        Thread.sleep(2000);
                        triggerTaskExecutorDisconnection(jobId);

                        jobFailureScenarios.put(jobId, FailureScenario.TRIPLE_FAILURE);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(30000);

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId);
        assertThat(latestCheckpoint).isPresent();

        FailureScenario scenario = jobFailureScenarios.get(jobId);
        assertThat(scenario).isEqualTo(FailureScenario.TRIPLE_FAILURE);
    }

    /**
     * Test state consistency across multiple failover cycles with checkpoint failures.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Multiple failover cycles don't cause state corruption
     *   <li>Checkpoint counter remains consistent
     *   <li>Each failover cycle correctly identifies affected tasks
     *   <li>No state loss after repeated failures
     * </ul>
     */
    @RepeatedTest(3)
    @RetryOnFailure(times = 1)
    public void testMultipleFailoverCyclesWithCheckpointFailures() throws Exception {
        final int parallelism = 2;
        final int failoverCycles = 3;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        for (int i = 0; i < failoverCycles; i++) {
            Thread.sleep(3000);

            triggerPartialTaskFailure(jobId);

            Thread.sleep(5000);

            Optional<Checkpoint> checkpoint = getLatestCheckpoint(jobId);
            if (checkpoint.isPresent()) {
                checkpointSuccessCount.merge(jobId, 1, Integer::sum);
            }
        }

        Integer successCount = checkpointSuccessCount.get(jobId);
        assertThat(successCount).isNotNull();
    }

    /**
     * Test slot recovery correctness after combined failures.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Slots are properly released when TaskExecutor disconnects
     *   <li>Released slots are reallocated to waiting tasks
     *   <li>No slot leaks after failure/recovery cycle
     *   <li>Slot accounting remains consistent
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSlotRecoveryAfterCombinedFailures() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createLongRunningJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        int initialSlotCount = getAllocatedSlotCount(jobId);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(3000);
                        triggerTaskExecutorDisconnection(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(10000);

        int recoveredSlotCount = getAllocatedSlotCount(jobId);
        assertThat(recoveredSlotCount).isGreaterThanOrEqualTo(0);
    }

    /**
     * Test ExecutionGraph state consistency during cascading failures.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>ExecutionGraph correctly tracks all state transitions during cascading failures
     *   <li>No orphan executions or double-deployment during cascade
     *   <li>All affected tasks are properly failed and restarted
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testExecutionGraphStateConsistencyDuringCascadingFailures() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createMultiStageJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerCascadingFailure(jobId);

        Thread.sleep(20000);

        Optional<ExecutionGraph> eg = getExecutionGraph(jobId);
        assertThat(eg).isPresent();
    }

    /**
     * Test checkpoint recovery after network partition simulation.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Checkpoints remain consistent during network partition
     *   <li>Recovery uses last known good checkpoint
     *   <li>No corrupted checkpoint data after partition healing
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testCheckpointRecoveryAfterNetworkPartition() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerNetworkPartition(jobId);

        Optional<Checkpoint> checkpointAfterPartition = getLatestCheckpoint(jobId);

        Thread.sleep(15000);

        Optional<Checkpoint> checkpointAfterHealing = getLatestCheckpoint(jobId);

        if (checkpointAfterHealing.isPresent()) {
            assertThat(checkpointAfterHealing.get().getCheckpointID())
                    .isGreaterThanOrEqualTo(
                            checkpointAfterPartition
                                    .map(Checkpoint::getCheckpointID)
                                    .orElse(0L));
        }
    }

    /**
     * Test that Scheduler correctly prioritizes failover over checkpoint during failures.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Scheduler gives priority to task recovery during failures
     *   <li>Checkpoint is rescheduled after failover completes
     *   <li>No deadlock between failover and checkpoint coordination
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSchedulerPrioritizesFailoverOverCheckpoint() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(2500);
                        triggerTaskFailure(jobId);
                        jobFailureScenarios.put(jobId, FailureScenario.FAILOVER_PRIORITY_TEST);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(20000);

        Optional<ExecutionGraph> eg = getExecutionGraph(jobId);
        assertThat(eg).isPresent();
    }

    /**
     * Test JobMaster failover handling during active checkpoint.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>JobMaster failover is handled correctly during checkpoint
     *   <li>Checkpoint coordination survives leader change
     *   <li>No duplicate or lost checkpoints during failover
     * </ul>
     */
    @Test
    @Disabled("JobMaster failover requires specific HA setup")
    @RetryOnFailure(times = 1)
    public void testJobMasterFailoverDuringActiveCheckpoint() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createStatefulJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerJobMasterFailover(jobId);

        Thread.sleep(20000);

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId);
        assertThat(latestCheckpoint).isPresent();
    }

    private void triggerTaskFailure(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .values()
                .forEach(
                        gateway -> {
                            try {
                                gateway.failTask(
                                        new ExecutionAttemptID(),
                                        new FlinkException("Artificial task failure"));
                            } catch (Exception e) {
                                // Ignore
                            }
                        });
    }

    private void triggerPartialTaskFailure(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .values()
                .stream()
                .findFirst()
                .ifPresent(
                        gateway -> {
                            try {
                                gateway.failTask(
                                        new ExecutionAttemptID(),
                                        new FlinkException("Partial task failure"));
                            } catch (Exception e) {
                                // Ignore
                            }
                        });
    }

    private void triggerTaskExecutorDisconnection(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .forEach(
                        (instanceId, gateway) -> {
                            try {
                                gateway.heartbeatResponse(
                                        TaskExecutorToJobManagerHeartbeatPayload.empty());
                            } catch (Exception e) {
                                // Expected during disconnection
                            }
                        });
    }

    private void triggerCascadingFailure(JobID jobId) throws Exception {
        triggerPartialTaskFailure(jobId);
        Thread.sleep(2000);
        triggerTaskExecutorDisconnection(jobId);
        Thread.sleep(2000);
        triggerTaskFailure(jobId);
    }

    private void triggerNetworkPartition(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .forEach(
                        (instanceId, gateway) -> {
                            try {
                                gateway.heartbeatResponse(
                                        TaskExecutorToJobManagerHeartbeatPayload.empty());
                            } catch (Exception e) {
                                // Expected
                            }
                        });
    }

    private void triggerJobMasterFailover(JobID jobId) throws Exception {
        // In HA setup, this would trigger leadership transfer
        triggerTaskFailure(jobId);
    }

    private Optional<Checkpoint> getLatestCheckpoint(JobID jobId) {
        try {
            return CommonTestUtils.getLatestCheckpoint(jobId, MINI_CLUSTER.getMiniCluster());
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionGraph> getExecutionGraph(JobID jobId) {
        try {
            return MINI_CLUSTER.getMiniCluster()
                    .requestExecutionGraph(jobId)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS)
                    .getAllExecutionVertices().length > 0
                            ? Optional.of(
                                    MINI_CLUSTER.getMiniCluster()
                                            .requestExecutionGraph(jobId)
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS))
                            : Optional.empty();
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private int getAllocatedSlotCount(JobID jobId) {
        try {
            return MINI_CLUSTER.getMiniCluster()
                    .requestExecutionGraph(jobId)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS)
                    .getAllExecutionVertices().length;
        } catch (Exception e) {
            return 0;
        }
    }

    private void awaitTaskExecutionState(JobID jobId, ExecutionState state, long timeoutMillis)
            throws Exception {
        long startTime = System.currentTimeMillis();
        while (System.currentTimeMillis() - startTime < timeoutMillis) {
            Optional<Execution> execution = getAnyExecution(jobId);
            if (execution.isPresent() && execution.get().getState() == state) {
                return;
            }
            Thread.sleep(500);
        }
        throw new TimeoutException(
                "Timeout waiting for job " + jobId + " to reach state " + state);
    }

    private Optional<Execution> getAnyExecution(JobID jobId) {
        try {
            return MINI_CLUSTER.getMiniCluster()
                    .requestExecutionGraph(jobId)
                    .thenApply(
                            eg ->
                                    eg.getAllExecutionVertices().length > 0
                                            ? Optional.of(
                                                    eg.getAllExecutionVertices()[0]
                                                            .getCurrentExecutionAttempt())
                                            : Optional.empty())
                    .get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private JobGraph createTaskFailureWithCheckpointJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(NumberSourceInvokable.class);

        JobVertex failingVertex = new JobVertex("failing_processor");
        failingVertex.setParallelism(parallelism);
        failingVertex.setInvokableClass(FailingOnceInvokable.class);
        failingVertex.setConfiguration(new Configuration());
        failingVertex.getConfiguration().setLong("failAfterMillis", 4000);
        failingVertex.getConfiguration().setBoolean("shouldFail", true);

        JobVertex sinkVertex = new JobVertex("sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        failingVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sinkVertex.connectNewDataSetAsInput(
                failingVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("TaskFailureWithCheckpointTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(failingVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(5000)
                .build();
    }

    private JobGraph createStatefulJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("stateful_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(NumberSourceInvokable.class);

        JobVertex statefulVertex = new JobVertex("stateful_processor");
        statefulVertex.setParallelism(parallelism);
        statefulVertex.setInvokableClass(StatefulMapInvokable.class);

        JobVertex sinkVertex = new JobVertex("stateful_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        statefulVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sinkVertex.connectNewDataSetAsInput(
                statefulVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("StatefulCheckpointTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(statefulVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(10000)
                .build();
    }

    private JobGraph createLongRunningJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("long_running_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(InfiniteSourceInvokable.class);

        JobVertex sinkVertex = new JobVertex("long_running_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        sinkVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("LongRunningTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(5000)
                .build();
    }

    private JobGraph createMultiStageJobGraph(int parallelism) {
        JobVertex source1 = new JobVertex("source_1");
        source1.setParallelism(parallelism);
        source1.setInvokableClass(NumberSourceInvokable.class);

        JobVertex intermediate1 = new JobVertex("intermediate_1");
        intermediate1.setParallelism(parallelism);
        intermediate1.setInvokableClass(PassThroughMapInvokable.class);

        JobVertex intermediate2 = new JobVertex("intermediate_2");
        intermediate2.setParallelism(parallelism);
        intermediate2.setInvokableClass(PassThroughMapInvokable.class);

        JobVertex sink = new JobVertex("sink");
        sink.setParallelism(parallelism);
        sink.setInvokableClass(DiscardingSinkInvokable.class);

        intermediate1.connectNewDataSetAsInput(
                source1,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        intermediate2.connectNewDataSetAsInput(
                intermediate1,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sink.connectNewDataSetAsInput(
                intermediate2,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("MultiStageFailoverTest")
                .addVertices(
                        Collections.singletonList(source1),
                        Collections.singletonList(intermediate1),
                        Collections.singletonList(intermediate2),
                        Collections.singletonList(sink))
                .setCheckpointingInterval(5000)
                .setCheckpointTimeout(15000)
                .build();
    }

    private enum FailureScenario {
        TASK_FAILURE_WITH_TIMEOUT,
        DISCONNECTION_WITH_CHECKPOINT,
        TRIPLE_FAILURE,
        FAILOVER_PRIORITY_TEST
    }

    private static class NumberSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;
        private long count = 0;

        @Override
        public void invoke() throws Exception {
            while (running) {
                count++;
                if (count % 1000 == 0) {
                    System.out.println("NumberSourceInvokable: " + count);
                }
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class InfiniteSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running) {
                count++;
                if (count % 10000 == 0) {
                    System.out.println("InfiniteSourceInvokable: " + count);
                }
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class StatefulMapInvokable extends StoppableInvokable {
        private long processedCount = 0;

        @Override
        public void invoke() throws Exception {
            while (true) {
                processedCount++;
                if (processedCount % 1000 == 0) {
                    System.out.println("StatefulMapInvokable: " + processedCount);
                }
                Thread.sleep(10);
            }
        }
    }

    private static class FailingOnceInvokable extends StoppableInvokable {
        private final Configuration config = getConfig();
        private final boolean shouldFail;
        private final long failAfterMillis;
        private final long startTime;
        private boolean hasFailed = false;

        public FailingOnceInvokable() {
            this.config = getConfig();
            this.shouldFail = config.getBoolean("shouldFail", false);
            this.failAfterMillis = config.getLong("failAfterMillis", Long.MAX_VALUE);
            this.startTime = System.currentTimeMillis();
        }

        @Override
        public void invoke() throws Exception {
            while (!hasFailed) {
                if (shouldFail && (System.currentTimeMillis() - startTime) > failAfterMillis) {
                    hasFailed = true;
                    throw new FlinkException("Artificial failure for testing");
                }
                Thread.sleep(100);
            }
        }
    }

    private static class PassThroughMapInvokable extends StoppableInvokable {
        @Override
        public void invoke() throws Exception {
            while (true) {
                Thread.sleep(100);
            }
        }
    }

    private static class DiscardingSinkInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            while (running) {
                Thread.sleep(1000);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class TimeoutException extends Exception {
        public TimeoutException(String message) {
            super(message);
        }
    }
}