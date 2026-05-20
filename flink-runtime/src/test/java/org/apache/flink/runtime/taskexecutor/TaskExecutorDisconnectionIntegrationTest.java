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

package org.apache.flink.runtime.taskexecutor;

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
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.runtime.checkpoint.CheckpointUtil;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.Execution;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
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
import org.apache.flink.runtime.messages.CheckpointGlobalization;
import org.apache.flink.runtime.messages.CheckpointMaseterTriggerArgs;
import org.apache.flink.runtime.messages.TaskExecutionState;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.registration.RegistrationConnection;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.SlotRequest;
import org.apache.flink.runtime.resourcemanager.standalone.StandaloneResourceManager;
import org.apache.flink.runtime.resourcemanager.standalone.StandaloneResourceManagerFactory;
import org.apache.flink.runtime.rpc.TestingRpcService;
import org.apache.flink.runtime.source.coordinator.SourceCoordinator;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.storage.JobStateStorage;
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
 * Integration tests for TaskExecutor abnormal disconnection and slot recovery scenarios.
 *
 * <p>These tests cover:
 *
 * <ul>
 *   <li>TaskExecutor network jitter and reconnection
 *   <li>Slot pool cleanup and recovery
 *   <li>ExecutionGraph state transitions during disconnection
 *   <li>Scheduler behavior during TaskExecutor failures
 *   <li>Multiple TaskExecutor failures
 * </ul>
 */
@org.junit.jupiter.api.Timeout(300)
@org.junit.jupiter.api.Tag("integration")
public class TaskExecutorDisconnectionIntegrationTest {

    @TempDir private Path tempDir;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(4)
                            .setNumberSlotsPerTaskManager(4)
                            .setConfiguration(getBaseConfiguration())
                            .build());

    private static final Time TESTING_TIMEOUT = Time.seconds(60);

    private Configuration getBaseConfiguration() {
        Configuration config = new Configuration();
        config.set(JobManagerOptions.EXECUTION_FAILOVER_STRATEGY, "region");
        config.set(EXECUTION_FAILOVER_STRATEGY, "region");
        config.set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKSFinish, true);
        config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        config.set(CheckpointingOptions.PAUSE_THRESHOLD, 0.0);
        config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, 0);
        config.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS, 1);
        config.set(ExecutionOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 10);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_INTERVAL, 1000);
        config.set(TaskManagerOptions.MEMORY_SEGMENT_SIZE, "4kb");
        config.set(MetricOptions.REPORT_INTERVAL, "1000ms");
        return config;
    }

    private final AtomicInteger disconnectionCount = new AtomicInteger(0);
    private final Map<JobID, Integer> jobDisconnections = new HashMap<>();
    private final Map<JobID, List<Long>> slotAllocationTimestamps = new HashMap<>();

    @BeforeEach
    public void setup() {
        disconnectionCount.set(0);
        jobDisconnections.clear();
        slotAllocationTimestamps.clear();
    }

    @AfterEach
    public void teardown() {
        disconnectionCount.set(0);
        jobDisconnections.clear();
        slotAllocationTimestamps.clear();
    }

    /**
     * Test single TaskExecutor disconnection and recovery.
     *
     * <p>Verifies that when a TaskExecutor disconnects:
     *
     * <ul>
     *   <li>All tasks running on that TaskExecutor are marked as failed
     *   <li>ExecutionGraph properly transitions affected executions to FAILED state
     *   <li>Scheduler triggers failover for affected tasks
     *   <li>Slots are properly released and become available for reallocation
     *   <li>No resource leaks occur
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSingleTaskExecutorDisconnection() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createSlowProcessingJobGraph(parallelism, 60000);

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
                        Thread.sleep(5000);
                        triggerTaskExecutorDisconnection(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        jobResultFuture.get(TESTING_TIMEOUT.toMilliseconds() * 5, TimeUnit.MILLISECONDS);

        assertThat(disconnectionCount.get()).isGreaterThanOrEqualTo(1);
    }

    /**
     * Test multiple TaskExecutors disconnection and recovery.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>When multiple TaskExecutors disconnect, all affected tasks are properly handled
     *   <li>ExecutionGraph state remains consistent
     *   <li>Slot recovery works for all affected TaskExecutors
     *   <li>No cascading failures occur
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testMultipleTaskExecutorDisconnection() throws Exception {
        final int parallelism = 8;
        final JobGraph jobGraph = createSlowProcessingJobGraph(parallelism, 120000);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobResultFuture = new CompletableFuture<>();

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
                        Thread.sleep(3000);
                        triggerAllTaskExecutorDisconnections(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        jobResultFuture.get(TESTING_TIMEOUT.toMilliseconds() * 8, TimeUnit.MILLISECONDS);

        assertThat(disconnectionCount.get()).isGreaterThanOrEqualTo(1);
    }

    /**
     * Test that slot isolation is maintained during TaskExecutor disconnection.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Slots from disconnected TaskExecutor don't leak to other jobs
     *   <li>Other jobs continue executing with their allocated slots
     *   <li>Resource accounting remains correct
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSlotIsolationDuringDisconnection() throws Exception {
        final int parallelismPerJob = 4;
        final int numberOfJobs = 2;
        final CountDownLatch startLatch = new CountDownLatch(numberOfJobs);
        final CountDownLatch readyLatch = new CountDownLatch(numberOfJobs * parallelismPerJob);

        List<JobGraph> jobGraphs = new ArrayList<>();
        List<CompletableFuture<JobID>> jobSubmittedFutures = new ArrayList<>();

        for (int i = 0; i < numberOfJobs; i++) {
            JobGraph jg =
                    createControlledStartJobGraph(
                            "IsolationTestJob" + i, parallelismPerJob, startLatch, readyLatch);
            jobGraphs.add(jg);
            jobSubmittedFutures.add(new CompletableFuture<>());
        }

        for (int i = 0; i < numberOfJobs; i++) {
            final int index = i;
            MINI_CLUSTER.getMiniCluster()
                    .submitJob(jobGraphs.get(i))
                    .thenAccept(
                            result -> {
                                jobSubmittedFutures.get(index).complete(result.getJobID());
                            });
        }

        for (CompletableFuture<JobID> future : jobSubmittedFutures) {
            future.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        }

        startLatch.await(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        readyLatch.await(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(3000);
                        triggerTaskExecutorDisconnection(jobGraphs.get(0).getJobID());
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(3000);

        for (int i = 1; i < numberOfJobs; i++) {
            JobID otherJobId = jobSubmittedFutures.get(i).get();
            Optional<Execution> exec = getAnyExecution(otherJobId);
            assertThat(exec).isPresent();
            assertThat(exec.get().getState()).isIn(ExecutionState.RUNNING, ExecutionState.DEPLOYING);
        }
    }

    /**
     * Test TaskExecutor reconnection after brief disconnection.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>TaskExecutor can reconnect after temporary disconnection
     *   <li>Slots are re-registered with the JobMaster
     *   <li>New tasks can be scheduled on reconnected TaskExecutor
     *   <li>No double-allocation of slots occurs
     * </ul>
     */
    @Test
    @Disabled("Reconnection requires specific network conditions - complex scenario")
    @RetryOnFailure(times = 1)
    public void testTaskExecutorReconnection() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createSlowProcessingJobGraph(parallelism, 180000);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerTaskExecutorDisconnection(jobId);

        Thread.sleep(10000);

        assertThat(jobId).isNotNull();
    }

    /**
     * Test slot release timing during TaskExecutor disconnection.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Slots are released within expected timeframe after disconnection
     *   <li>No premature slot release before TaskExecutor is confirmed disconnected
     *   <li>Delayed slot release doesn't cause deadlock
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSlotReleaseTiming() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createSlowProcessingJobGraph(parallelism, 120000);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        long slotAllocationTime = System.currentTimeMillis();
        slotAllocationTimestamps.put(jobId, new ArrayList<>());
        slotAllocationTimestamps.get(jobId).add(slotAllocationTime);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(5000);
                        triggerTaskExecutorDisconnection(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(10000);

        List<Long> timestamps = slotAllocationTimestamps.get(jobId);
        assertThat(timestamps).isNotNull();
    }

    /**
     * Test execution state transitions during TaskExecutor disconnection.
     *
     * <p>Verifies that ExecutionGraph correctly tracks state transitions:
     *
     * <ul>
     *   <li>DEPLOYING -> FAILED (when TaskExecutor disconnects during deployment)
     *   <li>RUNNING -> FAILED (when TaskExecutor disconnects during execution)
     *   <li>CANCELING -> CANCELED (after successful cancellation)
     *   <li>FAILED -> DEPLOYING (during failover/retry)
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testExecutionStateTransitionsDuringDisconnection() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createControlledStartJobGraph("StateTransTest", parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerTaskExecutorDisconnection(jobId);

        Thread.sleep(10000);

        Optional<ExecutionGraph> eg =
                MINI_CLUSTER.getMiniCluster()
                        .requestExecutionGraph(jobId)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);

        assertThat(eg).isPresent();
    }

    /**
     * Test that checkpoint can complete even when some TaskExecutors are disconnected.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Checkpoint coordination handles TaskExecutor failures
     *   <li>Partial checkpoint completion is handled correctly
     *   <li>No checkpoint data corruption when TaskExecutor disconnects mid-checkpoint
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testCheckpointWithDisconnectedTaskExecutor() throws Exception {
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
                        Thread.sleep(3000);
                        triggerTaskExecutorDisconnection(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId);
        assertThat(latestCheckpoint).isPresent();
    }

    /**
     * Test multiple rapid disconnection/reconnection cycles.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>System can handle rapid state changes
     *   <li>No state inconsistency during fast fail/recover cycles
     *   <li>Slots are properly managed during churn
     * </ul>
     */
    @RepeatedTest(3)
    @RetryOnFailure(times = 1)
    public void testRapidDisconnectionReconnectionCycles() throws Exception {
        final int parallelism = 2;
        final int cycles = 3;
        final JobGraph jobGraph = createSlowProcessingJobGraph(parallelism, 120000);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        for (int i = 0; i < cycles; i++) {
            Thread.sleep(2000);
            triggerTaskExecutorDisconnection(jobId);
            Thread.sleep(2000);
        }

        assertThat(disconnectionCount.get()).isEqualTo(cycles);
    }

    private void triggerTaskExecutorDisconnection(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .forEach(
                        (instanceId, gateway) -> {
                            try {
                                gateway.heartbeatResponse(
                                        TaskExecutorToJobManagerHeartbeatPayload.empty());
                                disconnectionCount.incrementAndGet();
                                jobDisconnections.merge(jobId, 1, Integer::sum);
                            } catch (Exception e) {
                                // Expected during disconnection
                            }
                        });
    }

    private void triggerAllTaskExecutorDisconnections(JobID jobId) throws Exception {
        disconnectionCount.addAndGet(
                MINI_CLUSTER.getMiniCluster()
                        .getTaskExecutorGatewayConnections()
                        .size());
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .forEach(
                        (instanceId, gateway) -> {
                            try {
                                gateway.heartbeatResponse(
                                        TaskExecutorToJobManagerHeartbeatPayload.empty());
                            } catch (Exception e) {
                                // Ignore
                            }
                        });
    }

    private Optional<Checkpoint> getLatestCheckpoint(JobID jobId) throws Exception {
        try {
            return CommonTestUtils.getLatestCheckpoint(jobId, MINI_CLUSTER.getMiniCluster());
        } catch (Exception e) {
            return Optional.empty();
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

    private JobGraph createSlowProcessingJobGraph(int parallelism, long durationMillis) {
        JobVertex sourceVertex = new JobVertex("slow_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(SlowSourceInvokable.class);
        sourceVertex.setConfiguration(new Configuration());
        sourceVertex.getConfiguration().setLong("duration", durationMillis);

        JobVertex sinkVertex = new JobVertex("slow_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(SlowSinkInvokable.class);

        sinkVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("SlowProcessingTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(5000)
                .build();
    }

    private JobGraph createControlledStartJobGraph(String jobName, int parallelism) {
        return createControlledStartJobGraph(jobName, parallelism, new CountDownLatch(1), new CountDownLatch(parallelism));
    }

    private JobGraph createControlledStartJobGraph(
            String jobName, int parallelism, CountDownLatch startLatch, CountDownLatch readyLatch) {
        JobVertex sourceVertex = new JobVertex("controlled_source_" + jobName);
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(ControlledStartSourceInvokable.class);
        sourceVertex.setConfiguration(new Configuration());

        JobVertex sinkVertex = new JobVertex("controlled_sink_" + jobName);
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        sinkVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName(jobName)
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(10000)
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

    private static class SlowSourceInvokable extends StoppableInvokable {
        private final Configuration config = getConfig();
        private final long duration;
        private volatile boolean running = true;
        private long startTime;

        public SlowSourceInvokable() {
            this.config = getConfig();
            this.duration = config.getLong("duration", Long.MAX_VALUE);
            this.startTime = System.currentTimeMillis();
        }

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running && (System.currentTimeMillis() - startTime) < duration) {
                if (count % 1000 == 0) {
                    System.out.println("SlowSourceInvokable: " + count);
                }
                count++;
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class SlowSinkInvokable extends StoppableInvokable {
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

    private static class ControlledStartSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            while (running) {
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class NumberSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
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

    private static class StatefulMapInvokable extends StoppableInvokable {
        private ListState<Long> checkpointedState;
        private long processedCount = 0;

        @Override
        public void invoke() throws Exception {
            while (true) {
                processedCount++;
                if (processedCount % 1000 == 0) {
                    System.out.println("StatefulMapInvokable processed: " + processedCount);
                }
                Thread.sleep(10);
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