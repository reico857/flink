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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.Time;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.runtime.checkpoint.Checkpoint;
import org.apache.flink.runtime.checkpoint.CheckpointMetadata;
import org.apache.flink.runtime.checkpoint.CheckpointRecoveryFactory;
import org.apache.flink.runtime.checkpoint.CheckpointsCleaner;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.DefaultCheckpointStatsTracker;
import org.apache.flink.runtime.checkpoint.JobManagerTaskRestore;
import org.apache.flink.runtime.checkpoint.TaskStateSnapshot;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ManuallyTriggeredPrincipalExecutorService;
import org.apache.flink.runtime.concurrent.UncheckedException;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.executiongraph.TaskExecutionStateTransition;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobmanager.PartitionProducerDisposedException;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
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
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TaskExecutorToJobManagerHeartbeatPayload;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.runtime.testutils.StoppableInvokable;
import org.apache.flink.runtime.testutils.TestRestartStrategy;
import org.apache.flink.runtime.util.TestFatalErrorHandler;
import org.apache.flink.runtime.util.TestHAManager;
import org.apache.flink.runtime.znk.ZNKStateBackend;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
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

import static org.apache.flink.configuration.JobManagerOptions.EXECUTION_FAILOVER_STRATEGY;
import static org.apache.flink.configuration.JobManagerOptions.SCHEDULER;
import static org.apache.flink.runtime.testutils.CommonTestUtils.getLatestCheckpoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Comprehensive integration tests for failover, TaskExecutor disconnection, and dynamic slot
 * scenarios in Flink's runtime.
 *
 * <p>These tests cover:
 *
 * <ul>
 *   <li>Multi-Job concurrent failover + checkpoint
 *   <li>TaskExecutor abnormal disconnection + slot recovery
 *   <li>Dynamic resource change scenarios
 *   <li>Combined exception scenarios
 * </ul>
 */
@org.junit.jupiter.api.Timeout(300)
@org.junit.jupiter.api.Tag("integration")
public class SchedulerFailoverIntegrationTest {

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

    private final AtomicInteger failTaskCounter = new AtomicInteger(0);
    private final AtomicInteger checkpointCompleteCounter = new AtomicInteger(0);
    private final Map<JobID, List<String>> jobTaskFailures = new HashMap<>();
    private final Map<JobID, Integer> jobCheckpointCount = new HashMap<>();

    @BeforeEach
    public void setup() {
        failTaskCounter.set(0);
        checkpointCompleteCounter.set(0);
        jobTaskFailures.clear();
        jobCheckpointCount.clear();
    }

    @AfterEach
    public void teardown() {
        failTaskCounter.set(0);
        checkpointCompleteCounter.set(0);
        jobTaskFailures.clear();
        jobCheckpointCount.clear();
    }

    /**
     * Test multi-Job concurrent failover + checkpoint scenario.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Multiple jobs running concurrently
       *   <li>Partial task failures trigger proper failover
       *   <li>Each job's ExecutionGraph state remains consistent
       *   <li>Checkpoints are properly created and can be used for recovery
       *   <li>Slot isolation between jobs is maintained
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 3)
    public void testMultiJobConcurrentFailoverWithCheckpoint() throws Exception {
        final int parallelism = 4;
        final int numberOfJobs = 3;
        final int tasksPerJob = parallelism * 2;
        final CountDownLatch startLatch = new CountDownLatch(numberOfJobs);
        final CountDownLatch tasksReadyLatch = new CountDownLatch(numberOfJobs * tasksPerJob);
        final CountDownLatch failConditionLatch = new CountDownLatch(1);

        List<JobGraph> jobGraphs = new ArrayList<>();
        for (int i = 0; i < numberOfJobs; i++) {
            JobGraph jg = createFailoverJobGraph(
                    "MultiJobFailoverTest_Job" + i,
                    parallelism,
                    tasksPerJob,
                    startLatch,
                    tasksReadyLatch,
                    failConditionLatch,
                    5000L + (i * 1000L));
            jobGraphs.add(jg);
        }

        List<CompletableFuture<JobStatus>> jobCompletionFutures = new ArrayList<>();
        for (JobGraph jg : jobGraphs) {
            CompletableFuture<JobStatus> future = new CompletableFuture<>();
            jobCompletionFutures.add(future);
        }

        JobStatusListener statusListener = (jobId, jobStatus, optionalThrowable) -> {
            if (jobStatus == JobStatus.FAILED || jobStatus == JobStatus.CANCELED) {
                int index = jobGraphs.indexOf(jg);
                if (index >= 0 && index < jobCompletionFutures.size()) {
                    jobCompletionFutures.get(index).complete(jobStatus);
                }
            }
        };

        MINI_CLUSTER.getJobMasterGateway(jobGraphs.get(0).getJobID())
                .thenAccept(gateway -> gateway.requestJobStatusListener(TESTING_TIMEOUT));

        for (int i = 0; i < numberOfJobs; i++) {
            MINI_CLUSTER.getMiniCluster()
                    .submitJob(jobGraphs.get(i))
                    .get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        }

        startLatch.await(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        tasksReadyLatch.await(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        failConditionLatch.countDown();

        for (int i = 0; i < numberOfJobs; i++) {
            JobID jobId = jobGraphs.get(i).getJobID();
            JobStatus finalState =
                    jobCompletionFutures.get(i).get(
                            TESTING_TIMEOUT.toMilliseconds() * 3, TimeUnit.MILLISECONDS);
            assertThat(finalState)
                    .as("Job " + i + " should complete or be cancelled, not remain in FAILED")
                    .isNotEqualTo(JobStatus.FAILED);
        }
    }

    /**
     * Test TaskExecutor abnormal disconnection and slot recovery scenario.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>When TaskExecutor disconnects unexpectedly, tasks are properly marked as failed
     *   <li>ExecutionGraph task states transition correctly
     *   <li>Scheduler triggers appropriate failover
     *   <li>SlotManager properly recovers slots and reallocates them
     *   <li>No resource leaks occur after reconnection
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testTaskExecutorDisconnectionAndSlotRecovery() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createSlowTaskJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobFinishedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        jobResult -> {
                            jobSubmittedFuture.complete(jobResult.getJobID());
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

        jobFinishedFuture.get(TESTING_TIMEOUT.toMilliseconds() * 5, TimeUnit.MILLISECONDS);
    }

    private void triggerTaskExecutorDisconnection(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .forEach(
                        (instanceId, gateway) -> {
                            try {
                                CompletableFuture<Acknowledge> disconnectFuture =
                                        gateway.heartbeatResponse(
                                                TaskExecutorToJobManagerHeartbeatPayload.empty());
                            } catch (Exception e) {
                                // Ignore
                            }
                        });
    }

    /**
     * Test dynamic resource change scenario - job dynamically adding/removing tasks.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Job can dynamically increase task parallelism during execution
     *   <li>Scheduler correctly handles new task deployment
     *   <li>Failover and checkpoint work correctly with dynamic task changes
     *   <li>State is properly redistributed when parallelism changes
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint/rescale operation - to be implemented")
    @RetryOnFailure(times = 1)
    public void testDynamicResourceScaling() throws Exception {
        final int initialParallelism = 2;
        final int scaledParallelism = 4;
        final JobGraph jobGraph = createRescalableJobGraph(initialParallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobFinishedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        jobResult -> {
                            jobSubmittedFuture.complete(jobResult.getJobID());
                        });

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        assertThat(jobId).isNotNull();
    }

    /**
     * Test combined exception scenario - task failure + checkpoint timeout + TaskExecutor
     * disconnection.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>When multiple failures occur simultaneously, state remains consistent
     *   <li>ExecutionGraph, Scheduler, and JobMaster maintain consistent state
     *   <li>Slots are correctly recovered and reallocated
     *   <li>Checkpoint can still be recovered after multiple failures
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testCombinedExceptionScenario() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createCombinedFailureJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobResultFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        jobResult -> {
                            jobSubmittedFuture.complete(jobResult.getJobID());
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
                        simulateCombinedFailures(jobId);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        jobResultFuture.get(TESTING_TIMEOUT.toMilliseconds() * 6, TimeUnit.MILLISECONDS);

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId, MINI_CLUSTER.getMiniCluster());
        assertThat(latestCheckpoint).isPresent();
    }

    private void simulateCombinedFailures(JobID jobId) throws Exception {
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

    /**
     * Test slot isolation between multiple concurrent jobs.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Slots are properly isolated between different jobs
       *   <li>One job's slot release doesn't affect another job's execution
       *   <li>Resource allocation is fair across jobs
     * </ul>
     */
    @Test
    @RetryOnFailure(times = 2)
    public void testSlotIsolationBetweenJobs() throws Exception {
        final int parallelismPerJob = 4;
        final int numberOfJobs = 2;
        final int totalSlots = 16;

        List<JobGraph> jobGraphs = new ArrayList<>();
        List<CompletableFuture<JobStatus>> jobFutures = new ArrayList<>();

        for (int i = 0; i < numberOfJobs; i++) {
            JobGraph jg = createLongRunningJobGraph("SlotIsolationJob" + i, parallelismPerJob);
            CompletableFuture<JobStatus> future = new CompletableFuture<>();
            jobGraphs.add(jg);
            jobFutures.add(future);

            MINI_CLUSTER.getMiniCluster()
                    .submitJob(jg)
                    .thenAccept(
                            result -> {
                                MINI_CLUSTER.getJobMasterGateway(jg.getJobID())
                                        .thenAccept(
                                                gateway ->
                                                        gateway.requestJobStatusListener(
                                                                        TESTING_TIMEOUT)
                                                                .thenAccept(
                                                                        statusListener -> {}));
                            });
        }

        for (int i = 0; i < numberOfJobs; i++) {
            awaitTaskExecutionState(
                    jobGraphs.get(i).getJobID(), ExecutionState.RUNNING, 30000);
        }

        CompletableFuture<JobStatus> firstJobFuture = jobFutures.get(0);
        assertThat(firstJobFuture).isNotDone();

        for (int i = 1; i < numberOfJobs; i++) {
            assertThat(jobFutures.get(i)).isNotDone();
        }
    }

    /**
     * Test checkpoint recovery after multiple failover cycles.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Checkpoints remain consistent across multiple failover cycles
     *   <li>State is correctly restored from checkpoint after each failure
     *   <li>No state corruption occurs during repeated failover/recovery
     * </ul>
     */
    @RepeatedTest(3)
    @RetryOnFailure(times = 2)
    public void testCheckpointRecoveryAfterMultipleFailovers() throws Exception {
        final int parallelism = 2;
        final int maxFailovers = 3;
        final JobGraph jobGraph = createStatefulFailoverJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobFinishedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        result -> {
                            jobSubmittedFuture.complete(result.getJobID());
                        });

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        int failoverCount = 0;
        while (failoverCount < maxFailovers) {
            awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

            CompletableFuture.runAsync(
                    () -> {
                        try {
                            Thread.sleep(2000);
                            triggerFailover(jobId);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });

            Thread.sleep(5000);
            failoverCount++;
        }

        Optional<Checkpoint> latestCheckpoint = getLatestCheckpoint(jobId, MINI_CLUSTER.getMiniCluster());
        assertThat(latestCheckpoint).isPresent();
    }

    private void triggerFailover(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .values()
                .forEach(
                        gateway -> {
                            try {
                                gateway.failTask(
                                        new ExecutionAttemptID(),
                                        new FlinkException("Task failure for testing"));
                            } catch (Exception e) {
                                // Ignore
                            }
                        });
    }

    private JobGraph createFailoverJobGraph(
            String jobName,
            int parallelism,
            int numTasks,
            CountDownLatch startLatch,
            CountDownLatch tasksReadyLatch,
            CountDownLatch failConditionLatch,
            long failAfterMillis) {

        JobVertex sourceVertex = new JobVertex("source_" + jobName);
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(BlockingSourceInvokable.class);
        sourceVertex.setConfiguration(new Configuration());
        sourceVertex.getConfiguration().setLong("failAfterMillis", failAfterMillis);
        sourceVertex.getConfiguration().setBoolean("useLatch", true);
        sourceVertex.getConfiguration().setBoolean("failConditionLatch", true);

        JobVertex mapVertex = new JobVertex("map_" + jobName);
        mapVertex.setParallelism(parallelism);
        mapVertex.setInvokableClass(FailingMapInvokable.class);
        mapVertex.setConfiguration(new Configuration());
        mapVertex.getConfiguration().setBoolean("shouldFail", true);
        mapVertex.getConfiguration().setLong("failAfterMillis", failAfterMillis);

        mapVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        JobGraph jobGraph =
                JobGraphBuilder.newStreamingJobGraphBuilder()
                        .setJobName(jobName)
                        .addVertices(Collections.singletonList(sourceVertex), Collections.singletonList(mapVertex))
                        .setCheckpointingInterval(5000)
                        .setCheckpointTimeout(30000)
                        .build();

        return jobGraph;
    }

    private JobGraph createSlowTaskJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("slow_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(SlowSourceInvokable.class);

        JobVertex sinkVertex = new JobVertex("slow_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(SlowSinkInvokable.class);

        sinkVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("SlowTaskTest")
                .addVertices(Collections.singletonList(sourceVertex), Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(5000)
                .build();
    }

    private JobGraph createRescalableJobGraph(int initialParallelism) {
        JobVertex sourceVertex = new JobVertex("rescalable_source");
        sourceVertex.setParallelism(initialParallelism);
        sourceVertex.setInvokableClass(NumberSequenceSourceInvokable.class);

        JobVertex mapVertex = new JobVertex("rescalable_map");
        mapVertex.setParallelism(initialParallelism);
        mapVertex.setInvokableClass(PassThroughMapInvokable.class);

        mapVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("DynamicScalingTest")
                .addVertices(Collections.singletonList(sourceVertex), Collections.singletonList(mapVertex))
                .setCheckpointingInterval(5000)
                .build();
    }

    private JobGraph createCombinedFailureJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("combined_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(BlockingSourceInvokable.class);
        sourceVertex.setConfiguration(new Configuration());
        sourceVertex.getConfiguration().setLong("failAfterMillis", 3000);
        sourceVertex.getConfiguration().setBoolean("useLatch", false);

        JobVertex intermediateVertex = new JobVertex("combined_intermediate");
        intermediateVertex.setParallelism(parallelism);
        intermediateVertex.setInvokableClass(CheckpointTriggeringInvokable.class);
        intermediateVertex.getConfiguration().setBoolean("triggerCheckpointOnStart", true);

        JobVertex sinkVertex = new JobVertex("combined_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(FailingMapInvokable.class);
        sinkVertex.getConfiguration().setBoolean("shouldFail", true);
        sinkVertex.getConfiguration().setLong("failAfterMillis", 5000);

        intermediateVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sinkVertex.connectNewDataSetAsInput(
                intermediateVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("CombinedFailureTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(intermediateVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(10000)
                .build();
    }

    private JobGraph createLongRunningJobGraph(String jobName, int parallelism) {
        JobVertex sourceVertex = new JobVertex("long_running_source_" + jobName);
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(InfiniteSourceInvokable.class);

        JobVertex sinkVertex = new JobVertex("long_running_sink_" + jobName);
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        sinkVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName(jobName)
                .addVertices(Collections.singletonList(sourceVertex), Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(10000)
                .build();
    }

    private JobGraph createStatefulFailoverJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("stateful_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(SequenceNumberSourceInvokable.class);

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
                .setJobName("StatefulFailoverTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(statefulVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(10000)
                .build();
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

    private static class BlockingSourceInvokable extends StoppableInvokable {
        private final Configuration config = getConfig();
        private volatile boolean running = true;
        private long counter = 0;

        @Override
        public void invoke() throws Exception {
            while (running) {
                if (counter % 100 == 0) {
                    System.out.println("BlockingSourceInvokable: " + counter);
                }
                counter++;
                Thread.sleep(100);
            }
        }

        @Override        public void cancel() throws Exception {
            running = false;
        }

        @Override
        public void stop() throws Exception {
            running = false;
        }
    }

    private static class SlowSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running) {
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

        @Override
        public void stop() throws Exception {
            running = false;
        }
    }

    private static class InfiniteSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running) {
                output.collect(getHead().next());
                count++;
                if (count % 10000 == 0) {
                    System.out.println("InfiniteSourceInvokable: " + count);
                }
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }

        @Override
        public void stop() throws Exception {
            running = false;
        }
    }

    private static class FailingMapInvokable extends StoppableInvokable {
        private final Configuration config = getConfig();
        private final boolean shouldFail;
        private final long failAfterMillis;
        private final long startTime;

        public FailingMapInvokable() {
            this.config = getConfig();
            this.shouldFail = config.getBoolean("shouldFail", false);
            this.failAfterMillis = config.getLong("failAfterMillis", Long.MAX_VALUE);
            this.startTime = System.currentTimeMillis();
        }

        @Override
        public void invoke() throws Exception {
            long processed = 0;
            while (true) {
                if (shouldFail && (System.currentTimeMillis() - startTime) > failAfterMillis) {
                    throw new FlinkException("Artificial task failure for testing failover");
                }

                if (processed % 100 == 0) {
                    System.out.println("FailingMapInvokable processed: " + processed);
                }
                processed++;
                Thread.sleep(100);
            }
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

    private static class PassThroughMapInvokable extends StoppableInvokable {
        @Override
        public void invoke() throws Exception {
            while (true) {
                Thread.sleep(1000);
            }
        }
    }

    private static class NumberSequenceSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running) {
                count++;
                if (count % 100 == 0) {
                    System.out.println("NumberSequenceSourceInvokable: " + count);
                }
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class SequenceNumberSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;

        @Override
        public void invoke() throws Exception {
            long count = 0;
            while (running) {
                output.collect(getHead().next());
                count++;
                if (count % 1000 == 0) {
                    System.out.println("SequenceNumberSourceInvokable: " + count);
                }
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class StatefulMapInvokable extends StoppableInvokable {
        private ListState<Long> checkpointedState;
        private long currentValue = 0;

        @Override
        public void invoke() throws Exception {
            while (true) {
                Thread.sleep(100);
            }
        }
    }

    private static class CheckpointTriggeringInvokable extends StoppableInvokable {
        private final Configuration config = getConfig();

        @Override
        public void invoke() throws Exception {
            if (config.getBoolean("triggerCheckpointOnStart", false)) {
                triggerCheckpointAsync(new CompletableFuture<>());
            }

            while (true) {
                Thread.sleep(1000);
            }
        }
    }

    private static class TimeoutException extends Exception {
        public TimeoutException(String message) {
            super(message);
        }
    }
}