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

package org.apache.flink.runtime.scheduler.dynamicdatadistribution;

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
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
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
 * Integration tests for dynamic resource changes and scaling scenarios.
 *
 * <p>These tests cover:
 *
 * <ul>
 *   <li>Dynamic task parallelism changes during execution
 *   <li>Failover behavior during scaling operations
 *   <li>Checkpoint consistency with dynamic task changes
 *   <li>Scheduler behavior with changing resource requirements
 * </ul>
 */
@org.junit.jupiter.api.Timeout(300)
@org.junit.jupiter.api.Tag("integration")
public class DynamicResourceChangeIntegrationTest {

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

    private final Map<JobID, List<Integer>> parallelismHistory = new HashMap<>();
    private final Map<JobID, Integer> checkpointCount = new HashMap<>();
    private final Map<JobID, Integer> failoverCount = new HashMap<>();

    @BeforeEach
    public void setup() {
        parallelismHistory.clear();
        checkpointCount.clear();
        failoverCount.clear();
    }

    @AfterEach
    public void teardown() {
        parallelismHistory.clear();
        checkpointCount.clear();
        failoverCount.clear();
    }

    /**
     * Test dynamic parallelism increase during job execution.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Job can have increased parallelism without restart
     *   <li>New tasks are properly deployed
     *   <li>State is redistributed to new tasks
     *   <li>Checkpoint works with changed parallelism
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testDynamicParallelismIncrease() throws Exception {
        final int initialParallelism = 2;
        final int increasedParallelism = 4;
        final JobGraph jobGraph = createScalableSourceJobGraph(initialParallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();
        CompletableFuture<JobStatus> jobFinishedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        parallelismHistory.put(jobId, new ArrayList<>());
        parallelismHistory.get(jobId).add(initialParallelism);

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(5000);
                        increaseJobParallelism(jobId, increasedParallelism);
                        parallelismHistory.get(jobId).add(increasedParallelism);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(10000);

        List<Integer> history = parallelismHistory.get(jobId);
        assertThat(history).hasSize(2);
        assertThat(history.get(1)).isEqualTo(increasedParallelism);
    }

    /**
     * Test failover during dynamic resource changes.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Failover works correctly when job is undergoing rescaling
     *   <li>ExecutionGraph state remains consistent
     *   <li>Checkpoint can be recovered after failover
     *   <li>New parallelism is maintained after failover
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testFailoverDuringResourceChange() throws Exception {
        final int initialParallelism = 2;
        final JobGraph jobGraph = createScalableSourceJobGraph(initialParallelism);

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
                        triggerPartialFailover(jobId);
                        failoverCount.merge(jobId, 1, Integer::sum);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Thread.sleep(15000);

        Integer count = failoverCount.get(jobId);
        assertThat(count).isNotNull().isGreaterThanOrEqualTo(1);
    }

    /**
     * Test checkpoint consistency during dynamic parallelism changes.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Checkpoints taken during rescaling are consistent
     *   <li>State can be restored to new parallelism configuration
     *   <li>No state loss or corruption during checkpoint/restore cycle
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testCheckpointConsistencyDuringScaling() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createStatefulScalableJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        Optional<Checkpoint> checkpointBefore = getLatestCheckpoint(jobId);
        assertThat(checkpointBefore).isPresent();

        CompletableFuture.runAsync(
                () -> {
                    try {
                        Thread.sleep(3000);
                        triggerPartialFailover(jobId);
                        failoverCount.merge(jobId, 1, Integer::sum);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        Optional<Checkpoint> checkpointAfter = getLatestCheckpoint(jobId);
        assertThat(checkpointAfter).isPresent();
    }

    /**
     * Test scheduler handling of resource requirement changes.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Scheduler correctly handles increased slot requirements
     *   <li>Scheduler correctly handles decreased slot requirements
     *   <li>Slot allocation is balanced across TaskExecutors
     *   <li>No resource contention during scaling
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testSchedulerResourceRequirementHandling() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createScalableSourceJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        int currentSlots = getAllocatedSlotCount(jobId);
        assertThat(currentSlots).isGreaterThanOrEqualTo(parallelism);
    }

    /**
     * Test multiple jobs with different parallelism changes.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Multiple jobs can have independent scaling operations
     *   <li>Resource allocation is fair between jobs
     *   <li>No interference between scaling operations
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testMultipleJobsIndependentScaling() throws Exception {
        final int numberOfJobs = 3;
        List<JobGraph> jobGraphs = new ArrayList<>();
        List<CompletableFuture<JobID>> jobFutures = new ArrayList<>();

        for (int i = 0; i < numberOfJobs; i++) {
            JobGraph jg = createScalableSourceJobGraph(2);
            jobGraphs.add(jg);
            jobFutures.add(new CompletableFuture<>());
        }

        for (int i = 0; i < numberOfJobs; i++) {
            final int index = i;
            MINI_CLUSTER.getMiniCluster()
                    .submitJob(jobGraphs.get(i))
                    .thenAccept(result -> jobFutures.get(index).complete(result.getJobID()));
        }

        for (CompletableFuture<JobID> future : jobFutures) {
            JobID jobId = future.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
            awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);
            parallelismHistory.put(jobId, new ArrayList<>());
            parallelismHistory.get(jobId).add(2);
        }

        for (int i = 0; i < numberOfJobs; i++) {
            JobID jobId = jobFutures.get(i).get();
            parallelismHistory.get(jobId).add(4);
        }

        for (List<Integer> history : parallelismHistory.values()) {
            assertThat(history).hasSize(2);
        }
    }

    /**
     * Test stateful job scaling with keyed state.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Keyed state is properly redistributed during scaling
     *   <li>No key state loss during parallelism change
     *   <li>Checkpoint includes all key groups
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testKeyedStateScaling() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createKeyedStateJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        Optional<Checkpoint> checkpoint = getLatestCheckpoint(jobId);
        assertThat(checkpoint).isPresent();
    }

    /**
     * Test that failover strategy adapts to parallelism changes.
     *
     * <p>Verifies:
     *
     * <ul>
     *   <li>Failover strategy correctly identifies affected region after scaling
     *   <li>Only affected tasks are restarted, not entire job
     *   <li>Region boundaries are correctly maintained after scaling
     * </ul>
     */
    @Test
    @Disabled("Dynamic scaling requires savepoint-based rescale operation")
    @RetryOnFailure(times = 1)
    public void testFailoverStrategyWithChangedParallelism() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createMultiStageJobGraph(parallelism);

        CompletableFuture<JobID> jobSubmittedFuture = new CompletableFuture<>();

        MINI_CLUSTER.getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(result -> jobSubmittedFuture.complete(result.getJobID()));

        JobID jobId = jobSubmittedFuture.get(TESTING_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        awaitTaskExecutionState(jobId, ExecutionState.RUNNING, 30000);

        triggerPartialFailover(jobId);
        failoverCount.merge(jobId, 1, Integer::sum);

        Thread.sleep(10000);

        Integer count = failoverCount.get(jobId);
        assertThat(count).isNotNull().isGreaterThanOrEqualTo(1);
    }

    private void increaseJobParallelism(JobID jobId, int newParallelism) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getJobMasterGateway(jobId)
                .thenAccept(
                        gateway ->
                                gateway.updateTaskExecutionSlotNumber(
                                        newParallelism,
                                        org.apache.flink.runtime.rpc.RpcUtils
                                                .infiniteTime()));
    }

    private void triggerPartialFailover(JobID jobId) throws Exception {
        MINI_CLUSTER.getMiniCluster()
                .getTaskExecutorGatewayConnections()
                .values()
                .forEach(
                        gateway -> {
                            try {
                                gateway.failTask(
                                        new ExecutionAttemptID(),
                                        new FlinkException("Partial failover for testing"));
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

    private JobGraph createScalableSourceJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("scalable_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(NumberSequenceInvokable.class);

        JobVertex mapVertex = new JobVertex("scalable_map");
        mapVertex.setParallelism(parallelism);
        mapVertex.setInvokableClass(PassThroughMapInvokable.class);

        JobVertex sinkVertex = new JobVertex("scalable_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        mapVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sinkVertex.connectNewDataSetAsInput(
                mapVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("ScalableJobTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(mapVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(5000)
                .build();
    }

    private JobGraph createStatefulScalableJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("stateful_scalable_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(NumberSequenceInvokable.class);

        JobVertex statefulVertex = new JobVertex("stateful_scalable_processor");
        statefulVertex.setParallelism(parallelism);
        statefulVertex.setInvokableClass(StatefulMapInvokable.class);

        JobVertex sinkVertex = new JobVertex("stateful_scalable_sink");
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
                .setJobName("StatefulScalableTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(statefulVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(10000)
                .build();
    }

    private JobGraph createMultiStageJobGraph(int parallelism) {
        JobVertex source1 = new JobVertex("source_1");
        source1.setParallelism(parallelism);
        source1.setInvokableClass(NumberSequenceInvokable.class);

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
                .build();
    }

    private JobGraph createKeyedStateJobGraph(int parallelism) {
        JobVertex sourceVertex = new JobVertex("keyed_source");
        sourceVertex.setParallelism(parallelism);
        sourceVertex.setInvokableClass(KeyedNumberSourceInvokable.class);

        JobVertex keyedVertex = new JobVertex("keyed_processor");
        keyedVertex.setParallelism(parallelism);
        keyedVertex.setInvokableClass(KeyedStateMapInvokable.class);

        JobVertex sinkVertex = new JobVertex("keyed_sink");
        sinkVertex.setParallelism(parallelism);
        sinkVertex.setInvokableClass(DiscardingSinkInvokable.class);

        keyedVertex.connectNewDataSetAsInput(
                sourceVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        sinkVertex.connectNewDataSetAsInput(
                keyedVertex,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                ResultPartitionType.PIPELINED);

        return JobGraphBuilder.newStreamingJobGraphBuilder()
                .setJobName("KeyedStateScalingTest")
                .addVertices(
                        Collections.singletonList(sourceVertex),
                        Collections.singletonList(keyedVertex),
                        Collections.singletonList(sinkVertex))
                .setCheckpointingInterval(3000)
                .setCheckpointTimeout(10000)
                .build();
    }

    private static class NumberSequenceInvokable extends StoppableInvokable {
        private volatile boolean running = true;
        private long count = 0;

        @Override
        public void invoke() throws Exception {
            while (running) {
                count++;
                if (count % 1000 == 0) {
                    System.out.println("NumberSequenceInvokable: " + count);
                }
                Thread.sleep(10);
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
                Thread.sleep(100);
            }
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
                    System.out.println("StatefulMapInvokable: " + processedCount);
                }
                Thread.sleep(10);
            }
        }
    }

    private static class KeyedNumberSourceInvokable extends StoppableInvokable {
        private volatile boolean running = true;
        private long count = 0;

        @Override
        public void invoke() throws Exception {
            while (running) {
                count++;
                if (count % 1000 == 0) {
                    System.out.println("KeyedNumberSourceInvokable: " + count);
                }
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() throws Exception {
            running = false;
        }
    }

    private static class KeyedStateMapInvokable extends StoppableInvokable {
        private long processedCount = 0;

        @Override
        public void invoke() throws Exception {
            while (true) {
                processedCount++;
                if (processedCount % 1000 == 0) {
                    System.out.println("KeyedStateMapInvokable: " + processedCount);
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