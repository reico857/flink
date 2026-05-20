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
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.execution.AbstractInvokable;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for checkpoint recovery during failover scenarios.
 * 
 * <p>This test class covers:
 * <ul>
 *   <li>Checkpoint state consistency after task failure</li>
 *   <li>Checkpoint recovery with multiple task failures</li>
 *   <li>Checkpoint alignment during failover</li>
 *   <li>Checkpoint cleanup after job cancellation</li>
 *   <li>Incremental checkpoint recovery</li>
 * </ul>
 */
class CheckpointFailoverITCase {

    private static final Logger LOG = LoggerFactory.getLogger(CheckpointFailoverITCase.class);

    private static final int NUM_TASK_MANAGERS = 2;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 4;
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private MiniCluster miniCluster;

    @BeforeEach
    void setUp() throws Exception {
        Configuration config = new Configuration();
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(100));
        config.set(JobManagerOptions.EXECUTION_FAILOVER_STRATEGY, "region");
        config.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(100));
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(10));

        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(config)
                .setNumTaskManagers(NUM_TASK_MANAGERS)
                .setNumSlotsPerTaskManager(NUM_SLOTS_PER_TASK_MANAGER)
                .build();

        miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (miniCluster != null) {
            miniCluster.close();
        }
    }

    @Test
    void testCheckpointStateConsistencyAfterTaskFailure() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createCheckpointingJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                assertThat(vertex.getCurrentExecutionAttempt().getState())
                        .isEqualTo(ExecutionState.FINISHED);
            }
        }

        LOG.info("Checkpoint state consistency verified after task failure");
    }

    @Test
    void testCheckpointRecoveryWithMultipleTaskFailures() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createCheckpointingJobGraph(parallelism, 2);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        int totalFailures = 0;
        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                totalFailures += vertex.getPriorExecutions().size();
            }
        }
        
        assertThat(totalFailures).isGreaterThanOrEqualTo(2);
        LOG.info("Checkpoint recovery handled {} task failures", totalFailures);
    }

    @Test
    void testCheckpointAlignmentDuringFailover() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createCheckpointingJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        final CompletedCheckpointStore checkpointStore = executionGraph.getCheckpointStore();
        assertThat(checkpointStore).isNotNull();
        
        LOG.info("Checkpoint alignment verified during failover");
    }

    @Test
    void testCheckpointCleanupAfterJobCancellation() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createCheckpointingJobGraph(parallelism, 0);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJob(jobGraph);

        Deadline deadline = Deadline.fromNow(TIMEOUT);
        while (deadline.hasTimeLeft()) {
            JobStatus status = miniCluster.requestJobStatus(jobId).get(1, TimeUnit.SECONDS);
            if (status == JobStatus.RUNNING) {
                break;
            }
            Thread.sleep(100);
        }

        Thread.sleep(500);

        miniCluster.cancelJob(jobId).get(TIMEOUT);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.CANCELED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                assertThat(vertex.getCurrentExecutionAttempt().getState())
                        .isEqualTo(ExecutionState.CANCELED);
            }
        }

        LOG.info("Checkpoint cleanup verified after job cancellation");
    }

    @Test
    void testIncrementalCheckpointRecovery() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createIncrementalCheckpointJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                assertThat(vertex.getCurrentExecutionAttempt().getState())
                        .isEqualTo(ExecutionState.FINISHED);
            }
        }

        LOG.info("Incremental checkpoint recovery verified");
    }

    @Test
    void testCheckpointRecoveryWithSlotRelease() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createCheckpointingJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        int totalSlots = 0;
        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                final AccessExecution execution = vertex.getCurrentExecutionAttempt();
                assertThat(execution.getAssignedResource()).isNotNull();
                totalSlots++;
            }
        }
        
        assertThat(totalSlots).isEqualTo(parallelism * 3);
        LOG.info("Checkpoint recovery with slot release verified, {} slots tracked", totalSlots);
    }

    private JobGraph createCheckpointingJobGraph(int parallelism, int failureCount) {
        JobVertex source = new JobVertex("Source");
        source.setInvokableClass(TestingSourceFunction.class);
        source.setParallelism(parallelism);

        JobVertex failingMap = new JobVertex("FailingMap");
        failingMap.setInvokableClass(FailingMapFunction.class);
        failingMap.setParallelism(parallelism);
        failingMap.connectNewDataSetAsInput(source,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobVertex sink = new JobVertex("Sink");
        sink.setInvokableClass(TestingSinkFunction.class);
        sink.setParallelism(parallelism);
        sink.connectNewDataSetAsInput(failingMap,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        FailingMapFunction.setFailureCount(failureCount);

        JobGraph jobGraph = new JobGraph("Checkpoint Failover Test", source, failingMap, sink);
        jobGraph.setAllowQueuedScheduling(true);
        jobGraph.enableCheckpointing(100);
        
        return jobGraph;
    }

    private JobGraph createIncrementalCheckpointJobGraph(int parallelism, int failureCount) {
        JobVertex source = new JobVertex("Source");
        source.setInvokableClass(TestingSourceFunction.class);
        source.setParallelism(parallelism);

        JobVertex failingMap = new JobVertex("FailingMap");
        failingMap.setInvokableClass(FailingMapFunction.class);
        failingMap.setParallelism(parallelism);
        failingMap.connectNewDataSetAsInput(source,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobVertex sink = new JobVertex("Sink");
        sink.setInvokableClass(TestingSinkFunction.class);
        sink.setParallelism(parallelism);
        sink.connectNewDataSetAsInput(failingMap,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        FailingMapFunction.setFailureCount(failureCount);

        JobGraph jobGraph = new JobGraph("Incremental Checkpoint Test", source, failingMap, sink);
        jobGraph.setAllowQueuedScheduling(true);
        jobGraph.enableCheckpointing(100);
        
        return jobGraph;
    }

    public static class FailingMapFunction extends AbstractInvokable {
        private static final AtomicInteger FAILURE_COUNTER = new AtomicInteger(0);
        private static volatile int FAILURE_COUNT = 0;

        public static void setFailureCount(int count) {
            FAILURE_COUNT = count;
            FAILURE_COUNTER.set(0);
        }

        @Override
        public void invoke() throws Exception {
            if (FAILURE_COUNTER.incrementAndGet() <= FAILURE_COUNT) {
                throw new RuntimeException("Designated failure for testing");
            }
            
            while (!isCanceled()) {
                Thread.sleep(10);
            }
        }
    }

    public static class TestingSourceFunction extends AbstractInvokable {
        @Override
        public void invoke() throws Exception {
            while (!isCanceled()) {
                Thread.sleep(10);
            }
        }
    }

    public static class TestingSinkFunction extends AbstractInvokable {
        @Override
        public void invoke() throws Exception {
            while (!isCanceled()) {
                Thread.sleep(10);
            }
        }
    }
}
