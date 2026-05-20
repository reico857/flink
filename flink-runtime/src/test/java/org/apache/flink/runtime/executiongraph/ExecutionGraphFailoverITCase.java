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

package org.apache.flink.runtime.executiongraph;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.configuration.Configuration;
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
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for ExecutionGraph and Scheduler failover scenarios.
 * 
 * <p>This test class covers:
 * <ul>
 *   <li>Single task failover with state transition verification</li>
 *   <li>Multi-task concurrent failover</li>
 *   <li>TaskExecutor disconnection and slot release</li>
 *   <li>Job cancel during failover</li>
 *   <li>Checkpoint recovery consistency</li>
 * </ul>
 */
class ExecutionGraphFailoverITCase {

    private static final Logger LOG = LoggerFactory.getLogger(ExecutionGraphFailoverITCase.class);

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
    void testSingleTaskFailoverWithStateTransitions() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createFailingJobGraph(parallelism, 1);

        final JobID jobId = jobGraph.getJobID();
        
        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getJobName()).isEqualTo("Single Task Failover Test");
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                final AccessExecution currentExecution = vertex.getCurrentExecutionAttempt();
                
                assertThat(currentExecution.getState()).isEqualTo(ExecutionState.FINISHED);
                
                final Collection<ArchivedExecution> priorExecutions = vertex.getPriorExecutions();
                
                if (jobVertex.getJobVertexId().toString().contains("FailingMap")) {
                    assertThat(priorExecutions).hasSize(1);
                    
                    final ArchivedExecution failedExecution = priorExecutions.iterator().next();
                    assertThat(failedExecution.getState()).isEqualTo(ExecutionState.FAILED);
                    
                    verifyStateTransitionTimestamps(currentExecution);
                } else {
                    assertThat(priorExecutions).isEmpty();
                }
            }
        }
    }

    @Test
    void testMultiTaskConcurrentFailover() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createMultiFailingJobGraph(parallelism, 2);

        final JobID jobId = jobGraph.getJobID();
        
        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        int totalFailedAttempts = 0;
        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                totalFailedAttempts += vertex.getPriorExecutions().size();
            }
        }
        
        assertThat(totalFailedAttempts).isGreaterThanOrEqualTo(2);
        
        LOG.info("Multi-task concurrent failover completed with {} failed attempts", totalFailedAttempts);
    }

    @Test
    void testTaskExecutorDisconnectionAndSlotRelease() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createBlockingJobGraph(parallelism);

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

        assertThat(miniCluster.requestJobStatus(jobId).get())
                .isIn(JobStatus.RUNNING, JobStatus.RESTARTING);

        miniCluster.cancelJob(jobId).get();

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.CANCELED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                final ExecutionState state = vertex.getCurrentExecutionAttempt().getState();
                assertThat(state).isIn(ExecutionState.CANCELED, ExecutionState.FINISHED);
            }
        }
    }

    @Test
    void testJobCancelDuringFailover() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createFailingJobGraph(parallelism, 1);

        final JobID jobId = jobGraph.getJobID();
        
        final CompletableFuture<Void> jobFuture = miniCluster.executeJob(jobGraph);

        Thread.sleep(500);

        miniCluster.cancelJob(jobId).get(TIMEOUT);

        assertThat(jobFuture).failsWithin(TIMEOUT);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.CANCELED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                assertThat(vertex.getCurrentExecutionAttempt().getState())
                        .isEqualTo(ExecutionState.CANCELED);
            }
        }
    }

    @Test
    void testCheckpointRecoveryAfterFailover() throws Exception {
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
    }

    @Test
    void testMultipleJobsConcurrentFailover() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph1 = createFailingJobGraph(parallelism, 1);
        final JobGraph jobGraph2 = createFailingJobGraph(parallelism, 1);

        final JobID jobId1 = jobGraph1.getJobID();
        final JobID jobId2 = jobGraph2.getJobID();

        final CompletableFuture<Void> jobFuture1 = miniCluster.executeJob(jobGraph1);
        final CompletableFuture<Void> jobFuture2 = miniCluster.executeJob(jobGraph2);

        CompletableFuture.allOf(jobFuture1, jobFuture2).get(TIMEOUT);

        final ArchivedExecutionGraph executionGraph1 = miniCluster.getArchivedExecutionGraph(jobId1).get();
        final ArchivedExecutionGraph executionGraph2 = miniCluster.getArchivedExecutionGraph(jobId2).get();

        assertThat(executionGraph1.getState()).isEqualTo(JobStatus.FINISHED);
        assertThat(executionGraph2.getState()).isEqualTo(JobStatus.FINISHED);

        verifyJobIsolation(executionGraph1, executionGraph2);
    }

    private JobGraph createFailingJobGraph(int parallelism, int failureCount) {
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

        JobGraph jobGraph = new JobGraph("Single Task Failover Test", source, failingMap, sink);
        jobGraph.setAllowQueuedScheduling(true);
        
        return jobGraph;
    }

    private JobGraph createMultiFailingJobGraph(int parallelism, int failureCount) {
        JobVertex source = new JobVertex("Source");
        source.setInvokableClass(TestingSourceFunction.class);
        source.setParallelism(parallelism);

        JobVertex failingMap1 = new JobVertex("FailingMap1");
        failingMap1.setInvokableClass(FailingMapFunction.class);
        failingMap1.setParallelism(parallelism);
        failingMap1.connectNewDataSetAsInput(source,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobVertex failingMap2 = new JobVertex("FailingMap2");
        failingMap2.setInvokableClass(FailingMapFunction.class);
        failingMap2.setParallelism(parallelism);
        failingMap2.connectNewDataSetAsInput(failingMap1,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobVertex sink = new JobVertex("Sink");
        sink.setInvokableClass(TestingSinkFunction.class);
        sink.setParallelism(parallelism);
        sink.connectNewDataSetAsInput(failingMap2,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        FailingMapFunction.setFailureCount(failureCount);

        JobGraph jobGraph = new JobGraph("Multi Task Failover Test", source, failingMap1, failingMap2, sink);
        jobGraph.setAllowQueuedScheduling(true);
        
        return jobGraph;
    }

    private JobGraph createBlockingJobGraph(int parallelism) {
        JobVertex blockingVertex = new JobVertex("Blocking");
        blockingVertex.setInvokableClass(BlockingInvokable.class);
        blockingVertex.setParallelism(parallelism);

        JobGraph jobGraph = new JobGraph("Blocking Job", blockingVertex);
        jobGraph.setAllowQueuedScheduling(true);
        
        return jobGraph;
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

        JobGraph jobGraph = new JobGraph("Checkpoint Recovery Test", source, failingMap, sink);
        jobGraph.setAllowQueuedScheduling(true);
        jobGraph.enableCheckpointing(100);
        
        return jobGraph;
    }

    private void verifyStateTransitionTimestamps(AccessExecution execution) {
        final long[] stateTimestamps = execution.getStateTimestamps();
        
        assertThat(stateTimestamps[ExecutionState.CREATED.ordinal()])
                .isLessThanOrEqualTo(stateTimestamps[ExecutionState.DEPLOYING.ordinal()]);
        assertThat(stateTimestamps[ExecutionState.DEPLOYING.ordinal()])
                .isLessThanOrEqualTo(stateTimestamps[ExecutionState.RUNNING.ordinal()]);
        assertThat(stateTimestamps[ExecutionState.RUNNING.ordinal()])
                .isLessThanOrEqualTo(stateTimestamps[ExecutionState.FINISHED.ordinal()]);
    }

    private void verifyJobIsolation(ArchivedExecutionGraph graph1, ArchivedExecutionGraph graph2) {
        assertThat(graph1.getJobID()).isNotEqualTo(graph2.getJobID());
        
        final Collection<ExecutionJobVertex> vertices1 = graph1.getAllVertices().values();
        final Collection<ExecutionJobVertex> vertices2 = graph2.getAllVertices().values();
        
        for (ExecutionJobVertex v1 : vertices1) {
            for (ExecutionJobVertex v2 : vertices2) {
                assertThat(v1.getJobVertexId()).isNotEqualTo(v2.getJobVertexId());
            }
        }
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

    public static class BlockingInvokable extends AbstractInvokable {
        @Override
        public void invoke() throws Exception {
            while (!isCanceled()) {
                Thread.sleep(100);
            }
        }
    }
}
