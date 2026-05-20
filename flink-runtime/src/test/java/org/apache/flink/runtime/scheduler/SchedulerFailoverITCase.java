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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for Scheduler failover and slot management scenarios.
 * 
 * <p>This test class covers:
 * <ul>
 *   <li>Scheduler re-deployment after task failure</li>
 *   <li>Slot allocation and release during failover</li>
 *   <li>Concurrent task failures handling</li>
 *   <li>Slot manager resource tracking</li>
 *   <li>Job cancellation and slot cleanup</li>
 * </ul>
 */
class SchedulerFailoverITCase {

    private static final Logger LOG = LoggerFactory.getLogger(SchedulerFailoverITCase.class);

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
    void testSchedulerReDeploymentAfterTaskFailure() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createFailingJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        int totalRedeployments = 0;
        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                totalRedeployments += vertex.getPriorExecutions().size();
            }
        }
        
        assertThat(totalRedeployments).isGreaterThan(0);
        LOG.info("Scheduler re-deployed {} tasks after failure", totalRedeployments);
    }

    @Test
    void testSlotAllocationAndReleaseDuringFailover() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createFailingJobGraph(parallelism, 1);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobVertex.getTaskVertices()) {
                final AccessExecution currentExecution = vertex.getCurrentExecutionAttempt();
                assertThat(currentExecution.getState()).isEqualTo(ExecutionState.FINISHED);
                
                final LogicalSlot assignedSlot = currentExecution.getAssignedResource();
                assertThat(assignedSlot).isNotNull();
                
                for (ArchivedExecution priorExecution : vertex.getPriorExecutions()) {
                    assertThat(priorExecution.getState()).isEqualTo(ExecutionState.FAILED);
                }
            }
        }
    }

    @Test
    void testConcurrentTaskFailuresHandling() throws Exception {
        final int parallelism = 4;
        final JobGraph jobGraph = createMultiFailingJobGraph(parallelism, 2);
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
        LOG.info("Scheduler handled {} concurrent task failures", totalFailures);
    }

    @Test
    void testSlotManagerResourceTracking() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createSimpleJobGraph(parallelism);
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
        
        assertThat(totalSlots).isEqualTo(parallelism * 2);
        LOG.info("Slot manager correctly tracked {} slots", totalSlots);
    }

    @Test
    void testJobCancellationAndSlotCleanup() throws Exception {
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

        miniCluster.cancelJob(jobId).get(TIMEOUT);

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
    void testSchedulerHandlesRapidTaskFailures() throws Exception {
        final int parallelism = 2;
        final JobGraph jobGraph = createRapidFailingJobGraph(parallelism, 3);
        final JobID jobId = jobGraph.getJobID();

        miniCluster.executeJobBlocking(jobGraph);

        final ArchivedExecutionGraph executionGraph = miniCluster.getArchivedExecutionGraph(jobId).get();
        
        assertThat(executionGraph.getState()).isEqualTo(JobStatus.FINISHED);

        int totalFailures = 0;
        for (ExecutionJobVertex jobVertex : executionGraph.getAllVertices().values()) {
            for (ExecutionVertex vertex : jobJobVertex.getTaskVertices()) {
                totalFailures += vertex.getPriorExecutions().size();
            }
        }
        
        assertThat(totalFailures).isGreaterThanOrEqualTo(3);
        LOG.info("Scheduler handled {} rapid task failures", totalFailures);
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

        JobGraph jobGraph = new JobGraph("Scheduler Failover Test", source, failingMap, sink);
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

        JobGraph jobGraph = new JobGraph("Multi Failover Test", source, failingMap1, failingMap2, sink);
        jobGraph.setAllowQueuedScheduling(true);
        
        return jobGraph;
    }

    private JobGraph createSimpleJobGraph(int parallelism) {
        JobVertex source = new JobVertex("Source");
        source.setInvokableClass(TestingSourceFunction.class);
        source.setParallelism(parallelism);

        JobVertex map = new JobVertex("Map");
        map.setInvokableClass(TestingMapFunction.class);
        map.setParallelism(parallelism);
        map.connectNewDataSetAsInput(source,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobGraph jobGraph = new JobGraph("Simple Job", source, map);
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

    private JobGraph createRapidFailingJobGraph(int parallelism, int failureCount) {
        JobVertex source = new JobVertex("Source");
        source.setInvokableClass(TestingSourceFunction.class);
        source.setParallelism(parallelism);

        JobVertex rapidFailingMap = new JobVertex("RapidFailingMap");
        rapidFailingMap.setInvokableClass(RapidFailingMapFunction.class);
        rapidFailingMap.setParallelism(parallelism);
        rapidFailingMap.connectNewDataSetAsInput(source,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        JobVertex sink = new JobVertex("Sink");
        sink.setInvokableClass(TestingSinkFunction.class);
        sink.setParallelism(parallelism);
        sink.connectNewDataSetAsInput(rapidFailingMap,
                org.apache.flink.runtime.jobgraph.DistributionPattern.POINTWISE,
                org.apache.flink.runtime.jobgraph.ResultPartitionType.PIPELINED);

        RapidFailingMapFunction.setFailureCount(failureCount);

        JobGraph jobGraph = new JobGraph("Rapid Failover Test", source, rapidFailingMap, sink);
        jobGraph.setAllowQueuedScheduling(true);
        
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

    public static class RapidFailingMapFunction extends AbstractInvokable {
        private static final AtomicInteger FAILURE_COUNTER = new AtomicInteger(0);
        private static volatile int FAILURE_COUNT = 0;

        public static void setFailureCount(int count) {
            FAILURE_COUNT = count;
            FAILURE_COUNTER.set(0);
        }

        @Override
        public void invoke() throws Exception {
            if (FAILURE_COUNTER.incrementAndGet() <= FAILURE_COUNT) {
                Thread.sleep(50);
                throw new RuntimeException("Rapid designated failure");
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

    public static class TestingMapFunction extends AbstractInvokable {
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
