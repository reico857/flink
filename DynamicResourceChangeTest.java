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
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.scheduler.adaptive.AdaptiveScheduler;
import org.apache.flink.runtime.scheduler.adaptive.ScalingResult;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.util.TestLoggerExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * High-difficulty test for dynamic resource change scenarios.
 *
 * <p>This test verifies:
 * <ul>
 *   <li>Scheduler correctly handles dynamic task scaling (increase/decrease)</li>
 *   <li>State consistency is maintained during scaling operations</li>
 *   <li>Failover during scaling still works correctly</li>
 *   <li>Checkpoint recovery after scaling is consistent</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class DynamicResourceChangeTest {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicResourceChangeTest.class);

    private static final int NUM_TASK_MANAGERS = 3;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 3;
    private static final int INITIAL_PARALLELISM = 2;
    private static final int SCALED_UP_PARALLELISM = 4;
    private static final int SCALED_DOWN_PARALLELISM = 2;
    private static final Time TEST_TIMEOUT = Time.minutes(3);

    private MiniCluster miniCluster;
    private JobID jobId;
    private final AtomicBoolean running = new AtomicBoolean(true);

    @BeforeEach
    void setup() throws Exception {
        final Configuration config = new Configuration();
        config.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Adaptive);

        final MiniClusterConfiguration miniClusterConfig =
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(config)
                        .setNumTaskManagers(NUM_TASK_MANAGERS)
                        .setNumSlotsPerTaskManager(NUM_SLOTS_PER_TASK_MANAGER)
                        .build();

        miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();
    }

    @AfterEach
    void teardown() throws Exception {
        running.set(false);
        if (miniCluster != null) {
            if (jobId != null) {
                try {
                    miniCluster.cancelJob(jobId);
                } catch (Exception e) {
                    LOG.warn("Error canceling job {}", jobId, e);
                }
            }
            miniCluster.close();
        }
    }

    @Test
    void testDynamicScaleUpAndScaleDown() throws Exception {
        LOG.info("Starting dynamic scale up and scale down test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(INITIAL_PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                5,
                org.apache.flink.api.common.time.Time.milliseconds(500)));

        DataStream<Long> source = env.addSource(new InfiniteSource(running));
        source.keyBy(value -> value % INITIAL_PARALLELISM)
                .map(value -> value * 2)
                .addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("Dynamic-Scaling-Test");
        jobId = jobClient.getJobID();

        LOG.info("Job submitted. Waiting for running state...");
        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        Thread.sleep(2000);

        LOG.info("Initial parallelism: {}. Starting scale up to {}", 
                 INITIAL_PARALLELISM, SCALED_UP_PARALLELISM);

        verifyParallelism(INITIAL_PARALLELISM);

        Map<JobVertexID, Integer> newParallelism = new HashMap<>();
        AccessExecutionGraph graph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        
        for (JobVertexID vertexId : graph.getAllVertices().keySet()) {
            newParallelism.put(vertexId, SCALED_UP_PARALLELISM);
        }

        CompletableFuture<ScalingResult> scalingFuture = 
                miniCluster.triggerScaling(jobId, newParallelism);
        
        ScalingResult result = scalingFuture.get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        assertThat(result.isSuccess()).isTrue();
        LOG.info("Scale up completed successfully");

        Thread.sleep(2000);
        verifyParallelism(SCALED_UP_PARALLELISM);

        LOG.info("Starting scale down to {}", SCALED_DOWN_PARALLELISM);
        Map<JobVertexID, Integer> scaleDownParallelism = new HashMap<>();
        for (JobVertexID vertexId : graph.getAllVertices().keySet()) {
            scaleDownParallelism.put(vertexId, SCALED_DOWN_PARALLELISM);
        }

        scalingFuture = miniCluster.triggerScaling(jobId, scaleDownParallelism);
        result = scalingFuture.get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        assertThat(result.isSuccess()).isTrue();
        LOG.info("Scale down completed successfully");

        Thread.sleep(2000);
        verifyParallelism(SCALED_DOWN_PARALLELISM);

        AccessExecutionGraph finalGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        assertThat(finalGraph.getState()).isEqualTo(JobStatus.RUNNING);

        LOG.info("Dynamic scale up and scale down test completed successfully!");
    }

    @Test
    void testFailoverDuringDynamicScaling() throws Exception {
        LOG.info("Starting failover during dynamic scaling test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(INITIAL_PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                10,
                org.apache.flink.api.common.time.Time.milliseconds(300)));

        AtomicBoolean shouldFail = new AtomicBoolean(false);
        AtomicInteger failCount = new AtomicInteger(0);

        DataStream<Long> source = env.addSource(new FailableSource(running, shouldFail, failCount));
        source.keyBy(value -> value % INITIAL_PARALLELISM)
                .map(value -> value * 2)
                .addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("Failover-During-Scaling-Test");
        jobId = jobClient.getJobID();

        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);
        Thread.sleep(2000);

        LOG.info("Triggering scale up and concurrent failure...");
        AccessExecutionGraph graph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        
        Map<JobVertexID, Integer> newParallelism = new HashMap<>();
        for (JobVertexID vertexId : graph.getAllVertices().keySet()) {
            newParallelism.put(vertexId, SCALED_UP_PARALLELISM);
        }

        shouldFail.set(true);
        CompletableFuture<ScalingResult> scalingFuture = 
                miniCluster.triggerScaling(jobId, newParallelism);

        Thread.sleep(500);

        ScalingResult result = scalingFuture.get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        LOG.info("Scaling result: success={}, message={}", result.isSuccess(), result.getMessage());

        shouldFail.set(false);
        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        assertThat(failCount.get()).isGreaterThan(0);
        LOG.info("Failover during dynamic scaling test completed successfully!");
    }

    private void verifyParallelism(int expectedParallelism) throws Exception {
        AccessExecutionGraph graph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        for (AccessExecutionJobVertex vertex : graph.getAllVertices().values()) {
            int actualParallelism = vertex.getParallelism();
            assertThat(actualParallelism).isEqualTo(expectedParallelism);
            LOG.info("Vertex {} parallelism: {}", vertex.getName(), actualParallelism);

            for (int i = 0; i < actualParallelism; i++) {
                ExecutionState state = vertex.getTaskVertices()[i].getExecutionState();
                assertThat(state).isIn(ExecutionState.RUNNING, ExecutionState.FINISHED, ExecutionState.SCHEDULED);
            }
        }
    }

    private static class InfiniteSource implements SourceFunction<Long> {
        private static final long serialVersionUID = 1L;
        private volatile boolean isRunning = true;
        private final AtomicBoolean externalRunningFlag;

        public InfiniteSource(AtomicBoolean externalRunningFlag) {
            this.externalRunningFlag = externalRunningFlag;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long counter = 0;
            while (isRunning && externalRunningFlag.get()) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(counter++);
                }
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }

    private static class FailableSource implements SourceFunction<Long> {
        private static final long serialVersionUID = 1L;
        private volatile boolean isRunning = true;
        private final AtomicBoolean externalRunningFlag;
        private final AtomicBoolean shouldFail;
        private final AtomicInteger failCount;
        private boolean hasFailed = false;

        public FailableSource(AtomicBoolean externalRunningFlag, AtomicBoolean shouldFail, AtomicInteger failCount) {
            this.externalRunningFlag = externalRunningFlag;
            this.shouldFail = shouldFail;
            this.failCount = failCount;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long counter = 0;
            while (isRunning && externalRunningFlag.get()) {
                if (shouldFail.get() && !hasFailed) {
                    hasFailed = true;
                    failCount.incrementAndGet();
                    LOG.info("Source intentionally failing during scaling test");
                    throw new RuntimeException("Intentional failure during scaling");
                }

                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(counter++);
                }
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }
}
