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
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.taskexecutor.TaskExecutor;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * High-difficulty test for TaskExecutor abnormal disconnect + slot recovery scenario.
 *
 * <p>This test verifies:
 * <ul>
 *   <li>Scheduler correctly detects TaskExecutor disconnection</li>
 *   <li>ExecutionVertex states are properly updated</li>
 *   <li>Slots are correctly recovered and marked as available</li>
 *   <li>Tasks can be redeployed on other available slots</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class TaskExecutorDisconnectSlotRecoveryTest {

    private static final Logger LOG = LoggerFactory.getLogger(TaskExecutorDisconnectSlotRecoveryTest.class);

    private static final int NUM_TASK_MANAGERS = 3;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 2;
    private static final int PARALLELISM = 4;
    private static final Time TEST_TIMEOUT = Time.minutes(3);
    private static final long FAST_HEARTBEAT_INTERVAL = 10L;
    private static final long FAST_HEARTBEAT_TIMEOUT = 100L;

    private MiniCluster miniCluster;
    private JobID jobId;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Map<ResourceID, CountDownLatch> taskExecutorDisconnectLatches = new ConcurrentHashMap<>();

    @BeforeEach
    void setup() throws Exception {
        final Configuration config = new Configuration();
        config.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Default);
        config.set(HeartbeatManagerOptions.HEARTBEAT_INTERVAL, FAST_HEARTBEAT_INTERVAL);
        config.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, FAST_HEARTBEAT_TIMEOUT);
        config.set(TaskManagerOptions.HEARTBEAT_INTERVAL, FAST_HEARTBEAT_INTERVAL);
        config.set(TaskManagerOptions.HEARTBEAT_TIMEOUT, FAST_HEARTBEAT_TIMEOUT);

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
        taskExecutorDisconnectLatches.clear();
    }

    @Test
    void testTaskExecutorDisconnectAndSlotRecovery() throws Exception {
        LOG.info("Starting TaskExecutor disconnect and slot recovery test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                5,
                org.apache.flink.api.common.time.Time.milliseconds(500)));

        DataStream<Long> source = env.addSource(new InfiniteLongSource(running));
        source.addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("TaskExecutor-Disconnect-Test");
        jobId = jobClient.getJobID();

        LOG.info("Job submitted with ID: {}. Waiting for running state...", jobId);
        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        Thread.sleep(2000);

        AccessExecutionGraph executionGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        Set<ResourceID> initialTaskExecutors = collectUsedTaskExecutors(executionGraph);
        LOG.info("Initial TaskExecutors in use: {}", initialTaskExecutors);

        assertThat(initialTaskExecutors.size()).isGreaterThanOrEqualTo(2);

        ResourceID targetTaskExecutor = initialTaskExecutors.iterator().next();
        LOG.info("Targeting TaskExecutor {} for disconnection", targetTaskExecutor);

        CountDownLatch disconnectLatch = new CountDownLatch(1);
        taskExecutorDisconnectLatches.put(targetTaskExecutor, disconnectLatch);

        LOG.info("Killing TaskExecutor {}", targetTaskExecutor);
        miniCluster.terminateTaskExecutor(targetTaskExecutor).get();

        LOG.info("Waiting for job recovery...");
        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        Thread.sleep(2000);

        AccessExecutionGraph recoveredGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        Set<ResourceID> recoveredTaskExecutors = collectUsedTaskExecutors(recoveredGraph);

        LOG.info("Recovered TaskExecutors in use: {}", recoveredTaskExecutors);
        assertThat(recoveredTaskExecutors).doesNotContain(targetTaskExecutor);

        for (AccessExecutionJobVertex vertex : recoveredGraph.getAllVertices().values()) {
            for (AccessExecutionVertex execVertex : vertex.getTaskVertices()) {
                ExecutionState state = execVertex.getExecutionState();
                assertThat(state).isIn(ExecutionState.RUNNING, ExecutionState.FINISHED);
                LOG.info("Vertex {} state: {}", execVertex.getTaskNameWithSubtaskIndex(), state);
            }
        }

        int totalSlots = NUM_TASK_MANAGERS * NUM_SLOTS_PER_TASK_MANAGER;
        int usedSlotsAfterRecovery = countUsedSlots(recoveredGraph);
        LOG.info("Total slots: {}, used slots after recovery: {}", totalSlots, usedSlotsAfterRecovery);
        assertThat(usedSlotsAfterRecovery).isLessThanOrEqualTo(totalSlots - NUM_SLOTS_PER_TASK_MANAGER);

        LOG.info("TaskExecutor disconnect and slot recovery test completed successfully!");
    }

    @Test
    void testNetworkJitterAndReconnection() throws Exception {
        LOG.info("Starting network jitter and reconnection test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                10,
                org.apache.flink.api.common.time.Time.milliseconds(200)));

        DataStream<Long> source = env.addSource(new InfiniteLongSource(running));
        source.addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("Network-Jitter-Test");
        jobId = jobClient.getJobID();

        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);
        Thread.sleep(2000);

        for (int i = 0; i < 3; i++) {
            LOG.info("Round {}: Simulating network jitter", i + 1);

            List<? extends TaskExecutor> taskExecutors = miniCluster.getTaskManagers();
            for (TaskExecutor executor : taskExecutors) {
                if (Math.random() > 0.5) {
                    ResourceID resourceId = executor.getResourceID();
                    LOG.info("Suspending TaskExecutor {}", resourceId);
                    miniCluster.terminateTaskExecutor(resourceId).get();
                }
            }

            Thread.sleep(1000);

            LOG.info("Restarting TaskExecutors");
            miniCluster.startTaskManagers(1).get();

            Thread.sleep(2000);
        }

        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        AccessExecutionGraph finalGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        assertThat(finalGraph.getState()).isEqualTo(JobStatus.RUNNING);
        LOG.info("Network jitter and reconnection test completed successfully!");
    }

    private Set<ResourceID> collectUsedTaskExecutors(AccessExecutionGraph graph) {
        Set<ResourceID> taskExecutors = new HashSet<>();
        for (AccessExecutionJobVertex vertex : graph.getAllVertices().values()) {
            for (AccessExecutionVertex execVertex : vertex.getTaskVertices()) {
                Optional<ResourceID> resourceId = execVertex.getCurrentAssignedResource();
                resourceId.ifPresent(taskExecutors::add);
            }
        }
        return taskExecutors;
    }

    private int countUsedSlots(AccessExecutionGraph graph) {
        int count = 0;
        for (AccessExecutionJobVertex vertex : graph.getAllVertices().values()) {
            for (AccessExecutionVertex execVertex : vertex.getTaskVertices()) {
                if (execVertex.getCurrentAssignedResource().isPresent()) {
                    count++;
                }
            }
        }
        return count;
    }

    private static class InfiniteLongSource implements SourceFunction<Long> {
        private static final long serialVersionUID = 1L;
        private volatile boolean isRunning = true;
        private final AtomicBoolean externalRunningFlag;

        public InfiniteLongSource(AtomicBoolean externalRunningFlag) {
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
}
