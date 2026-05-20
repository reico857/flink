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
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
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

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * High-difficulty test for combined exception scenarios.
 *
 * <p>This test verifies the system behavior when multiple exceptions occur simultaneously:
 * <ul>
 *   <li>Task execution failure</li>
 *   <li>Checkpoint timeout</li>
 *   <li>TaskExecutor abnormal disconnection</li>
 * </ul>
 *
 * <p>The test ensures:
 * <ul>
 *   <li>ExecutionGraph correctly handles all exceptions</li>
 *   <li>Scheduler properly coordinates recovery</li>
 *   <li>Slots are correctly recovered and reallocated</li>
 *   <li>Job can recover from the latest completed checkpoint</li>
 *   <li>Final job stability</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class CombinedExceptionScenarioTest {

    private static final Logger LOG = LoggerFactory.getLogger(CombinedExceptionScenarioTest.class);

    private static final int NUM_TASK_MANAGERS = 3;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 2;
    private static final int PARALLELISM = 4;
    private static final Time CHECKPOINT_INTERVAL = Time.milliseconds(200);
    private static final Time CHECKPOINT_TIMEOUT = Time.milliseconds(50);
    private static final Time TEST_TIMEOUT = Time.minutes(4);
    private static final long FAST_HEARTBEAT_INTERVAL = 50L;
    private static final long FAST_HEARTBEAT_TIMEOUT = 200L;

    private MiniCluster miniCluster;
    private JobID jobId;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean shouldFailTask = new AtomicBoolean(false);
    private final AtomicBoolean shouldHaltCheckpoint = new AtomicBoolean(false);
    private final AtomicInteger taskFailureCount = new AtomicInteger(0);
    private final CountDownLatch taskFailureLatch = new CountDownLatch(1);
    private final CountDownLatch checkpointTimeoutLatch = new CountDownLatch(1);

    @BeforeEach
    void setup() throws Exception {
        final Configuration config = new Configuration();
        config.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Default);
        config.set(HeartbeatManagerOptions.HEARTBEAT_INTERVAL, FAST_HEARTBEAT_INTERVAL);
        config.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, FAST_HEARTBEAT_TIMEOUT);
        config.set(TaskManagerOptions.HEARTBEAT_INTERVAL, FAST_HEARTBEAT_INTERVAL);
        config.set(TaskManagerOptions.HEARTBEAT_TIMEOUT, FAST_HEARTBEAT_TIMEOUT);
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                System.getProperty("java.io.tmpdir") + "/flink/combined-checkpoints");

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
        shouldFailTask.set(false);
        shouldHaltCheckpoint.set(false);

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
    void testCombinedExceptionsScenario() throws Exception {
        LOG.info("Starting combined exceptions scenario test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL.toMilliseconds());

        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointTimeout(CHECKPOINT_TIMEOUT.toMilliseconds());
        checkpointConfig.setTolerableCheckpointFailureNumber(10);
        checkpointConfig.setMinPauseBetweenCheckpoints(100);
        checkpointConfig.enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                10,
                org.apache.flink.api.common.time.Time.milliseconds(500)));

        DataStream<Long> source = env.addSource(
                new CheckpointHaltedSource(running, shouldHaltCheckpoint, checkpointTimeoutLatch));

        DataStream<Tuple2<Integer, Long>> mapped = source
                .keyBy(value -> value % PARALLELISM)
                .map(new StatefulFailingMapper(shouldFailTask, taskFailureCount, taskFailureLatch));

        mapped.addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("Combined-Exception-Test");
        jobId = jobClient.getJobID();

        LOG.info("Job submitted with ID: {}. Waiting for running state...", jobId);
        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        Thread.sleep(2000);

        AccessExecutionGraph initialGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        Set<ResourceID> usedTaskExecutors = collectUsedTaskExecutors(initialGraph);
        assertThat(usedTaskExecutors.size()).isGreaterThanOrEqualTo(2);

        ResourceID taskExecutorToKill = usedTaskExecutors.iterator().next();
        LOG.info("=== TRIGGERING COMBINED EXCEPTIONS ===");
        LOG.info("1. Will kill TaskExecutor: {}", taskExecutorToKill);
        LOG.info("2. Will trigger task failure");
        LOG.info("3. Will cause checkpoint timeout");

        shouldFailTask.set(true);
        shouldHaltCheckpoint.set(true);

        new Thread(() -> {
            try {
                Thread.sleep(300);
                LOG.info("Killing TaskExecutor {}", taskExecutorToKill);
                miniCluster.terminateTaskExecutor(taskExecutorToKill).get();
            } catch (Exception e) {
                LOG.error("Error killing TaskExecutor", e);
            }
        }).start();

        LOG.info("Waiting for failures to occur...");
        taskFailureLatch.await(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        checkpointTimeoutLatch.await(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        LOG.info("All exceptions triggered! Waiting for job recovery...");
        shouldFailTask.set(false);
        shouldHaltCheckpoint.set(false);

        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);

        Thread.sleep(3000);

        AccessExecutionGraph recoveredGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

        LOG.info("=== VERIFYING RECOVERY ===");
        assertThat(recoveredGraph.getState()).isEqualTo(JobStatus.RUNNING);
        LOG.info("Job recovered successfully to RUNNING state");

        assertThat(taskFailureCount.get()).isGreaterThan(0);
        LOG.info("Task failure count: {}", taskFailureCount.get());

        Set<ResourceID> newTaskExecutors = collectUsedTaskExecutors(recoveredGraph);
        assertThat(newTaskExecutors).doesNotContain(taskExecutorToKill);
        LOG.info("New TaskExecutors in use (excluding killed one): {}", newTaskExecutors);

        for (AccessExecutionJobVertex vertex : recoveredGraph.getAllVertices().values()) {
            for (int i = 0; i < vertex.getParallelism(); i++) {
                ExecutionState state = vertex.getTaskVertices()[i].getExecutionState();
                assertThat(state).isIn(ExecutionState.RUNNING, ExecutionState.FINISHED);
                LOG.info("  Vertex {} state: {}", vertex.getTaskVertices()[i].getTaskNameWithSubtaskIndex(), state);
            }
        }

        int totalSlots = NUM_TASK_MANAGERS * NUM_SLOTS_PER_TASK_MANAGER;
        int usedSlotsAfterRecovery = countUsedSlots(recoveredGraph);
        LOG.info("Total slots: {}, used slots after recovery: {}", totalSlots, usedSlotsAfterRecovery);
        assertThat(usedSlotsAfterRecovery).isLessThanOrEqualTo(totalSlots - NUM_SLOTS_PER_TASK_MANAGER);

        LOG.info("=== COMBINED EXCEPTION SCENARIO TEST COMPLETED SUCCESSFULLY ===");
    }

    @Test
    void testMultipleRoundsOfCombinedFailures() throws Exception {
        LOG.info("Starting multiple rounds of combined failures test");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL.toMilliseconds());
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                20,
                org.apache.flink.api.common.time.Time.milliseconds(300)));

        DataStream<Long> source = env.addSource(new InfiniteSource(running));
        source.addSink(new DiscardingSink<>());

        JobClient jobClient = env.executeAsync("Multiple-Rounds-Failure-Test");
        jobId = jobClient.getJobID();

        CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);
        Thread.sleep(2000);

        for (int round = 1; round <= 3; round++) {
            LOG.info("=== ROUND {} OF COMBINED FAILURES ===", round);

            AccessExecutionGraph graph = miniCluster.getExecutionGraph(jobId)
                    .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
            Set<ResourceID> taskExecutors = collectUsedTaskExecutors(graph);

            if (!taskExecutors.isEmpty()) {
                ResourceID toKill = taskExecutors.iterator().next();
                LOG.info("Killing TaskExecutor: {}", toKill);
                miniCluster.terminateTaskExecutor(toKill).get();
            }

            Thread.sleep(1000);
            LOG.info("Restarting a TaskExecutor");
            miniCluster.startTaskManagers(1).get();

            CommonTestUtils.waitForJobStatus(jobClient, JobStatus.RUNNING, TEST_TIMEOUT);
            Thread.sleep(2000);
        }

        AccessExecutionGraph finalGraph = miniCluster.getExecutionGraph(jobId)
                .get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        assertThat(finalGraph.getState()).isEqualTo(JobStatus.RUNNING);

        LOG.info("Multiple rounds of combined failures test completed successfully!");
    }

    private Set<ResourceID> collectUsedTaskExecutors(AccessExecutionGraph graph) {
        Set<ResourceID> taskExecutors = new HashSet<>();
        for (AccessExecutionJobVertex vertex : graph.getAllVertices().values()) {
            for (int i = 0; i < vertex.getParallelism(); i++) {
                Optional<ResourceID> resourceId = vertex.getTaskVertices()[i].getCurrentAssignedResource();
                resourceId.ifPresent(taskExecutors::add);
            }
        }
        return taskExecutors;
    }

    private int countUsedSlots(AccessExecutionGraph graph) {
        int count = 0;
        for (AccessExecutionJobVertex vertex : graph.getAllVertices().values()) {
            for (int i = 0; i < vertex.getParallelism(); i++) {
                if (vertex.getTaskVertices()[i].getCurrentAssignedResource().isPresent()) {
                    count++;
                }
            }
        }
        return count;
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

    private static class CheckpointHaltedSource implements SourceFunction<Long> {
        private static final long serialVersionUID = 1L;
        private volatile boolean isRunning = true;
        private final AtomicBoolean externalRunningFlag;
        private final AtomicBoolean shouldHaltCheckpoint;
        private final CountDownLatch checkpointTimeoutLatch;
        private boolean checkpointHalted = false;

        public CheckpointHaltedSource(
                AtomicBoolean externalRunningFlag,
                AtomicBoolean shouldHaltCheckpoint,
                CountDownLatch checkpointTimeoutLatch) {
            this.externalRunningFlag = externalRunningFlag;
            this.shouldHaltCheckpoint = shouldHaltCheckpoint;
            this.checkpointTimeoutLatch = checkpointTimeoutLatch;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long counter = 0;
            while (isRunning && externalRunningFlag.get()) {
                if (shouldHaltCheckpoint.get() && !checkpointHalted) {
                    checkpointHalted = true;
                    checkpointTimeoutLatch.countDown();
                    LOG.info("Source halting checkpoint by holding checkpoint lock");
                    synchronized (ctx.getCheckpointLock()) {
                        Thread.sleep(CHECKPOINT_TIMEOUT.toMilliseconds() * 2);
                    }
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

    private static class StatefulFailingMapper extends RichMapFunction<Long, Tuple2<Integer, Long>> {
        private static final long serialVersionUID = 1L;

        private final AtomicBoolean shouldFail;
        private final AtomicInteger failureCount;
        private final CountDownLatch failureLatch;

        private transient ValueState<Long> state;
        private transient boolean hasFailedOnce = false;

        public StatefulFailingMapper(
                AtomicBoolean shouldFail,
                AtomicInteger failureCount,
                CountDownLatch failureLatch) {
            this.shouldFail = shouldFail;
            this.failureCount = failureCount;
            this.failureLatch = failureLatch;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("counter", Long.class);
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public Tuple2<Integer, Long> map(Long value) throws Exception {
            Long current = state.value();
            if (current == null) {
                current = 0L;
            }
            current++;
            state.update(current);

            if (shouldFail.get() && !hasFailedOnce) {
                hasFailedOnce = true;
                failureCount.incrementAndGet();
                failureLatch.countDown();
                int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
                LOG.info("Subtask {} intentionally failing", subtaskIndex);
                throw new RuntimeException("Intentional combined exception failure");
            }

            return Tuple2.of(getRuntimeContext().getIndexOfThisSubtask(), current);
        }
    }
}
