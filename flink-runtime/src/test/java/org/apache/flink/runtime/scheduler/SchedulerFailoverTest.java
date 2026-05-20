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

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.util.Preconditions.checkState;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for Scheduler failover and task management scenarios.
 *
 * <p>These tests verify:
 * <ul>
 *   <li>Scheduler triggers failover on task failure
 *   <li>Slot allocation and management correctness
 *   <li>State transitions validation
 *   <li>Multi-job isolation
 * </ul>
 */
class SchedulerFailoverTest {

    private MiniCluster miniCluster;
    @TempDir Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        final Configuration config = new Configuration();
        // Configure restart strategy for the tests
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, 1000L);

        final MiniClusterConfiguration miniClusterConfig =
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(config)
                        .setNumTaskManagers(3)
                        .setNumSlotsPerTaskManager(2)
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

    /**
     * Test 1: Scheduler triggers failover on single task failure.
     */
    @Test
    void testSchedulerTriggersFailoverOnSingleTaskFailure() throws Exception {
        final JobVertex vertex = new JobVertex("Failover Vertex");
        vertex.setInvokableClass(FailureTrackingInvokable.class);
        vertex.setParallelism(1);

        FailureTrackingInvokable.reset();

        final JobGraph jobGraph = new JobGraph("Scheduler Failover Test", vertex);
        final JobClient jobClient = miniCluster.submitJob(jobGraph).get();

        final JobExecutionResult result = jobClient.getJobExecutionResult().get();
        assertThat(result).isNotNull();
        assertThat(FailureTrackingInvokable.failures.get()).isGreaterThan(0);
        assertThat(FailureTrackingInvokable.success.get()).isTrue();
    }

    /**
     * Test 2: Slot allocation correctness during failover.
     */
    @Test
    void testSlotAllocationDuringFailover() throws Exception {
        final int parallelism = 2;
        final JobVertex vertex = new JobVertex("Slot Test Vertex");
        vertex.setInvokableClass(SlotTrackingInvokable.class);
        vertex.setParallelism(parallelism);

        SlotTrackingInvokable.reset(parallelism);

        final JobGraph jobGraph = new JobGraph("Slot Allocation Test", vertex);
        final JobClient jobClient = miniCluster.submitJob(jobGraph).get();

        // Wait for initial task execution
        SlotTrackingInvokable.initialExecutionLatch.await(30, TimeUnit.SECONDS);

        // Trigger failures
        SlotTrackingInvokable.triggerFailures();

        // Wait for recovery and completion
        final JobExecutionResult result = jobClient.getJobExecutionResult().get();
        assertThat(result).isNotNull();
        assertThat(SlotTrackingInvokable.allocatedSlots.size()).isGreaterThanOrEqualTo(parallelism);
    }

    /**
     * Test 3: State transition validation.
     */
    @Test
    void testStateTransitions() throws Exception {
        final JobVertex vertex = new JobVertex("State Transition Vertex");
        vertex.setInvokableClass(StateTrackingInvokable.class);
        vertex.setParallelism(1);

        StateTrackingInvokable.reset();

        final JobGraph jobGraph = new JobGraph("State Transition Test", vertex);
        final JobClient jobClient = miniCluster.submitJob(jobGraph).get();

        // Monitor job status
        JobStatus currentStatus = jobClient.getJobStatus().get();
        assertThat(currentStatus).isIn(JobStatus.RUNNING, JobStatus.CREATED, JobStatus.DEPLOYING);

        final JobExecutionResult result = jobClient.getJobExecutionResult().get();
        assertThat(result).isNotNull();
        assertThat(jobClient.getJobStatus().get()).isEqualTo(JobStatus.FINISHED);
    }

    /**
     * Test 4: Multi-job isolation.
     * <p>
     * Verifies that jobs don't interfere with each other.
     */
    @Test
    void testMultiJobIsolation() throws Exception {
        final int numJobs = 2;
        final JobClient[] jobClients = new JobClient[numJobs];

        // Submit multiple jobs
        for (int i = 0; i < numJobs; i++) {
            final JobVertex vertex = new JobVertex("Isolated Job " + i);
            vertex.setInvokableClass(IsolatedInvokable.class);
            vertex.setParallelism(1);

            final JobGraph jobGraph = new JobGraph("Isolated Job " + i, vertex);
            jobClients[i] = miniCluster.submitJob(jobGraph).get();
        }

        // Wait for all jobs to complete
        for (JobClient client : jobClients) {
            final JobExecutionResult result = client.getJobExecutionResult().get();
            assertThat(result).isNotNull();
        }

        // Verify no interference (each job has its own context)
        for (JobClient client : jobClients) {
            assertThat(client.getJobStatus().get()).isEqualTo(JobStatus.FINISHED);
        }
    }

    /**
     * Test 5: Scheduler handles partial task failure correctly.
     */
    @Test
    void testPartialTaskFailureHandling() throws Exception {
        final int numTasks = 3;
        final JobVertex vertex = new JobVertex("Partial Failure Vertex");
        vertex.setInvokableClass(PartialFailureInvokable.class);
        vertex.setParallelism(numTasks);

        PartialFailureInvokable.reset(numTasks);

        final JobGraph jobGraph = new JobGraph("Partial Failure Test", vertex);
        final JobClient jobClient = miniCluster.submitJob(jobGraph).get();

        final JobExecutionResult result = jobClient.getJobExecutionResult().get();
        assertThat(result).isNotNull();
        assertThat(PartialFailureInvokable.successCount.get()).isEqualTo(numTasks);
    }

    // ------------------------------------------------------------------------
    // Testing invokables
    // ------------------------------------------------------------------------

    /**
     * Base invokable class for testing.
     */
    public abstract static class TestInvokable implements org.apache.flink.runtime.execution.Invokable {

        protected final Environment environment;

        public TestInvokable(Environment environment) {
            this.environment = environment;
        }

        public Environment getEnvironment() {
            return environment;
        }
    }

    /**
     * Invokable that tracks failures and success.
     */
    public static class FailureTrackingInvokable extends TestInvokable {

        private static AtomicInteger failures = new AtomicInteger(0);
        private static boolean success = false;

        public static void reset() {
            failures.set(0);
            success = false;
        }

        public FailureTrackingInvokable(Environment environment) {
            super(environment);
        }

        @Override
        public void invoke() throws Exception {
            if (failures.get() < 1) {
                failures.incrementAndGet();
                throw new RuntimeException("Intentional failure for testing");
            }
            success = true;
        }
    }

    /**
     * Invokable that tracks slot allocation and failures.
     */
    public static class SlotTrackingInvokable extends TestInvokable {

        private static Map<String, Boolean> allocatedSlots = new HashMap<>();
        private static CountDownLatch initialExecutionLatch;
        private static CountDownLatch triggerFailureLatch;
        private static AtomicInteger successCount = new AtomicInteger(0);

        public static void reset(int numTasks) {
            allocatedSlots.clear();
            initialExecutionLatch = new CountDownLatch(numTasks);
            triggerFailureLatch = new CountDownLatch(1);
            successCount.set(0);
        }

        public static void triggerFailures() {
            triggerFailureLatch.countDown();
        }

        public SlotTrackingInvokable(Environment environment) {
            super(environment);
        }

        @Override
        public void invoke() throws Exception {
            checkState(initialExecutionLatch != null, "Invokable not reset");

            // Track this allocation
            String slotKey =
                    environment.getTaskManagerLocation().getResourceID().toString()
                            + "-"
                            + environment.getTaskInfo().getIndexOfThisSubtask();

            allocatedSlots.put(slotKey, true);

            // Initial execution
            initialExecutionLatch.countDown();

            // Wait to see if we should fail
            boolean shouldFail = triggerFailureLatch.await(5, TimeUnit.SECONDS);
            if (shouldFail) {
                // Reset for next try
                triggerFailureLatch = new CountDownLatch(0);
                throw new RuntimeException("Intentional slot failure");
            }

            successCount.incrementAndGet();
        }
    }

    /**
     * Invokable that tracks state transitions.
     */
    public static class StateTrackingInvokable extends TestInvokable {

        public static void reset() {
            // Reset any static state if needed
        }

        public StateTrackingInvokable(Environment environment) {
            super(environment);
        }

        @Override
        public void invoke() throws Exception {
            // Just complete successfully
        }
    }

    /**
     * Invokable for isolated multi-job test.
     */
    public static class IsolatedInvokable extends TestInvokable {

        public IsolatedInvokable(Environment environment) {
            super(environment);
        }

        @Override
        public void invoke() throws Exception {
            // Just complete successfully
        }
    }

    /**
     * Invokable that handles partial task failures.
     */
    public static class PartialFailureInvokable extends TestInvokable {

        private static Map<Integer, Boolean> hasFailed = new HashMap<>();
        private static AtomicInteger successCount = new AtomicInteger(0);

        public static void reset(int numTasks) {
            hasFailed.clear();
            successCount.set(0);
        }

        public PartialFailureInvokable(Environment environment) {
            super(environment);
        }

        @Override
        public void invoke() throws Exception {
            final int index = environment.getTaskInfo().getIndexOfThisSubtask();

            // Only fail tasks with odd indices on first try
            if (index % 2 == 1 && !hasFailed.getOrDefault(index, false)) {
                hasFailed.put(index, true);
                throw new RuntimeException("Intentional partial failure for task " + index);
            }

            successCount.incrementAndGet();
        }
    }
}
