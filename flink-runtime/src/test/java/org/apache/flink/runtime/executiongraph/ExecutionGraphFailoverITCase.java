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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.minicluster.RpcServiceSharing;
import org.apache.flink.runtime.testutils.CancelableInvokable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.core.testutils.FlinkAssertions.assertThatFuture;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests verifying failover behavior of {@link ExecutionGraph} and {@code SchedulerBase}
 * in various failure scenarios. Tests cover single task failover, multi task concurrent failover,
 * TaskExecutor abnormal disconnection, job cancellation after failover, and state recovery.
 */
class ExecutionGraphFailoverITCase {

    private static final int NUM_SLOTS_PER_TM = 4;

    private MiniCluster miniCluster;

    @AfterEach
    void teardown() throws Exception {
        if (miniCluster != null) {
            miniCluster.close();
        }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testSingleTaskFailover() throws Exception {
        final Configuration config = createFailoverConfiguration();

        final AtomicInteger attemptCounter = new AtomicInteger(0);
        final CountDownLatch firstAttemptLatch = new CountDownLatch(1);

        final JobVertex vertex = new JobVertex("failing-vertex");
        vertex.setInvokableClass(FailingOnceInvokable.class);
        vertex.setParallelism(1);
        FailingOnceInvokable.reset(0, 0, attemptCounter, firstAttemptLatch);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder()
                .addJobVertex(vertex)
                .build();

        miniCluster = createMiniCluster(config, 1);
        miniCluster.start();

        final CompletableFuture<org.apache.flink.runtime.jobmaster.JobResult> resultFuture =
                miniCluster.submitJob(jobGraph)
                        .thenCompose(ignored -> miniCluster.requestJobResult(jobGraph.getJobID()));

        final org.apache.flink.runtime.jobmaster.JobResult result =
                resultFuture.get(60, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(attemptCounter.get()).isGreaterThan(0);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testMultiTaskConcurrentFailover() throws Exception {
        final Configuration config = createFailoverConfiguration();

        final int parallelism = 4;
        final AtomicInteger failureCount = new AtomicInteger(0);
        final CountDownLatch allFailed = new CountDownLatch(parallelism);

        final JobVertex vertex = new JobVertex("concurrent-vertex");
        vertex.setInvokableClass(ConcurrentFailingInvokable.class);
        vertex.setParallelism(parallelism);
        ConcurrentFailingInvokable.reset(0, parallelism, failureCount, allFailed);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder()
                .addJobVertex(vertex)
                .build();

        miniCluster = createMiniCluster(config, 2);
        miniCluster.start();

        final CompletableFuture<org.apache.flink.runtime.jobmaster.JobResult> resultFuture =
                miniCluster.submitJob(jobGraph)
                        .thenCompose(ignored -> miniCluster.requestJobResult(jobGraph.getJobID()));

        assertThat(allFailed.await(30, TimeUnit.SECONDS)).isTrue();

        final org.apache.flink.runtime.jobmaster.JobResult result =
                resultFuture.get(60, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(failureCount.get()).isGreaterThan(1);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testTaskExecutorDisconnection() throws Exception {
        final Configuration config = createFailoverConfiguration();

        final int parallelism = 2;
        final CountDownLatch tasksRunning = new CountDownLatch(parallelism);
        final AtomicInteger taskCountAfterDisconnect = new AtomicInteger(0);

        final JobVertex vertex = new JobVertex("blocking-vertex");
        vertex.setInvokableClass(DisconnectBlockingInvokable.class);
        vertex.setParallelism(parallelism);
        DisconnectBlockingInvokable.reset(tasksRunning, taskCountAfterDisconnect);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder()
                .addJobVertex(vertex)
                .build();

        miniCluster = createMiniCluster(config, 2);
        miniCluster.start();

        final JobID jobId = jobGraph.getJobID();
        final CompletableFuture<org.apache.flink.runtime.jobmaster.JobResult> resultFuture =
                miniCluster.submitJob(jobGraph)
                        .thenCompose(ignored -> miniCluster.requestJobResult(jobId));

        assertThat(tasksRunning.await(30, TimeUnit.SECONDS)).isTrue();

        taskCountAfterDisconnect.set(0);

        miniCluster.terminateTaskManager(0).get(10, TimeUnit.SECONDS);

        Thread.sleep(2000);

        miniCluster.cancelJob(jobId).get(10, TimeUnit.SECONDS);

        assertThatFuture(resultFuture)
                .eventuallyFailsWith(ExecutionException.class)
                .withMessageContaining("Job was cancelled");
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testJobCancelAfterFailover() throws Exception {
        final Configuration config = createFailoverConfiguration();

        final CountDownLatch tasksRunning = new CountDownLatch(2);
        final AtomicInteger attemptsAfterCancel = new AtomicInteger(0);

        final JobVertex vertex = new JobVertex("restartable-vertex");
        vertex.setInvokableClass(RestartableFailingInvokable.class);
        vertex.setParallelism(2);
        RestartableFailingInvokable.reset(tasksRunning, attemptsAfterCancel, 3);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder()
                .addJobVertex(vertex)
                .build();

        miniCluster = createMiniCluster(config, 1);
        miniCluster.start();

        final JobID jobId = jobGraph.getJobID();
        final CompletableFuture<org.apache.flink.runtime.jobmaster.JobResult> resultFuture =
                miniCluster.submitJob(jobGraph)
                        .thenCompose(ignored -> miniCluster.requestJobResult(jobId));

        assertThat(tasksRunning.await(30, TimeUnit.SECONDS)).isTrue();

        miniCluster.cancelJob(jobId).get(10, TimeUnit.SECONDS);

        assertThatFuture(resultFuture)
                .eventuallyFailsWith(ExecutionException.class)
                .withMessageContaining("Job was cancelled");

        final int attemptsBeforeSleep = attemptsAfterCancel.get();

        Thread.sleep(2000);

        assertThat(attemptsAfterCancel.get()).isEqualTo(attemptsBeforeSleep);
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void testStateRecoveryAfterFailure() throws Exception {
        final Configuration config = createFailoverConfiguration();

        final int parallelism = 1;
        final AtomicInteger recordsAfterRestore = new AtomicInteger(0);
        final CountDownLatch failureLatch = new CountDownLatch(1);

        final JobVertex vertex = new JobVertex("recovery-vertex");
        vertex.setInvokableClass(RecoveryFailingInvokable.class);
        vertex.setParallelism(parallelism);
        RecoveryFailingInvokable.reset(0, 0, recordsAfterRestore, failureLatch);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder()
                .addJobVertex(vertex)
                .build();

        miniCluster = createMiniCluster(config, 1);
        miniCluster.start();

        miniCluster.submitJob(jobGraph).get(10, TimeUnit.SECONDS);

        assertThat(failureLatch.await(60, TimeUnit.SECONDS)).isTrue();

        final org.apache.flink.runtime.jobmaster.JobResult result =
                miniCluster.requestJobResult(jobGraph.getJobID()).get(60, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(recordsAfterRestore.get()).isGreaterThan(0);
    }

    private Configuration createFailoverConfiguration() {
        final Configuration config = new Configuration();
        config.set(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT, 10000L);
        config.set(HeartbeatManagerOptions.HEARTBEAT_INTERVAL, 1000L);
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, Integer.MAX_VALUE);
        config.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
                Duration.ofMillis(100));
        return config;
    }

    private MiniCluster createMiniCluster(Configuration config, int numTaskManagers)
            throws Exception {
        final MiniClusterConfiguration miniClusterConfig =
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(config)
                        .setNumTaskManagers(numTaskManagers)
                        .setNumSlotsPerTaskManager(NUM_SLOTS_PER_TM)
                        .setRpcServiceSharing(RpcServiceSharing.SHARED)
                        .build();
        return new MiniCluster(miniClusterConfig);
    }

    // ============================================================================================
    // Custom Invokable classes
    // ============================================================================================

    public static class FailingOnceInvokable extends CancelableInvokable {

        private static int failSubtaskIndex;
        private static int failOnAttempt;
        private static AtomicInteger attemptCounter;
        private static CountDownLatch firstAttemptLatch;

        public FailingOnceInvokable(Environment environment) {
            super(environment);
        }

        public static void reset(
                int failSubtaskIdx,
                int failOnAtt,
                AtomicInteger attemptCnt,
                CountDownLatch latch) {
            failSubtaskIndex = failSubtaskIdx;
            failOnAttempt = failOnAtt;
            attemptCounter = attemptCnt;
            firstAttemptLatch = latch;
        }

        @Override
        public void doInvoke() throws Exception {
            int subIndex = getIndexInSubtaskGroup();
            int attempt = getEnvironment().getTaskInfo().getAttemptNumber();
            attemptCounter.incrementAndGet();

            if (subIndex == failSubtaskIndex && attempt == failOnAttempt) {
                firstAttemptLatch.countDown();
                throw new RuntimeException(
                        "Simulated task failure in subtask " + subIndex
                                + " attempt " + attempt);
            }
        }
    }

    public static class ConcurrentFailingInvokable extends CancelableInvokable {

        private static int failOnAttempt;
        private static int failSubtasksCount;
        private static AtomicInteger failureCount;
        private static CountDownLatch allFailed;

        public ConcurrentFailingInvokable(Environment environment) {
            super(environment);
        }

        public static void reset(
                int failOnAtt,
                int failSubCnt,
                AtomicInteger failCnt,
                CountDownLatch latch) {
            failOnAttempt = failOnAtt;
            failSubtasksCount = failSubCnt;
            failureCount = failCnt;
            allFailed = latch;
        }

        @Override
        public void doInvoke() throws Exception {
            int subIndex = getIndexInSubtaskGroup();
            int attempt = getEnvironment().getTaskInfo().getAttemptNumber();

            if (attempt < failOnAttempt + 1 && subIndex < failSubtasksCount) {
                allFailed.countDown();
                failureCount.incrementAndGet();
                throw new RuntimeException(
                        "Concurrent failure in subtask " + subIndex
                                + " attempt " + attempt);
            }
        }
    }

    public static class DisconnectBlockingInvokable extends CancelableInvokable {

        private static CountDownLatch tasksRunning;
        private static AtomicInteger taskCountAfterDisconnect;

        public DisconnectBlockingInvokable(Environment environment) {
            super(environment);
        }

        public static void reset(CountDownLatch running, AtomicInteger afterDisconnect) {
            tasksRunning = running;
            taskCountAfterDisconnect = afterDisconnect;
        }

        @Override
        public void doInvoke() throws Exception {
            tasksRunning.countDown();
            taskCountAfterDisconnect.incrementAndGet();
            waitUntilCancelled();
        }
    }

    public static class RestartableFailingInvokable extends CancelableInvokable {

        private static CountDownLatch tasksRunning;
        private static AtomicInteger attemptsAfterCancel;
        private static int maxFailsBeforeCancel;

        public RestartableFailingInvokable(Environment environment) {
            super(environment);
        }

        public static void reset(
                CountDownLatch running,
                AtomicInteger afterCancel,
                int maxFails) {
            tasksRunning = running;
            attemptsAfterCancel = afterCancel;
            maxFailsBeforeCancel = maxFails;
        }

        @Override
        public void doInvoke() throws Exception {
            int attempt = getEnvironment().getTaskInfo().getAttemptNumber();
            attemptsAfterCancel.incrementAndGet();
            tasksRunning.countDown();

            if (attempt < maxFailsBeforeCancel) {
                throw new RuntimeException(
                        "Restartable failure in attempt " + attempt);
            }

            waitUntilCancelled();
        }
    }

    public static class RecoveryFailingInvokable extends CancelableInvokable {

        private static int failSubtaskIndex;
        private static int failOnAttempt;
        private static AtomicInteger recordsAfterRestore;
        private static CountDownLatch failureLatch;

        public RecoveryFailingInvokable(Environment environment) {
            super(environment);
        }

        public static void reset(
                int failSubIdx,
                int failOnAtt,
                AtomicInteger afterRestore,
                CountDownLatch latch) {
            failSubtaskIndex = failSubIdx;
            failOnAttempt = failOnAtt;
            recordsAfterRestore = afterRestore;
            failureLatch = latch;
        }

        @Override
        public void doInvoke() throws Exception {
            int subIndex = getIndexInSubtaskGroup();
            int attempt = getEnvironment().getTaskInfo().getAttemptNumber();

            if (attempt > 0) {
                recordsAfterRestore.incrementAndGet();
            }

            if (subIndex == failSubtaskIndex && attempt == failOnAttempt) {
                failureLatch.countDown();
                throw new RuntimeException(
                        "Simulated failure in subtask " + subIndex
                                + " attempt " + attempt);
            }
        }
    }
}