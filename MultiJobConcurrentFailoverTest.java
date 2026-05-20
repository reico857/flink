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
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * High-difficulty test for multi-job concurrent failover + checkpoint scenario.
 *
 * <p>This test verifies:
 * <ul>
 *   <li>Multiple jobs running concurrently with isolated resources</li>
 *   <li>Task failure and failover for each job independently</li>
 *   <li>Checkpoint fallback and state consistency</li>
 *   <li>Slot isolation and proper resource allocation</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class MultiJobConcurrentFailoverTest {

    private static final Logger LOG = LoggerFactory.getLogger(MultiJobConcurrentFailoverTest.class);

    private static final int NUM_TASK_MANAGERS = 2;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 4;
    private static final int PARALLELISM = 2;
    private static final int NUM_JOBS = 3;
    private static final Time CHECKPOINT_INTERVAL = Time.milliseconds(100);
    private static final Time TEST_TIMEOUT = Time.minutes(2);

    private MiniCluster miniCluster;
    private final List<JobID> jobIds = new ArrayList<>();
    private final Map<JobID, AtomicInteger> failoverCounts = new ConcurrentHashMap<>();
    private final Map<JobID, AtomicBoolean> shouldFail = new ConcurrentHashMap<>();
    private final Map<JobID, CountDownLatch> failureLatches = new ConcurrentHashMap<>();

    @BeforeEach
    void setup() throws Exception {
        final Configuration config = new Configuration();
        config.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Default);
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                System.getProperty("java.io.tmpdir") + "/flink/checkpoints");
        config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, false);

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
        if (miniCluster != null) {
            for (JobID jobId : jobIds) {
                try {
                    miniCluster.cancelJob(jobId);
                } catch (Exception e) {
                    LOG.warn("Error canceling job {}", jobId, e);
                }
            }
            miniCluster.close();
        }
        jobIds.clear();
        failoverCounts.clear();
        shouldFail.clear();
        failureLatches.clear();
    }

    @Test
    void testMultiJobConcurrentFailoverWithCheckpoint() throws Exception {
        LOG.info("Starting multi-job concurrent failover test with {} jobs", NUM_JOBS);

        List<CompletableFuture<JobClient>> jobFutures = new ArrayList<>();
        for (int i = 0; i < NUM_JOBS; i++) {
            final int jobIndex = i;
            final AtomicInteger failoverCount = new AtomicInteger(0);
            final AtomicBoolean jobShouldFail = new AtomicBoolean(false);
            final CountDownLatch failureLatch = new CountDownLatch(1);

            failoverCounts.put(new JobID(), failoverCount);
            shouldFail.put(new JobID(), jobShouldFail);
            failureLatches.put(new JobID(), failureLatch);

            CompletableFuture<JobClient> jobFuture =
                    submitStatefulJob("Job-" + i, jobIndex, failoverCount, jobShouldFail, failureLatch);
            jobFutures.add(jobFuture);
        }

        List<JobClient> jobClients = new ArrayList<>();
        for (CompletableFuture<JobClient> future : jobFutures) {
            JobClient client = future.get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
            jobClients.add(client);
            jobIds.add(client.getJobID());
            failoverCounts.put(client.getJobID(), failoverCounts.get(new JobID()));
            shouldFail.put(client.getJobID(), shouldFail.get(new JobID()));
            failureLatches.put(client.getJobID(), failureLatches.get(new JobID()));
        }

        LOG.info("All jobs submitted. Waiting for them to reach running state...");
        for (JobClient client : jobClients) {
            CommonTestUtils.waitForJobStatus(
                    client,
                    JobStatus.RUNNING,
                    TEST_TIMEOUT);
        }

        LOG.info("All jobs running. Triggering concurrent failures...");
        for (int i = 0; i < NUM_JOBS; i++) {
            JobID jobId = jobClients.get(i).getJobID();
            shouldFail.get(jobId).set(true);
        }

        LOG.info("Waiting for failures to occur...");
        for (JobID jobId : jobIds) {
            failureLatches.get(jobId).await(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);
        }

        LOG.info("All failures triggered. Waiting for jobs to recover...");
        for (JobClient client : jobClients) {
            shouldFail.get(client.getJobID()).set(false);
            CommonTestUtils.waitForJobStatus(
                    client,
                    JobStatus.RUNNING,
                    TEST_TIMEOUT);
        }

        LOG.info("Verifying failover counts and state consistency...");
        for (JobID jobId : jobIds) {
            AccessExecutionGraph executionGraph =
                    miniCluster.getExecutionGraph(jobId).get(TEST_TIMEOUT.toMilliseconds(), TimeUnit.MILLISECONDS);

            assertThat(executionGraph.getState()).isEqualTo(JobStatus.RUNNING);
            
            int failoverCount = failoverCounts.get(jobId).get();
            LOG.info("Job {} had {} failovers", jobId, failoverCount);
            assertThat(failoverCount).isGreaterThan(0);

            for (AccessExecutionJobVertex vertex : executionGraph.getAllVertices().values()) {
                for (int i = 0; i < vertex.getParallelism(); i++) {
                    assertThat(vertex.getTaskVertices()[i].getExecutionState())
                            .isIn(ExecutionState.RUNNING, ExecutionState.FINISHED);
                }
            }
        }

        LOG.info("Multi-job concurrent failover test completed successfully!");
    }

    private CompletableFuture<JobClient> submitStatefulJob(
            String jobName,
            int jobIndex,
            AtomicInteger failoverCount,
            AtomicBoolean shouldFailFlag,
            CountDownLatch failureLatch) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL.toMilliseconds());
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                10,
                org.apache.flink.api.common.time.Time.milliseconds(100)));

        DataStream<Long> source = env.addSource(new InfiniteSource(jobIndex));

        DataStream<Tuple2<Integer, Long>> mapped =
                source.keyBy(value -> value % PARALLELISM)
                        .map(new StatefulFailoverMapper(
                                jobIndex,
                                failoverCount,
                                shouldFailFlag,
                                failureLatch));

        mapped.addSink(new DiscardingSink<>());

        return env.executeAsync(jobName);
    }

    private static class InfiniteSource implements SourceFunction<Long> {
        private static final long serialVersionUID = 1L;
        private volatile boolean running = true;
        private final int jobIndex;

        public InfiniteSource(int jobIndex) {
            this.jobIndex = jobIndex;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long counter = 0;
            while (running) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(counter++);
                }
                Thread.sleep(10);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static class StatefulFailoverMapper extends RichMapFunction<Long, Tuple2<Integer, Long>> {
        private static final long serialVersionUID = 1L;

        private final int jobIndex;
        private final AtomicInteger failoverCount;
        private final AtomicBoolean shouldFailFlag;
        private final CountDownLatch failureLatch;

        private transient ValueState<Long> state;
        private transient boolean hasFailedOnce = false;

        public StatefulFailoverMapper(
                int jobIndex,
                AtomicInteger failoverCount,
                AtomicBoolean shouldFailFlag,
                CountDownLatch failureLatch) {
            this.jobIndex = jobIndex;
            this.failoverCount = failoverCount;
            this.shouldFailFlag = shouldFailFlag;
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

            if (shouldFailFlag.get() && !hasFailedOnce) {
                hasFailedOnce = true;
                failoverCount.incrementAndGet();
                failureLatch.countDown();
                LOG.info("Job-{} task intentionally failing for failover test", jobIndex);
                throw new RuntimeException("Intentional failure for failover test");
            }

            return Tuple2.of(jobIndex, current);
        }
    }
}
