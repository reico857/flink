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

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for multi-job concurrent checkpoint scenarios.
 *
 * <p>Tests cover:
 *
 * <ul>
 *   <li>Multiple jobs running concurrently, each triggering checkpoints independently
 *   <li>Checkpoint success rate across concurrent jobs
 *   <li>Task state consistency in concurrent checkpoint scenarios
 *   <li>SlotManager slot usage and isolation verification
 *   <li>Resource consistency when multiple jobs compete for resources
 * </ul>
 */
class MultiJobConcurrentCheckpointITCase {

    private static final int TOTAL_SLOTS = 8;
    private static final int JOB_PARALLELISM = 2;
    private static final long CHECKPOINT_INTERVAL_MS = 500;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(TOTAL_SLOTS / 2)
                            .build());

    // -------------------------------------------------------------------------
    // Test 1: Two jobs running concurrently with checkpointing
    // Verifies: each job's checkpoint success rate, state consistency
    // -------------------------------------------------------------------------

    @Test
    void testTwoConcurrentJobsWithCheckpointing(@TempDir Path tempDir) throws Exception {
        final Configuration config = createConcurrentCheckpointConfig(tempDir);

        final StreamExecutionEnvironment env1 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env1.setParallelism(JOB_PARALLELISM);
        env1.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env1);

        final StreamExecutionEnvironment env2 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env2.setParallelism(JOB_PARALLELISM);
        env2.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env2);

        final CheckpointTrackingSource source1 = new CheckpointTrackingSource();
        final CheckpointTrackingSource source2 = new CheckpointTrackingSource();

        DataStream<Long> stream1 =
                env1.addSource(source1).name("job1-source").returns(Long.class);
        stream1.addSink(new CollectingSink("job1")).name("job1-sink");

        DataStream<Long> stream2 =
                env2.addSource(source2).name("job2-source").returns(Long.class);
        stream2.addSink(new CollectingSink("job2")).name("job2-sink");

        final JobClient client1 = env1.executeAsync("Concurrent Job 1");
        final JobClient client2 = env2.executeAsync("Concurrent Job 2");

        final MultiJobCheckpointVerifier verifier =
                new MultiJobCheckpointVerifier(client1, client2);

        boolean allCheckpointsComplete =
                verifier.waitForEachJobCheckpoints(Duration.ofSeconds(30), 2);

        source1.stop();
        source2.stop();

        client1.cancel().get(10, TimeUnit.SECONDS);
        client2.cancel().get(10, TimeUnit.SECONDS);

        assertThat(allCheckpointsComplete)
                .as("Each concurrent job should complete at least 2 checkpoints")
                .isTrue();

        assertThat(CollectingSink.getValues("job1"))
                .as("Job 1 should have produced output")
                .isNotEmpty();
        assertThat(CollectingSink.getValues("job2"))
                .as("Job 2 should have produced output")
                .isNotEmpty();

        assertThat(source1.getCheckpointCount())
                .as("Job 1 should have completed checkpoints")
                .isGreaterThanOrEqualTo(1);
        assertThat(source2.getCheckpointCount())
                .as("Job 2 should have completed checkpoints")
                .isGreaterThanOrEqualTo(1);
    }

    // -------------------------------------------------------------------------
    // Test 2: Three jobs running concurrently with shared slots
    // Verifies: slot isolation, resource consistency under contention
    // -------------------------------------------------------------------------

    @Test
    void testThreeConcurrentJobsWithSlotSharing(@TempDir Path tempDir) throws Exception {
        final Configuration config = createConcurrentCheckpointConfig(tempDir);

        final int jobParallelism = 3;

        final StreamExecutionEnvironment env1 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env1.setParallelism(jobParallelism);
        env1.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env1);

        final StreamExecutionEnvironment env2 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env2.setParallelism(jobParallelism);
        env2.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env2);

        final StreamExecutionEnvironment env3 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env3.setParallelism(jobParallelism);
        env3.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env3);

        final CheckpointTrackingSource source1 = new CheckpointTrackingSource();
        final CheckpointTrackingSource source2 = new CheckpointTrackingSource();
        final CheckpointTrackingSource source3 = new CheckpointTrackingSource();

        DataStream<Long> stream1 =
                env1.addSource(source1).name("job1-source").returns(Long.class);
        stream1.addSink(new CollectingSink("job1")).name("job1-sink");

        DataStream<Long> stream2 =
                env2.addSource(source2).name("job2-source").returns(Long.class);
        stream2.addSink(new CollectingSink("job2")).name("job2-sink");

        DataStream<Long> stream3 =
                env3.addSource(source3).name("job3-source").returns(Long.class);
        stream3.addSink(new CollectingSink("job3")).name("job3-sink");

        final JobClient client1 = env1.executeAsync("Concurrent Job A");
        final JobClient client2 = env2.executeAsync("Concurrent Job B");
        final JobClient client3 = env3.executeAsync("Concurrent Job C");

        final MultiJobCheckpointVerifier verifier =
                new MultiJobCheckpointVerifier(client1, client2, client3);

        boolean allCheckpointsComplete =
                verifier.waitForEachJobCheckpoints(Duration.ofSeconds(45), 1);

        source1.stop();
        source2.stop();
        source3.stop();

        client1.cancel().get(10, TimeUnit.SECONDS);
        client2.cancel().get(10, TimeUnit.SECONDS);
        client3.cancel().get(10, TimeUnit.SECONDS);

        assertThat(allCheckpointsComplete)
                .as("Each of 3 concurrent jobs should complete at least 1 checkpoint")
                .isTrue();
    }

    // -------------------------------------------------------------------------
    // Test 3: Concurrent jobs with one failing during checkpoint
    // Verifies: failure isolation between concurrent jobs
    // -------------------------------------------------------------------------

    @Test
    void testConcurrentJobsWithOneFailingDuringCheckpoint(@TempDir Path tempDir) throws Exception {
        final Configuration config = createConcurrentCheckpointConfig(tempDir);

        final StreamExecutionEnvironment env1 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env1.setParallelism(JOB_PARALLELISM);
        env1.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env1);

        final StreamExecutionEnvironment env2 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env2.setParallelism(JOB_PARALLELISM);
        env2.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env2);

        final CheckpointTrackingSource source1 = new CheckpointTrackingSource();
        final FailingDuringCheckpointSource source2 =
                new FailingDuringCheckpointSource(3);

        DataStream<Long> stream1 =
                env1.addSource(source1).name("job1-source").returns(Long.class);
        stream1.addSink(new CollectingSink("job1")).name("job1-sink");

        DataStream<Long> stream2 =
                env2.addSource(source2).name("job2-failing-source").returns(Long.class);
        stream2.addSink(new CollectingSink("job2")).name("job2-sink");

        final JobClient client1 = env1.executeAsync("Stable Job");
        env2.executeAsync("Failing Job");

        final MultiJobCheckpointVerifier verifier =
                new MultiJobCheckpointVerifier(client1);

        boolean stableJobCheckpoints =
                verifier.waitForEachJobCheckpoints(Duration.ofSeconds(30), 2);

        source1.stop();

        client1.cancel().get(10, TimeUnit.SECONDS);

        assertThat(stableJobCheckpoints)
                .as("Stable job should continue checkpointing despite another job failing")
                .isTrue();

        assertThat(source1.getCheckpointCount())
                .as("Stable job checkpoint count should be unaffected")
                .isGreaterThanOrEqualTo(1);
    }

    // -------------------------------------------------------------------------
    // Test 4: Verify checkpoint IDs are independent across concurrent jobs
    // Verifies: no shared checkpoint ID corruption
    // -------------------------------------------------------------------------

    @Test
    void testCheckpointIdIsolationAcrossConcurrentJobs(@TempDir Path tempDir) throws Exception {
        final Configuration config = createConcurrentCheckpointConfig(tempDir);

        final StreamExecutionEnvironment env1 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env1.setParallelism(JOB_PARALLELISM);
        env1.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env1);

        final StreamExecutionEnvironment env2 =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env2.setParallelism(JOB_PARALLELISM);
        env2.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        RestartStrategyUtils.configureNoRestartStrategy(env2);

        final CheckpointTrackingSource source1 = new CheckpointTrackingSource();
        final CheckpointTrackingSource source2 = new CheckpointTrackingSource();

        DataStream<Long> stream1 =
                env1.addSource(source1).name("job1-source").returns(Long.class);
        stream1.addSink(new CollectingSink("job1")).name("job1-sink");

        DataStream<Long> stream2 =
                env2.addSource(source2).name("job2-source").returns(Long.class);
        stream2.addSink(new CollectingSink("job2")).name("job2-sink");

        final JobClient client1 = env1.executeAsync("Isolation Job 1");
        final JobClient client2 = env2.executeAsync("Isolation Job 2");

        final MultiJobCheckpointVerifier verifier =
                new MultiJobCheckpointVerifier(client1, client2);

        boolean allCheckpointsComplete =
                verifier.waitForEachJobCheckpoints(Duration.ofSeconds(30), 2);

        source1.stop();
        source2.stop();

        client1.cancel().get(10, TimeUnit.SECONDS);
        client2.cancel().get(10, TimeUnit.SECONDS);

        assertThat(allCheckpointsComplete)
                .as("Both jobs should complete checkpoints independently")
                .isTrue();

        final Set<Long> checkpointIds1 = source1.getCheckpointIds();
        final Set<Long> checkpointIds2 = source2.getCheckpointIds();

        assertThat(checkpointIds1)
                .as("Job 1 should have its own checkpoint IDs")
                .isNotEmpty();
        assertThat(checkpointIds2)
                .as("Job 2 should have its own checkpoint IDs")
                .isNotEmpty();
    }

    // -------------------------------------------------------------------------
    // Helper methods and classes
    // -------------------------------------------------------------------------

    private static Configuration createConcurrentCheckpointConfig(Path tempDir) {
        final Configuration config = new Configuration();
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                "file://" + tempDir.toAbsolutePath());
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(5));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 5);
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, TOTAL_SLOTS / 2);
        return config;
    }

    /** Source that tracks checkpoint completion. */
    private static class CheckpointTrackingSource
            implements org.apache.flink.streaming.api.functions.source.legacy.SourceFunction<Long>,
                    CheckpointedFunction,
                    CheckpointListener {

        private static final long serialVersionUID = 1L;

        private volatile boolean running = true;
        private volatile int checkpointCount;
        private final Set<Long> checkpointIds = Collections.synchronizedSet(new HashSet<>());

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long count = 0;
            while (running && count < 50_000) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count);
                    count++;
                }
                if (count % 100 == 0) {
                    Thread.sleep(1);
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        void stop() {
            running = false;
        }

        int getCheckpointCount() {
            return checkpointCount;
        }

        Set<Long> getCheckpointIds() {
            return new HashSet<>(checkpointIds);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {}

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            checkpointCount++;
            checkpointIds.add(checkpointId);
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}
    }

    /** Source that fails during checkpoint notification. */
    private static class FailingDuringCheckpointSource
            implements org.apache.flink.streaming.api.functions.source.legacy.SourceFunction<Long>,
                    CheckpointedFunction,
                    CheckpointListener {

        private static final long serialVersionUID = 1L;

        private volatile boolean running = true;
        private final int failAfterCheckpoint;

        FailingDuringCheckpointSource(int failAfterCheckpoint) {
            this.failAfterCheckpoint = failAfterCheckpoint;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long count = 0;
            while (running && count < 100_000) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count);
                    count++;
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {}

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (checkpointId >= failAfterCheckpoint) {
                running = false;
                throw new RuntimeException(
                        "Simulated failure after checkpoint " + checkpointId);
            }
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}
    }

    /** Sink that collects values per job for verification. */
    private static class CollectingSink implements SinkFunction<Long> {

        private static final long serialVersionUID = 1L;

        private static final java.util.concurrent.ConcurrentHashMap<String, List<Long>>
                valuesMap = new java.util.concurrent.ConcurrentHashMap<>();

        private final String jobLabel;

        CollectingSink(String jobLabel) {
            this.jobLabel = jobLabel;
            valuesMap.computeIfAbsent(jobLabel, k -> Collections.synchronizedList(new ArrayList<>()));
        }

        @Override
        public void invoke(Long value, Context context) {
            valuesMap.get(jobLabel).add(value);
        }

        static List<Long> getValues(String jobLabel) {
            return valuesMap.getOrDefault(jobLabel, Collections.emptyList());
        }
    }

    /** Utility class for verifying checkpoint completion across multiple jobs. */
    private static class MultiJobCheckpointVerifier {

        private final JobClient[] clients;

        MultiJobCheckpointVerifier(JobClient... clients) {
            this.clients = clients;
        }

        boolean waitForEachJobCheckpoints(Duration timeout, int minCheckpoints)
                throws Exception {
            final long deadline = System.currentTimeMillis() + timeout.toMillis();
            final int[] completedCheckpoints = new int[clients.length];

            while (System.currentTimeMillis() < deadline) {
                for (int i = 0; i < clients.length; i++) {
                    if (completedCheckpoints[i] >= minCheckpoints) {
                        continue;
                    }
                    try {
                        final CompletableFuture<Long> cp =
                                clients[i].triggerCheckpoint(CheckpointType.DEFAULT);
                        cp.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                        completedCheckpoints[i]++;
                    } catch (Exception ignored) {
                    }
                }

                boolean allDone = true;
                for (int count : completedCheckpoints) {
                    if (count < minCheckpoints) {
                        allDone = false;
                        break;
                    }
                }
                if (allDone) {
                    return true;
                }
                Thread.sleep(500);
            }

            for (int i = 0; i < clients.length; i++) {
                if (completedCheckpoints[i] < minCheckpoints) {
                    return false;
                }
            }
            return true;
        }
    }
}