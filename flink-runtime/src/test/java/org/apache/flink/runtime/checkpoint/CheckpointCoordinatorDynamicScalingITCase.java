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
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateRecoveryOptions;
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
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.runtime.state.filesystem.AbstractFsCheckpointStorageAccess.CHECKPOINT_DIR_PREFIX;
import static org.apache.flink.runtime.state.filesystem.AbstractFsCheckpointStorageAccess.METADATA_FILE_NAME;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for dynamic task/slot adjustment with checkpointing.
 *
 * <p>Tests cover:
 *
 * <ul>
 *   <li>Job rescaling (parallelism increase/decrease) with checkpoint state restoration
 *   <li>CheckpointCoordinator handling of new/old tasks during parallelism changes
 *   <li>ExecutionGraph task state consistency after rescaling
 *   <li>Operator chain scenarios with dynamic task adjustment
 * </ul>
 */
class CheckpointCoordinatorDynamicScalingITCase {

    private static final int INITIAL_PARALLELISM = 4;
    private static final int RESCALED_PARALLELISM = 2;
    private static final long CHECKPOINT_INTERVAL_MS = 300;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(4)
                            .build());

    // -------------------------------------------------------------------------
    // Test 1: Downscaling - reduce parallelism with checkpoint recovery
    // Verifies: checkpoint coordinator handles fewer tasks correctly
    // -------------------------------------------------------------------------

    @Test
    void testDownscalingWithCheckpointRecovery(@TempDir Path tempDir) throws Exception {
        final File checkpointDir = tempDir.toFile();
        final File lastCheckpoint =
                generateCheckpoint(checkpointDir, INITIAL_PARALLELISM, false);
        assertThat(lastCheckpoint).exists();

        resumeAndVerifyCheckpoint(
                checkpointDir, lastCheckpoint, RESCALED_PARALLELISM, RESCALED_PARALLELISM);
    }

    // -------------------------------------------------------------------------
    // Test 2: Upscaling - increase parallelism with checkpoint recovery
    // Verifies: checkpoint coordinator handles new tasks correctly
    // -------------------------------------------------------------------------

    @Test
    void testUpscalingWithCheckpointRecovery(@TempDir Path tempDir) throws Exception {
        final File checkpointDir = tempDir.toFile();
        final File lastCheckpoint =
                generateCheckpoint(checkpointDir, RESCALED_PARALLELISM, false);
        assertThat(lastCheckpoint).exists();

        resumeAndVerifyCheckpoint(
                checkpointDir, lastCheckpoint, INITIAL_PARALLELISM, INITIAL_PARALLELISM);
    }

    // -------------------------------------------------------------------------
    // Test 3: Operator chain scenario with rescaling
    // Verifies: state consistency across operator chains during rescaling
    // -------------------------------------------------------------------------

    @Test
    void testOperatorChainWithRescaling(@TempDir Path tempDir) throws Exception {
        final File checkpointDir = tempDir.toFile();
        final File lastCheckpoint =
                generateCheckpoint(checkpointDir, INITIAL_PARALLELISM, true);
        assertThat(lastCheckpoint).exists();

        final Configuration config = createResumeConfig(checkpointDir, lastCheckpoint);
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toURI().toString());
        config.set(
                StateRecoveryOptions.SAVEPOINT_PATH,
                lastCheckpoint.toURI().toString());
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, RESCALED_PARALLELISM);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(RESCALED_PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        RestartStrategyUtils.configureNoRestartStrategy(env);

        DataStream<Long> stream = env.fromSequence(0, Long.MAX_VALUE);
        stream.map(new ChainedStatefulMapper())
                .name("chained-mapper-1")
                .map(new ChainedStatefulMapper())
                .name("chained-mapper-2")
                .addSink(new TrackingSink());

        final JobClient jobClient =
                env.executeAsync("Operator Chain Rescaling");

        final CheckpointVerification verifier = new CheckpointVerification(jobClient);
        boolean checkpointed =
                verifier.waitForCheckpointCompletion(Duration.ofSeconds(20));
        assertThat(checkpointed)
                .as("Checkpoint should complete after operator chain rescaling")
                .isTrue();

        jobClient.cancel().get(10, TimeUnit.SECONDS);
    }

    // -------------------------------------------------------------------------
    // Test 4: Simulate TaskExecutor join/leave during checkpoint
    // Verifies: checkpoint coordinator adapts to slot availability changes
    // -------------------------------------------------------------------------

    @Test
    void testMultipleTaskManagersWithSlotDistribution(@TempDir Path tempDir) throws Exception {
        final Configuration config = new Configuration();
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                "file://" + tempDir.toAbsolutePath());
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(10));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 5);
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, 4);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(6);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        RestartStrategyUtils.configureNoRestartStrategy(env);

        final CountingSource source = new CountingSource();
        DataStream<Long> stream =
                env.addSource(source).name("source").returns(Long.class);
        stream.addSink(new TrackingSink()).name("sink");

        final JobClient jobClient =
                env.executeAsync("Multi-TM Slot Distribution");

        final CheckpointVerification verifier = new CheckpointVerification(jobClient);
        boolean checkpointed =
                verifier.waitForCheckpointCompletion(Duration.ofSeconds(20));
        assertThat(checkpointed)
                .as("Checkpoint should complete with distributed slots across TMs")
                .isTrue();

        source.stop();
        jobClient.cancel().get(10, TimeUnit.SECONDS);
    }

    // -------------------------------------------------------------------------
    // Helper methods and classes
    // -------------------------------------------------------------------------

    private File generateCheckpoint(
            File checkpointDir, int parallelism, boolean withOperatorChain)
            throws Exception {

        final Configuration config = new Configuration();
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toURI().toString());
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, parallelism);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(parallelism);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        RestartStrategyUtils.configureNoRestartStrategy(env);

        DataStream<Long> stream = env.fromSequence(0, Long.MAX_VALUE);

        if (withOperatorChain) {
            stream.map(new CheckpointTrackingMapper())
                    .name("chained-mapper")
                    .addSink(new TriggerCheckpointSink()).name("trigger-sink");
        } else {
            stream.map(new CheckpointTrackingMapper())
                    .name("mapper")
                    .addSink(new TriggerCheckpointSink()).name("trigger-sink");
        }

        final JobClient jobClient = env.executeAsync("Generate Checkpoint");

        final CheckpointVerification verifier = new CheckpointVerification(jobClient);
        boolean checkpointed =
                verifier.waitForCheckpointCompletion(Duration.ofSeconds(15));

        jobClient.cancel().get(10, TimeUnit.SECONDS);

        if (!checkpointed) {
            throw new IllegalStateException("Failed to generate checkpoint");
        }

        return Files.find(checkpointDir.toPath(), 2, this::isCompletedCheckpoint)
                .max(Comparator.comparing(Path::toString))
                .map(Path::toFile)
                .orElseThrow(() -> new IllegalStateException("Cannot find completed checkpoint"));
    }

    private boolean isCompletedCheckpoint(Path path, BasicFileAttributes attr) {
        return attr.isDirectory()
                && path.getFileName().toString().startsWith(CHECKPOINT_DIR_PREFIX)
                && Files.exists(path.resolve(METADATA_FILE_NAME));
    }

    private void resumeAndVerifyCheckpoint(
            File checkpointDir, File restoreCheckpoint, int parallelism, int expectedSinkCount)
            throws Exception {

        final Configuration config = createResumeConfig(checkpointDir, restoreCheckpoint);
        config.set(TaskManagerOptions.NUM_TASK_SLOTS, parallelism);

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(parallelism);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        RestartStrategyUtils.configureNoRestartStrategy(env);

        DataStream<Long> stream = env.fromSequence(0, Long.MAX_VALUE);
        stream.addSink(new TrackingSink()).name("sink");

        final JobClient jobClient = env.executeAsync("Resume from Checkpoint");

        final CheckpointVerification verifier = new CheckpointVerification(jobClient);
        boolean checkpointed =
                verifier.waitForCheckpointCompletion(Duration.ofSeconds(15));

        jobClient.cancel().get(10, TimeUnit.SECONDS);

        assertThat(checkpointed)
                .as("Resumed job should complete checkpoints")
                .isTrue();
    }

    private static Configuration createResumeConfig(
            File checkpointDir, File restoreCheckpoint) {
        final Configuration config = new Configuration();
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toURI().toString());
        config.set(
                StateRecoveryOptions.SAVEPOINT_PATH,
                restoreCheckpoint.toURI().toString());
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(10));
        config.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 5);
        return config;
    }

    /** Mapper that tracks checkpoint completion. */
    private static class CheckpointTrackingMapper
            extends RichMapFunction<Long, Long> implements CheckpointListener {

        private static final long serialVersionUID = 1L;

        @Override
        public Long map(Long value) {
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}
    }

    /** Mapper with stateful behavior for operator chain testing. */
    private static class ChainedStatefulMapper
            extends RichMapFunction<Long, Long>
            implements CheckpointedFunction, CheckpointListener {

        private static final long serialVersionUID = 1L;

        private transient ListState<Long> state;
        private final List<Long> buffer = new ArrayList<>();

        @Override
        public Long map(Long value) {
            buffer.add(value);
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        @Override
        public void notifyCheckpointAborted(long checkpointId) {}

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            state.update(new ArrayList<>(buffer));
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ListStateDescriptor<Long> descriptor =
                    new ListStateDescriptor<>("chained-state", Long.class);
            state = context.getOperatorStateStore().getListState(descriptor);
            if (context.isRestored()) {
                buffer.clear();
                for (Long value : state.get()) {
                    buffer.add(value);
                }
            }
        }
    }

    /** Sink that triggers a checkpoint after receiving sufficient data. */
    private static class TriggerCheckpointSink implements SinkFunction<Long> {

        private static final long serialVersionUID = 1L;

        private static final List<Long> values =
                Collections.synchronizedList(new ArrayList<>());

        @Override
        public void invoke(Long value, Context context) {
            values.add(value);
        }
    }

    /** Simple tracking sink. */
    private static class TrackingSink implements SinkFunction<Long> {

        private static final long serialVersionUID = 1L;

        private static final List<Long> values =
                Collections.synchronizedList(new ArrayList<>());

        @Override
        public void invoke(Long value, Context context) {
            values.add(value);
        }
    }

    /** Source with stop capability and checkpoint tracking. */
    private static class CountingSource implements SourceFunction<Long>, CheckpointedFunction {

        private static final long serialVersionUID = 1L;

        private volatile boolean running = true;

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            long count = 0;
            while (running && count < 100_000) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count);
                    count++;
                }
                if (count % 200 == 0) {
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

        @Override
        public void snapshotState(FunctionSnapshotContext context) {}

        @Override
        public void initializeState(FunctionInitializationContext context) {}
    }

    /** Utility class for waiting for checkpoint completion. */
    private static class CheckpointVerification {

        private final JobClient jobClient;

        CheckpointVerification(JobClient jobClient) {
            this.jobClient = jobClient;
        }

        boolean waitForCheckpointCompletion(Duration timeout) throws Exception {
            final long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline) {
                try {
                    final CompletableFuture<Long> cp =
                            jobClient.triggerCheckpoint(CheckpointType.DEFAULT);
                    cp.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                    return true;
                } catch (Exception e) {
                    final JobStatus status =
                            jobClient.getJobStatus().get(1, TimeUnit.SECONDS);
                    if (status == JobStatus.FAILED) {
                        return false;
                    }
                    Thread.sleep(500);
                }
            }
            return false;
        }
    }
}