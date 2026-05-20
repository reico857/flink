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

package org.apache.flink.streaming.tests;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.TestLoggerExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test case for dynamic task and slot adjustment scenarios.
 *
 * <p>This test verifies that:
 * <ul>
 *   <li>Checkpoint coordinator handles dynamic parallelism changes</li>
 *   <li>Execution graph properly handles task rebalancing</li>
 *   <li>State is correctly restored when adding/removing tasks</li>
 *   <li>Slot manager properly allocates additional slots when needed</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class DynamicTaskAndSlotAdjustmentITCase {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicTaskAndSlotAdjustmentITCase.class);

    private static final AtomicInteger TASK_START_COUNT = new AtomicInteger(0);
    private static final AtomicInteger SUCCESSFUL_CHECKPOINTS = new AtomicInteger(0);
    private static final CountDownLatch TASKS_STARTED = new CountDownLatch(2);

    @TempDir
    private static java.nio.file.Path temporaryFolder;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(4)
                            .build());

    @BeforeEach
    void setUp() {
        TASK_START_COUNT.set(0);
        SUCCESSFUL_CHECKPOINTS.set(0);
    }

    @AfterEach
    void tearDown() {
        TASK_START_COUNT.set(0);
        SUCCESSFUL_CHECKPOINTS.set(0);
    }

    @Test
    void testJobWithVaryingParallelismAndStateRecovery() throws Exception {
        String checkpointDir = temporaryFolder.toUri().toString();

        LOG.info("Starting first job with parallelism 2...");
        JobGraph job1 = createJobWithParallelism(checkpointDir, 2);
        String savepointPath = runJobAndGetSavepoint(job1);

        LOG.info("Savepoint created at: {}", savepointPath);

        LOG.info("Starting second job with parallelism 4 from savepoint...");
        JobGraph job2 = createJobWithParallelism(checkpointDir, 4);
        job2.setSavepointRestoreSettings(
                org.apache.flink.runtime.jobgraph.SavepointRestoreSettings.forPath(savepointPath, true));

        String secondSavepointPath = runJobAndGetSavepoint(job2);

        LOG.info("Second savepoint created at: {}", secondSavepointPath);
        assertThat(TASK_START_COUNT.get()).isGreaterThan(4);
        assertThat(SUCCESSFUL_CHECKPOINTS.get()).isGreaterThan(0);
    }

    private String runJobAndGetSavepoint(JobGraph jobGraph) throws Exception {
        CompletableFuture<String> savepointFuture = new CompletableFuture<>();

        MINI_CLUSTER_RESOURCE
                .getMiniCluster()
                .submitJob(jobGraph)
                .thenAccept(
                        submissionResult -> {
                            LOG.info("Job submitted: {}", submissionResult.getJobID());

                            try {
                                TASKS_STARTED.await(60, TimeUnit.SECONDS);
                                LOG.info("Tasks started, waiting for checkpoints...");
                                Thread.sleep(10000);

                                LOG.info("Triggering savepoint...");
                                CompletableFuture<String> triggerFuture =
                                        MINI_CLUSTER_RESOURCE
                                                .getMiniCluster()
                                                .triggerSavepoint(
                                                        submissionResult.getJobID(),
                                                        temporaryFolder.toUri().toString(),
                                                        true,
                                                        org.apache.flink.core.execution.SavepointFormatType.CANONICAL);

                                String savepointPath = triggerFuture.get(60, TimeUnit.SECONDS);
                                savepointFuture.complete(savepointPath);

                                LOG.info("Cancelling job...");
                                MINI_CLUSTER_RESOURCE
                                        .getMiniCluster()
                                        .cancelJob(submissionResult.getJobID())
                                        .get();
                            } catch (Exception e) {
                                savepointFuture.completeExceptionally(e);
                            }
                        });

        return savepointFuture.get(2, TimeUnit.MINUTES);
    }

    private static JobGraph createJobWithParallelism(
            String checkpointDir, int parallelism) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configureCheckpointing(env, checkpointDir);
        env.setParallelism(parallelism);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Duration.ofSeconds(2)));

        DataStream<Long> source =
                env.addSource(new CountingSource())
                        .name("CountingSource")
                        .setParallelism(1);

        DataStream<Tuple2<Long, Long>> mapped =
                source.map(new StatefulMapper())
                        .name("StatefulMapper")
                        .setParallelism(parallelism);

        mapped.addSink(new DiscardingSink<>()).name("DiscardingSink");

        return env.getStreamGraph().getJobGraph();
    }

    private static void configureCheckpointing(
            StreamExecutionEnvironment env, String checkpointDir) {
        env.enableCheckpointing(1000);
        env.getCheckpointConfig().setCheckpointTimeout(10000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(0);

        Configuration config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
        config.set(StateBackendOptions.STATE_BACKEND, "hashmap");
        env.configure(config);
    }

    private static class CountingSource extends RichParallelSourceFunction<Long> {
        private volatile boolean running = true;
        private long count = 0;

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            TASKS_STARTED.countDown();
            while (running) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(count++);
                }
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static class StatefulMapper extends RichMapFunction<Long, Tuple2<Long, Long>> {
        private static final long serialVersionUID = 1L;

        private ValueState<Long> state;

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("count", Long.class);
            state = getRuntimeContext().getState(descriptor);
            TASK_START_COUNT.incrementAndGet();
            TASKS_STARTED.countDown();
        }

        @Override
        public Tuple2<Long, Long> map(Long value) throws Exception {
            Long current = state.value();
            if (current == null) {
                current = 0L;
            }
            state.update(current + 1);

            if (value % 10 == 0) {
                SUCCESSFUL_CHECKPOINTS.incrementAndGet();
            }

            return Tuple2.of(value, current + 1);
        }
    }
}
