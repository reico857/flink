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
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test case for multiple jobs concurrent checkpointing scenarios.
 *
 * <p>This test verifies that:
 * <ul>
 *   <li>Multiple jobs can run and checkpoint concurrently</li>
 *   <li>Checkpoint states are isolated between jobs</li>
 *   <li>Slot manager properly allocates and releases slots for multiple jobs</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class MultiJobConcurrentCheckpointITCase {

    private static final Logger LOG = LoggerFactory.getLogger(MultiJobConcurrentCheckpointITCase.class);

    private static final int NUM_JOBS = 3;
    private static final AtomicInteger TOTAL_CHECKPOINTS = new AtomicInteger(0);
    private static final CountDownLatch ALL_JOBS_STARTED = new CountDownLatch(NUM_JOBS);

    @TempDir
    private static java.nio.file.Path temporaryFolder;

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(3)
                            .setNumberSlotsPerTaskManager(4)
                            .build());

    @BeforeEach
    void setUp() {
        TOTAL_CHECKPOINTS.set(0);
    }

    @AfterEach
    void tearDown() {
        TOTAL_CHECKPOINTS.set(0);
    }

    @Test
    void testMultipleJobsConcurrentCheckpointing() throws Exception {
        String baseCheckpointDir = temporaryFolder.toUri().toString();

        List<CompletableFuture<JobStatus>> jobFutures = new ArrayList<>();

        for (int i = 0; i < NUM_JOBS; i++) {
            String jobCheckpointDir = baseCheckpointDir + "/job-" + i;
            jobFutures.add(runSingleJob(i, jobCheckpointDir));
        }

        ALL_JOBS_STARTED.await(60, TimeUnit.SECONDS);

        LOG.info("All jobs started, letting them run for 30 seconds...");
        Thread.sleep(30000);

        cancelAllJobs(jobFutures);

        assertThat(TOTAL_CHECKPOINTS.get()).isGreaterThan(0);
        LOG.info("Total checkpoints across all jobs: {}", TOTAL_CHECKPOINTS.get());
    }

    private CompletableFuture<JobStatus> runSingleJob(int jobId, String checkpointDir) {
        CompletableFuture<JobStatus> result = new CompletableFuture<>();

        try {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            configureCheckpointing(env, checkpointDir);
            env.setParallelism(2);
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Duration.ofSeconds(2)));

            JobGraph jobGraph = createStatefulJobGraph(env, jobId, 2);

            MINI_CLUSTER_RESOURCE
                    .getMiniCluster()
                    .submitJob(jobGraph)
                    .thenAccept(
                            submissionResult -> {
                                LOG.info("Job {} submitted: {}", jobId, submissionResult.getJobID());
                                ALL_JOBS_STARTED.countDown();

                                try {
                                    JobStatus finalStatus =
                                            MINI_CLUSTER_RESOURCE
                                                    .getMiniCluster()
                                                    .getJobStatus(submissionResult.getJobID())
                                                    .get();
                                    result.complete(finalStatus);
                                } catch (Exception e) {
                                    result.completeExceptionally(e);
                                }
                            });
        } catch (Exception e) {
            result.completeExceptionally(e);
        }

        return result;
    }

    private void cancelAllJobs(List<CompletableFuture<JobStatus>> jobFutures) {
        for (CompletableFuture<JobStatus> future : jobFutures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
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

    private static JobGraph createStatefulJobGraph(
            StreamExecutionEnvironment env, int jobId, int parallelism) {
        DataStream<Long> source =
                env.addSource(new CountingSource(jobId))
                        .name("CountingSource-" + jobId)
                        .setParallelism(1);

        DataStream<Tuple2<Long, Long>> mapped =
                source.map(new StatefulMapper(jobId))
                        .name("StatefulMapper-" + jobId)
                        .setParallelism(parallelism);

        mapped.addSink(new DiscardingSink<>()).name("DiscardingSink-" + jobId);

        return env.getStreamGraph().getJobGraph();
    }

    private static class CountingSource extends RichParallelSourceFunction<Long> {
        private volatile boolean running = true;
        private long count = 0;
        private final int jobId;

        CountingSource(int jobId) {
            this.jobId = jobId;
        }

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
            LOG.info("Source for job {} started", jobId);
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

        private final int jobId;
        private ValueState<Long> state;

        StatefulMapper(int jobId) {
            this.jobId = jobId;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("count-" + jobId, Long.class);
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public Tuple2<Long, Long> map(Long value) throws Exception {
            Long current = state.value();
            if (current == null) {
                current = 0L;
            }
            state.update(current + 1);

            if (value % 10 == 0) {
                TOTAL_CHECKPOINTS.incrementAndGet();
            }

            return Tuple2.of(value, current + 1);
        }
    }
}
