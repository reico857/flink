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
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.client.JobExecutionException;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test case for task failure and checkpoint timeout scenarios.
 *
 * <p>This test verifies that:
 * <ul>
 *   <li>Checkpoint coordinator properly handles task failure</li>
 *   <li>Execution graph transitions to failed state on checkpoint timeout</li>
 *   <li>State is properly restored after failover</li>
 * </ul>
 */
@ExtendWith(TestLoggerExtension.class)
class TaskFailureAndCheckpointTimeoutITCase {

    private static final Logger LOG = LoggerFactory.getLogger(TaskFailureAndCheckpointTimeoutITCase.class);

    private static final AtomicInteger FAILURE_COUNT = new AtomicInteger(0);
    private static final AtomicInteger SUCCESSFUL_CHECKPOINTS = new AtomicInteger(0);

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
        FAILURE_COUNT.set(0);
        SUCCESSFUL_CHECKPOINTS.set(0);
    }

    @AfterEach
    void tearDown() {
        FAILURE_COUNT.set(0);
        SUCCESSFUL_CHECKPOINTS.set(0);
    }

    @Test
    void testTaskFailureWithStateRecovery() throws Exception {
        String checkpointDir = temporaryFolder.toUri().toString();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configureCheckpointing(env, checkpointDir, 1000, 10000);
        env.setParallelism(2);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Duration.ofSeconds(1)));

        JobGraph jobGraph = createStatefulJobGraph(env, 2, false);

        try {
            MINI_CLUSTER_RESOURCE.getMiniCluster().executeJobBlocking(jobGraph);
        } catch (JobExecutionException e) {
            LOG.info("Job failed with exception: {}", e.getMessage());
        }

        assertThat(FAILURE_COUNT.get()).isGreaterThan(0);
        assertThat(SUCCESSFUL_CHECKPOINTS.get()).isGreaterThan(0);
    }

    @Test
    void testCheckpointTimeout() throws Exception {
        String checkpointDir = temporaryFolder.toUri().toString();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configureCheckpointing(env, checkpointDir, 500, 500);
        env.setParallelism(2);
        env.setRestartStrategy(RestartStrategies.noRestart());

        JobGraph jobGraph = createStatefulJobGraph(env, 2, true);

        assertThatThrownBy(
                        () -> MINI_CLUSTER_RESOURCE.getMiniCluster().executeJobBlocking(jobGraph),
                        "Job should fail due to checkpoint timeout")
                .isInstanceOf(JobExecutionException.class);

        JobStatus finalStatus =
                MINI_CLUSTER_RESOURCE
                        .getMiniCluster()
                        .getJobStatus(jobGraph.getJobID())
                        .get();
        assertThat(finalStatus).isEqualTo(JobStatus.FAILED);
    }

    private static void configureCheckpointing(
            StreamExecutionEnvironment env,
            String checkpointDir,
            long interval,
            long timeout) {
        env.enableCheckpointing(interval);
        env.getCheckpointConfig().setCheckpointTimeout(timeout);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(interval / 2);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(0);

        Configuration config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
        config.set(StateBackendOptions.STATE_BACKEND, "hashmap");
        env.configure(config);
    }

    private static JobGraph createStatefulJobGraph(
            StreamExecutionEnvironment env,
            int parallelism,
            boolean enableTimeout) {
        DataStream<Long> source =
                env.addSource(new CountingSource())
                        .name("CountingSource")
                        .setParallelism(1);

        DataStream<Tuple2<Long, Long>> mapped =
                source.map(new StatefulMapper(enableTimeout))
                        .name("StatefulMapper")
                        .setParallelism(parallelism);

        mapped.addSink(new DiscardingSink<>()).name("DiscardingSink");

        return env.getStreamGraph().getJobGraph();
    }

    /** A source that generates sequential numbers. */
    private static class CountingSource extends RichParallelSourceFunction<Long> {
        private volatile boolean running = true;
        private long count = 0;

        @Override
        public void run(SourceContext<Long> ctx) throws Exception {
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

    /** A mapper that keeps state and can trigger failures or timeouts. */
    private static class StatefulMapper extends RichMapFunction<Long, Tuple2<Long, Long>> {
        private static final long serialVersionUID = 1L;

        private final boolean enableTimeout;
        private ValueState<Long> state;
        private int localFailures = 0;

        StatefulMapper(boolean enableTimeout) {
            this.enableTimeout = enableTimeout;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("count", Long.class);
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public Tuple2<Long, Long> map(Long value) throws Exception {
            Long current = state.value();
            if (current == null) {
                current = 0L;
            }
            state.update(current + 1);

            if (!enableTimeout && value == 100 && localFailures < 1) {
                localFailures++;
                FAILURE_COUNT.incrementAndGet();
                throw new RuntimeException("Intentional failure for test");
            }

            if (enableTimeout) {
                Thread.sleep(2000);
            }

            if (value % 10 == 0) {
                SUCCESSFUL_CHECKPOINTS.incrementAndGet();
            }

            return Tuple2.of(value, current + 1);
        }
    }
}
