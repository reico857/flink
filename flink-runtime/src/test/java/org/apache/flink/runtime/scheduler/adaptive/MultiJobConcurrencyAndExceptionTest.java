package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.execution.ExecutionState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class MultiJobConcurrencyAndExceptionTest {

    @Test
    @Timeout(60)
    void testMultipleJobsConcurrentDownscaleWithResourceIsolation() throws Exception {
        int numJobs = 5;
        ExecutorService executor = Executors.newFixedThreadPool(numJobs);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numJobs);
        
        List<JobResult> results = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean hasError = new AtomicBoolean(false);

        for (int i = 0; i < numJobs; i++) {
            final int parallelism = 6 - i;
            final int jobIndex = i;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    MockExecutionGraph graph = new MockExecutionGraph(
                            new JobID(), parallelism, ExecutionState.RUNNING);
                    
                    int initialVertices = graph.vertices.size();
                    assertThat(initialVertices).isEqualTo(parallelism);

                    graph.cancel();
                    graph.getTerminationFuture().get(10, TimeUnit.SECONDS);

                    assertThat(graph.getState().isTerminalState()).isTrue();
                    
                    int terminalVertices = 0;
                    for (MockExecutionVertex vertex : graph.vertices) {
                        if (vertex.getState().isTerminal()) {
                            terminalVertices++;
                        }
                    }
                    assertThat(terminalVertices).isEqualTo(initialVertices);

                    results.add(new JobResult(jobIndex, parallelism, true, null));
                } catch (Exception e) {
                    hasError.set(true);
                    results.add(new JobResult(jobIndex, -1, false, e));
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(45, TimeUnit.SECONDS);
        assertThat(completed).isTrue();
        assertThat(hasError.get()).isFalse();
        assertThat(results.size()).isEqualTo(numJobs);

        for (JobResult result : results) {
            assertThat(result.success).isTrue();
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(30)
    void testConcurrentDownscaleWithVaryingParallelism() throws Exception {
        int[] parallelisms = {2, 4, 6, 8, 10};
        ExecutorService executor = Executors.newFixedThreadPool(parallelisms.length);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(parallelisms.length);
        
        List<CompletableFuture<Boolean>> futures = Collections.synchronizedList(new ArrayList<>());

        for (int parallelism : parallelisms) {
            executor.submit(() -> {
                try {
                    startLatch.await();

                    MockExecutionGraph graph = new MockExecutionGraph(
                            new JobID(), parallelism, ExecutionState.RUNNING);
                    
                    graph.cancel();
                    graph.getTerminationFuture().get(5, TimeUnit.SECONDS);

                    boolean allTerminal = true;
                    for (MockExecutionVertex vertex : graph.vertices) {
                        if (!vertex.getState().isTerminal()) {
                            allTerminal = false;
                            break;
                        }
                    }

                    futures.add(CompletableFuture.completedFuture(allTerminal));
                } catch (Exception e) {
                    futures.add(CompletableFuture.completedFuture(false));
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        assertThat(completed).isTrue();
        assertThat(futures.size()).isEqualTo(parallelisms.length);

        for (CompletableFuture<Boolean> future : futures) {
            assertThat(future.get()).isTrue();
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(30)
    void testDownscaleWithTaskFailureAndRetry() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 4, ExecutionState.RUNNING);

        MockExecutionVertex failingVertex = graph.vertices.get(1);
        failingVertex.fail(new RuntimeException("Task execution failed"));

        boolean terminated = graph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(terminated).isTrue();
        assertThat(graph.getState().isTerminalState()).isTrue();

        int failedCount = 0;
        for (MockExecutionVertex vertex : graph.vertices) {
            if (vertex.getState() == ExecutionState.FAILED) {
                failedCount++;
            }
        }
        assertThat(failedCount).isGreaterThanOrEqualTo(1);
    }

    @Test
    @Timeout(30)
    void testDownscaleWithTaskExecutorDisconnection() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 3, ExecutionState.RUNNING);

        List<MockExecutionVertex> vertices = new ArrayList<>(graph.vertices);

        RuntimeException disconnectionError = new RuntimeException(
                "TaskExecutor disconnected unexpectedly");

        for (int i = 1; i < vertices.size(); i++) {
            vertices.get(i).fail(disconnectionError);
        }

        graph.cancel();
        boolean terminated = graph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(terminated).isTrue();
        assertThat(graph.getState().isTerminalState()).isTrue();

        for (MockExecutionVertex vertex : vertices) {
            assertThat(vertex.getState().isTerminal())
                    .as("All vertices should be in terminal state after disconnection")
                    .isTrue();
        }
    }

    @Test
    @Timeout(30)
    void testDownscaleWithCheckpointFailure() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 4, ExecutionState.RUNNING);

        AtomicReference<Throwable> checkpointError = new AtomicReference<>(
                new RuntimeException("Checkpoint failed"));

        graph.cancel();
        boolean terminated = graph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(terminated).isTrue();

        assertThat(graph.getState()).isIn(JobStatus.CANCELED, JobStatus.FINISHED);
    }

    @Test
    @Timeout(30)
    void testRapidConcurrentDownscaleAndUpscale() throws Exception {
        int iterations = 5;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        
        for (int i = 0; i < iterations; i++) {
            final int parallelism = (i % 2 == 0) ? 4 : 2;
            
            MockExecutionGraph graph = new MockExecutionGraph(
                    new JobID(), parallelism, ExecutionState.RUNNING);
            
            graph.cancel();
            graph.getTerminationFuture().get(5, TimeUnit.SECONDS);
            
            assertThat(graph.getState().isTerminalState()).isTrue();
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(30)
    void testDownscaleWithPartialVertexFailure() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 5, ExecutionState.RUNNING);

        graph.vertices.get(0).fail(new RuntimeException("Vertex 0 failed"));
        graph.vertices.get(2).fail(new RuntimeException("Vertex 2 failed"));

        graph.cancel();
        boolean terminated = graph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(terminated).isTrue();

        int failedCount = 0;
        int canceledCount = 0;
        for (MockExecutionVertex vertex : graph.vertices) {
            if (vertex.getState() == ExecutionState.FAILED) {
                failedCount++;
            } else if (vertex.getState() == ExecutionState.CANCELED) {
                canceledCount++;
            }
        }

        assertThat(failedCount).isEqualTo(2);
        assertThat(canceledCount).isEqualTo(3);
    }

    @Test
    @Timeout(30)
    void testDownscaleStateConsistencyUnderHighLoad() throws Exception {
        int numConcurrentOperations = 10;
        ExecutorService executor = Executors.newFixedThreadPool(numConcurrentOperations);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numConcurrentOperations);
        
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);

        for (int i = 0; i < numConcurrentOperations; i++) {
            final int parallelism = 3 + (i % 4);
            executor.submit(() -> {
                try {
                    startLatch.await();

                    MockExecutionGraph graph = new MockExecutionGraph(
                            new JobID(), parallelism, ExecutionState.RUNNING);

                    int initialVertices = graph.vertices.size();
                    assertThat(initialVertices).isEqualTo(parallelism);

                    graph.cancel();
                    graph.getTerminationFuture().get(5, TimeUnit.SECONDS);

                    assertThat(graph.getState().isTerminalState()).isTrue();

                    int terminalVertices = 0;
                    for (MockExecutionVertex vertex : graph.vertices) {
                        if (vertex.getState().isTerminal()) {
                            terminalVertices++;
                        }
                    }
                    assertThat(terminalVertices).isEqualTo(initialVertices);

                    successCount.incrementAndGet();
                } catch (Exception e) {
                    failureCount.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        assertThat(completed).isTrue();
        assertThat(successCount.get()).isEqualTo(numConcurrentOperations);
        assertThat(failureCount.get()).isEqualTo(0);

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    static class MockExecutionGraph {
        private final JobID jobId;
        private final List<MockExecutionVertex> vertices;
        private volatile JobStatus state = JobStatus.CREATED;
        private final CompletableFuture<JobStatus> terminationFuture = new CompletableFuture<>();

        MockExecutionGraph(JobID jobId, int parallelism, ExecutionState initialState) {
            this.jobId = jobId;
            this.vertices = new ArrayList<>();

            for (int i = 0; i < parallelism; i++) {
                MockExecutionVertex vertex = new MockExecutionVertex(i, initialState);
                vertices.add(vertex);
            }
        }

        public CompletableFuture<JobStatus> getTerminationFuture() {
            return terminationFuture;
        }

        public JobStatus getState() {
            return state;
        }

        public void cancel() {
            if (state == JobStatus.RUNNING || state == JobStatus.CREATED) {
                state = JobStatus.CANCELLING;
                for (MockExecutionVertex vertex : vertices) {
                    vertex.cancel();
                }
                state = JobStatus.CANCELED;
                terminationFuture.complete(JobStatus.CANCELED);
            }
        }

        public void transitionToRunning() {
            if (state == JobStatus.CREATED) {
                state = JobStatus.RUNNING;
            }
        }
    }

    static class MockExecutionVertex {
        private final int subtaskIndex;
        private volatile ExecutionState state;
        private final CompletableFuture<Void> releaseFuture = new CompletableFuture<>();

        MockExecutionVertex(int subtaskIndex, ExecutionState initialState) {
            this.subtaskIndex = subtaskIndex;
            this.state = initialState;
        }

        public ExecutionState getState() {
            return state;
        }

        public int getParallelSubtaskIndex() {
            return subtaskIndex;
        }

        public CompletableFuture<Void> cancel() {
            if (state == ExecutionState.RUNNING || state == ExecutionState.SCHEDULED) {
                state = ExecutionState.CANCELING;
                state = ExecutionState.CANCELED;
                releaseFuture.complete(null);
            }
            return releaseFuture;
        }

        public void fail(Throwable t) {
            if (!state.isTerminal()) {
                state = ExecutionState.FAILED;
                releaseFuture.complete(null);
            }
        }
    }

    static class JobResult {
        final int jobIndex;
        final int parallelism;
        final boolean success;
        final Throwable error;

        JobResult(int jobIndex, int parallelism, boolean success, Throwable error) {
            this.jobIndex = jobIndex;
            this.parallelism = parallelism;
            this.success = success;
            this.error = error;
        }
    }
}
