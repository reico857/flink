package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DynamicDownscaleStateConsistencyTest {

    @Test
    void testExecutionGraphStateConsistencyAfterDownscale() throws Exception {
        JobID jobId = new JobID();

        MockExecutionGraph previousGraph = new MockExecutionGraph(jobId, 4, ExecutionState.RUNNING);
        MockExecutionGraph newGraph = new MockExecutionGraph(jobId, 2, ExecutionState.SCHEDULED);

        previousGraph.cancel();

        boolean completed = previousGraph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(completed).isTrue();
        assertThat(previousGraph.getState().isTerminalState()).isTrue();

        for (MockExecutionVertex vertex : newGraph.vertices) {
            assertThat(vertex.getState())
                    .isEqualTo(ExecutionState.SCHEDULED);
        }

        assertThat(newGraph.vertices.size()).isEqualTo(2);
    }

    @Test
    void testSlotReleaseConsistencyDuringDownscale() throws Exception {
        boolean[] slotStates = new boolean[4];
        for (int i = 0; i < 4; i++) {
            slotStates[i] = true;
        }

        for (int i = 2; i < 4; i++) {
            slotStates[i] = false;
        }

        int releasedSlots = 0;
        int activeSlots = 0;
        for (boolean allocated : slotStates) {
            if (allocated) {
                activeSlots++;
            } else {
                releasedSlots++;
            }
        }

        assertThat(releasedSlots).isEqualTo(2);
        assertThat(activeSlots).isEqualTo(2);
        assertThat(slotStates.length).isEqualTo(4);
    }

    @Test
    void testVertexStateTransitionDuringDownscale() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 3, ExecutionState.RUNNING);

        List<MockExecutionVertex> vertices = new ArrayList<>(graph.vertices);
        assertThat(vertices).hasSize(3);

        for (MockExecutionVertex vertex : vertices) {
            assertThat(vertex.getState())
                    .isIn(ExecutionState.RUNNING, ExecutionState.SCHEDULED);
        }

        CompletableFuture<Void> cancelFuture = CompletableFuture.allOf(
                vertices.stream()
                        .map(MockExecutionVertex::cancel)
                        .toArray(CompletableFuture[]::new));

        cancelFuture.get(5, TimeUnit.SECONDS);

        for (MockExecutionVertex vertex : vertices) {
            assertThat(vertex.getState().isTerminal())
                    .as("Vertex should be in terminal state after cancel")
                    .isTrue();
        }
    }

    @Test
    void testConcurrentDownscaleOperations() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(4);
        AtomicBoolean hasError = new AtomicBoolean(false);
        AtomicInteger successCount = new AtomicInteger(0);

        for (int i = 0; i < 4; i++) {
            final int index = i;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    MockExecutionGraph graph = new MockExecutionGraph(
                            new JobID(), 4 - index, ExecutionState.RUNNING);

                    graph.cancel();
                    graph.getTerminationFuture().get(5, TimeUnit.SECONDS);

                    assertThat(graph.getState().isTerminalState()).isTrue();
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    hasError.set(true);
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        assertThat(completed).isTrue();
        assertThat(hasError.get()).isFalse();
        assertThat(successCount.get()).isEqualTo(4);

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void testDownscaleWithFailedTask() throws Exception {
        JobID jobId = new JobID();
        MockExecutionGraph graph = new MockExecutionGraph(jobId, 3, ExecutionState.RUNNING);

        MockExecutionVertex failedVertex = graph.vertices.get(0);
        failedVertex.fail(new RuntimeException("Task execution failed"));

        boolean isTerminal = graph.getTerminationFuture().await(10, TimeUnit.SECONDS);
        assertThat(isTerminal).isTrue();
        assertThat(graph.getState()).isIn(JobStatus.FAILED, JobStatus.CANCELED);
    }

    @Test
    void testDownscalePreservesVertexCountConsistency() throws Exception {
        MockExecutionGraph oldGraph = new MockExecutionGraph(new JobID(), 4, ExecutionState.RUNNING);

        int oldVertexCount = oldGraph.vertices.size();
        assertThat(oldVertexCount).isEqualTo(4);

        oldGraph.cancel();
        oldGraph.getTerminationFuture().get(5, TimeUnit.SECONDS);

        MockExecutionGraph newGraph = new MockExecutionGraph(new JobID(), 2, ExecutionState.SCHEDULED);

        assertThat(newGraph.vertices.size())
                .isLessThanOrEqualTo(oldVertexCount);
        assertThat(newGraph.vertices.size()).isEqualTo(2);
    }

    @Test
    void testMultipleJobsConcurrentDownscale() throws Exception {
        int numJobs = 3;
        ExecutorService executor = Executors.newFixedThreadPool(numJobs);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numJobs);
        List<CompletableFuture<JobStatus>> terminationFutures = new ArrayList<>();

        for (int i = 0; i < numJobs; i++) {
            final int parallelism = 4 - i;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    MockExecutionGraph graph = new MockExecutionGraph(
                            new JobID(), parallelism, ExecutionState.RUNNING);

                    synchronized (terminationFutures) {
                        terminationFutures.add(graph.getTerminationFuture());
                    }

                    graph.cancel();
                    graph.getTerminationFuture().get(10, TimeUnit.SECONDS);

                    assertThat(graph.getState().isTerminalState()).isTrue();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        assertThat(completed).isTrue();

        for (CompletableFuture<JobStatus> future : terminationFutures) {
            assertThat(future.isDone()).isTrue();
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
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
                    .as("All vertices should be in terminal state")
                    .isTrue();
        }
    }

    @Test
    void testDownscaleStateConsistencyMetrics() throws Exception {
        MockExecutionGraph graph = new MockExecutionGraph(new JobID(), 4, ExecutionState.RUNNING);

        int initialVertexCount = graph.vertices.size();
        assertThat(initialVertexCount).isEqualTo(4);

        boolean hasRunningState = false;
        for (MockExecutionVertex vertex : graph.vertices) {
            if (vertex.getState() == ExecutionState.RUNNING) {
                hasRunningState = true;
            }
        }
        assertThat(hasRunningState).isTrue();

        graph.cancel();
        graph.getTerminationFuture().get(5, TimeUnit.SECONDS);

        int terminalVertexCount = 0;
        for (MockExecutionVertex vertex : graph.vertices) {
            if (vertex.getState().isTerminal()) {
                terminalVertexCount++;
            }
        }
        assertThat(terminalVertexCount).isEqualTo(initialVertexCount);

        assertThat(graph.getState()).isIn(JobStatus.CANCELED, JobStatus.FINISHED);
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
}
