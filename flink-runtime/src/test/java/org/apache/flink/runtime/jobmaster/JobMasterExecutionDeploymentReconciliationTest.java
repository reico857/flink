package org.apache.flink.runtime.jobmaster;

import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JobMasterExecutionDeploymentReconciliationTest {

    @Test
    void findTrackedExecutionHostReturnsTrackedHost() {
        final DefaultExecutionDeploymentTracker executionDeploymentTracker =
                new DefaultExecutionDeploymentTracker();
        final ResourceID firstHost = ResourceID.generate();
        final ResourceID secondHost = ResourceID.generate();
        final ExecutionAttemptID executionAttemptId = new ExecutionAttemptID();

        executionDeploymentTracker.startTrackingPendingDeploymentOf(executionAttemptId, secondHost);

        assertThat(
                        JobMaster.findTrackedExecutionHost(
                                executionAttemptId,
                                List.of(firstHost, secondHost),
                                executionDeploymentTracker))
                .isEqualTo(secondHost);
    }

    @Test
    void getExpectedExecutionDeploymentsPrunesTrackedExecutionsUnknownToScheduler() {
        final DefaultExecutionDeploymentTracker executionDeploymentTracker =
                new DefaultExecutionDeploymentTracker();
        final ResourceID host = ResourceID.generate();
        final ExecutionAttemptID currentExecution = new ExecutionAttemptID();
        final ExecutionAttemptID staleExecution = new ExecutionAttemptID();
        final List<ExecutionAttemptID> cleanedExecutions = new ArrayList<>();
        final List<ExecutionState> cleanupStates = new ArrayList<>();

        executionDeploymentTracker.startTrackingPendingDeploymentOf(currentExecution, host);
        executionDeploymentTracker.completeDeploymentOf(currentExecution);
        executionDeploymentTracker.startTrackingPendingDeploymentOf(staleExecution, host);

        final Map<ExecutionAttemptID, ExecutionDeploymentState> expectedExecutions =
                JobMaster.getExpectedExecutionDeployments(
                        host,
                        executionDeploymentTracker,
                        currentExecution::equals,
                        (executionAttemptId, executionState) -> {
                            cleanedExecutions.add(executionAttemptId);
                            cleanupStates.add(executionState);
                            executionDeploymentTracker.stopTrackingDeploymentOf(executionAttemptId);
                        });

        assertThat(expectedExecutions)
                .containsEntry(currentExecution, ExecutionDeploymentState.DEPLOYED)
                .doesNotContainKey(staleExecution);
        assertThat(cleanedExecutions).containsExactly(staleExecution);
        assertThat(cleanupStates).containsExactly(ExecutionState.CANCELED);
        assertThat(executionDeploymentTracker.getExecutionsOn(host))
                .containsOnlyKeys(currentExecution);
    }
}
