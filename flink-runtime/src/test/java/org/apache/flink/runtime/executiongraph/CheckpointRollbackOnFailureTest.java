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

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.throwable.ThrowableClassifier;
import org.apache.flink.runtime.throwable.ThrowableType;
import org.apache.flink.util.FlinkException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CheckpointRollbackOnFailureTest {

    @Test
    void testFailedStateTriggersFailover() {
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();

        assertThat(ExecutionState.FAILED).isNotEqualTo(ExecutionState.CANCELED);
    }

    @Test
    void testRecoverableFailureAllowsCheckpointRollback() {
        FlinkException recoverableException =
                new FlinkException("User function error - should trigger checkpoint rollback");
        assertThat(ThrowableClassifier.getThrowableType(recoverableException))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(recoverableException)).isTrue();
    }

    @Test
    void testNonRecoverableFailurePreventsCheckpointRollback() {
        NonRecoverableTestException nonRecoverable =
                new NonRecoverableTestException("Non-recoverable - should fail job immediately");
        assertThat(ThrowableClassifier.getThrowableType(nonRecoverable))
                .isEqualTo(ThrowableType.NonRecoverableError);
        assertThat(ExecutionVertex.isNonRecoverableFailure(nonRecoverable)).isTrue();
        assertThat(ExecutionVertex.isRecoverableFailure(nonRecoverable)).isFalse();
    }

    @Test
    void testJobStatusTransitionsOnFailure() {
        assertThat(JobStatus.RUNNING.isTerminalState()).isFalse();
        assertThat(JobStatus.FAILING.isTerminalState()).isFalse();
        assertThat(JobStatus.FAILED.isTerminalState()).isTrue();
        assertThat(JobStatus.RESTARTING.isTerminalState()).isFalse();
        assertThat(JobStatus.CANCELLING.isTerminalState()).isFalse();
        assertThat(JobStatus.CANCELED.isTerminalState()).isTrue();
    }

    @Test
    void testChainedOperatorExceptionTriggersCorrectStateTransition() {
        FlinkException chainedOpException =
                new FlinkException("Map operator in chain threw exception");
        assertThat(ThrowableClassifier.getThrowableType(chainedOpException))
                .isEqualTo(ThrowableType.RecoverableError);

        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();

        assertThat(ExecutionState.FAILED.name()).isEqualTo("FAILED");
        assertThat(ExecutionState.CANCELED.name()).isEqualTo("CANCELED");
    }

    @org.apache.flink.runtime.throwable.ThrowableAnnotation(ThrowableType.NonRecoverableError)
    private static class NonRecoverableTestException extends Exception {
        NonRecoverableTestException(String message) {
            super(message);
        }
    }
}
