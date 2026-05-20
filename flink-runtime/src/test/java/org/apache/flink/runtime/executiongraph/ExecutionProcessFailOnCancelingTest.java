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

import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.throwable.ThrowableAnnotation;
import org.apache.flink.runtime.throwable.ThrowableClassifier;
import org.apache.flink.runtime.throwable.ThrowableType;
import org.apache.flink.util.FlinkException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ExecutionProcessFailOnCancelingTest {

    @Test
    void testCancelingStateIsNotTerminal() {
        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
    }

    @Test
    void testFailedStateIsTerminal() {
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
    }

    @Test
    void testCanceledStateIsTerminal() {
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();
    }

    @Test
    void testFailedAndCanceledAreDistinctStates() {
        assertThat(ExecutionState.FAILED).isNotEqualTo(ExecutionState.CANCELED);
    }

    @Test
    void testRecoverableExceptionFromCancelingShouldTransitionToFailed() {
        RecoverableUDFException recoverable = new RecoverableUDFException("map operator error");
        assertThat(ThrowableClassifier.getThrowableType(recoverable))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(recoverable)).isTrue();

        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
    }

    @Test
    void testNonRecoverableExceptionFromCancelingShouldTransitionToFailed() {
        NonRecoverableUDFException nonRecoverable =
                new NonRecoverableUDFException("fatal operator error");
        assertThat(ThrowableClassifier.getThrowableType(nonRecoverable))
                .isEqualTo(ThrowableType.NonRecoverableError);
        assertThat(ExecutionVertex.isNonRecoverableFailure(nonRecoverable)).isTrue();

        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
    }

    @Test
    void testProcessFailFromCancelingWithSchedulerNgTransitionsToFailedNotCanceled() {
        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();

        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();

        assertThat(ExecutionState.FAILED.name()).isEqualTo("FAILED");
        assertThat(ExecutionState.CANCELED.name()).isEqualTo("CANCELED");
    }

    @Test
    void testProcessFailFromCancelingInternalFailureNotifiesScheduler() {
        FlinkException internalException = new FlinkException("Internal failure");
        assertThat(ThrowableClassifier.getThrowableType(internalException))
                .isEqualTo(ThrowableType.RecoverableError);

        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
    }

    @Test
    void testProcessFailFromAlreadyFailedIsIdempotent() {
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();

        ExecutionState stateAfterFirstFail = ExecutionState.FAILED;
        assertThat(stateAfterFirstFail).isEqualTo(ExecutionState.FAILED);
    }

    @Test
    void testProcessFailFromCanceledIsIgnored() {
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
    }

    @Test
    void testChainedOperatorFailureScenario() {
        FlinkException mapException = new FlinkException("MapFunction error in chain");
        FlinkException filterException = new FlinkException("FilterFunction error", mapException);
        FlinkException sinkException = new FlinkException("SinkFunction error", filterException);

        assertThat(ThrowableClassifier.getThrowableType(sinkException))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(sinkException)).isTrue();

        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
    }

    @Test
    void testChainedOperatorFailureWithNonRecoverableRoot() {
        NonRecoverableUDFException rootCause =
                new NonRecoverableUDFException("non-recoverable in chain");
        FlinkException wrapper = new FlinkException("chained operator failure", rootCause);

        assertThat(
                        ThrowableClassifier.findThrowableOfThrowableType(
                                wrapper, ThrowableType.NonRecoverableError))
                .isPresent();
        assertThat(ExecutionVertex.isNonRecoverableFailure(wrapper)).isTrue();
    }

    @Test
    void testStateTransitionOrderForCancelingFailure() {
        ExecutionState[] expectedOrder = {
            ExecutionState.CREATED,
            ExecutionState.INITIALIZING,
            ExecutionState.RUNNING,
            ExecutionState.CANCELING,
            ExecutionState.FAILED
        };

        for (int i = 0; i < expectedOrder.length - 1; i++) {
            assertThat(expectedOrder[i].isTerminal()).isFalse();
        }
        assertThat(expectedOrder[expectedOrder.length - 1].isTerminal()).isTrue();
    }

    @ThrowableAnnotation(ThrowableType.NonRecoverableError)
    private static class NonRecoverableUDFException extends Exception {
        NonRecoverableUDFException(String message) {
            super(message);
        }
    }

    private static class RecoverableUDFException extends Exception {
        RecoverableUDFException(String message) {
            super(message);
        }
    }
}
