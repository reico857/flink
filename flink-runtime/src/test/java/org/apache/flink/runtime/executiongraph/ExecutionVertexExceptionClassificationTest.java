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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ExecutionVertexExceptionClassificationTest {

    @ThrowableAnnotation(ThrowableType.NonRecoverableError)
    private static class NonRecoverableTestException extends Exception {
        NonRecoverableTestException(String message) {
            super(message);
        }
    }

    private static class RecoverableTestException extends Exception {
        RecoverableTestException(String message) {
            super(message);
        }
    }

    @Test
    void testRecoverableExceptionClassification() {
        RecoverableTestException recoverableException = new RecoverableTestException("recoverable");
        assertThat(ThrowableClassifier.getThrowableType(recoverableException))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(recoverableException)).isTrue();
        assertThat(ExecutionVertex.isNonRecoverableFailure(recoverableException)).isFalse();
    }

    @Test
    void testNonRecoverableExceptionClassification() {
        NonRecoverableTestException nonRecoverableException =
                new NonRecoverableTestException("non-recoverable");
        assertThat(ThrowableClassifier.getThrowableType(nonRecoverableException))
                .isEqualTo(ThrowableType.NonRecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(nonRecoverableException)).isFalse();
        assertThat(ExecutionVertex.isNonRecoverableFailure(nonRecoverableException)).isTrue();
    }

    @Test
    void testNullExceptionClassification() {
        NullPointerException npe = new NullPointerException("npe");
        assertThat(ThrowableClassifier.getThrowableType(npe))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(npe)).isTrue();
    }

    @Test
    void testRuntimeExceptionClassification() {
        RuntimeException re = new RuntimeException("runtime error");
        assertThat(ThrowableClassifier.getThrowableType(re))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(re)).isTrue();
    }

    @Test
    void testChainedExceptionClassification() {
        NonRecoverableTestException rootCause = new NonRecoverableTestException("root");
        RuntimeException wrapper = new RuntimeException("wrapper", rootCause);
        assertThat(ThrowableClassifier.findThrowableOfThrowableType(
                        wrapper, ThrowableType.NonRecoverableError))
                .isPresent();
        assertThat(ExecutionVertex.isNonRecoverableFailure(wrapper)).isTrue();
    }

    @Test
    void testExecutionStateTerminalStates() {
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();
        assertThat(ExecutionState.FINISHED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
        assertThat(ExecutionState.RUNNING.isTerminal()).isFalse();
        assertThat(ExecutionState.CREATED.isTerminal()).isFalse();
    }
}
