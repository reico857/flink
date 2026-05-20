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

class ChainedOperatorFailureHandlingTest {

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

    @Test
    void testRecoverableUDFExceptionIsClassifiedCorrectly() {
        RecoverableUDFException ex = new RecoverableUDFException("map function error");
        assertThat(ThrowableClassifier.getThrowableType(ex))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(ex)).isTrue();
        assertThat(ExecutionVertex.isNonRecoverableFailure(ex)).isFalse();
    }

    @Test
    void testNonRecoverableUDFExceptionIsClassifiedCorrectly() {
        NonRecoverableUDFException ex =
                new NonRecoverableUDFException("divide by zero in filter");
        assertThat(ThrowableClassifier.getThrowableType(ex))
                .isEqualTo(ThrowableType.NonRecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(ex)).isFalse();
        assertThat(ExecutionVertex.isNonRecoverableFailure(ex)).isTrue();
    }

    @Test
    void testWrappedUDFExceptionClassification() {
        NonRecoverableUDFException rootCause =
                new NonRecoverableUDFException("root cause in chained operator");
        FlinkException wrapped = new FlinkException("Chained operator failure", rootCause);

        assertThat(
                        ThrowableClassifier.findThrowableOfThrowableType(
                                wrapped, ThrowableType.NonRecoverableError))
                .isPresent();
        assertThat(ExecutionVertex.isNonRecoverableFailure(wrapped)).isTrue();
    }

    @Test
    void testEnvironmentErrorClassification() {
        @ThrowableAnnotation(ThrowableType.EnvironmentError)
        class EnvironmentTestException extends Exception {}
        EnvironmentTestException envEx = new EnvironmentTestException();
        assertThat(ThrowableClassifier.getThrowableType(envEx))
                .isEqualTo(ThrowableType.EnvironmentError);
    }

    @Test
    void testPartitionDataMissingErrorClassification() {
        @ThrowableAnnotation(ThrowableType.PartitionDataMissingError)
        class PartitionDataMissingTestException extends Exception {}
        PartitionDataMissingTestException partEx = new PartitionDataMissingTestException();
        assertThat(ThrowableClassifier.getThrowableType(partEx))
                .isEqualTo(ThrowableType.PartitionDataMissingError);
    }

    @Test
    void testExecutionStateTransitionConsistencyForChainedFailure() {
        assertThat(ExecutionState.RUNNING.isTerminal()).isFalse();
        assertThat(ExecutionState.CANCELING.isTerminal()).isFalse();
        assertThat(ExecutionState.FAILED.isTerminal()).isTrue();
        assertThat(ExecutionState.CANCELED.isTerminal()).isTrue();

        assertThat(ExecutionState.FAILED.ordinal())
                .isNotEqualTo(ExecutionState.CANCELED.ordinal());
    }

    @Test
    void testMultipleExceptionTypesInChain() {
        RecoverableUDFException mapException =
                new RecoverableUDFException("map operator error");
        FlinkException filterException =
                new FlinkException("filter operator error", mapException);
        FlinkException sinkException =
                new FlinkException("sink operator error", filterException);

        assertThat(ThrowableClassifier.getThrowableType(sinkException))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ExecutionVertex.isRecoverableFailure(sinkException)).isTrue();

        assertThat(
                        ThrowableClassifier.findThrowableOfThrowableType(
                                sinkException, ThrowableType.RecoverableError))
                .isPresent();
    }

    @Test
    void testNonRecoverableWrappedInRecoverableChain() {
        NonRecoverableUDFException nonRecoverable =
                new NonRecoverableUDFException("non-recoverable in chain");
        FlinkException recoverableWrapper =
                new FlinkException("recoverable wrapper", nonRecoverable);

        assertThat(
                        ThrowableClassifier.findThrowableOfThrowableType(
                                recoverableWrapper, ThrowableType.NonRecoverableError))
                .isPresent();
        assertThat(ExecutionVertex.isNonRecoverableFailure(recoverableWrapper)).isTrue();
    }
}
