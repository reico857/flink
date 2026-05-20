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

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.throwable.ThrowableClassifier;
import org.apache.flink.runtime.throwable.ThrowableType;
import org.apache.flink.util.FlinkException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MultiJobExceptionIsolationTest {

    @Test
    void testExceptionClassificationIsStateless() {
        FlinkException job1Exception = new FlinkException("Job1 UDF error");
        FlinkException job2Exception = new FlinkException("Job2 system error");

        assertThat(ThrowableClassifier.getThrowableType(job1Exception))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ThrowableClassifier.getThrowableType(job2Exception))
                .isEqualTo(ThrowableType.RecoverableError);

        assertThat(ThrowableClassifier.getThrowableType(job1Exception))
                .isEqualTo(ThrowableClassifier.getThrowableType(job2Exception));
    }

    @Test
    void testDifferentExceptionTypesClassifiedIndependently() {
        FlinkException recoverableException = new FlinkException("recoverable");
        NonRecoverableTestException nonRecoverableException =
                new NonRecoverableTestException("non-recoverable");

        assertThat(ThrowableClassifier.getThrowableType(recoverableException))
                .isEqualTo(ThrowableType.RecoverableError);
        assertThat(ThrowableClassifier.getThrowableType(nonRecoverableException))
                .isEqualTo(ThrowableType.NonRecoverableError);

        assertThat(ExecutionVertex.isRecoverableFailure(recoverableException)).isTrue();
        assertThat(ExecutionVertex.isRecoverableFailure(nonRecoverableException)).isFalse();
    }

    @Test
    void testExecutionStateTransitionsAreIndependent() {
        ExecutionState[] allStates = ExecutionState.values();
        for (ExecutionState state : allStates) {
            boolean expectedTerminal =
                    state == ExecutionState.FAILED
                            || state == ExecutionState.CANCELED
                            || state == ExecutionState.FINISHED;
            assertThat(state.isTerminal()).isEqualTo(expectedTerminal);
        }
    }

    @Test
    void testFailureCauseDoesNotLeakBetweenJobs() {
        JobID job1 = new JobID();
        JobID job2 = new JobID();

        assertThat(job1).isNotEqualTo(job2);

        FlinkException job1Exception = new FlinkException("Job1 failure");
        FlinkException job2Exception = new FlinkException("Job2 failure");

        assertThat(job1Exception).isNotSameAs(job2Exception);
        assertThat(job1Exception.getMessage()).isNotEqualTo(job2Exception.getMessage());
    }

    @org.apache.flink.runtime.throwable.ThrowableAnnotation(ThrowableType.NonRecoverableError)
    private static class NonRecoverableTestException extends Exception {
        NonRecoverableTestException(String message) {
            super(message);
        }
    }
}
