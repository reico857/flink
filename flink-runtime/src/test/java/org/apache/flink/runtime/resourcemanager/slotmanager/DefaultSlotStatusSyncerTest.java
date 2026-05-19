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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.ApplicationID;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultSlotStatusSyncerTest {

    private static final ResourceProfile TOTAL_RESOURCE = ResourceProfile.fromResources(2.0, 2048);
    private static final ResourceProfile SLOT_RESOURCE = ResourceProfile.fromResources(1.0, 1024);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Test
    void testDuplicateSlotReleaseIsIgnored() {
        final TaskExecutorGateway taskExecutorGateway = mock(TaskExecutorGateway.class);
        final FineGrainedTaskManagerTracker taskManagerTracker = new FineGrainedTaskManagerTracker();
        final DefaultResourceTracker resourceTracker = new DefaultResourceTracker();
        final TaskExecutorConnection taskExecutorConnection =
                new TaskExecutorConnection(ResourceID.generate(), taskExecutorGateway);
        final JobID jobId = new JobID();
        final AllocationID allocationId = new AllocationID();

        taskManagerTracker.addTaskManager(taskExecutorConnection, TOTAL_RESOURCE, SLOT_RESOURCE);
        taskManagerTracker.notifySlotStatus(
                allocationId,
                jobId,
                taskExecutorConnection.getInstanceID(),
                SLOT_RESOURCE,
                SlotState.ALLOCATED);
        resourceTracker.notifyAcquiredResource(jobId, SLOT_RESOURCE);

        final DefaultSlotStatusSyncer slotStatusSyncer = new DefaultSlotStatusSyncer(TIMEOUT);
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                Runnable::run);

        slotStatusSyncer.freeSlot(allocationId);

        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();

        assertThatCode(() -> slotStatusSyncer.freeSlot(allocationId)).doesNotThrowAnyException();
        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();
    }

    @Test
    void testLateSuccessfulAllocationAfterReleaseFreesTaskExecutorSlot() {
        final TaskExecutorGateway taskExecutorGateway = mock(TaskExecutorGateway.class);
        final CompletableFuture<Acknowledge> requestFuture = new CompletableFuture<>();
        when(taskExecutorGateway.requestSlot(
                        any(),
                        any(JobID.class),
                        any(ApplicationID.class),
                        any(AllocationID.class),
                        any(ResourceProfile.class),
                        anyString(),
                        any(ResourceManagerId.class),
                        any(Duration.class)))
                .thenReturn(requestFuture);
        when(taskExecutorGateway.freeSlot(any(AllocationID.class), any(Throwable.class), any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        final FineGrainedTaskManagerTracker taskManagerTracker = new FineGrainedTaskManagerTracker();
        final DefaultResourceTracker resourceTracker = new DefaultResourceTracker();
        final TaskExecutorConnection taskExecutorConnection =
                new TaskExecutorConnection(ResourceID.generate(), taskExecutorGateway);
        final InstanceID instanceId = taskExecutorConnection.getInstanceID();
        final JobID jobId = new JobID();
        final ApplicationID applicationId = new ApplicationID();

        taskManagerTracker.addTaskManager(taskExecutorConnection, TOTAL_RESOURCE, SLOT_RESOURCE);

        final DefaultSlotStatusSyncer slotStatusSyncer = new DefaultSlotStatusSyncer(TIMEOUT);
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                Runnable::run);

        final CompletableFuture<Void> allocationFuture =
                slotStatusSyncer.allocateSlot(instanceId, jobId, applicationId, "job-master", SLOT_RESOURCE);
        final AllocationID allocationId = getOnlyAllocationId(taskManagerTracker, instanceId);

        slotStatusSyncer.freeSlot(allocationId);
        requestFuture.complete(Acknowledge.get());

        assertThat(allocationFuture).isCompleted();
        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();
        verify(taskExecutorGateway).freeSlot(eq(allocationId), any(Throwable.class), eq(TIMEOUT));
    }

    private static AllocationID getOnlyAllocationId(
            FineGrainedTaskManagerTracker taskManagerTracker, InstanceID instanceId) {
        return taskManagerTracker.getRegisteredTaskManager(instanceId).get().getAllocatedSlots().keySet()
                .iterator().next();
    }
}
