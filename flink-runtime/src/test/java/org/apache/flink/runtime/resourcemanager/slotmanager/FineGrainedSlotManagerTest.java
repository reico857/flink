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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.util.concurrent.ScheduledExecutorServiceAdapter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class FineGrainedSlotManagerTest {

    private static final ResourceProfile TOTAL_RESOURCE = ResourceProfile.fromResources(2.0, 2048);
    private static final ResourceProfile SLOT_RESOURCE = ResourceProfile.fromResources(1.0, 1024);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Test
    void testClearResourceRequirementsReclaimsPendingAndInactiveSlots() throws Exception {
        final ScheduledExecutorService scheduledExecutorService = new ScheduledThreadPoolExecutor(1);
        try {
            final TaskExecutorGateway taskExecutorGateway = mock(TaskExecutorGateway.class);
            final FineGrainedTaskManagerTracker taskManagerTracker = new FineGrainedTaskManagerTracker();
            final DefaultResourceTracker resourceTracker = new DefaultResourceTracker();
            final DefaultSlotStatusSyncer slotStatusSyncer = new DefaultSlotStatusSyncer(TIMEOUT);
            final FineGrainedSlotManager slotManager =
                    createSlotManager(
                            new ScheduledExecutorServiceAdapter(scheduledExecutorService),
                            resourceTracker,
                            taskManagerTracker,
                            slotStatusSyncer);
            final TaskExecutorConnection taskExecutorConnection =
                    new TaskExecutorConnection(ResourceID.generate(), taskExecutorGateway);
            final InstanceID instanceId = taskExecutorConnection.getInstanceID();
            final JobID jobId = new JobID();
            final AllocationID pendingAllocationId = new AllocationID();
            final AllocationID allocatedAllocationId = new AllocationID();

            taskManagerTracker.addTaskManager(taskExecutorConnection, TOTAL_RESOURCE, SLOT_RESOURCE);
            taskManagerTracker.notifySlotStatus(
                    pendingAllocationId, jobId, instanceId, SLOT_RESOURCE, SlotState.PENDING);
            resourceTracker.notifyAcquiredResource(jobId, SLOT_RESOURCE);
            taskManagerTracker.notifySlotStatus(
                    allocatedAllocationId, jobId, instanceId, SLOT_RESOURCE, SlotState.ALLOCATED);
            resourceTracker.notifyAcquiredResource(jobId, SLOT_RESOURCE);

            slotManager.start(
                    ResourceManagerId.generate(),
                    Runnable::run,
                    new UnsupportedResourceAllocator(),
                    (ignoredJobId, ignoredResources) -> {},
                    ignored -> false);

            slotManager.clearResourceRequirements(jobId);

            assertThat(taskManagerTracker.getAllocatedOrPendingSlot(pendingAllocationId)).isNotPresent();
            assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocatedAllocationId)).isPresent();
            assertThat(getAcquiredSlotCount(resourceTracker, jobId)).isEqualTo(1);
            verify(taskExecutorGateway).freeInactiveSlots(eq(jobId), eq(TIMEOUT));

            slotManager.close();
        } finally {
            scheduledExecutorService.shutdownNow();
        }
    }

    @Test
    void testUnregisterTaskManagerReleasesTrackedSlotsOnDisconnect() throws Exception {
        final ScheduledExecutorService scheduledExecutorService = new ScheduledThreadPoolExecutor(1);
        try {
            final TaskExecutorGateway taskExecutorGateway = mock(TaskExecutorGateway.class);
            final FineGrainedTaskManagerTracker taskManagerTracker = new FineGrainedTaskManagerTracker();
            final DefaultResourceTracker resourceTracker = new DefaultResourceTracker();
            final DefaultSlotStatusSyncer slotStatusSyncer = new DefaultSlotStatusSyncer(TIMEOUT);
            final FineGrainedSlotManager slotManager =
                    createSlotManager(
                            new ScheduledExecutorServiceAdapter(scheduledExecutorService),
                            resourceTracker,
                            taskManagerTracker,
                            slotStatusSyncer);
            final TaskExecutorConnection taskExecutorConnection =
                    new TaskExecutorConnection(ResourceID.generate(), taskExecutorGateway);
            final InstanceID instanceId = taskExecutorConnection.getInstanceID();
            final JobID jobId = new JobID();

            taskManagerTracker.addTaskManager(taskExecutorConnection, TOTAL_RESOURCE, SLOT_RESOURCE);
            resourceTracker.notifyAcquiredResource(jobId, SLOT_RESOURCE);
            resourceTracker.notifyAcquiredResource(jobId, SLOT_RESOURCE);
            taskManagerTracker.notifySlotStatus(
                    new AllocationID(), jobId, instanceId, SLOT_RESOURCE, SlotState.ALLOCATED);
            taskManagerTracker.notifySlotStatus(
                    new AllocationID(), jobId, instanceId, SLOT_RESOURCE, SlotState.PENDING);

            slotManager.start(
                    ResourceManagerId.generate(),
                    Runnable::run,
                    new UnsupportedResourceAllocator(),
                    (ignoredJobId, ignoredResources) -> {},
                    ignored -> false);

            assertThat(slotManager.unregisterTaskManager(instanceId, new Exception("disconnect"))).isTrue();
            assertThat(taskManagerTracker.getRegisteredTaskManager(instanceId)).isNotPresent();
            assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();

            slotManager.close();
        } finally {
            scheduledExecutorService.shutdownNow();
        }
    }

    private static FineGrainedSlotManager createSlotManager(
            ScheduledExecutorServiceAdapter scheduledExecutor,
            DefaultResourceTracker resourceTracker,
            FineGrainedTaskManagerTracker taskManagerTracker,
            DefaultSlotStatusSyncer slotStatusSyncer) {
        return new FineGrainedSlotManager(
                scheduledExecutor,
                new SlotManagerConfiguration(
                        TIMEOUT,
                        Duration.ofMinutes(1),
                        Duration.ZERO,
                        Duration.ZERO,
                        TaskManagerOptions.TaskManagerLoadBalanceMode.NONE,
                        new WorkerResourceSpec.Builder().setCpuCores(1.0).setTaskHeapMemoryMB(1024).build(),
                        1,
                        0,
                        100,
                        new CPUResource(0.0),
                        new CPUResource(100.0),
                        MemorySize.ZERO,
                        MemorySize.MAX_VALUE,
                        0),
                UnregisteredMetricGroups.createUnregisteredSlotManagerMetricGroup(),
                resourceTracker,
                taskManagerTracker,
                slotStatusSyncer,
                mock(ResourceAllocationStrategy.class));
    }

    private static int getAcquiredSlotCount(DefaultResourceTracker resourceTracker, JobID jobId) {
        return resourceTracker.getAcquiredResources(jobId).stream()
                .mapToInt(ResourceRequirement::getNumberOfRequiredSlots)
                .sum();
    }

    private static final class UnsupportedResourceAllocator implements ResourceAllocator {

        @Override
        public boolean isSupported() {
            return false;
        }

        @Override
        public void cleaningUpDisconnectedResource(ResourceID resourceID) {}

        @Override
        public void declareResourceNeeded(Collection<ResourceDeclaration> resourceDeclarations) {}
    }
}
