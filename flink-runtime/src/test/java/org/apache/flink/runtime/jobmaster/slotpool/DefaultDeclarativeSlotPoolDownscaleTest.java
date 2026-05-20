/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.util.ResourceCounter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DefaultDeclarativeSlotPoolDownscaleTest {

    private static final JobID JOB_ID = new JobID();
    private static final ResourceProfile RESOURCE_PROFILE = ResourceProfile.newBuilder()
            .setCpuCores(1.0)
            .setTaskHeapMemoryMB(256)
            .build();

    private DefaultDeclarativeSlotPool slotPool;
    private DefaultAllocatedSlotPool allocatedSlotPool;
    private TaskManagerGateway taskManagerGateway;
    private TaskManagerLocation taskManagerLocation;
    private final Collection<ResourceRequirement> declaredRequirements = new ArrayList<>();

    @BeforeEach
    void setUp() {
        taskManagerGateway = mock(TaskManagerGateway.class);
        when(taskManagerGateway.freeSlot(any(AllocationID.class), any(), any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        taskManagerLocation = mock(TaskManagerLocation.class);
        when(taskManagerLocation.getResourceID()).thenReturn(ResourceID.generate());
        when(taskManagerLocation.getFQDNHostname()).thenReturn("localhost");
        try {
            when(taskManagerLocation.getHostname()).thenReturn("localhost");
        } catch (Exception ignored) {
        }

        allocatedSlotPool = new DefaultAllocatedSlotPool();

        final ComponentMainThreadExecutor mainThreadExecutor =
                new ComponentMainThreadExecutor() {
                    private final ScheduledThreadPoolExecutor executor =
                            new ScheduledThreadPoolExecutor(1);

                    @Override
                    public void assertRunningInMainThread() {}

                    @Override
                    public java.util.concurrent.ScheduledFuture<?> schedule(
                            Runnable command, long delay, java.util.concurrent.TimeUnit unit) {
                        return executor.schedule(command, delay, unit);
                    }

                    @Override
                    public <V> java.util.concurrent.ScheduledFuture<V> schedule(
                            java.util.concurrent.Callable<V> callable,
                            long delay,
                            java.util.concurrent.TimeUnit unit) {
                        return executor.schedule(callable, delay, unit);
                    }

                    @Override
                    public java.util.concurrent.ScheduledFuture<?> scheduleAtFixedRate(
                            Runnable command,
                            long initialDelay,
                            long period,
                            java.util.concurrent.TimeUnit unit) {
                        return executor.scheduleAtFixedRate(command, initialDelay, period, unit);
                    }

                    @Override
                    public java.util.concurrent.ScheduledFuture<?> scheduleWithFixedDelay(
                            Runnable command,
                            long initialDelay,
                            long delay,
                            java.util.concurrent.TimeUnit unit) {
                        return executor.scheduleWithFixedDelay(
                                command, initialDelay, delay, unit);
                    }

                    @Override
                    public void execute(Runnable command) {
                        executor.execute(command);
                    }
                };

        slotPool = new DefaultDeclarativeSlotPool(
                JOB_ID,
                allocatedSlotPool,
                requirements -> declaredRequirements.addAll(requirements),
                Duration.ofSeconds(10),
                Duration.ofSeconds(10),
                Duration.ofMillis(0),
                mainThreadExecutor);
    }

    @Test
    void testReleaseExcessSlotsOnDownscale() throws Exception {
        final int initialSlots = 4;
        final int downscaleSlots = 1;

        final ResourceCounter initialRequirements =
                ResourceCounter.withResource(RESOURCE_PROFILE, initialSlots);
        slotPool.setResourceRequirements(initialRequirements);

        addFreeSlots(initialSlots);

        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(initialSlots);

        final ResourceCounter downscaleRequirements =
                ResourceCounter.withResource(RESOURCE_PROFILE, downscaleSlots);
        slotPool.setResourceRequirements(downscaleRequirements);

        assertThat(allocatedSlotPool.getAllSlotsInformation())
                .as("Excess slots should be released after downscale")
                .hasSize(downscaleSlots);
    }

    @Test
    void testNoSlotLeakAfterRepeatedDownscale() throws Exception {
        final int initialSlots = 5;
        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, initialSlots));
        addFreeSlots(initialSlots);

        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(initialSlots);

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(3);

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));
        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(1);
    }

    @Test
    void testSlotNotReleasedWhenRequirementsIncrease() throws Exception {
        final int slots = 2;
        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, slots));
        addFreeSlots(slots);

        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(slots);

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, slots + 2));

        assertThat(allocatedSlotPool.getAllSlotsInformation())
                .as("Slots should not be released when requirements increase")
                .hasSize(slots);
    }

    @Test
    void testSlotStateConsistencyAfterDownscale() throws Exception {
        final int initialSlots = 4;
        final int downscaleSlots = 2;

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, initialSlots));
        addFreeSlots(initialSlots);

        final ResourceCounter downscaleRequirements =
                ResourceCounter.withResource(RESOURCE_PROFILE, downscaleSlots);
        slotPool.setResourceRequirements(downscaleRequirements);

        final Collection<?> remainingSlots = allocatedSlotPool.getAllSlotsInformation();
        assertThat(remainingSlots).hasSize(downscaleSlots);

        for (Object slotInfo : remainingSlots) {
            final SlotInfo info = (SlotInfo) slotInfo;
            assertThat(allocatedSlotPool.containsFreeSlot(info.getAllocationId()))
                    .as("Remaining slot should be free")
                    .isTrue();
        }
    }

    @Test
    void testMultipleSlotProfilesOnDownscale() throws Exception {
        final ResourceProfile profile2 = ResourceProfile.newBuilder()
                .setCpuCores(2.0)
                .setTaskHeapMemoryMB(512)
                .build();

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3)
                        .add(ResourceCounter.withResource(profile2, 2)));
        addFreeSlots(RESOURCE_PROFILE, 3);
        addFreeSlots(profile2, 2);

        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(5);

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1)
                        .add(ResourceCounter.withResource(profile2, 1)));

        assertThat(allocatedSlotPool.getAllSlotsInformation()).hasSize(2);
    }

    @Test
    void testDownscaleToZeroSlots() throws Exception {
        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        addFreeSlots(3);

        slotPool.setResourceRequirements(ResourceCounter.empty());

        assertThat(allocatedSlotPool.getAllSlotsInformation())
                .as("All excess slots should be released when scaling to zero")
                .isEmpty();
    }

    @Test
    void testReservedSlotsNotReleasedOnDownscale() throws Exception {
        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        final Collection<AllocationID> slotIds = addFreeSlots(3);

        final AllocationID reservedSlotId = slotIds.iterator().next();
        allocatedSlotPool.reserveFreeSlot(reservedSlotId);

        slotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));

        assertThat(allocatedSlotPool.containsSlot(reservedSlotId))
                .as("Reserved slot should not be released")
                .isTrue();
    }

    private Collection<AllocationID> addFreeSlots(int count) {
        return addFreeSlots(RESOURCE_PROFILE, count);
    }

    private Collection<AllocationID> addFreeSlots(ResourceProfile profile, int count) {
        final Collection<AllocationID> slotIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final AllocationID allocationId = new AllocationID();
            final AllocatedSlot slot = new AllocatedSlot(
                    allocationId,
                    taskManagerLocation,
                    i,
                    profile,
                    taskManagerGateway);
            allocatedSlotPool.addSlots(Collections.singletonList(slot), System.currentTimeMillis());
            slotIds.add(allocationId);
        }
        return slotIds;
    }
}