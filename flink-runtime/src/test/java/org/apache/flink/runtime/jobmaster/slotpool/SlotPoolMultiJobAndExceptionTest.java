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
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.util.ResourceCounter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SlotPoolMultiJobAndExceptionTest {

    private static final ResourceProfile RESOURCE_PROFILE =
            ResourceProfile.newBuilder().setCpuCores(1.0).setTaskHeapMemoryMB(256).build();
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Duration ZERO_DELAY = Duration.ofMillis(0);

    private ComponentMainThreadExecutor mainThreadExecutor;
    private TaskManagerGateway taskManagerGateway;
    private TaskManagerLocation taskManagerLocation;

    @BeforeEach
    void setUp() {
        mainThreadExecutor = createSimpleMainThreadExecutor();
        taskManagerGateway = mock(TaskManagerGateway.class);
        when(taskManagerGateway.freeSlot(any(AllocationID.class), any(), any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));
        taskManagerLocation = mock(TaskManagerLocation.class);
        when(taskManagerLocation.getResourceID()).thenReturn(ResourceID.generate());
        try {
            when(taskManagerLocation.getFQDNHostname()).thenReturn("localhost");
            when(taskManagerLocation.getHostname()).thenReturn("localhost");
        } catch (Exception ignored) {
        }
    }

    @Test
    void testMultiJobSlotIsolation() throws Exception {
        final JobID jobId1 = new JobID();
        final JobID jobId2 = new JobID();

        final DefaultAllocatedSlotPool slotPool1 = new DefaultAllocatedSlotPool();
        final DefaultAllocatedSlotPool slotPool2 = new DefaultAllocatedSlotPool();

        final DefaultDeclarativeSlotPool declarativeSlotPool1 =
                new DefaultDeclarativeSlotPool(
                        jobId1,
                        slotPool1,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);
        final DefaultDeclarativeSlotPool declarativeSlotPool2 =
                new DefaultDeclarativeSlotPool(
                        jobId2,
                        slotPool2,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool1.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 4));
        declarativeSlotPool2.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));

        addFreeSlots(slotPool1, RESOURCE_PROFILE, 4);
        addFreeSlots(slotPool2, RESOURCE_PROFILE, 3);

        assertThat(slotPool1.getAllSlotsInformation()).hasSize(4);
        assertThat(slotPool2.getAllSlotsInformation()).hasSize(3);

        declarativeSlotPool1.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));

        assertThat(slotPool1.getAllSlotsInformation())
                .as("Job1 should release excess slots after downscale")
                .hasSize(1);
        assertThat(slotPool2.getAllSlotsInformation())
                .as("Job2 slots should not be affected by Job1 downscale")
                .hasSize(3);
    }

    @Test
    void testMultiJobConcurrentDownscale() throws Exception {
        final int jobCount = 3;
        final List<DefaultAllocatedSlotPool> slotPools = new ArrayList<>();
        final List<DefaultDeclarativeSlotPool> declarativeSlotPools = new ArrayList<>();

        for (int i = 0; i < jobCount; i++) {
            final DefaultAllocatedSlotPool pool = new DefaultAllocatedSlotPool();
            slotPools.add(pool);
            final DefaultDeclarativeSlotPool declarativePool =
                    new DefaultDeclarativeSlotPool(
                            new JobID(),
                            pool,
                            r -> {},
                            TIMEOUT,
                            TIMEOUT,
                            ZERO_DELAY,
                            mainThreadExecutor);
            declarativeSlotPools.add(declarativePool);

            declarativePool.setResourceRequirements(
                    ResourceCounter.withResource(RESOURCE_PROFILE, 4));
            addFreeSlots(pool, RESOURCE_PROFILE, 4);
        }

        for (int i = 0; i < jobCount; i++) {
            final int targetSlots = i + 1;
            declarativeSlotPools
                    .get(i)
                    .setResourceRequirements(
                            ResourceCounter.withResource(RESOURCE_PROFILE, targetSlots));
        }

        for (int i = 0; i < jobCount; i++) {
            final int expectedSlots = i + 1;
            assertThat(slotPools.get(i).getAllSlotsInformation())
                    .as("Job %d should have %d slots after downscale", i, expectedSlots)
                    .hasSize(expectedSlots);
        }
    }

    @Test
    void testSlotReleaseOnTaskExecutorDisconnect() throws Exception {
        final DefaultAllocatedSlotPool slotPool = new DefaultAllocatedSlotPool();
        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        slotPool,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        addFreeSlots(slotPool, RESOURCE_PROFILE, 3);

        assertThat(slotPool.getAllSlotsInformation()).hasSize(3);

        final ResourceID owner = taskManagerLocation.getResourceID();
        slotPool.removeSlots(owner);

        assertThat(slotPool.containsSlots(owner))
                .as("Slots from disconnected TE should be removed")
                .isFalse();
    }

    @Test
    void testReservedSlotNotReleasedOnDownscale() throws Exception {
        final DefaultAllocatedSlotPool slotPool = new DefaultAllocatedSlotPool();
        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        slotPool,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        final Collection<AllocationID> slotIds = addFreeSlots(slotPool, RESOURCE_PROFILE, 3);

        final AllocationID reservedSlot = slotIds.iterator().next();
        slotPool.reserveFreeSlot(reservedSlot);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));

        assertThat(slotPool.containsSlot(reservedSlot))
                .as("Reserved slot should not be released during downscale")
                .isTrue();
    }

    @Test
    void testFreeReservedSlotAfterDownscale() throws Exception {
        final DefaultAllocatedSlotPool slotPool = new DefaultAllocatedSlotPool();
        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        slotPool,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        final Collection<AllocationID> slotIds = addFreeSlots(slotPool, RESOURCE_PROFILE, 3);

        final AllocationID reservedSlot = slotIds.iterator().next();
        slotPool.reserveFreeSlot(reservedSlot);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));

        slotPool.freeReservedSlot(reservedSlot, System.currentTimeMillis());

        assertThat(slotPool.getAllSlotsInformation())
                .as("Only 1 slot should remain after downscale and freeing the reserved slot")
                .hasSize(1);
    }

    @Test
    void testRepeatedUpDownScale() throws Exception {
        final DefaultAllocatedSlotPool slotPool = new DefaultAllocatedSlotPool();
        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        slotPool,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 2));
        addFreeSlots(slotPool, RESOURCE_PROFILE, 2);
        assertThat(slotPool.getAllSlotsInformation()).hasSize(2);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 4));
        addFreeSlots(slotPool, RESOURCE_PROFILE, 2);
        assertThat(slotPool.getAllSlotsInformation()).hasSize(4);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 1));
        assertThat(slotPool.getAllSlotsInformation()).hasSize(1);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 3));
        addFreeSlots(slotPool, RESOURCE_PROFILE, 2);
        assertThat(slotPool.getAllSlotsInformation()).hasSize(3);
    }

    @Test
    void testDownscaleToZeroResources() throws Exception {
        final DefaultAllocatedSlotPool slotPool = new DefaultAllocatedSlotPool();
        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        slotPool,
                        r -> {},
                        TIMEOUT,
                        TIMEOUT,
                        ZERO_DELAY,
                        mainThreadExecutor);

        declarativeSlotPool.setResourceRequirements(
                ResourceCounter.withResource(RESOURCE_PROFILE, 5));
        addFreeSlots(slotPool, RESOURCE_PROFILE, 5);
        assertThat(slotPool.getAllSlotsInformation()).hasSize(5);

        declarativeSlotPool.setResourceRequirements(ResourceCounter.empty());
        assertThat(slotPool.getAllSlotsInformation())
                .as("All slots should be released when scaling to zero")
                .isEmpty();
    }

    private Collection<AllocationID> addFreeSlots(
            DefaultAllocatedSlotPool pool, ResourceProfile profile, int count) {
        final Collection<AllocationID> slotIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final AllocationID allocationId = new AllocationID();
            final AllocatedSlot slot =
                    new AllocatedSlot(
                            allocationId,
                            taskManagerLocation,
                            i,
                            profile,
                            taskManagerGateway);
            pool.addSlots(Collections.singletonList(slot), System.currentTimeMillis());
            slotIds.add(allocationId);
        }
        return slotIds;
    }

    private static ComponentMainThreadExecutor createSimpleMainThreadExecutor() {
        final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        return new ComponentMainThreadExecutor() {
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
                return executor.scheduleWithFixedDelay(command, initialDelay, delay, unit);
            }

            @Override
            public void execute(Runnable command) {
                executor.execute(command);
            }
        };
    }
}