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

package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.runtime.jobmaster.slotpool.DefaultAllocatedSlotPool;
import org.apache.flink.runtime.jobmaster.slotpool.DefaultDeclarativeSlotPool;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.util.ResourceCounter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdaptiveSchedulerDynamicDownscaleTest {

    private static final ResourceProfile DEFAULT_SLOT_PROFILE =
            ResourceProfile.newBuilder().setCpuCores(1.0).setTaskHeapMemoryMB(256).build();

    @Test
    void testDeclareDesiredResourcesOnGoToExecuting() throws Exception {
        final Collection<ResourceRequirement> declaredRequirements =
                Collections.synchronizedList(new java.util.ArrayList<>());

        final DefaultAllocatedSlotPool allocatedSlotPool = new DefaultAllocatedSlotPool();
        final ComponentMainThreadExecutor mainThreadExecutor = createSimpleMainThreadExecutor();

        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        new JobID(),
                        allocatedSlotPool,
                        requirements -> declaredRequirements.addAll(requirements),
                        Duration.ofSeconds(10),
                        Duration.ofSeconds(10),
                        Duration.ofMillis(0),
                        mainThreadExecutor);

        final ResourceCounter desiredResources =
                ResourceCounter.withResource(
                        ResourceProfile.newBuilder()
                                .setCpuCores(1.0)
                                .setTaskHeapMemoryMB(256)
                                .build(),
                        2);
        declarativeSlotPool.setResourceRequirements(desiredResources);

        assertThat(declaredRequirements)
                .as("Resource requirements should be declared after setResourceRequirements")
                .isNotEmpty();
    }

    @Test
    void testHasDesiredResourcesWithMatchingSlots() {
        final ResourceCounter desiredResources =
                ResourceCounter.withResource(DEFAULT_SLOT_PROFILE, 2);

        final Collection<SlotInfo> freeSlots =
                Arrays.asList(
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE),
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE));

        assertThat(AdaptiveScheduler.hasDesiredResources(desiredResources, freeSlots)).isTrue();
    }

    @Test
    void testHasDesiredResourcesWithInsufficientSlots() {
        final ResourceCounter desiredResources =
                ResourceCounter.withResource(DEFAULT_SLOT_PROFILE, 3);

        final Collection<SlotInfo> freeSlots =
                Arrays.asList(
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE),
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE));

        assertThat(AdaptiveScheduler.hasDesiredResources(desiredResources, freeSlots)).isFalse();
    }

    @Test
    void testHasDesiredResourcesWithNoDesiredResources() {
        final ResourceCounter desiredResources = ResourceCounter.empty();

        final Collection<SlotInfo> freeSlots =
                Arrays.asList(
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE),
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE));

        assertThat(AdaptiveScheduler.hasDesiredResources(desiredResources, freeSlots)).isTrue();
    }

    @Test
    void testHasDesiredResourcesWithMismatchedProfiles() {
        final ResourceCounter desiredResources =
                ResourceCounter.withResource(
                        ResourceProfile.newBuilder()
                                .setCpuCores(2.0)
                                .setTaskHeapMemoryMB(512)
                                .build(),
                        2);

        final Collection<SlotInfo> freeSlots =
                Arrays.asList(
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE),
                        new TestingSlotInfo(DEFAULT_SLOT_PROFILE));

        assertThat(AdaptiveScheduler.hasDesiredResources(desiredResources, freeSlots)).isFalse();
    }

    @Test
    void testGoToExecutingUpdatesDesiredResources() throws Exception {
        final JobID jobId = new JobID();
        final DefaultAllocatedSlotPool allocatedSlotPool = new DefaultAllocatedSlotPool();
        final ComponentMainThreadExecutor mainThreadExecutor = createSimpleMainThreadExecutor();
        final Collection<ResourceRequirement> declaredRequirements =
                Collections.synchronizedList(new java.util.ArrayList<>());

        final DefaultDeclarativeSlotPool declarativeSlotPool =
                new DefaultDeclarativeSlotPool(
                        jobId,
                        allocatedSlotPool,
                        requirements -> declaredRequirements.addAll(requirements),
                        Duration.ofSeconds(10),
                        Duration.ofSeconds(10),
                        Duration.ofMillis(0),
                        mainThreadExecutor);

        final ResourceCounter initialResources =
                ResourceCounter.withResource(DEFAULT_SLOT_PROFILE, 4);
        declarativeSlotPool.setResourceRequirements(initialResources);

        declaredRequirements.clear();

        final ResourceCounter downscaleResources =
                ResourceCounter.withResource(DEFAULT_SLOT_PROFILE, 1);
        declarativeSlotPool.setResourceRequirements(downscaleResources);

        assertThat(declaredRequirements)
                .as("New resource requirements should be declared after downscale")
                .isNotEmpty();

        final ResourceRequirement requirement = declaredRequirements.iterator().next();
        assertThat(requirement.getNumberOfRequiredSlots()).isEqualTo(1);
        assertThat(requirement.getResourceProfile()).isEqualTo(DEFAULT_SLOT_PROFILE);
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

    private static class TestingSlotInfo implements SlotInfo {
        private final org.apache.flink.runtime.clusterframework.types.AllocationID allocationId =
                new org.apache.flink.runtime.clusterframework.types.AllocationID();
        private final TaskManagerLocation taskManagerLocation;
        private final ResourceProfile resourceProfile;

        TestingSlotInfo(ResourceProfile resourceProfile) {
            this.resourceProfile = resourceProfile;
            this.taskManagerLocation = mock(TaskManagerLocation.class);
            when(taskManagerLocation.getResourceID())
                    .thenReturn(
                            org.apache.flink.runtime.clusterframework.types.ResourceID.generate());
        }

        @Override
        public org.apache.flink.runtime.clusterframework.types.AllocationID getAllocationId() {
            return allocationId;
        }

        @Override
        public ResourceProfile getResourceProfile() {
            return resourceProfile;
        }

        @Override
        public TaskManagerLocation getTaskManagerLocation() {
            return taskManagerLocation;
        }

        @Override
        public int getPhysicalSlotNumber() {
            return 0;
        }

        @Override
        public boolean willBeOccupiedIndefinitely() {
            return false;
        }
    }
}