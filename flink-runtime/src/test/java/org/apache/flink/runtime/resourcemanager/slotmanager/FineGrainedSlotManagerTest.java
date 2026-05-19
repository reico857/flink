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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.blocklist.BlockedTaskManagerChecker;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.MetricRegistry;
import org.apache.flink.runtime.metrics.groups.SlotManagerMetricGroup;
import org.apache.flink.runtime.metrics.scope.ScopeFormats;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.SlotReport;
import org.apache.flink.runtime.taskexecutor.SlotStatus;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.util.concurrent.Executors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class FineGrainedSlotManagerTest {

    private static final WorkerResourceSpec DEFAULT_WORKER_RESOURCE_SPEC =
            new WorkerResourceSpec.Builder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(100)
                    .setTaskOffHeapMemoryMB(0)
                    .setNetworkMemoryMB(10)
                    .setManagedMemoryMB(10)
                    .build();

    private static final ResourceProfile DEFAULT_SLOT_RESOURCE_PROFILE =
            ResourceProfile.fromResources(0.5, 50);

    private static final ResourceProfile DEFAULT_TOTAL_RESOURCE_PROFILE =
            ResourceProfile.fromResources(1.0, 100);

    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(10);

    private ScheduledExecutorService scheduledExecutor;
    private SlotManagerMetricGroup metricGroup;
    private DefaultResourceTracker resourceTracker;
    private FineGrainedTaskManagerTracker taskManagerTracker;
    private DefaultSlotStatusSyncer slotStatusSyncer;
    private TestingResourceAllocationStrategy resourceAllocationStrategy;
    private Executor mainThreadExecutor;

    @BeforeEach
    void setUp() {
        scheduledExecutor = new ScheduledThreadPoolExecutor(1);
        Configuration flinkConfig = new Configuration();
        ScopeFormats scopeFormats = ScopeFormats.fromConfig(flinkConfig);
        MetricRegistry mockRegistry = Mockito.mock(MetricRegistry.class);
        Mockito.when(mockRegistry.getScopeFormats()).thenReturn(scopeFormats);
        Mockito.when(mockRegistry.getDelimiter()).thenReturn('.');
        metricGroup = SlotManagerMetricGroup.create(mockRegistry, "localhost");
        resourceTracker = new DefaultResourceTracker();
        taskManagerTracker = new FineGrainedTaskManagerTracker();
        slotStatusSyncer = new DefaultSlotStatusSyncer(Duration.ofSeconds(10));
        resourceAllocationStrategy = new TestingResourceAllocationStrategy();
        mainThreadExecutor = Executors.directExecutor();
    }

    private FineGrainedSlotManager createSlotManager() {
        SlotManagerConfiguration config =
                new SlotManagerConfiguration(
                        TEST_TIMEOUT,
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        TaskManagerOptions.TaskManagerLoadBalanceMode.NONE,
                        DEFAULT_WORKER_RESOURCE_SPEC,
                        2,
                        0,
                        Integer.MAX_VALUE,
                        new CPUResource(Double.MAX_VALUE),
                        new CPUResource(Double.MAX_VALUE),
                        MemorySize.MAX_VALUE,
                        MemorySize.MAX_VALUE,
                        0);
        return new FineGrainedSlotManager(
                scheduledExecutor,
                config,
                metricGroup,
                resourceTracker,
                taskManagerTracker,
                slotStatusSyncer,
                resourceAllocationStrategy);
    }

    private static class TestingResourceAllocationStrategy implements ResourceAllocationStrategy {
        private ResourceAllocationResult nextResult = ResourceAllocationResult.builder().build();

        void setNextResult(ResourceAllocationResult result) {
            this.nextResult = result;
        }

        @Override
        public ResourceAllocationResult tryFulfillRequirements(
                Map<JobID, Collection<ResourceRequirement>> missingResources,
                TaskManagerResourceInfoProvider taskManagerResourceInfoProvider,
                BlockedTaskManagerChecker blockedTaskManagerChecker) {
            return nextResult;
        }

        @Override
        public ResourceReconcileResult tryReconcileClusterResources(
                TaskManagerResourceInfoProvider taskManagerResourceInfoProvider) {
            return ResourceReconcileResult.builder().build();
        }
    }

    private static TaskExecutorConnection createTaskExecutorConnection(
            ResourceID resourceId, TaskExecutorGateway gateway) {
        return new TaskExecutorConnection(resourceId, gateway);
    }

    private ResourceAllocator createMockResourceAllocator() {
        ResourceAllocator mock = Mockito.mock(ResourceAllocator.class);
        Mockito.when(mock.isSupported()).thenReturn(false);
        return mock;
    }

    private ResourceEventListener createMockResourceEventListener() {
        return Mockito.mock(ResourceEventListener.class);
    }

    private BlockedTaskManagerChecker createMockBlockedChecker() {
        return resourceId -> false;
    }

    @Test
    void testUnregisterTaskManagerFreesAllSlots() throws Exception {
        final FineGrainedSlotManager slotManager = createSlotManager();
        final InstanceID instanceId = new InstanceID();
        final ResourceID resourceId = ResourceID.generate();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);

        slotManager.start(
                ResourceManagerId.generate(),
                mainThreadExecutor,
                createMockResourceAllocator(),
                createMockResourceEventListener(),
                createMockBlockedChecker());

        slotManager.registerTaskManager(
                connection,
                new SlotReport(Collections.emptyList()),
                DEFAULT_TOTAL_RESOURCE_PROFILE,
                DEFAULT_SLOT_RESOURCE_PROFILE);

        assertThat(taskManagerTracker.getNumberRegisteredSlots()).isEqualTo(2);

        slotManager.unregisterTaskManager(instanceId, new Exception("Test disconnect"));

        assertThat(taskManagerTracker.getNumberRegisteredSlots()).isZero();
        assertThat(taskManagerTracker.getNumberFreeSlots()).isZero();

        slotManager.suspend();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testClearResourceRequirementsFreesSlots() throws Exception {
        final FineGrainedSlotManager slotManager = createSlotManager();
        final InstanceID instanceId = new InstanceID();
        final ResourceID resourceId = ResourceID.generate();
        final JobID jobId = new JobID();

        final List<AllocationID> capturedAllocationIds = new ArrayList<>();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenAnswer(
                        invocation -> {
                            AllocationID allocationId = invocation.getArgument(3);
                            capturedAllocationIds.add(allocationId);
                            return CompletableFuture.completedFuture(Acknowledge.get());
                        });
        Mockito.when(
                        gateway.freeInactiveSlots(
                                Mockito.any(JobID.class), Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);

        ResourceAllocator mockAllocator = Mockito.mock(ResourceAllocator.class);
        Mockito.when(mockAllocator.isSupported()).thenReturn(true);

        slotManager.start(
                ResourceManagerId.generate(),
                mainThreadExecutor,
                mockAllocator,
                createMockResourceEventListener(),
                createMockBlockedChecker());

        slotManager.registerTaskManager(
                connection,
                new SlotReport(Collections.emptyList()),
                DEFAULT_TOTAL_RESOURCE_PROFILE,
                DEFAULT_SLOT_RESOURCE_PROFILE);

        resourceTracker.notifyResourceRequirements(
                jobId,
                Collections.singletonList(
                        new ResourceRequirement(DEFAULT_SLOT_RESOURCE_PROFILE, 1)));

        ResourceAllocationResult allocationResult =
                ResourceAllocationResult.builder()
                        .addAllocationOnRegisteredResource(
                                jobId, instanceId, DEFAULT_SLOT_RESOURCE_PROFILE)
                        .build();
        resourceAllocationStrategy.setNextResult(allocationResult);

        slotManager.processResourceRequirements(
                new ResourceRequirements(
                        jobId,
                        "localhost",
                        org.apache.flink.api.common.ApplicationID.generate(),
                        Collections.singletonList(
                                new ResourceRequirement(
                                        DEFAULT_SLOT_RESOURCE_PROFILE, 1))));

        assertThat(capturedAllocationIds).isNotEmpty();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isNotEmpty();

        slotManager.clearResourceRequirements(jobId);

        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();
        assertThat(taskManagerTracker.getNumberFreeSlots()).isEqualTo(2);

        slotManager.suspend();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testDuplicateSlotReleaseIsSafe() {
        final FineGrainedSlotManager slotManager = createSlotManager();

        slotManager.start(
                ResourceManagerId.generate(),
                mainThreadExecutor,
                createMockResourceAllocator(),
                createMockResourceEventListener(),
                createMockBlockedChecker());

        AllocationID allocationId = new AllocationID();
        slotManager.freeSlot(SlotID.getDynamicSlotID(ResourceID.generate()), allocationId);
        slotManager.freeSlot(SlotID.getDynamicSlotID(ResourceID.generate()), allocationId);

        slotManager.suspend();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testDuplicateFreeSlotOnSyncer() {
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                mainThreadExecutor);

        AllocationID allocationId = new AllocationID();
        slotStatusSyncer.freeSlot(allocationId);
        slotStatusSyncer.freeSlot(allocationId);

        slotStatusSyncer.close();
    }

    @Test
    void testSlotReportDoesNotRecreateFreedSlot() {
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                mainThreadExecutor);

        final InstanceID instanceId = new InstanceID();
        final JobID jobId = new JobID();
        final ResourceID resourceId = ResourceID.generate();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);
        taskManagerTracker.addTaskManager(
                connection, DEFAULT_TOTAL_RESOURCE_PROFILE, DEFAULT_SLOT_RESOURCE_PROFILE);

        AllocationID allocationId = new AllocationID();
        taskManagerTracker.notifySlotStatus(
                allocationId,
                jobId,
                instanceId,
                DEFAULT_SLOT_RESOURCE_PROFILE,
                SlotState.ALLOCATED);
        resourceTracker.notifyAcquiredResource(jobId, DEFAULT_SLOT_RESOURCE_PROFILE);

        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isPresent();

        slotStatusSyncer.freeSlot(allocationId);

        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();

        SlotStatus stillAllocatedSlotStatus =
                new SlotStatus(
                        SlotID.getDynamicSlotID(resourceId),
                        DEFAULT_SLOT_RESOURCE_PROFILE,
                        jobId,
                        allocationId);

        SlotReport slotReport = new SlotReport(Collections.singleton(stillAllocatedSlotStatus));
        slotStatusSyncer.reportSlotStatus(instanceId, slotReport);

        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();

        slotStatusSyncer.close();
    }

    @Test
    void testConcurrentReleaseAndSlotReportDoesNotCauseInconsistency() {
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                mainThreadExecutor);

        final InstanceID instanceId = new InstanceID();
        final JobID jobId = new JobID();
        final ResourceID resourceId = ResourceID.generate();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);
        taskManagerTracker.addTaskManager(
                connection, DEFAULT_TOTAL_RESOURCE_PROFILE, DEFAULT_SLOT_RESOURCE_PROFILE);

        Set<AllocationID> allocationIds = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            AllocationID allocationId = new AllocationID();
            allocationIds.add(allocationId);
            taskManagerTracker.notifySlotStatus(
                    allocationId,
                    jobId,
                    instanceId,
                    DEFAULT_SLOT_RESOURCE_PROFILE,
                    SlotState.ALLOCATED);
            resourceTracker.notifyAcquiredResource(jobId, DEFAULT_SLOT_RESOURCE_PROFILE);
        }

        for (AllocationID allocationId : allocationIds) {
            slotStatusSyncer.freeSlot(allocationId);
        }

        List<SlotStatus> slotStatuses = new ArrayList<>();
        for (AllocationID allocationId : allocationIds) {
            slotStatuses.add(
                    new SlotStatus(
                            SlotID.getDynamicSlotID(resourceId),
                            DEFAULT_SLOT_RESOURCE_PROFILE,
                            jobId,
                            allocationId));
        }

        SlotReport slotReport = new SlotReport(slotStatuses);
        slotStatusSyncer.reportSlotStatus(instanceId, slotReport);

        for (AllocationID allocationId : allocationIds) {
            assertThat(taskManagerTracker.getAllocatedOrPendingSlot(allocationId)).isNotPresent();
        }
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();

        slotStatusSyncer.close();
    }

    @Test
    void testSlotReportConfirmsFreedSlotAndCleansUpTracking() {
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                mainThreadExecutor);

        final InstanceID instanceId = new InstanceID();
        final JobID jobId = new JobID();
        final ResourceID resourceId = ResourceID.generate();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);
        taskManagerTracker.addTaskManager(
                connection, DEFAULT_TOTAL_RESOURCE_PROFILE, DEFAULT_SLOT_RESOURCE_PROFILE);

        AllocationID allocationId = new AllocationID();
        taskManagerTracker.notifySlotStatus(
                allocationId,
                jobId,
                instanceId,
                DEFAULT_SLOT_RESOURCE_PROFILE,
                SlotState.ALLOCATED);
        resourceTracker.notifyAcquiredResource(jobId, DEFAULT_SLOT_RESOURCE_PROFILE);

        slotStatusSyncer.freeSlot(allocationId);

        SlotReport emptyReport = new SlotReport(Collections.emptyList());
        slotStatusSyncer.reportSlotStatus(instanceId, emptyReport);

        AllocationID newAllocation = new AllocationID();
        taskManagerTracker.notifySlotStatus(
                newAllocation,
                jobId,
                instanceId,
                DEFAULT_SLOT_RESOURCE_PROFILE,
                SlotState.ALLOCATED);
        resourceTracker.notifyAcquiredResource(jobId, DEFAULT_SLOT_RESOURCE_PROFILE);

        SlotReport reportWithNewSlot =
                new SlotReport(
                        Collections.singleton(
                                new SlotStatus(
                                        SlotID.getDynamicSlotID(resourceId),
                                        DEFAULT_SLOT_RESOURCE_PROFILE,
                                        jobId,
                                        newAllocation)));
        slotStatusSyncer.reportSlotStatus(instanceId, reportWithNewSlot);

        assertThat(taskManagerTracker.getAllocatedOrPendingSlot(newAllocation)).isPresent();
        assertThat(resourceTracker.getAcquiredResources(jobId)).hasSize(1);

        slotStatusSyncer.close();
    }

    @Test
    void testUnregisterTaskManagerClearsAllSlotTracking() {
        slotStatusSyncer.initialize(
                taskManagerTracker,
                resourceTracker,
                ResourceManagerId.generate(),
                mainThreadExecutor);

        final InstanceID instanceId = new InstanceID();
        final JobID jobId = new JobID();
        final ResourceID resourceId = ResourceID.generate();

        TaskExecutorGateway gateway = Mockito.mock(TaskExecutorGateway.class);
        Mockito.when(
                        gateway.requestSlot(
                                Mockito.any(SlotID.class),
                                Mockito.any(JobID.class),
                                Mockito.any(),
                                Mockito.any(AllocationID.class),
                                Mockito.any(ResourceProfile.class),
                                Mockito.anyString(),
                                Mockito.any(ResourceManagerId.class),
                                Mockito.any(Duration.class)))
                .thenReturn(CompletableFuture.completedFuture(Acknowledge.get()));

        TaskExecutorConnection connection = createTaskExecutorConnection(resourceId, gateway);
        taskManagerTracker.addTaskManager(
                connection, DEFAULT_TOTAL_RESOURCE_PROFILE, DEFAULT_SLOT_RESOURCE_PROFILE);

        Set<AllocationID> allocationIds = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            AllocationID allocationId = new AllocationID();
            allocationIds.add(allocationId);
            taskManagerTracker.notifySlotStatus(
                    allocationId,
                    jobId,
                    instanceId,
                    DEFAULT_SLOT_RESOURCE_PROFILE,
                    SlotState.ALLOCATED);
            resourceTracker.notifyAcquiredResource(jobId, DEFAULT_SLOT_RESOURCE_PROFILE);
        }

        for (AllocationID allocationId : allocationIds) {
            slotStatusSyncer.freeSlot(allocationId);
        }

        taskManagerTracker.removeTaskManager(instanceId);

        assertThat(taskManagerTracker.getRegisteredTaskManager(instanceId)).isNotPresent();
        assertThat(taskManagerTracker.getNumberRegisteredSlots()).isZero();
        assertThat(resourceTracker.getAcquiredResources(jobId)).isEmpty();

        slotStatusSyncer.close();
    }
}