package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.api.common.ApplicationID;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.blocklist.BlockedTaskManagerChecker;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotID;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.resourcemanager.ResourceManagerId;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.registration.TaskExecutorConnection;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.slots.ResourceRequirements;
import org.apache.flink.runtime.taskexecutor.SlotReport;
import org.apache.flink.runtime.taskexecutor.SlotStatus;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.util.concurrent.ScheduledExecutorServiceAdapter;

import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

class FineGrainedSlotManagerFailureRecoveryTest {

    private static final ResourceProfile SLOT_RESOURCE = ResourceProfile.fromResources(1.0, 128);
    private static final ResourceProfile TASK_MANAGER_RESOURCE = SLOT_RESOURCE.multiply(2);
    private static final ApplicationID APPLICATION_ID = ApplicationID.generate();

    @Test
    void testTaskExecutorDisconnectReclaimsSlotsAcrossJobs() throws Exception {
        try (TestingContext context = new TestingContext()) {
            ConnectionHandle connection = context.registerTaskExecutor("tm-disconnect");
            JobID firstJobId = new JobID();
            JobID secondJobId = new JobID();
            AllocationID firstAllocation = new AllocationID();
            AllocationID secondAllocation = new AllocationID();

            context.processRequirements(firstJobId, 1);
            context.processRequirements(secondJobId, 1);
            context.reportSlotStatus(
                    connection,
                    allocatedSlot(connection.resourceId, 0, firstJobId, firstAllocation),
                    allocatedSlot(connection.resourceId, 1, secondJobId, secondAllocation));

            assertThat(context.resourceTracker.getMissingResources()).isEmpty();
            assertThat(context.resourceTracker.getAcquiredResources(firstJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.resourceTracker.getAcquiredResources(secondJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));

            assertThat(context.slotManager.unregisterTaskManager(connection.instanceId, new RuntimeException("disconnect")))
                    .isTrue();

            assertThat(context.resourceTracker.getAcquiredResources(firstJobId)).isEmpty();
            assertThat(context.resourceTracker.getAcquiredResources(secondJobId)).isEmpty();
            assertThat(context.resourceTracker.getMissingResources())
                    .containsOnlyKeys(firstJobId, secondJobId);
            assertThat(context.resourceTracker.getMissingResources().get(firstJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.resourceTracker.getMissingResources().get(secondJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.slotManager.getNumberRegisteredSlots()).isZero();
        }
    }

    @Test
    void testClearResourceRequirementsOnlyFreesInactiveSlotsOfAffectedJob() throws Exception {
        try (TestingContext context = new TestingContext()) {
            ConnectionHandle connection = context.registerTaskExecutor("tm-clear");
            JobID clearedJobId = new JobID();
            JobID survivingJobId = new JobID();
            AllocationID clearedAllocation = new AllocationID();
            AllocationID survivingAllocation = new AllocationID();

            context.processRequirements(clearedJobId, 1);
            context.processRequirements(survivingJobId, 1);
            context.reportSlotStatus(
                    connection,
                    allocatedSlot(connection.resourceId, 0, clearedJobId, clearedAllocation),
                    allocatedSlot(connection.resourceId, 1, survivingJobId, survivingAllocation));

            context.slotManager.clearResourceRequirements(clearedJobId);

            assertThat(connection.freedInactiveSlots).containsExactly(clearedJobId);
            assertThat(context.resourceTracker.getAcquiredResources(clearedJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.resourceTracker.getAcquiredResources(survivingJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));

            context.reportSlotStatus(
                    connection,
                    allocatedSlot(connection.resourceId, 1, survivingJobId, survivingAllocation));

            assertThat(context.resourceTracker.getAcquiredResources(clearedJobId)).isEmpty();
            assertThat(context.resourceTracker.getMissingResources()).doesNotContainKey(clearedJobId);
            assertThat(context.resourceTracker.getAcquiredResources(survivingJobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.slotManager.getAllocatedSlotsOf(connection.instanceId)).hasSize(1);
        }
    }

    @Test
    void testReducedRequirementsRemainConsistentUntilTaskExecutorReportsSlotRelease()
            throws Exception {
        try (TestingContext context = new TestingContext()) {
            ConnectionHandle connection = context.registerTaskExecutor("tm-scale-down");
            JobID jobId = new JobID();
            AllocationID firstAllocation = new AllocationID();
            AllocationID secondAllocation = new AllocationID();

            context.processRequirements(jobId, 2);
            context.reportSlotStatus(
                    connection,
                    allocatedSlot(connection.resourceId, 0, jobId, firstAllocation),
                    allocatedSlot(connection.resourceId, 1, jobId, secondAllocation));

            assertThat(context.resourceTracker.getAcquiredResources(jobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 2));
            assertThat(context.resourceTracker.getMissingResources()).isEmpty();

            context.processRequirements(jobId, 1);

            assertThat(context.resourceTracker.getAcquiredResources(jobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 2));
            assertThat(context.resourceTracker.getMissingResources()).isEmpty();
            assertThat(context.slotManager.getAllocatedSlotsOf(connection.instanceId)).hasSize(2);

            context.reportSlotStatus(
                    connection,
                    allocatedSlot(connection.resourceId, 0, jobId, firstAllocation));

            assertThat(context.resourceTracker.getAcquiredResources(jobId))
                    .containsExactly(ResourceRequirement.create(SLOT_RESOURCE, 1));
            assertThat(context.resourceTracker.getMissingResources()).isEmpty();
            assertThat(context.slotManager.getAllocatedSlotsOf(connection.instanceId)).hasSize(1);
        }
    }

    private static SlotStatus allocatedSlot(
            ResourceID resourceId, int slotNumber, JobID jobId, AllocationID allocationId) {
        return new SlotStatus(new SlotID(resourceId, slotNumber), SLOT_RESOURCE, jobId, allocationId);
    }

    private static final class TestingContext implements AutoCloseable {
        private final ScheduledExecutorService executorService =
                Executors.newSingleThreadScheduledExecutor();
        private final DefaultResourceTracker resourceTracker = new DefaultResourceTracker();
        private final FineGrainedSlotManager slotManager;

        private TestingContext() {
            SlotManagerConfiguration configuration =
                    new SlotManagerConfiguration(
                            Duration.ofSeconds(10),
                            Duration.ofMinutes(1),
                            Duration.ZERO,
                            Duration.ZERO,
                            TaskManagerOptions.TaskManagerLoadBalanceMode.SLOTS,
                            WorkerResourceSpec.fromTotalResourceProfile(TASK_MANAGER_RESOURCE, 2),
                            2,
                            0,
                            Integer.MAX_VALUE,
                            new CPUResource(0.0),
                            new CPUResource(1000.0),
                            MemorySize.ZERO,
                            MemorySize.MAX_VALUE,
                            0);

            slotManager =
                    new FineGrainedSlotManager(
                            new ScheduledExecutorServiceAdapter(executorService),
                            configuration,
                            UnregisteredMetricGroups.createUnregisteredSlotManagerMetricGroup(),
                            resourceTracker,
                            new FineGrainedTaskManagerTracker(),
                            new DefaultSlotStatusSyncer(Duration.ofSeconds(10)),
                            new NoOpResourceAllocationStrategy());
            slotManager.start(
                    ResourceManagerId.generate(),
                    Runnable::run,
                    new UnsupportedResourceAllocator(),
                    (jobId, acquiredResources) -> {},
                    resourceId -> false);
        }

        private ConnectionHandle registerTaskExecutor(String taskManagerName) {
            ConnectionHandle handle = ConnectionHandle.create(taskManagerName);
            assertThat(
                            slotManager.registerTaskManager(
                                    handle.connection,
                                    new SlotReport(),
                                    TASK_MANAGER_RESOURCE,
                                    SLOT_RESOURCE))
                    .isEqualTo(SlotManager.RegistrationResult.SUCCESS);
            assertThat(slotManager.getNumberRegisteredSlotsOf(handle.instanceId)).isEqualTo(2);
            return handle;
        }

        private void processRequirements(JobID jobId, int numberOfSlots) {
            slotManager.processResourceRequirements(
                    ResourceRequirements.create(
                            jobId,
                            APPLICATION_ID,
                            "job-master-" + jobId,
                            Collections.singletonList(
                                    ResourceRequirement.create(SLOT_RESOURCE, numberOfSlots))));
        }

        private void reportSlotStatus(ConnectionHandle connection, SlotStatus... statuses) {
            assertThat(
                            slotManager.reportSlotStatus(
                                    connection.instanceId,
                                    new SlotReport(Arrays.asList(statuses))))
                    .isTrue();
        }

        @Override
        public void close() throws Exception {
            slotManager.close();
            executorService.shutdownNow();
        }
    }

    private static final class ConnectionHandle {
        private final ResourceID resourceId;
        private final TaskExecutorConnection connection;
        private final InstanceID instanceId;
        private final List<JobID> freedInactiveSlots;

        private ConnectionHandle(
                ResourceID resourceId,
                TaskExecutorConnection connection,
                List<JobID> freedInactiveSlots) {
            this.resourceId = resourceId;
            this.connection = connection;
            this.instanceId = connection.getInstanceID();
            this.freedInactiveSlots = freedInactiveSlots;
        }

        private static ConnectionHandle create(String taskManagerName) {
            ResourceID resourceId = ResourceID.generate();
            List<JobID> freedInactiveSlots = new ArrayList<>();
            TaskExecutorGateway gateway = createTaskExecutorGateway(taskManagerName, freedInactiveSlots);
            TaskExecutorConnection connection = new TaskExecutorConnection(resourceId, gateway);
            return new ConnectionHandle(resourceId, connection, freedInactiveSlots);
        }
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

    private static final class NoOpResourceAllocationStrategy implements ResourceAllocationStrategy {

        @Override
        public ResourceAllocationResult tryFulfillRequirements(
                Map<JobID, Collection<ResourceRequirement>> missingResources,
                TaskManagerResourceInfoProvider taskManagerResourceInfoProvider,
                BlockedTaskManagerChecker blockedTaskManagerChecker) {
            return ResourceAllocationResult.builder().build();
        }

        @Override
        public ResourceReconcileResult tryReconcileClusterResources(
                TaskManagerResourceInfoProvider taskManagerResourceInfoProvider) {
            return ResourceReconcileResult.builder().build();
        }
    }

    private static TaskExecutorGateway createTaskExecutorGateway(
            String taskManagerName, List<JobID> freedInactiveSlots) {
        InvocationHandler invocationHandler =
                (proxy, method, args) -> {
                    String methodName = method.getName();
                    if (methodName.equals("requestSlot")) {
                        return CompletableFuture.completedFuture(Acknowledge.get());
                    }
                    if (methodName.equals("freeInactiveSlots")) {
                        freedInactiveSlots.add((JobID) args[0]);
                        return null;
                    }
                    if (methodName.equals("getAddress") || methodName.equals("getHostname")) {
                        return taskManagerName;
                    }
                    if (methodName.equals("equals")) {
                        return proxy == args[0];
                    }
                    if (methodName.equals("hashCode")) {
                        return System.identityHashCode(proxy);
                    }
                    if (methodName.equals("toString")) {
                        return taskManagerName;
                    }
                    return defaultValue(method.getReturnType());
                };

        return (TaskExecutorGateway)
                Proxy.newProxyInstance(
                        TaskExecutorGateway.class.getClassLoader(),
                        new Class<?>[] {TaskExecutorGateway.class},
                        invocationHandler);
    }

    private static Object defaultValue(Class<?> returnType) {
        if (returnType == Void.TYPE) {
            return null;
        }
        if (returnType == Boolean.TYPE) {
            return false;
        }
        if (returnType == Integer.TYPE) {
            return 0;
        }
        if (returnType == Long.TYPE) {
            return 0L;
        }
        if (returnType == Double.TYPE) {
            return 0D;
        }
        if (returnType == Float.TYPE) {
            return 0F;
        }
        if (returnType == Short.TYPE) {
            return (short) 0;
        }
        if (returnType == Byte.TYPE) {
            return (byte) 0;
        }
        if (returnType == Character.TYPE) {
            return (char) 0;
        }
        if (CompletableFuture.class.isAssignableFrom(returnType)) {
            return CompletableFuture.completedFuture(null);
        }
        return null;
    }
}
