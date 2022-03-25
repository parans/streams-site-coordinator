package com.teradata.streams.sitecoordinator.services.impl.mock;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.command.CreateServiceCmd;
import com.github.dockerjava.api.command.CreateServiceResponse;
import com.github.dockerjava.api.command.ListTasksCmd;
import com.github.dockerjava.api.exception.ConflictException;
import com.github.dockerjava.api.exception.NotFoundException;
import com.github.dockerjava.api.model.*;
import com.github.dockerjava.api.model.Service;
import com.github.dockerjava.api.model.Task;
import com.github.dockerjava.core.DockerClientBuilder;
import com.teradata.streams.sitecoordinator.configurations.AwsWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.utils.IdGenerator;
import com.teradata.streams.sitecoordinator.services.utils.UUIDGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import javax.validation.constraints.NotNull;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Collections;
import java.util.LinkedList;

public class MockWorkerOrchestratorService implements WorkerOrchestratorService {

    private static final Logger logger = LoggerFactory.getLogger(MockWorkerOrchestratorService.class);

    private DockerClient dockerClient;

    @Autowired
    private AwsWorkerOrchestratorConfiguration awsWorkerOrchestratorConfiguration;

    public static final String IW_TASK = "ingest-worker";

    public static final String WORKER_PREFIX = "streams-worker";

    private static final String SITE_COORDINATOR_URL_ENV = "SITE_COORDINATOR_URL";

    public static final String STREAM_ID_ENV = "STREAM_ID";

    public static final String WORKER_SYNC_PERIOD_ENV="SYNC_PERIOD";

    public static final String WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV="BYTE_BUFFER_QUEUE_SIZE";

    public static final String WORKER_FETCH_CONFIG_RETRIES_ENV="FETCH_CONFIG_RETRIES";

    public static final String WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV="FETCH_CONFIG_SYNC_INTERVAL";

    public static final String WORKER_BUFFER_SIZING_FACTOR_ENV="BUFFER_SIZING_FACTOR";

    public static final String WORKER_DATADOG_ENABLED = "DATADOG_ENABLED";

    public static final String WORKER_DATADOG_HOST = "DATADOG_HOST";

    public static final String WORKER_DATADOG_POLLING_FREQUENCY_MS = "DATADOG_POLLING_FREQUENCY_MS";

    public static final String WORKER_DATADOG_STEP_MS = "DATADOG_STEP_MS";

    public static final String WORKER_DATADOG_TAG_ENV = "DATADOG_TAG_ENV";

    public static final String WORKER_DATADOG_TAG_PROVIDER = "DATADOG_TAG_PROVIDER";

    public static final String WORKER_DATADOG_TAG_SITE_ID = "DATADOG_TAG_SITE_ID";

    public static final String TYPE = "type";

    public static final String WORKER_JAVA_OPTIONS = "JDK_JAVA_OPTIONS";

    public static final String STREAMS_CUSTOMER_ID = "STREAMS_CUSTOMER-ID";

    public static final String SITE_COORDINATOR_REGION_ENV="SITE_COORDINATOR_REGION";

    @Value("${site-coordinator.site.worker.image.tag:latest}")
    private String ingestWorkerImageTag;

    // Maps a stream id to the ECS service name
    private Map<String, String> serviceNameByStreamId;
    private IdGenerator idGenerator;

    public MockWorkerOrchestratorService() {
        dockerClient = DockerClientBuilder.getInstance().build();
        serviceNameByStreamId = new HashMap<>();
        idGenerator = new UUIDGenerator();
    }

    private String serviceName(String streamId) {
        serviceNameByStreamId.putIfAbsent(streamId,
                WORKER_PREFIX.concat("-").concat(streamId).concat("--").concat(idGenerator.generate()));
        return serviceNameByStreamId.get(streamId);
    }

    private ContainerSpec createIngestWorkerContainerSpec(Stream stream) {
        var kValuePairs = new LinkedList<String>();
        kValuePairs.add(SITE_COORDINATOR_URL_ENV);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getSiteUrl());

        kValuePairs.add(SITE_COORDINATOR_REGION_ENV);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getRegion());

        kValuePairs.add(STREAM_ID_ENV);
        kValuePairs.add(stream.getId());

        kValuePairs.add(WORKER_SYNC_PERIOD_ENV);
        kValuePairs.add(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerSyncPeriod()));

        kValuePairs.add(WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV);
        kValuePairs.add(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerByteBufferQueueSize()));

        kValuePairs.add(WORKER_FETCH_CONFIG_RETRIES_ENV);
        kValuePairs.add(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigRetries()));

        kValuePairs.add(WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV);
        kValuePairs.add(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigSyncInterval()));

        kValuePairs.add(WORKER_BUFFER_SIZING_FACTOR_ENV);
        kValuePairs.add(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerBufferSizingFactor()));

        kValuePairs.add(WORKER_DATADOG_ENABLED);
        kValuePairs.add(Boolean.toString(awsWorkerOrchestratorConfiguration.isWorkerDatadogEnabled()));

        kValuePairs.add(WORKER_DATADOG_HOST);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getWorkerDatadogHost());

        kValuePairs.add(WORKER_DATADOG_POLLING_FREQUENCY_MS);
        kValuePairs.add(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogPollingFrequencyMs()));

        kValuePairs.add(WORKER_DATADOG_STEP_MS);
        kValuePairs.add(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogStepMs()));

        kValuePairs.add(WORKER_DATADOG_TAG_PROVIDER);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getProvider());

        kValuePairs.add(WORKER_DATADOG_TAG_ENV);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getEnvironment());

        kValuePairs.add(WORKER_DATADOG_TAG_SITE_ID);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getSiteId());

        kValuePairs.add(WORKER_JAVA_OPTIONS);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getIngestWorkerJavaFlags());

        kValuePairs.add(STREAMS_CUSTOMER_ID);
        kValuePairs.add(awsWorkerOrchestratorConfiguration.getStreamsCustomerId());

        return new ContainerSpec()
                .withImage(awsWorkerOrchestratorConfiguration.getIngestWorkerImageName().concat(":")
                        .concat(ingestWorkerImageTag))
                .withEnv(kValuePairs);
    }

    private TaskSpec createIngestWorkerTaskSpec(ContainerSpec containerSpec) {
        ResourceSpecs resourceSpecs = new ResourceSpecs()
                .withMemoryBytes(Long.parseLong(awsWorkerOrchestratorConfiguration.getMemory()) * 1024 *1024)
                .withNanoCPUs(Long.parseLong(awsWorkerOrchestratorConfiguration.getCpus()));
        ResourceRequirements resourceRequirements = new ResourceRequirements().withLimits(resourceSpecs);
        return new TaskSpec()
                .withContainerSpec(containerSpec)
                .withResources(resourceRequirements);
    }
    
    private Service spawnIngestWorkerTasks(Stream stream, TaskSpec taskSpec) throws WorkerOrchestratorException {
        Service service = null;
        ServiceReplicatedModeOptions srmo = new ServiceReplicatedModeOptions()
                .withReplicas(stream.getStreamAllocationPlan().numberOfWorkers());
        ServiceModeConfig smc = new ServiceModeConfig().withReplicated(srmo);
        ServiceSpec ss = new ServiceSpec()
                .withName(serviceName(stream.getId()))
                .withMode(smc)
                .withTaskTemplate(taskSpec);
        try (CreateServiceCmd cmd = dockerClient.createServiceCmd(ss)){
            CreateServiceResponse resp = cmd.exec();
            service = dockerClient.inspectServiceCmd(resp.getId()).exec();
        } catch(ConflictException | NotFoundException ce) {
            logger.error(ce.getMessage() + ce);
            throw new WorkerOrchestratorException(ce.getMessage());
        }
        return service;
    }


    private void waitForDesiredState(String streamId, TaskState desiredState, long desiredCount) throws WorkerTimedWaitException {
        // (120*5)sec / 60 = 10 minutes
        int retries = 120;
        ListTasksCmd listTask = dockerClient.listTasksCmd()
                .withServiceFilter(serviceName(streamId))
                .withStateFilter(desiredState);
        List<Task> result;
        while (true) {
            try {
                result = listTask.exec();
                if (result.size() == desiredCount)
                    break;
            } catch (NotFoundException e) {
                logger.error("Task Not found, streamId: {}, message: {}, retryCount: {}", streamId,
                        e.getMessage(), (120 - retries + 1));
            }
            if (retries == 0) {
                logger.error("Workers did not reach desired state within timeout, streamId: {}", streamId);
                throw new WorkerTimedWaitException("Workers did not reach desired state within timeout for stream:" + streamId);
            }
            try {
                Thread.sleep(awsWorkerOrchestratorConfiguration.getTaskCreationWaitIntervalMs());
            } catch (InterruptedException e) {
                //this is to satisfy sonar, this is the suggested solution
                Thread.currentThread().interrupt();
                throw new WorkerTimedWaitException(e.getMessage(), e);
            }
            retries--;
        }
    }

    @Override
    public void spawnWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
        /**
         * At the end of orchestrate step update the status of the task in the control
         * plane to CREATED
         */
        //create a ingest worker container definition
        ContainerSpec ingestWorkerContainerSpec = createIngestWorkerContainerSpec(stream);

        //create a task definition in ecs
        TaskSpec taskSpec = createIngestWorkerTaskSpec(ingestWorkerContainerSpec);

        //create an ECS service which spawns off ingest worker ECS tasks
        Service service = spawnIngestWorkerTasks(stream, taskSpec);

        if(service != null && service.getSpec() != null && service.getSpec().getMode() != null
                && service.getSpec().getMode().getReplicated() != null) {
            logger.info("Running count: {}, streamId: {}", service.getSpec().getMode().getReplicated().getReplicas(), stream.getId());

            //wait till the desired state is reached
            waitForDesiredState(stream.getId(), TaskState.RUNNING, service.getSpec().getMode().getReplicated().getReplicas());

            stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.CREATED);
        }
    }

    @Override
    public void updateWorkers(Stream stream, int targetCount) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
        throw new UnsupportedOperationException("This operation is not supported");
    }

    @Override
    public void destroyWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException {
        List<Service> services = dockerClient.listServicesCmd()
                .withNameFilter(Collections.singletonList(serviceName(stream.getId()))).exec();
        if(services.isEmpty()) {
            logger.warn("Failed to delete the ecs service since it doesn't exist. Stopping ecs cleanup. " +
                    "streamId: {}", stream.getId());
            return;
        }
        Service service  = services.get(0);
        ServiceReplicatedModeOptions srmo = new ServiceReplicatedModeOptions()
                .withReplicas(0);
        ServiceModeConfig smc = new ServiceModeConfig().withReplicated(srmo);
        ServiceSpec spec = service.getSpec().withMode(smc);
        try {
            dockerClient.updateServiceCmd(service.getId(), spec).exec();
            waitForDesiredState(stream.getId(), TaskState.RUNNING, 0);
            dockerClient.removeServiceCmd(service.getId()).exec();
            serviceNameByStreamId.remove(stream.getId());
            logger.debug("Service deleted, streamId: {}", stream.getId());
        } catch (NotFoundException nfe) {
            logger.warn("Failed to delete the ecs service since it doesn't exist. Stopping ecs cleanup. " +
                    "streamId: {}, error: {}", stream.getId(), nfe);
            return;
        } catch (Exception e) {
            logger.error("Service could not be deleted ", e);
            throw new WorkerOrchestratorException("Service could not be deleted");
        }
    }

    @Override
    public void deleteAllWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException {
        //No-op this function is used during startup and bootstap
    }

    @Override
    public void destroyWorkerInstance(String streamId, String workerSystemId) {
        List<Container> workers = null;
        boolean success = false;
        int retries = 3;
        do {
            dockerClient.removeContainerCmd(workerSystemId).withForce(true).exec();
            workers = dockerClient.listContainersCmd().withIdFilter(Collections.singletonList(workerSystemId)).exec();
            if(workers.isEmpty()) {
                success = true;
                break;
            }
            retries--;
        } while(!workers.isEmpty() && retries > 0);

        if(!success) {
            logger.error("destroyWorkerInstance() Unable to stop worker task after 3 retries.streamId: {} workerSystemId: {}", streamId, workerSystemId);
        }
    }

    @Override
    public String getPrivateIpAddress() {
        //No-op this function is used during startup and bootstap, return localhost ip
        return "127.0.0.1";
    }
}
